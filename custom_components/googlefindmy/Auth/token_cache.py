# custom_components/googlefindmy/Auth/token_cache.py
#
#  GoogleFindMyTools - A set of tools to interact with the Google Find My API
#  Copyright © 2024 Leon Böttger. All rights reserved.

"""Async, in-memory cache with an HA-native Store backend, scoped per config entry.

This module provides a TokenCache class that encapsulates all state (Store, data, locks)
and offers a purely asynchronous API for safe use within the Home Assistant event loop.
It includes a backward-compatibility facade for legacy modules, designed for a phased
deprecation. The facade ensures single-entry setups continue to work while providing
hard failures for ambiguous multi-entry scenarios.

Key properties:
- Entry-scoped storage file: each ConfigEntry uses its own Store key.
- Deferred, atomic writes using Home Assistant's `Store` helper.
- JSON snapshot validation before persisting to disk.
- Merge migration from legacy Auth/secrets.json (best-effort, once per process).
- Flush on HA STOP and on config entry unload; `close()` prevents further writes.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import logging
import os
import threading
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, TypedDict, TypeVar, cast

from homeassistant.core import HomeAssistant
from homeassistant.helpers.storage import Store

from ..const import STORAGE_KEY, STORAGE_VERSION
from .log_safety import describe_exception, exception_origin

_LOGGER = logging.getLogger(__name__)


# Store files whose permissions could not be restricted; each is reported once.
_MODE_WARNED_PATHS: set[str] = set()

CacheState = dict[str, Any]
_ValueT = TypeVar("_ValueT")


class _GlobalState(TypedDict):
    legacy_migration_done: bool
    default_entry_id: str | None


class CacheData(TypedDict, total=False):
    """Type-safe, JSON-serializable structure for data persisted in the Store.

    `total=False` allows sparse dictionaries where some keys may not be present.
    """

    oauth_token: str
    username: str
    fcm_credentials: dict[str, Any] | str | None
    # Other keys historically stored in secrets.json are implicitly allowed.


class TokenCache:
    """Async in-memory cache backed by HA Store, scoped per config entry.

    The cache delays disk writes via `Store.async_delay_save` to minimize I/O on
    flash storage while guaranteeing atomic persistence. Use `flush()` on shutdown.
    """

    def __init__(self, hass: HomeAssistant, entry_id: str) -> None:
        """Initialize a TokenCache for a specific config entry.

        Args:
            hass: The Home Assistant instance.
            entry_id: The unique ID of the ConfigEntry.
        """
        if not isinstance(entry_id, str):
            raise TypeError("TokenCache requires entry_id to be a string.")

        normalized_entry_id = entry_id.strip()
        if not normalized_entry_id:
            raise ValueError("TokenCache requires a non-empty entry_id.")

        self._hass = hass
        loop = getattr(hass, "loop", None)
        if loop is None:
            raise RuntimeError(
                "TokenCache could not determine the Home Assistant event loop (hass.loop is None)"
            )

        self._loop = loop
        self.entry_id = normalized_entry_id
        # Each entry gets its own storage file: f"{STORAGE_KEY}_{entry_id}"
        self._store: Store[CacheData] = Store(
            hass,
            STORAGE_VERSION,
            f"{STORAGE_KEY}_{normalized_entry_id}",
            private=True,
        )
        self._data: CacheState = {}
        self._write_lock = asyncio.Lock()
        self._per_key_locks: dict[str, asyncio.Lock] = {}
        self._closed = False

    # ------------------------------- Factory ---------------------------------

    @classmethod
    async def create(
        cls, hass: HomeAssistant, entry_id: str, legacy_path: str | None = None
    ) -> TokenCache:
        """Create a TokenCache, load Store data, and (optionally) migrate legacy file.

        Args:
            hass: The Home Assistant instance.
            entry_id: The ConfigEntry ID used for scoping the Store file.
            legacy_path: Optional path to an old `secrets.json` for a one-time migration.

        Returns:
            An initialized TokenCache instance.
        """
        if getattr(hass, "loop", None) is None:
            try:
                running_loop = asyncio.get_running_loop()
            except RuntimeError as err:
                raise RuntimeError(
                    "TokenCache requires Home Assistant to expose hass.loop"
                ) from err

            if threading.current_thread() is threading.main_thread():
                setattr(hass, "loop", running_loop)
            else:
                raise RuntimeError(
                    "TokenCache.create must be invoked from the Home Assistant event loop"
                )

        instance = cls(hass, entry_id)

        await instance._async_restrict_file_mode()
        data = await instance._store.async_load()
        if isinstance(data, dict):
            instance._data = instance._coerce_cache_state(data)
            _LOGGER.debug(
                "googlefindmy: Cache loaded from Store for entry '%s' (%d keys).",
                instance.entry_id,
                len(instance._data),
            )

        if legacy_path:
            await instance._migrate_legacy_file(legacy_path)

        return instance

    async def _async_restrict_file_mode(self) -> None:
        """Restrict an existing Store file to its owner before it is loaded.

        ``private=True`` only applies to files Home Assistant writes, so a file
        from an earlier release keeps ``0644`` until its next write. Only the mode
        changes, never the content. The result is read back because some file
        systems accept ``chmod`` without applying it. A failure never blocks the
        load; it is reported once per file and process.
        """
        path = getattr(self._store, "path", None)
        if not isinstance(path, str) or not path:
            return

        def _restrict() -> bool:
            try:
                if not os.stat(path).st_mode & 0o077:
                    return True
                os.chmod(path, 0o600)
                return not os.stat(path).st_mode & 0o077
            except FileNotFoundError:
                return True
            except OSError:
                return False

        if await self._hass.async_add_executor_job(_restrict):
            return
        if path not in _MODE_WARNED_PATHS:
            _MODE_WARNED_PATHS.add(path)
            _LOGGER.warning(
                "googlefindmy: The storage file of entry '%s' may be readable by "
                "other local users; its permissions could not be restricted. Check the owner "
                "of the file and whether the file system supports permissions; the "
                "next write by Home Assistant may correct it.",
                self.entry_id,
            )

    # ------------------------------ Migration --------------------------------

    async def _migrate_legacy_file(self, legacy_path: str) -> None:
        """Migrate an old JSON file to the Store (merge) and remove it once, process-wide.

        Removing the legacy file is irreversible, and until it happens the file is
        the only copy of the credentials that survives a restart. It is therefore
        gated on a positive proof that the merged data is on disk: neither a
        returning ``async_save`` nor a scheduled ``async_delay_save`` is one.
        Home Assistant logs and swallows write errors instead of raising
        (``helpers/storage.py``, ``_async_handle_write_data``), and the delayed
        write happens later, outside this call. Every path that cannot prove the
        write leaves the legacy file untouched, to be retried after a restart.
        """
        if _STATE["legacy_migration_done"] != _LEGACY_MIGRATION_DONE:
            _set_legacy_migration_flag(_LEGACY_MIGRATION_DONE)
        if _legacy_migration_done():
            return
        _set_legacy_migration_flag(True)

        def _read_legacy() -> tuple[Mapping[str, Any], str] | None:
            if not os.path.exists(legacy_path):
                return None
            try:
                with open(legacy_path, "rb") as f:
                    raw = f.read()
                data = json.loads(raw.decode("utf-8"))
                if isinstance(data, dict):
                    # The digest identifies the exact bytes this migration is
                    # about, so the removal further down can tell them apart from
                    # a bundle the login container wrote in the meantime.
                    return cast(Mapping[str, Any], data), hashlib.sha256(
                        raw
                    ).hexdigest()
                return None
            except Exception as read_err:
                _LOGGER.error(
                    "Failed to read legacy cache file at %s (%s at %s)",
                    legacy_path,
                    describe_exception(read_err),
                    exception_origin(read_err),
                )
                return None

        legacy_read = await self._hass.async_add_executor_job(_read_legacy)
        if legacy_read is None:
            return
        legacy_data, legacy_digest = legacy_read

        normalized_legacy = self._coerce_cache_state(legacy_data)

        async with self._write_lock:
            # Merge strategy: keys already in Store override legacy keys.
            merged: CacheState = {**normalized_legacy, **self._data}
            if "fcm_credentials" in merged:
                merged["fcm_credentials"] = self._normalize_fcm(
                    merged["fcm_credentials"]
                )

            needs_save = merged != self._data
            if needs_save:
                self._data = merged
                _LOGGER.info("googlefindmy: Merged legacy cache into the Store.")

        # The Store brings its own write lock, so the save runs outside ours.
        if needs_save:
            await self._async_save_migrated_snapshot()

        if not await self._async_store_contains_keys(frozenset(normalized_legacy)):
            _LOGGER.warning(
                "googlefindmy: Keeping the legacy cache file %s because the merged "
                "cache data for entry '%s' is not on disk; a restart will retry "
                "the migration.",
                legacy_path,
                self.entry_id,
            )
            # The migration sentinel deliberately stays set. It is also the only
            # guard against migrating this shared file into a second config entry,
            # and that entry would then own another account's credentials while the
            # first entry still has none. A restart clears the sentinel anyway.
            return

        def _remove_legacy() -> None:
            # Re-read inside the same executor job and unlink only while the file
            # still holds the bytes this migration proved. The standalone login
            # replaces this file atomically, and the awaits above leave it a
            # window; deleting a bundle that was never migrated would cost the
            # user the full Google login. The same re-read guard is used before
            # `os.remove` in `config_flow._async_delete_watched_secrets`.
            try:
                with open(legacy_path, "rb") as handle:
                    current = handle.read()
            except FileNotFoundError:
                return
            except OSError:
                _LOGGER.warning(
                    "Failed to re-read legacy cache file before removal: %s",
                    legacy_path,
                )
                return

            if hashlib.sha256(current).hexdigest() != legacy_digest:
                # Not ours to delete. The discovery watcher polls this path and
                # picks the new bundle up on its next scan.
                _LOGGER.info(
                    "googlefindmy: Legacy cache file %s changed while it was being "
                    "migrated; keeping the newer bundle.",
                    legacy_path,
                )
                return

            try:
                os.remove(legacy_path)
            except OSError:
                _LOGGER.warning(
                    "Failed to remove legacy cache file after migration: %s",
                    legacy_path,
                )

        await self._hass.async_add_executor_job(_remove_legacy)

    async def _async_save_migrated_snapshot(self) -> None:
        """Write the merged snapshot immediately, without trusting the outcome.

        ``async_save`` is used rather than ``async_delay_save`` because only the
        former can be awaited. It is deliberately not gated on ``CoreState``: while
        Home Assistant is stopping, ``async_save`` registers the final-write
        listener that still persists the data, and skipping the call would drop it.
        The caller verifies the result on disk either way.
        """

        if not self._is_valid_snapshot():
            return
        try:
            await self._store.async_save(self._snapshot())
        except Exception as save_err:
            _LOGGER.error(
                "googlefindmy: Failed to persist the migrated cache for entry '%s' (%s at %s)",
                self.entry_id,
                describe_exception(save_err),
                exception_origin(save_err),
            )

    async def _async_store_contains_keys(self, expected: frozenset[str]) -> bool:
        """Return whether the migrated values are readable in the Store file on disk.

        The file is the only evidence that survives a restart, so it is read back
        rather than inferred from a return value. The proof is deliberately not
        "the key names are somewhere in that file": a stale or foreign envelope
        can carry the same names while the current values never reached the disk,
        and an envelope Home Assistant cannot load on restart is worth nothing
        either. Checked are therefore the envelope identity (``key``), the schema
        version, and the value behind every expected key.

        Anything that leaves the answer open (no path, no file, unreadable
        content, unexpected envelope, mismatching value) counts as "not proven"
        and keeps the legacy file.
        """

        if not expected:
            return True

        raw_path = getattr(self._store, "path", None)
        if not isinstance(raw_path, str) or not raw_path:
            _LOGGER.debug(
                "googlefindmy: Store exposes no path; migration cannot be verified."
            )
            return False
        store_path: str = raw_path
        store_key = getattr(self._store, "key", None)
        # Both envelope fields come from the store itself, so a later migration
        # that moves the store to another version cannot make the two disagree.
        store_version = getattr(self._store, "version", STORAGE_VERSION)

        def _envelope_holds_values() -> bool:
            # Inside the guarded call on purpose: building this can raise, and the
            # promise of this method is that an open question keeps the file.
            # Compare against the JSON round trip of our own values rather than the
            # in-memory objects: a tuple is written as a list, and comparing the two
            # would fail a migration that in fact persisted correctly.
            wanted = json.loads(json.dumps({key: self._data[key] for key in expected}))
            with open(store_path, encoding="utf-8") as handle:
                payload = json.load(handle)
            if not isinstance(payload, dict):
                raise TypeError("Store file carries no envelope")
            if payload.get("version") != store_version:
                _LOGGER.debug(
                    "googlefindmy: Store file %s carries version %r, expected %r",
                    store_path,
                    payload.get("version"),
                    store_version,
                )
                return False
            if isinstance(store_key, str) and payload.get("key") != store_key:
                _LOGGER.debug(
                    "googlefindmy: Store file %s belongs to key %r, expected %r",
                    store_path,
                    payload.get("key"),
                    store_key,
                )
                return False
            data = payload["data"]
            if not isinstance(data, dict):
                raise TypeError("Store envelope carries no data mapping")
            return all(
                key in data and data[key] == value for key, value in wanted.items()
            )

        try:
            proven = await self._hass.async_add_executor_job(_envelope_holds_values)
        except (OSError, ValueError, TypeError, KeyError) as probe_err:
            _LOGGER.debug(
                "googlefindmy: Could not read back the Store file at %s (%s at %s)",
                store_path,
                describe_exception(probe_err),
                exception_origin(probe_err),
            )
            return False

        # hass.async_add_executor_job widens the callable's return type to Any.
        return bool(proven)

    # ------------------------------- Get/Set ---------------------------------

    def sync_get(self, name: str) -> Any:
        """Return a value from the in-memory cache (sync, no lock).

        Use from synchronous code paths that cannot await.
        """
        return _detached(self._data.get(name))

    def sync_pop(self, name: str, default: Any = None) -> Any:
        """Remove and return a value from the in-memory cache (sync, no lock).

        Use from synchronous code paths that cannot await.
        """
        return self._data.pop(name, default)

    def sync_set(self, name: str, value: Any) -> None:
        """Set a value in the in-memory cache (sync, no lock, no persist).

        Use from synchronous code paths that cannot await.
        Note: does not trigger deferred save; call ``set()`` from async code
        when persistence is required.
        """
        self._data[name] = _detached(value)

    async def get(self, name: str) -> Any:
        """Return a value from the in-memory cache (non-blocking).

        Container values are returned as a detached copy (``_detached``).
        """
        return _detached(self._data.get(name))

    async def set(self, name: str, value: Any | None) -> None:
        """Set a value, normalize it, validate snapshot, and schedule a deferred save.

        Raises:
            RuntimeError: If called after `close()`.
        """
        if self._closed:
            raise RuntimeError("TokenCache is closed; writes are disallowed.")

        normalized = self._normalize_on_write(name, value)

        async with self._write_lock:
            if self._data.get(name) == normalized:
                return  # No change, no I/O

            if normalized is None:
                if self._data.pop(name, None) is not None:
                    # Clean up per-key lock on removal to avoid unbounded growth.
                    self._per_key_locks.pop(name, None)
            else:
                if not self._is_jsonable(normalized):
                    # Log the value type, not the key: key names can embed the
                    # account e-mail (per-account cache keys), so they are PII.
                    _LOGGER.error(
                        "Cache value of type %s is not JSON-serializable; skipping save.",
                        type(normalized).__name__,
                    )
                    return
                self._data[name] = _detached(normalized)

        # Only schedule a save if the snapshot is valid JSON.
        if self._is_valid_snapshot():
            self._store.async_delay_save(self._snapshot, 1.2)
        else:
            _LOGGER.error(
                "Aborting deferred save due to non-JSON-serializable snapshot."
            )

    async def get_or_set(
        self, name: str, generator: Callable[[], Awaitable[_ValueT] | _ValueT]
    ) -> _ValueT:
        """Return existing value or compute/store it, avoiding thundering herds via per-key lock."""
        if (existing := self._data.get(name)) is not None:
            return cast(_ValueT, _detached(existing))

        lock = self._per_key_locks.setdefault(name, asyncio.Lock())
        async with lock:
            if (existing := self._data.get(name)) is not None:
                return cast(_ValueT, _detached(existing))

            candidate = generator()
            if asyncio.iscoroutine(candidate):
                candidate = await candidate

            result = cast(_ValueT, candidate)
            await self.set(name, result)
            return result

    async def all(self) -> CacheData:
        """Return a copy of the entire cache with every value detached."""
        return cast(
            CacheData, {key: _detached(value) for key, value in self._data.items()}
        )

    # ---------- Coordinator/API compatibility aliases (Protocol-friendly) ----------

    async def async_get_cached_value(self, name: str) -> Any:
        """Alias for compatibility with CacheProtocol used by coordinator/api."""
        return await self.get(name)

    async def async_set_cached_value(self, name: str, value: Any | None) -> None:
        """Alias for compatibility with CacheProtocol used by coordinator/api."""
        await self.set(name, value)

    async def async_get_cached_value_or_set(
        self, name: str, generator: Callable[[], Awaitable[Any] | Any]
    ) -> Any:
        """Alias for compatibility with potential CacheProtocol callers."""
        return await self.get_or_set(name, generator)

    # ------------------------------ Persistence ------------------------------

    async def flush(self) -> None:
        """Force an immediate save of any pending changes to disk."""
        if not self._closed and self._is_valid_snapshot():
            await self._store.async_save(self._snapshot())

    async def close(self) -> None:
        """Mark the cache as closed and perform a final flush; block further writes."""
        if self._closed:
            return
        self._closed = True
        await self.flush()

    async def async_remove_store(self) -> None:
        """Remove the underlying Store file and clear in-memory state."""

        await self._store.async_remove()
        self._data.clear()
        self._per_key_locks.clear()
        self._closed = True

    # ------------------------------ Utilities --------------------------------

    @staticmethod
    def _is_jsonable(value: Any) -> bool:
        try:
            json.dumps(value)
            return True
        except TypeError:
            return False

    def _is_valid_snapshot(self) -> bool:
        for val in self._data.values():
            if not self._is_jsonable(val):
                # Value type only: key names can embed the account e-mail.
                _LOGGER.error(
                    "Snapshot contains a non-JSON-serializable value of type %s",
                    type(val).__name__,
                )
                return False
        return True

    @staticmethod
    def _normalize_on_write(name: str, value: Any) -> Any:
        if name == "fcm_credentials":
            return TokenCache._normalize_fcm(value)
        return value

    @staticmethod
    def _normalize_fcm(value: Any) -> dict[str, Any] | str | None:
        if value is None:
            return None

        if isinstance(value, str):
            try:
                parsed = json.loads(value)
            except (json.JSONDecodeError, TypeError):
                return value
            if isinstance(parsed, dict):
                return cast(dict[str, Any], parsed)
            return value

        if isinstance(value, dict):
            return cast(dict[str, Any], value)

        return cast(dict[str, Any] | str | None, value)

    def _snapshot(self) -> CacheData:
        """Return a serializable snapshot of the cache for Store persistence."""

        return cast(CacheData, dict(self._data))

    @staticmethod
    def _coerce_cache_state(raw: Mapping[Any, Any]) -> CacheState:
        """Coerce raw mappings from disk or legacy sources into CacheState."""

        coerced: CacheState = {}
        for key, value in raw.items():
            if not isinstance(key, str):
                _LOGGER.debug(
                    "Skipping non-string cache key of type %s from persisted data",
                    type(key).__name__,
                )
                continue
            coerced[key] = value

        if "fcm_credentials" in coerced:
            coerced["fcm_credentials"] = TokenCache._normalize_fcm(
                coerced["fcm_credentials"]
            )

        return coerced


# -------------------------- Global registry & facade --------------------------

_INSTANCES: dict[str, TokenCache] = {}
_STATE: _GlobalState = {"legacy_migration_done": False, "default_entry_id": None}
# Legacy migration sentinel retained for backward compatibility with older tests.
_LEGACY_MIGRATION_DONE: bool = False


def _detached(value: Any) -> Any:
    """Return ``value`` with no container shared with the caller.

    ``set`` skips the write when the stored value equals the new one. A caller
    that edited the stored object in place would compare that object with
    itself, the write would be skipped and the edit never saved (the FCM
    invalidation path did exactly that). Copying container values on the way
    in and out keeps the stored value and the caller's value apart. Cached
    values are small JSON documents, so the copy is cheap. Every value that is
    not an immutable scalar is copied, so a tuple or set holding a container is
    detached as well.
    """
    if value is None or isinstance(value, (str, bytes, int, float)):
        return value
    return copy.deepcopy(value)


def _legacy_migration_done() -> bool:
    """Return the in-memory flag indicating whether migration has run once."""

    return bool(_STATE["legacy_migration_done"] or _LEGACY_MIGRATION_DONE)


def _set_legacy_migration_flag(done: bool) -> None:
    """Synchronize the legacy migration sentinel and shared state flag."""

    _STATE["legacy_migration_done"] = done
    globals()["_LEGACY_MIGRATION_DONE"] = done


def _register_instance(entry_id: str, instance: TokenCache) -> None:
    """Register a TokenCache instance for a config entry ID (internal)."""
    cache_entry_id = getattr(instance, "entry_id", None)
    if isinstance(cache_entry_id, str):
        normalized = cache_entry_id.strip()
        if normalized and normalized != entry_id:
            _LOGGER.warning(
                "TokenCache entry_id mismatch detected; using registry key for cache registration.",
                extra={
                    "registry_entry_id_present": bool(entry_id),
                    "instance_entry_id_present": bool(normalized),
                },
            )
            try:
                setattr(instance, "entry_id", entry_id)
            except Exception as err:  # noqa: BLE001 - defensive logging only
                _LOGGER.debug(
                    "Failed to correct cache entry_id to registry key (%s at %s)",
                    describe_exception(err),
                    exception_origin(err),
                )
        elif not normalized:
            try:
                setattr(instance, "entry_id", entry_id)
            except Exception as err:  # noqa: BLE001 - defensive logging only
                _LOGGER.debug(
                    "Failed to assign registry entry_id to cache instance (%s at %s)",
                    describe_exception(err),
                    exception_origin(err),
                )
    else:
        try:
            setattr(instance, "entry_id", entry_id)
        except Exception as err:  # noqa: BLE001 - defensive logging only
            _LOGGER.debug(
                "Failed to assign registry entry_id to cache instance (%s at %s)",
                describe_exception(err),
                exception_origin(err),
            )
    _INSTANCES[entry_id] = instance


def _unregister_instance(entry_id: str) -> TokenCache | None:
    """Unregister and return the TokenCache instance for a config entry ID (internal)."""
    if _STATE["default_entry_id"] == entry_id:
        _STATE["default_entry_id"] = None
    return _INSTANCES.pop(entry_id, None)


def _set_default_entry_id(entry_id: str, *, force: bool = False) -> None:
    """Set the default entry for facade calls (only for single-entry scenarios)."""
    if force:
        _STATE["default_entry_id"] = entry_id
        return

    if len(_INSTANCES) > 1 and _STATE["default_entry_id"] != entry_id:
        # Immediately disallow ambiguous facade usage in multi-entry setups.
        _STATE["default_entry_id"] = None
        _LOGGER.warning(
            "Multiple config entries are active. Global cache calls are ambiguous and will fail."
        )
    else:
        _STATE["default_entry_id"] = entry_id


def _get_default_cache() -> TokenCache:
    """Return the default cache instance or raise if ambiguous/missing."""
    cache_from_provider: TokenCache | None = None
    try:
        from ..NovaApi import nova_request  # noqa: PLC0415
    except Exception:  # pragma: no cover - defensive import guard
        pass
    else:
        provider = getattr(nova_request, "resolve_cache_from_provider", None)
        if callable(provider):
            try:
                cache_from_provider = provider()
            except Exception:  # pragma: no cover - defensive provider guard
                cache_from_provider = None

    if cache_from_provider is not None:
        return cache_from_provider

    default_entry_id = _STATE["default_entry_id"]
    if default_entry_id and (cache := _INSTANCES.get(default_entry_id)):
        return cache
    if not _INSTANCES:
        raise RuntimeError(
            "No TokenCache registered. Provide the entry-scoped TokenCache (for example, "
            "entry.runtime_data.token_cache)."
        )
    if len(_INSTANCES) == 1:
        return next(iter(_INSTANCES.values()))
    raise RuntimeError(
        "Multiple config entries active. Use an entry-id-specific cache or pass `entry.runtime_data`."
    )


def get_cache_for_entry(entry_id: str) -> TokenCache:
    """Return the registered TokenCache for a config entry ID."""

    if entry_id in _INSTANCES:
        return _INSTANCES[entry_id]
    raise KeyError(f"No TokenCache registered for entry_id '{entry_id}'.")


def get_registered_entry_ids() -> list[str]:
    """Return a list of registered entry IDs (for diagnostics/CLI helpers)."""

    return list(_INSTANCES)


# ------------------------------- Public facade --------------------------------


async def async_get_cached_value(name: str) -> Any:
    """Facade: return a value from the default cache."""
    cache = _get_default_cache()
    return await cache.get(name)


async def async_set_cached_value(name: str, value: Any | None) -> None:
    """Facade: set a value in the default cache."""
    cache = _get_default_cache()
    await cache.set(name, value)


async def async_get_cached_value_or_set(
    name: str, generator: Callable[[], Awaitable[Any] | Any]
) -> Any:
    """Facade: return a value or generate/store it."""
    cache = _get_default_cache()
    return await cache.get_or_set(name, generator)


async def async_get_all_cached_values() -> CacheData:
    """Facade: return a full snapshot from the default cache."""
    cache = _get_default_cache()
    return await cache.all()


def get_cached_value(name: str) -> Any:
    """Legacy sync facade. Must not be called from the event loop.

    Raises:
        RuntimeError: If called inside the event loop (use async variant instead).
    """
    try:
        asyncio.get_running_loop()  # raises if no running loop
    except RuntimeError:
        if not _INSTANCES:
            return None
        cache = _get_default_cache()
        return _detached(cache._data.get(name))
    else:
        raise RuntimeError(
            f"Sync `get_cached_value({name!r})` used inside event loop. "
            "Use `async_get_cached_value` instead."
        )


def set_cached_value(name: str, value: Any | None) -> None:
    """Legacy sync facade. Must not be called from the event loop.

    Raises:
        RuntimeError: If called inside the event loop (use async variant instead).
    """
    try:
        asyncio.get_running_loop()  # raises RuntimeError if no running loop
    except RuntimeError:
        pass  # No running loop; proceed synchronously
    else:
        raise RuntimeError(
            f"Sync `set_cached_value({name!r})` used inside event loop. "
            "Use `async_set_cached_value` instead."
        )

    if not _INSTANCES:
        _LOGGER.warning("Cache not initialized; cannot store the value")
        return

    cache = _get_default_cache()
    # In-memory write for sync context (CLI/tests), detached like the write
    # methods of the instance. No disk write here.
    if value is None:
        cache._data.pop(name, None)
    else:
        cache._data[name] = _detached(value)


def get_cached_value_or_set(name: str, generator: Callable[[], Any]) -> Any:
    """Legacy sync 'get or set' facade (CLI/tests only).

    IMPORTANT:
        - Must NOT be called from inside the Home Assistant event loop.
        - Avoids I/O; writes only to in-memory cache for the current process.

    Behavior:
        If the key exists, returns it.
        Otherwise, computes value via `generator()`, stores it in-memory, and returns it.
    """
    # Prevent usage in the event loop
    try:
        asyncio.get_running_loop()  # raises RuntimeError if no running loop
    except RuntimeError:
        pass  # No running loop -> safe to proceed
    else:
        raise RuntimeError(
            f"Sync `get_cached_value_or_set({name!r})` used inside event loop. "
            "Use `async_get_cached_value_or_set` instead."
        )

    if not _INSTANCES:
        _LOGGER.warning("Cache not initialized; computing the value without storing it")
        return generator()

    cache = _get_default_cache()
    if name in cache._data:
        return _detached(cache._data[name])

    value = generator()
    cache._data[name] = _detached(value)
    return value


__all__ = [
    "CacheData",
    "TokenCache",
    "async_get_cached_value",
    "async_set_cached_value",
    "async_get_cached_value_or_set",
    "async_get_all_cached_values",
    "get_cached_value",
    "set_cached_value",
    "get_cached_value_or_set",
    "_register_instance",
    "_unregister_instance",
    "_set_default_entry_id",
]
