#
#  GoogleFindMyTools - A set of tools to interact with the Google Find My API
#  Copyright © 2024 Leon Böttger. All rights reserved.
#
"""Standalone CLI entry point for GoogleFindMy functionality.

Usage:
    python -m custom_components.googlefindmy.main [--reauth] [--entry ENTRY_ID] [--debug]
    python custom_components/googlefindmy/main.py [--reauth] [--entry ENTRY_ID] [--debug]

Flags:
    --reauth   Force re-authentication by clearing cached tokens and running the
               Chrome login flow.  Honored in any directory layout; it always
               forces a fresh token bootstrap.
    --entry    Target config entry ID.  Required when secrets.json contains caches
               for multiple HA config entries.  May also be set via the
               ``GOOGLEFINDMY_ENTRY_ID`` environment variable.
    --debug    Enable verbose DEBUG logging for the bootstrap and FCM flow.  The
               package configures no logging otherwise, so bootstrap/FCM diagnostics
               are invisible without this flag.  Only this package logs at DEBUG;
               libraries stay at INFO, because their DEBUG output carries tokens.
               May also be enabled via the ``GOOGLEFINDMY_DEBUG`` environment
               variable.
    --no-account-check
               Do not compare the signed-in Google account with the ``username``
               of the credential file.  Without it, sign-in 1 of 2 with another
               account ends with status 3 and writes nothing (``--reauth``
               switches the file to the signed-in account instead).

Run as a script, the module always runs the full token-bootstrap pipeline and
writes ``secrets.json``, regardless of flat vs. repo directory layout.  When a
usable cache already exists, ``_ensure_authenticated`` returns early so no Chrome
login is launched; ``--reauth`` forces a fresh login.  ``_standalone`` only
governs packaging (virtual package vs. real package), which is the one thing the
directory name legitimately determines.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import socket
import sys
import types
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, NoReturn, cast

if TYPE_CHECKING:  # pragma: no cover - import-time typing block
    import argparse
    from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence

    from custom_components.googlefindmy.KeyBackup.vault_web_api import (
        VaultCause,
        VaultEntry,
        VaultFetchResult,
    )

_this_dir = Path(__file__).resolve().parent
_standalone = not (
    _this_dir.name == "googlefindmy" and _this_dir.parent.name == "custom_components"
)

if not _standalone:
    # Running inside the HA repo structure – add repo root to sys.path
    _repo_root = str(_this_dir.parents[1])
    if _repo_root not in sys.path:
        sys.path.insert(0, _repo_root)
else:  # pragma: no cover - standalone CLI stub-injection shim, structurally
    # unreachable when imported as an installed HA integration (_standalone is
    # False under the test suite / HA runtime). Not meaningfully testable; excluded
    # from the coverage denominator per PLAN_GFMY_COV_W0_MESSSCOPE AP-W0.3 (E5).
    # Running standalone (files copied to a flat directory like GoogleFindMyTools/)
    # Create virtual package so `custom_components.googlefindmy.*` imports resolve here
    if "custom_components" not in sys.modules:
        _cc = types.ModuleType("custom_components")
        _cc.__path__ = []
        sys.modules["custom_components"] = _cc
    if "custom_components.googlefindmy" not in sys.modules:

        class _LazyGoogleFindMyModule(types.ModuleType):
            """Virtual package that lazily resolves proto-decoder helpers."""

            _PROTO_PATHS: dict[str, str] = {
                "Common_pb2": "custom_components.googlefindmy.ProtoDecoders.Common_pb2",
                "DeviceUpdate_pb2": "custom_components.googlefindmy.ProtoDecoders.DeviceUpdate_pb2",
                "LocationReportsUpload_pb2": (
                    "custom_components.googlefindmy.ProtoDecoders.LocationReportsUpload_pb2"
                ),
            }
            _proto_cache: dict[str, object] = {}

            @classmethod
            def _import_proto(cls, pname: str) -> object:
                mod = cls._proto_cache.get(pname)
                if mod is not None:
                    return mod
                from importlib import import_module as _imp  # noqa: PLC0415

                mod = _imp(cls._PROTO_PATHS[pname])
                cls._proto_cache[pname] = mod
                return mod

            def __getattr__(self, name: str) -> object:
                from types import MappingProxyType  # noqa: PLC0415

                if name == "get_proto_decoder":
                    func = self._import_proto
                    setattr(self, name, func)
                    return func
                if name == "get_proto_decoders":

                    def _get_all() -> object:
                        for pn in self._PROTO_PATHS:
                            self._import_proto(pn)
                        return MappingProxyType(self._proto_cache)

                    setattr(self, name, _get_all)
                    return _get_all
                if name in self._PROTO_PATHS:
                    return self._import_proto(name)
                raise AttributeError(
                    f"module 'custom_components.googlefindmy' has no attribute {name!r}"
                )

        _ccg = _LazyGoogleFindMyModule("custom_components.googlefindmy")
        _ccg.__path__ = [str(_this_dir)]
        sys.modules["custom_components.googlefindmy"] = _ccg

    # Provide lightweight stubs for homeassistant so HA-specific imports
    # in token_cache.py and exceptions.py don't fail at import time.
    # Only inject stubs when HA is genuinely unavailable (not just not-yet-imported).
    _ha_available = "homeassistant" in sys.modules
    if not _ha_available:
        from importlib.util import find_spec

        _ha_available = find_spec("homeassistant") is not None
    if not _ha_available:
        import importlib.abc  # noqa: PLC0415
        import importlib.machinery  # noqa: PLC0415

        class _DummyMeta(type):
            """Metaclass so dummy classes double as pass-through decorators."""

            def __call__(cls, *args: object, **kwargs: object) -> object:
                # @some_ha_decorator usage: return the function unchanged
                if len(args) == 1 and callable(args[0]) and not kwargs:
                    return args[0]
                return super().__call__(*args, **kwargs)

        class _Dummy(metaclass=_DummyMeta):
            """Versatile stand-in for any HA symbol (class, decorator, constant)."""

            def __init__(self, *args: object, **kwargs: object) -> None:  # noqa: ARG002
                pass

            def __init_subclass__(cls, **kwargs: object) -> None:
                super().__init_subclass__(**kwargs)

        class _StubHAModule(types.ModuleType):
            """Stub module – missing attributes become ``_Dummy`` subclasses.

            Attribute lookup first checks ``sys.modules`` for a registered
            submodule so that ``from homeassistant import core`` (attribute-
            style access after the finder has already loaded the submodule)
            returns the real stub module rather than fabricating a dummy.
            """

            def __getattr__(self, name: str) -> object:
                if name.startswith("_"):
                    raise AttributeError(name)
                # If a submodule with this name exists, return it.
                fullname = f"{self.__name__}.{name}"
                if fullname in sys.modules:
                    return sys.modules[fullname]
                cls = type(name, (_Dummy,), {})
                setattr(self, name, cls)
                return cls

        class _StubHAExceptions(types.ModuleType):
            """Stub for ``homeassistant.exceptions`` – generates Exception subclasses."""

            _HomeAssistantError: type = type("HomeAssistantError", (Exception,), {})

            def __getattr__(self, name: str) -> object:
                if name.startswith("_"):
                    raise AttributeError(name)
                cls = type(name, (self._HomeAssistantError,), {})
                setattr(self, name, cls)
                return cls

        class _HAStubFinder(importlib.abc.MetaPathFinder):
            """Import hook: auto-create stub modules for any ``homeassistant.*``."""

            def find_spec(
                self,
                fullname: str,
                path: object,
                target: object = None,
            ) -> importlib.machinery.ModuleSpec | None:
                if (
                    fullname == "homeassistant" or fullname.startswith("homeassistant.")
                ) and fullname not in sys.modules:
                    return importlib.machinery.ModuleSpec(
                        fullname,
                        self,  # type: ignore[arg-type]
                        is_package=True,
                    )
                return None

            # Loader protocol -------------------------------------------------
            def create_module(
                self, spec: importlib.machinery.ModuleSpec
            ) -> types.ModuleType:
                mod = _StubHAModule(spec.name)
                mod.__path__ = []
                return mod

            def exec_module(self, module: types.ModuleType) -> None:  # noqa: ARG002
                pass

        sys.meta_path.insert(0, _HAStubFinder())

        # Pre-populate specific submodules with concrete stubs so the
        # critical import chain (token_cache, exceptions, get_owner_key)
        # gets the exact types it needs.
        _ha_core = _StubHAModule("homeassistant.core")
        _ha_core.__path__ = []
        setattr(_ha_core, "HomeAssistant", type("HomeAssistant", (), {}))
        sys.modules["homeassistant.core"] = _ha_core

        _ha_storage = _StubHAModule("homeassistant.helpers.storage")
        _ha_storage.__path__ = []
        setattr(_ha_storage, "Store", type("Store", (), {}))
        sys.modules["homeassistant.helpers.storage"] = _ha_storage

        _ha_exceptions = _StubHAExceptions("homeassistant.exceptions")
        setattr(
            _ha_exceptions, "HomeAssistantError", _ha_exceptions._HomeAssistantError
        )
        sys.modules["homeassistant.exceptions"] = _ha_exceptions


def _resolve_secrets_path() -> Path:
    """Resolve where the standalone CLI reads/writes ``secrets.json``.

    Defaults to ``Auth/secrets.json`` next to this module (the upstream
    GoogleFindMyTools layout). The ``GOOGLEFINDMY_SECRETS_PATH`` environment
    variable overrides it with an explicit file path. This lets a container
    persist the cache on a dedicated writable volume that is decoupled from a
    read-only code mount, so the integration package can stay read-only while
    the atomic write still happens on a single writable filesystem.
    """
    override = os.environ.get("GOOGLEFINDMY_SECRETS_PATH", "").strip()
    if override:
        return Path(override).expanduser()
    return _this_dir / "Auth" / "secrets.json"


def _atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    """Atomically write ``data`` as JSON to ``path`` with 0600 permissions.

    The standalone ``secrets.json`` carries OAuth/AAS tokens, so an interrupted
    write (process abort, full disk) must never leave a truncated or empty file
    behind. The data is first written to a temporary file in the *same*
    directory (``os.replace`` is only atomic within a single filesystem), then
    flushed and ``fsync``-ed, then renamed onto the target. On any failure the
    temporary artifact is removed so no orphan ``*.tmp`` lingers next to the
    real file. ``tempfile.mkstemp`` creates the temp file with 0600, which the
    rename preserves; the explicit ``os.chmod`` keeps the mode correct even if
    the target already existed with looser permissions.
    """
    import json  # noqa: PLC0415
    import tempfile  # noqa: PLC0415

    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent)
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, str(path))
        os.chmod(path, 0o600)
    except BaseException:
        # Clean up the temp artifact on any failure (errors *and* interrupts);
        # the rename either fully succeeded or never happened, so removing the
        # leftover temp keeps the directory free of orphans without touching
        # the existing target file.
        try:
            os.unlink(tmp_name)
        except FileNotFoundError:
            pass
        raise


def _register_file_cache(entry_id: str = "") -> object:
    """Create a file-backed TokenCache and register it for standalone CLI use.

    Reads/writes ``Auth/secrets.json`` (the upstream GoogleFindMyTools layout)
    so that ``_resolve_cli_cache`` in ``nbe_list_devices`` finds a registered
    cache and the CLI flow works without Home Assistant.

    Args:
        entry_id: Registry key under which the cache is registered.  An empty
            string (the default) preserves the legacy single-entry behaviour;
            a non-empty value must match exactly what is later passed to
            ``_async_cli_main`` / ``_resolve_cli_cache`` (either via the
            ``--entry`` CLI flag or the ``GOOGLEFINDMY_ENTRY_ID`` env var),
            otherwise the cache lookup raises "Unknown entry_id ...".

    Returns the cache instance so callers can pass it to the FCM setup.
    """
    import json  # noqa: PLC0415

    from custom_components.googlefindmy.Auth.token_cache import (  # noqa: PLC0415
        _register_instance,
        _set_default_entry_id,
    )

    secrets_path = _resolve_secrets_path()

    # Build a minimal TokenCache-compatible object backed by a JSON file.
    # We cannot call TokenCache() because it requires a real HomeAssistant
    # instance, so we create a duck-typed replacement instead.

    class _FileCache:
        """Minimal file-backed cache compatible with the TokenCache interface."""

        entry_id: str = ""

        # Keys that are hidden in memory but preserved in the backing file.
        # This mirrors HA's two-layer persistence (volatile TokenCache +
        # persistent entry.data) for standalone mode where secrets.json is
        # the only store.  The AAS master token must survive runtime
        # invalidation so it can be recovered on the next process start.
        _SOFT_INVALIDATE_KEYS: frozenset[str] = frozenset({"aas_token"})

        def __init__(self, path: Path) -> None:
            self._path = path
            self._data: dict[str, object] = {}
            self._soft_invalidated: set[str] = set()
            self._load_failed = False
            # Depth of nested ``deferred_writes`` blocks; while it is above
            # zero ``_save`` only records that a write is owed.
            self._defer_depth = 0
            self._dirty = False
            # The content as last loaded from or written to the file; a set()
            # that leaves the content equal to it does not write. Compared as
            # text, not by object: ``get`` hands out the stored object, and a
            # caller may change it in place before storing it again.
            self._on_disk: str | None = None
            if path.is_file():
                try:
                    with open(path, encoding="utf-8") as fh:
                        raw = json.load(fh)
                    if isinstance(raw, dict):
                        self._data = raw
                        self._on_disk = self._snapshot()
                except Exception:  # noqa: BLE001
                    import logging  # noqa: PLC0415

                    logging.getLogger(__name__).warning(
                        "Failed to load %s; credentials will not be persisted "
                        "until a successful write occurs.",
                        path,
                    )
                    self._load_failed = True

        def _save(self) -> None:
            if self._defer_depth:
                self._dirty = True
                return
            self._write_now()

        def _write_now(self) -> None:
            if self._load_failed and not self._data:
                return  # Don't overwrite valid file with empty data
            self._load_failed = False
            _atomic_write_json(self._path, self._data)
            self._on_disk = self._snapshot()

        def _snapshot(self) -> str | None:
            try:
                return json.dumps(self._data, sort_keys=True)
            except (TypeError, ValueError):
                return None  # not comparable: treat any write as a change

        @contextlib.contextmanager
        def deferred_writes(self) -> Iterator[None]:
            """Collapse every write inside the block into one write at its end.

            The login stores the vault keys, the owner-key versions and the
            push credentials one after the other. Written one by one, the file
            changed several times within a minute and Home Assistant's watcher
            offered a card for each stage, the first ones without ``shared_key``.
            Inside this block ``_save`` only notes that a write is owed; leaving
            the block -- normally, by an exception or by ``SystemExit`` --
            writes once, and only if the content differs from what it was on
            entry, because the file's modification time is what the watcher
            compares.
            """
            outermost = self._defer_depth == 0
            # Compared with the file's content: an object changed in place
            # before the block already differs from the file, not from memory.
            before = (self._on_disk or self._snapshot()) if outermost else None
            if outermost:
                self._dirty = False
            self._defer_depth += 1
            try:
                yield
            finally:
                self._defer_depth -= 1
                if outermost and self._dirty:
                    self._dirty = False
                    after = self._snapshot()
                    if before is None or after is None or after != before:
                        # Everything the block collected hangs on this one
                        # write. A second Ctrl+C (the container delivers two)
                        # raises ``KeyboardInterrupt`` from asyncio's handler
                        # wherever it lands, so it waits until the write is
                        # done (AP17 review, finding 2).
                        with _hold_stop_signals():
                            self._write_now()

        # --- async interface expected by nbe_list_devices / nova_request ---

        async def get(self, name: str) -> object:
            if name in self._soft_invalidated:
                return None
            return self._data.get(name)

        async def set(self, name: str, value: object) -> None:
            if value is None:
                if name in self._SOFT_INVALIDATE_KEYS and name in self._data:
                    # Soft-invalidate: hide from in-memory reads but keep in
                    # the backing file so the value survives process restarts.
                    self._soft_invalidated.add(name)
                    return  # intentionally skip _save()
                self._data.pop(name, None)
            else:
                self._data[name] = value
                self._soft_invalidated.discard(name)
                if not self._defer_depth and self._on_disk is not None:
                    if self._snapshot() == self._on_disk:
                        # The file already holds it; a rewrite would only move
                        # the modification time, and Home Assistant offers a
                        # card for every move (the receiver stores its
                        # registration again at each start).
                        return
            self._save()

        async def async_get_cached_value(self, name: str) -> object:
            if name in self._soft_invalidated:
                return None
            return self._data.get(name)

        async def async_set_cached_value(self, name: str, value: object) -> None:
            await self.set(name, value)

        async def async_get_cached_value_or_set(self, name: str, generator):  # type: ignore[no-untyped-def]
            existing = await self.get(name)
            if existing is not None:
                return existing
            import asyncio  # noqa: PLC0415

            candidate = generator()
            if asyncio.iscoroutine(candidate):
                candidate = await candidate
            await self.set(name, candidate)
            return candidate

        async def get_or_set(self, name: str, generator):  # type: ignore[no-untyped-def]
            return await self.async_get_cached_value_or_set(name, generator)

        def sync_get(self, name: str) -> object:
            return self._data.get(name)

        def sync_pop(self, name: str, default: object = None) -> object:
            val = self._data.pop(name, default)
            if val is not default:
                self._save()
            return val

        async def all(self) -> dict[str, object]:
            return dict(self._data)

        def sync_set(self, name: str, value: object) -> None:
            if value is None:
                self._data.pop(name, None)
            else:
                self._data[name] = value
            self._save()

        async def flush(self) -> None:
            self._save()

        async def close(self) -> None:
            self._save()

    file_cache = _FileCache(secrets_path)

    # Register as a TokenCache instance so _resolve_cli_cache finds it.
    # mypy: _FileCache is duck-typed, not a real TokenCache subclass.
    _register_instance(entry_id, file_cache)  # type: ignore[arg-type]
    _set_default_entry_id(entry_id, force=True)
    return file_cache


# Exit status for a login the user ended themselves (closed window, expired
# wait). Kept apart from 1/2, which login.sh spends on its own failures.
_EXIT_LOGIN_ABORTED = 130

# Exit status for a sign-in with another Google account than the credential
# file. Neither "you stopped" (130) nor "it broke" (1); login.sh spends 1 and 2
# on its own failures, and nothing in the login chain uses 3.
_EXIT_ACCOUNT_MISMATCH: Final = 3

# Set by the Home Assistant login add-on (googlefindmy_login/run.sh). The add-on
# has no command line and no GFMY_ARGS; its own "[addon]" lines name the options
# to change, so the remedies below that only work in a terminal or in the Docker
# login helper are left out. Only the exact string "1" opts in, like
# GOOGLEFINDMY_CONTAINER_LOGIN.
_ENV_ADDON_LOGIN: Final = "GOOGLEFINDMY_ADDON_LOGIN"


def _is_addon_login() -> bool:
    """Return True when the Home Assistant login add-on runs this tool."""

    return os.environ.get(_ENV_ADDON_LOGIN) == "1"


def _is_sign_in_refusal(err: BaseException) -> bool:
    """Return True when the vault step refused to open a browser here.

    Looked up in ``sys.modules`` instead of imported: an instance of the class
    means its module is loaded, and the caller runs on the event loop, where an
    import would be file-system work.
    """

    module = sys.modules.get(
        "custom_components.googlefindmy.KeyBackup.shared_key_retrieval"
    )
    refusal = getattr(module, "SharedKeyUnavailableError", None)
    return isinstance(refusal, type) and isinstance(err, refusal)


def _vault_failure_reason(err: BaseException) -> str:
    """Name why the vault step failed without echoing foreign text.

    Only the refusal of ``shared_key_retrieval`` is shown word for word: each
    of its messages is a fixed sentence that names no address and no token. Any
    other text may come from a library or a builtin and is left out, even when
    our own code raised it; the type and the way to the details remain. Where
    the error came from is not asked: a builtin called from our code raises
    with our frame, so the frame proves nothing about the text.
    """

    hint = (
        "enable the add-on option debug for details"
        if _is_addon_login()
        else "run with --debug for details"
    )
    try:
        if _is_sign_in_refusal(err):
            text = str(err).strip()
            if text:
                return f"Reason: {text}"
    except Exception:  # noqa: BLE001 - the reason must never replace the error
        pass
    return f"Reason: {type(err).__name__} ({hint})."


@dataclass(frozen=True, slots=True)
class _RunOptions:
    """Command-line switches the sign-in steps need, set once by ``_main``."""

    reauth: bool = False
    account_check: bool = True
    diagnosis: bool = False


# Read only in this module and only in the main task: a worker thread of the
# event loop sees the default, not the value ``_main`` set.
_RUN_OPTIONS: ContextVar[_RunOptions] = ContextVar(
    "googlefindmy_cli_run_options", default=_RunOptions()
)


def _run_oauth_flow_or_exit(
    flow: Callable[[], tuple[str, str | None]],
) -> tuple[str, str | None]:
    """Run the Chrome login, turning a missing driver into a clean exit.

    The `ImportError` guard around `auth_flow` cannot notice a missing
    undetected-chromedriver: `chrome_driver._load_uc()` runs later, inside the
    flow, and falls back to a stub that raises the install hint as a
    `RuntimeError`. Without this boundary the first-run CLI ends in a traceback
    from the bottom of the driver strategy chain instead of in the one line the
    user needs.
    """

    from custom_components.googlefindmy.browser_deps import (  # noqa: PLC0415
        INSTALL_COMMAND,
        MISSING_BROWSER_PACKAGES_HINT,
        BrowserPackagesUnusable,
        browser_packages_missing,
    )

    # Safe to import here even though this boundary exists for a *missing*
    # browser install: `_ensure_authenticated` already imported this module
    # (behind its own ImportError guard) to obtain the flow it passes in, so by
    # the time anything reaches this line, selenium is present.
    from custom_components.googlefindmy.Auth.auth_flow import (  # noqa: PLC0415
        LoginAborted,
        restart_on_closed_window,
    )

    try:
        # A sign-in window closed by accident is opened again, at most twice;
        # the third loss arrives here as LoginAborted with today's message.
        return restart_on_closed_window(flow, step=1, total=2)
    except LoginAborted as err:
        # A cancelled login is a finished run, not a crash: the user closed the
        # window or let the wait expire. Print the flow's own sentence and stop
        # with a non-zero status -- non-zero because no token was produced and
        # the caller (login.sh, docker compose) must not report success, but
        # without a traceback, because there is no defect to report.
        #
        # 130 is the shell's "cancelled by the user" code, and it is chosen over
        # a generic 1 for two reasons: it separates "you stopped" from "it
        # broke" for anything scripting this run, and login.sh already spends 1
        # and 2 on its own failures, so reusing those would make the two
        # indistinguishable.
        print(f"\n{err}\n", flush=True)
        raise SystemExit(_EXIT_LOGIN_ABORTED) from err
    except BrowserPackagesUnusable as err:
        # The typed case: the packages are there but unusable, and the type
        # carried that through the strategy chain unchanged.
        print(f"\n{err}\n", flush=True)
        raise SystemExit(1) from err
    except RuntimeError as err:
        if INSTALL_COMMAND in str(err):
            print(f"\n{err}\n", flush=True)
            raise SystemExit(1) from err
        # The hint does not always survive the trip. `chrome_driver.py` ends its
        # strategy chain in a generic "Failed to start ChromeDriver" message, so
        # matching on the text alone would let exactly the case this boundary
        # exists for slip past. Ask the packages instead.
        #
        # The failure is reported first and the packages second, deliberately.
        # Not every error on this path comes from loading the driver: the flow
        # refuses an unattended run before it ever gets there. Leading with the
        # install command would answer a question that user did not ask, and
        # they would install the packages and fail again for the same reason.
        if browser_packages_missing():
            print(f"\n{err}\n", flush=True)
            print(
                "The browser packages are also missing, so this run could not "
                "have succeeded either way:\n"
                f"\n{MISSING_BROWSER_PACKAGES_HINT}\n",
                flush=True,
            )
            raise SystemExit(1) from err
        raise


def _same_account(first: str, second: str) -> bool:
    """The comparison of ``auth_flow``; imported late like the flow itself."""

    from custom_components.googlefindmy.Auth.auth_flow import (  # noqa: PLC0415
        same_account,
    )

    return same_account(first, second)


def _is_account_address(value: str | None) -> bool:
    """The address shape of ``auth_flow``; imported late like the flow itself."""

    from custom_components.googlefindmy.Auth.auth_flow import (  # noqa: PLC0415
        is_account_address,
    )

    return is_account_address(value)


def _expected_account() -> str | None:
    """Return the account the caller announced in the environment, or ``None``.

    The login add-on hands its option ``google_email`` over in
    ``GOOGLEFINDMY_ACCOUNT_EMAIL`` instead of writing it into ``secrets.json``
    before the sign-in, so the file only appears with a token. The value takes
    the place of the file's ``username`` for the account check after sign-in 1
    and of the address prompt. A set value without address shape ends the run
    before the browser opens: the prompt would read the ``q`` the add-on feeds
    to stdin and store it as the account.
    """

    value = os.environ.get("GOOGLEFINDMY_ACCOUNT_EMAIL", "").strip()
    if not value:
        return None
    if not _is_account_address(value):
        print(
            "GOOGLEFINDMY_ACCOUNT_EMAIL is set but holds no Google account "
            "address; set it to the address you sign in with.",
            file=sys.stderr,
            flush=True,
        )
        sys.exit(1)
    return value


def _report_account_switch(
    file_account: str, signed_in_account: str, *, announced: bool = False
) -> None:
    """Say on stdout that ``--reauth`` switched the account; masked only.

    ``announced`` says the replaced account came from
    ``GOOGLEFINDMY_ACCOUNT_EMAIL``, not from the file, so the line does not
    claim a switch of a file that held no account.
    """

    from custom_components.googlefindmy.Auth.auth_flow import (  # noqa: PLC0415
        masked_account_pair,
    )

    file_mask, signed_in_mask, note = masked_account_pair(
        file_account, signed_in_account
    )
    source = "the announced account" if announced else "the credential file"
    print(
        f"Sign-in 1 of 2 switched {source} from {file_mask} to {signed_in_mask}{note}.",
        flush=True,
    )


def _check_sign_in_one_account(
    data: dict[str, object],
    detected_email: str | None,
    secrets_path: Path,
    *,
    reauth: bool,
    diagnosis: bool,
) -> None:
    """Stop or switch when sign-in 1 of 2 used another account than the file.

    Nothing to compare (no ``username`` yet, or no address detected; a value
    without address shape counts as none) leaves ``data`` as it is. Another
    account ends the run before anything is written unless ``reauth`` is set
    outside the read-only diagnosis; then the signed-in account replaces
    ``username`` (only that key: the bug-fix minimum, other per-account keys
    stay). The account announced in ``GOOGLEFINDMY_ACCOUNT_EMAIL`` (see
    :func:`_expected_account`) stands in for a missing ``username``; the file's
    own account always wins.
    """

    file_account = data.get("username")
    from_option = False
    if not isinstance(file_account, str) or not file_account:
        file_account = _expected_account()
        from_option = file_account is not None
    if (
        not isinstance(file_account, str)
        or not file_account
        or detected_email is None
        or not _is_account_address(detected_email)
        or _same_account(file_account, detected_email)
    ):
        return
    if not reauth or diagnosis:
        _report_sign_in_one_mismatch(
            file_account,
            detected_email,
            secrets_path,
            diagnosis=diagnosis,
            from_option=from_option,
        )
        sys.exit(_EXIT_ACCOUNT_MISMATCH)
    data["username"] = detected_email
    _report_account_switch(file_account, detected_email, announced=from_option)


def _report_sign_in_two_mismatch(err: Exception, file_account: object) -> None:
    """Explain on stderr why sign-in 2 of 2 stopped; masked addresses only."""

    from custom_components.googlefindmy.Auth.auth_flow import (  # noqa: PLC0415
        mask_account,
    )
    from custom_components.googlefindmy.chrome_driver import (  # noqa: PLC0415
        _is_container_login,
    )

    if _is_addon_login():
        # The add-on's own lines name the option to check.
        print(
            f"\n{err} The key was not saved; the result of sign-in 1 of 2 is kept.\n",
            file=sys.stderr,
            flush=True,
        )
        return
    file_mask = mask_account(file_account if isinstance(file_account, str) else None)
    way_out = "add --no-account-check" + (
        " (Docker login helper: GFMY_ARGS=--no-account-check)"
        if _is_container_login()
        else ""
    )
    print(
        f"\n{err} The key was not saved; the result of sign-in 1 of 2 is kept. "
        f"Run the login again and sign in with {file_mask}. If it is the same "
        f"account and this check is wrong, {way_out}.\n",
        file=sys.stderr,
        flush=True,
    )


def _credential_file_location(bundle_path: Path) -> str:
    """Name the credential file the way the reader knows it."""

    from custom_components.googlefindmy.chrome_driver import (  # noqa: PLC0415
        _is_container_login,
    )

    # The launcher's own wording for the same file (entrypoint.sh). The add-on
    # has no launcher; its log names the file by its path, like its own lines.
    if _is_container_login() and not _is_addon_login():
        return "data/secrets.json next to the launcher"
    return str(bundle_path)


def _report_sign_in_one_mismatch(
    file_account: str,
    signed_in_account: str,
    bundle_path: Path,
    *,
    diagnosis: bool,
    from_option: bool = False,
) -> None:
    """Explain on stderr why sign-in 1 of 2 stopped; masked addresses only.

    ``from_option`` says the expected account came from
    ``GOOGLEFINDMY_ACCOUNT_EMAIL`` rather than from the file's ``username``.
    """

    from custom_components.googlefindmy.Auth.auth_flow import (  # noqa: PLC0415
        masked_account_pair,
    )
    from custom_components.googlefindmy.chrome_driver import (  # noqa: PLC0415
        _is_container_login,
    )

    file_mask, signed_in_mask, note = masked_account_pair(
        file_account, signed_in_account
    )
    container = _is_container_login()
    location = _credential_file_location(bundle_path)
    expected_from = (
        "the option google_email"
        if from_option and _is_addon_login()
        else "GOOGLEFINDMY_ACCOUNT_EMAIL"
        if from_option
        else f"the credential file ({location})"
    )
    if _is_addon_login() and not diagnosis:
        # The add-on's own lines name the options to change.
        print(
            f"\nSign-in 1 of 2 used the Google account {signed_in_mask}, but "
            f"{expected_from} is for {file_mask}{note}. Nothing was saved.",
            file=sys.stderr,
            flush=True,
        )
        return
    if diagnosis:
        switch = (
            f"To switch to {signed_in_mask}, run the login without "
            "--diagnose-owner-key-versions first."
        )
    elif container:
        switch = (
            f"To switch to {signed_in_mask}, start the login with --reauth "
            "(Docker login helper: GFMY_ARGS=--reauth), or start over with an "
            "empty file: echo '{}' > data/secrets.json."
        )
    else:
        switch = (
            f"To switch to {signed_in_mask}, start the login with --reauth, or "
            f"start over with an empty file: write {{}} into {location}."
        )
    way_out = "add --no-account-check" + (
        " (Docker login helper: GFMY_ARGS=--no-account-check)" if container else ""
    )
    print(
        f"\nSign-in 1 of 2 used the Google account {signed_in_mask}, but "
        f"{expected_from} is for {file_mask}{note}. Nothing was saved.\n"
        f"To keep {file_mask}, run the login again and sign in with that "
        f"account. {switch} If both are the same account and this check is "
        f"wrong, {way_out}.",
        file=sys.stderr,
        flush=True,
    )


def _ensure_authenticated(
    *, reauth: bool | None = None, account_check: bool | None = None
) -> bool:
    """Run the Chrome-based OAuth login when no credentials exist yet.

    Returns True when this run signed in, False when the file already held
    credentials.

    This replicates the original GoogleFindMyTools first-run experience:
    Chrome opens for Google login, the user enters their e-mail, and both
    the OAuth token and username are persisted to ``Auth/secrets.json``.

    When the file already names an account and the browser signed in with
    another one, the run ends with ``_EXIT_ACCOUNT_MISMATCH`` (3) before anything
    is written, unless ``--reauth`` is set outside the read-only diagnosis; then
    the signed-in account replaces ``username``. ``--no-account-check`` skips the
    comparison. The switches come from ``_RUN_OPTIONS`` unless passed here.
    """
    import json  # noqa: PLC0415

    options = _RUN_OPTIONS.get()
    reauth = options.reauth if reauth is None else reauth
    account_check = options.account_check if account_check is None else account_check

    secrets_path = _resolve_secrets_path()
    data: dict[str, object] = {}
    if secrets_path.is_file():
        try:
            with open(secrets_path, encoding="utf-8") as fh:
                raw = json.load(fh)
            if isinstance(raw, dict):
                data = raw
        except Exception:  # noqa: BLE001
            import logging  # noqa: PLC0415

            logging.getLogger(__name__).warning(
                "Failed to load %s; treating as missing credentials and "
                "starting authentication flow.",
                secrets_path,
                exc_info=True,
            )

    has_user = isinstance(data.get("username"), str) and data["username"]
    has_token = (isinstance(data.get("oauth_token"), str) and data["oauth_token"]) or (
        isinstance(data.get("aas_token"), str) and data["aas_token"]
    )
    if has_user and has_token:
        return False  # Already authenticated

    print("No credentials found. Starting authentication flow...\n")

    # 1) Get the OAuth token via Chrome login.
    # Selenium and undetected-chromedriver are not part of the Home Assistant
    # requirements of this integration (nothing Home Assistant runs imports
    # them), so this is the point where a bare copy of the directory notices
    # they are missing. Say what to install instead of showing a traceback.
    try:
        from custom_components.googlefindmy.Auth.auth_flow import (  # noqa: PLC0415
            request_oauth_account_token_flow,
        )
    except ImportError as err:
        from custom_components.googlefindmy.browser_deps import (  # noqa: PLC0415
            MISSING_BROWSER_PACKAGES_HINT,
        )

        print(f"\n{MISSING_BROWSER_PACKAGES_HINT}\n")
        print(f"Details: {err}")
        raise SystemExit(1) from err

    # Checked before the browser opens; a set value without address shape ends
    # the run here.
    expected = _expected_account()

    oauth_token, detected_email = _run_oauth_flow_or_exit(
        request_oauth_account_token_flow
    )

    # 1b) Compare the signed-in account with the file before anything is
    #     written: keeping the file's ``username`` with a token of another
    #     account mixed two accounts in one bundle.
    if account_check:
        _check_sign_in_one_account(
            data,
            detected_email,
            secrets_path,
            reauth=reauth,
            diagnosis=options.diagnosis,
        )

    # 2) Set the Google account e-mail (needed for gpsoauth exchange).
    #    Prefer the email extracted from the Chrome session, then the account
    #    the caller announced; fall back to a CLI prompt only without both.
    if not has_user:
        account = (
            detected_email
            if detected_email and _is_account_address(detected_email)
            else expected
        )
        if account:
            data["username"] = account
        else:
            email = input("\nEnter your Google account email: ").strip()
            if not email:
                print("Error: email is required.", file=sys.stderr)
                sys.exit(1)
            data["username"] = email

    data["oauth_token"] = oauth_token

    # Clear stale derived tokens — they were generated from the old OAuth
    # token and will be regenerated from the new one. The _FileCache
    # auto-saves on every set() call, so fresh AAS/ADM tokens produced
    # during the first successful Nova API request are persisted back
    # to secrets.json automatically.
    for key in list(data.keys()):
        if key.startswith(
            (
                "adm_token_",
                "adm_token_issued_at_",
                "aas_token_issued_at_",
                "adm_probe_",
            )
        ):
            del data[key]
    data.pop("aas_token", None)

    # 3) Persist to secrets.json
    _atomic_write_json(secrets_path, data)

    print("\nCredentials saved. Continuing...\n")
    return True


async def _ensure_aas_token(cache: object) -> None:
    """Eagerly exchange the OAuth cookie for an AAS master token.

    The OAuth cookie obtained by ``_ensure_authenticated()`` is **single-use**
    and has a very short TTL.  If we open Chrome again (e.g. for the shared
    key vault flow) before exchanging it, the cookie is invalidated and the
    AAS exchange fails with ``BadAuthentication``.

    This function must be called **immediately** after ``_ensure_authenticated()``
    and **before** any subsequent Chrome sessions.

    If no AAS token is available and the exchange fails (e.g. because the
    OAuth cookie is stale from a previous session), the process exits with
    a clear re-authentication prompt instead of continuing only to fail
    later during the first API call.
    """
    # If an AAS token is already cached, nothing to do.
    existing = await cache.get("aas_token")  # type: ignore[attr-defined]
    if isinstance(existing, str) and existing.strip():
        return
    # If there's no OAuth token either, skip (auth wasn't needed).
    oauth = await cache.get("oauth_token")  # type: ignore[attr-defined]
    if not isinstance(oauth, str) or not oauth.strip():
        return
    try:
        from custom_components.googlefindmy.Auth.aas_token_retrieval import (  # noqa: PLC0415
            async_get_aas_token,
        )

        await async_get_aas_token(cache=cache)  # type: ignore[arg-type]
    except Exception:  # noqa: BLE001
        # The OAuth cookie is single-use and already consumed/expired.
        # Without an AAS token the CLI cannot make any API calls, so
        # continuing would just produce the same error later.  Exit
        # immediately with a clear message.
        print(
            "\nError: Could not obtain an AAS authentication token.\n"
            "The OAuth cookie in secrets.json is stale (single-use, already consumed).\n"
            "\n"
            "Please re-authenticate:\n"
            "  python main.py --reauth\n",
            file=sys.stderr,
        )
        sys.exit(1)


class _VaultSink:
    """Collects the owner-key vault fetch of one CLI run, in memory only.

    Holds at most one ``VaultFetchResult``; nothing is written to the cache
    before the self-test in ``_ensure_owner_key_versions`` has passed.
    ``browser_ran`` says a fetch result arrived, ``shared_key_refreshed`` that
    this run obtained a new shared key through the unlock page.
    """

    __slots__ = ("browser_ran", "results", "shared_key_refreshed")

    def __init__(self) -> None:
        self.results: list[VaultFetchResult] = []
        self.browser_ran = False
        self.shared_key_refreshed = False

    def __call__(self, result: VaultFetchResult) -> None:
        self.browser_ran = True
        if not self.results:
            self.results.append(result)

    def __repr__(self) -> str:
        # `VaultFetchResult.__repr__` renders counts and the cause only.
        results = ", ".join(repr(result) for result in self.results)
        return (
            f"_VaultSink(results=[{results}], browser_ran={self.browser_ran}, "
            f"shared_key_refreshed={self.shared_key_refreshed})"
        )

    __str__ = __repr__


def _print_vault_cause(cause: VaultCause, count: int, hint: str | None = None) -> None:
    """Report why no owner-key version field was written: cause class and count only."""
    from custom_components.googlefindmy.KeyBackup.vault_web_api import (  # noqa: PLC0415
        VaultCause,
    )

    if hint is None and cause is VaultCause.WINDOW_CLOSED:
        # Not a failed request: the user closed the window, so name it.
        hint = "The sign-in window 2 of 2 was closed before the account vault was read."
    lead = f"\n{hint}\n" if hint else ""
    print(
        f"{lead}\nNote: owner-key versions were not saved "
        f"(cause={cause.value}, entries={count}).\n"
        "This is non-fatal: the generated secrets.json is ready to use.\n",
        file=sys.stderr,
    )


async def _fetch_vault_for_cached_shared_key(
    cache: object, vault_sink: _VaultSink
) -> None:
    """Fetch the vault entries when the shared key is cached but the field is not.

    Only the Google sign-in runs, never the unlock page, so the cached shared key
    is neither requested nor written. Every failure ends here; the bundle and the
    exit code stay as they would be without this fetch.

    The fetch is retried on every run while the field is missing, so a bundle
    from before the field existed gains it without the PIN. A run whose fetch
    keeps failing therefore signs in to Google again each time; that cost is
    accepted, because skipping the retry would leave such a bundle without the
    field for good.

    A present field is never refreshed here, so a run that reuses an old
    ``secrets.json`` does not read the vault again. A switch such as
    ``--refresh-owner-key-versions`` could drop the early return below for one
    run. It was left out on purpose: ``--reauth``, or a run without the old
    file, reads the vault anyway and reaches the same state, and the Repairs
    texts name exactly that.
    """
    from custom_components.googlefindmy.browser_deps import (  # noqa: PLC0415
        BrowserPackagesUnusable,
    )
    from custom_components.googlefindmy.KeyBackup.shared_key_retrieval import (  # noqa: PLC0415
        SharedKeyUnavailableError,
        async_fetch_vault_entries_interactive,
    )
    from custom_components.googlefindmy.KeyBackup.vault_web_api import (  # noqa: PLC0415
        OWNER_KEY_VERSIONS_FIELD,
        VaultCause,
    )

    try:
        if await cache.get(OWNER_KEY_VERSIONS_FIELD) is not None:  # type: ignore[attr-defined]
            return
        result = await async_fetch_vault_entries_interactive(
            on_start=lambda: print(
                "Fetching owner-key versions from the account vault "
                "(Google sign-in only, no PIN)...\n"
            )
        )
    except SharedKeyUnavailableError:
        # No attended command-line session: no browser, no fetch, nothing to say.
        return
    except BrowserPackagesUnusable as exc:
        _print_vault_cause(VaultCause.HTTP_STATUS, 0, hint=str(exc))
        return
    except Exception:  # noqa: BLE001
        _print_vault_cause(VaultCause.HTTP_STATUS, 0)
        return
    vault_sink(result)


async def _ensure_shared_key(
    cache: object, vault_sink: _VaultSink | None = None
) -> None:
    """Obtain the shared key from Google's vault if not already cached.

    Called eagerly during CLI startup (before any location requests) to avoid
    triggering the browser flow lazily during decryption, which can conflict
    with ChromeDriver file locks on Windows.

    With ``vault_sink``, the browser flow also fetches the owner-key vault
    entries; a cached shared key without the owner-key version field triggers a
    sign-in-only fetch instead (``_fetch_vault_for_cached_shared_key``).
    """
    existing = await cache.get("shared_key")  # type: ignore[attr-defined]
    if existing:
        if vault_sink is not None:
            await _fetch_vault_for_cached_shared_key(cache, vault_sink)
        return
    # Check user-scoped legacy key too
    username = await cache.get("username")  # type: ignore[attr-defined]
    if isinstance(username, str) and username:
        legacy = await cache.get(f"shared_key_{username}")  # type: ignore[attr-defined]
        if legacy:
            if vault_sink is not None:
                await _fetch_vault_for_cached_shared_key(cache, vault_sink)
            return
    print("Retrieving encryption key from Google Key Backup vault...\n")
    from custom_components.googlefindmy.KeyBackup.shared_key_retrieval import (  # noqa: PLC0415
        async_get_shared_key,
    )

    account = username if isinstance(username, str) and username else None
    if account is not None:
        from custom_components.googlefindmy.Auth.auth_flow import (  # noqa: PLC0415
            mask_account,
        )

        # The browser starts from a fresh profile, so any account can sign in.
        print(
            "Sign in with the account of the credential file: "
            f"{mask_account(account)}\n"
        )
    # Read here, in the main task: a worker thread sees only the default.
    expected = account if _RUN_OPTIONS.get().account_check else None
    await async_get_shared_key(
        cache=cache,  # type: ignore[arg-type]
        username=account,
        vault_sink=vault_sink,
        expected_account=expected,
    )
    if vault_sink is not None:
        vault_sink.shared_key_refreshed = True
    print("Encryption key saved.\n")


async def _ensure_owner_key(cache: object) -> None:
    """Eagerly fetch the owner key so the generated bundle is complete.

    Mirrors :func:`_ensure_shared_key`: called once during CLI startup after the
    shared key is available. The owner-key fetch is non-interactive (a SPOT API
    call plus a decrypt with the already-retrieved shared key, no browser), so
    it is cheap to perform eagerly. Functionally the shared key alone suffices
    for the HA integration (the owner key is derivable at runtime); fetching it
    here is a robustness/completeness step so a single CLI run yields a bundle
    that carries both keys.

    Beyond the runtime-scoped ``owner_key_{username}`` cache entry (which
    ``async_get_owner_key`` writes itself), this also stores the owner key as a
    top-level ``owner_key`` hex string. That top-level field is the only form
    the paste/seeding import reads (``__init__._async_save_secrets_data``), so
    writing it keeps the generated ``secrets.json`` paste-compatible.
    """
    existing = await cache.get("owner_key")  # type: ignore[attr-defined]
    if existing:
        return
    username = await cache.get("username")  # type: ignore[attr-defined]
    if isinstance(username, str) and username:
        scoped = await cache.get(f"owner_key_{username}")  # type: ignore[attr-defined]
        if scoped:
            return
    print("Retrieving owner key...\n")
    from custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices.get_owner_key import (  # noqa: PLC0415
        async_get_owner_key,
    )

    info = await async_get_owner_key(cache=cache)  # type: ignore[arg-type]
    # Persist the top-level paste-compatible hex form (bundle-inherently
    # version-less, matching externally produced Google bundles).
    await cache.set("owner_key", info.key.hex())  # type: ignore[attr-defined]
    print("Owner key saved.\n")


async def _read_run_shared_key(cache: object) -> bytes | None:
    """Return the shared key this run works with, read like ``_ensure_shared_key``.

    ``shared_key`` first, then ``shared_key_<username>``. Decoded locally, so a
    missing key never starts a browser and a base64 value is never rewritten.
    """
    from custom_components.googlefindmy.KeyBackup.shared_key_retrieval import (  # noqa: PLC0415
        _decode_base64_like_32,
        _decode_hex_32,
    )

    value = await cache.get("shared_key")  # type: ignore[attr-defined]
    if not (isinstance(value, str) and value.strip()):
        username = await cache.get("username")  # type: ignore[attr-defined]
        value = None
        if isinstance(username, str) and username:
            value = await cache.get(f"shared_key_{username}")  # type: ignore[attr-defined]
    if not (isinstance(value, str) and value.strip()):
        return None
    try:
        return _decode_hex_32(value)
    except ValueError:
        try:
            return _decode_base64_like_32(value)
        except ValueError:
            return None


async def _owner_key_versions_self_test(
    cache: object, entries: tuple[VaultEntry, ...]
) -> bool:
    """Return True when the vault entry of version M matches Spot's owner key.

    The entry of the current Spot version M is opened with the run's shared key
    and compared byte for byte with the owner key Spot serves in this run. A
    missing shared key, an unavailable Spot owner key, a missing entry M or a
    blob that does not open all fail the test. Never writes the owner-key
    version field; the Spot request may refresh its token in the cache.
    """
    import hmac  # noqa: PLC0415

    from custom_components.googlefindmy.KeyBackup.cloud_key_decryptor import (  # noqa: PLC0415
        decrypt_owner_key,
    )
    from custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices.get_owner_key import (  # noqa: PLC0415
        async_fetch_owner_key_uncached,
    )

    shared_key = await _read_run_shared_key(cache)
    if shared_key is None:
        return False
    username = await cache.get("username")  # type: ignore[attr-defined]
    try:
        spot = await async_fetch_owner_key_uncached(
            cache=cache,  # type: ignore[arg-type]
            username=username if isinstance(username, str) else None,
        )
    except Exception:  # noqa: BLE001
        return False
    current = next((e for e in entries if e.version == spot.version), None)
    if spot.version is None or current is None:
        return False
    try:
        opened = decrypt_owner_key(shared_key, current.key)
    except Exception:  # noqa: BLE001
        return False
    return hmac.compare_digest(bytes(opened), bytes(spot.key))


async def _write_owner_key_versions(
    cache: object, result: VaultFetchResult
) -> VaultCause | None:
    """Write the field after a passed self-test; return the cause otherwise.

    Until the self-test has passed the entries stay in memory; the field is then
    written with exactly one ``cache.set``.
    """
    from custom_components.googlefindmy.KeyBackup.vault_web_api import (  # noqa: PLC0415
        OWNER_KEY_VERSIONS_FIELD,
        VaultCause,
        select_finder_hw,
        to_bundle_field,
    )

    if result.cause is not None:
        return result.cause
    entries = select_finder_hw(result.entries)
    if not await _owner_key_versions_self_test(cache, entries):
        return VaultCause.SELF_TEST_FAILED
    await cache.set(OWNER_KEY_VERSIONS_FIELD, to_bundle_field(entries))  # type: ignore[attr-defined]
    print(f"Owner-key versions saved ({len(entries)} version(s)).\n")
    return None


async def _ensure_owner_key_versions(cache: object, sink: _VaultSink) -> bool:
    """Write the owner-key version field after a passed self-test, else report once.

    Returns True when the field was written.

    The only writer of the field. A run that obtained a new shared key without a
    usable fetch removes an existing field, so the bundle never pairs a new
    shared key with entries of an old one. Never raises ``Exception``; the exit
    code stays as without the fetch.
    """
    from custom_components.googlefindmy.KeyBackup.vault_web_api import (  # noqa: PLC0415
        OWNER_KEY_VERSIONS_FIELD,
        VaultCause,
        select_finder_hw,
    )

    if sink.results:
        result = sink.results[0]
        try:
            cause = await _write_owner_key_versions(cache, result)
        except Exception:  # noqa: BLE001
            cause = VaultCause.SELF_TEST_FAILED
        if cause is None:
            return True
        _print_vault_cause(cause, len(select_finder_hw(result.entries)))
    if not sink.shared_key_refreshed:
        return False
    try:
        if await cache.get(OWNER_KEY_VERSIONS_FIELD) is not None:  # type: ignore[attr-defined]
            await cache.set(OWNER_KEY_VERSIONS_FIELD, None)  # type: ignore[attr-defined]
    except Exception:  # noqa: BLE001, S110
        pass
    return False


async def _ensure_vault_keys(cache: object) -> bool:
    """Eagerly obtain the vault keys with a per-key criticality boundary.

    Returns True when a browser sign-in of this run stored a vault result: a new
    shared key, or the owner-key versions a cached key was missing. A fetch that
    stored nothing does not count. It repeats on every run, so a run that ended
    on it would keep the tracker menu out of reach for good.

    The two eager retrievals have opposite criticality contracts, so each gets
    its own error boundary instead of a single shared ``try`` that flattens both
    to "all or nothing":

    * **Shared key** (``_ensure_shared_key``) is *essential* and browser/login
      bound. Failure here is fatal: there is no usable bundle without it, so we
      print an actionable sign-in hint and exit with status 1.
    * **Owner key** (``_ensure_owner_key``) is *optional* and non-interactive (a
      SPOT API call plus a decrypt, no browser). The runtime re-derives it
      lazily on first use (``decrypt_locations``/``eid_resolver`` call
      ``async_get_owner_key`` with a ``force_refresh`` fallback), so a failure
      here still leaves a usable ``secrets.json``. We warn and continue rather
      than aborting the whole run.

    Both blocks catch only ``Exception``; ``KeyboardInterrupt`` (a
    ``BaseException``) still propagates so a user-initiated abort is honoured.

    No tokens are deleted on failure: the AAS/oauth tokens are durable by design
    (``_FileCache._SOFT_INVALIDATE_KEYS``); removing them would force an
    expensive full OAuth login on the next run.
    """
    # Shared key: essential and browser-bound. Failure is fatal.
    sink = _VaultSink()
    try:
        await _ensure_shared_key(cache, vault_sink=sink)
    except Exception as err:  # noqa: BLE001
        from custom_components.googlefindmy.browser_deps import (  # noqa: PLC0415
            INSTALL_COMMAND,
            MISSING_BROWSER_PACKAGES_HINT,
            browser_packages_missing,
        )
        from custom_components.googlefindmy.KeyBackup.vault_web_api import (  # noqa: PLC0415
            SharedKeyStepAborted,
            SignInAccountMismatch,
        )

        # Another account signed in to sign-in 2 of 2: its key would not open
        # the vault of the account in the file, so it was not saved.
        if isinstance(err, SignInAccountMismatch):
            _report_sign_in_two_mismatch(err, await cache.get("username"))  # type: ignore[attr-defined]
            sys.exit(_EXIT_ACCOUNT_MISMATCH)

        # The user closed sign-in 2 of 2 or cancelled it on the Google page.
        # Its message names the step and what is kept; the advice below would
        # send them back to a browser problem they do not have. Status 130 like
        # a cancelled sign-in 1 of 2.
        if isinstance(err, SharedKeyStepAborted):
            print(f"\n{err}\n", file=sys.stderr, flush=True)
            sys.exit(130)

        # The browser packages are optional (they are not in manifest.json), so
        # "they are not installed" is a normal way for this to fail, and the
        # sign-in advice below is useless against it. Print what the user is
        # actually missing instead. Two questions, because the hint is lost
        # wherever the failure is translated on its way here: does the message
        # say so, and failing that, are the packages actually there?
        if INSTALL_COMMAND in str(err):
            print(f"\n{err}\n", file=sys.stderr)
            sys.exit(1)
        if browser_packages_missing():
            print(f"\n{err}\n", file=sys.stderr)
            print(
                "The browser packages are also missing, so this run could not "
                "have succeeded either way:\n"
                f"\n{MISSING_BROWSER_PACKAGES_HINT}\n",
                file=sys.stderr,
            )
            sys.exit(1)
        # Say why: on its own, the generic sentence hid that sign-in 2 of 2 was
        # refused before Chrome opened (add-on probe, 2026-12-07). A refusal
        # names its own remedy, and re-running cannot help against it.
        advice = (
            ""
            if _is_sign_in_refusal(err)
            else "\nPlease re-run the tool and complete the Google sign-in when "
            "the browser opens.\n"
        )
        print(
            "\nError: vault key retrieval failed.\n"
            "Could not obtain the encryption key from Google's vault.\n"
            f"{_vault_failure_reason(err)}\n"
            f"{advice}",
            file=sys.stderr,
        )
        sys.exit(1)

    # Owner key: optional and non-interactive. The runtime re-derives it lazily,
    # so a failure here is non-fatal -- warn and keep the usable secrets.json.
    try:
        await _ensure_owner_key(cache)
    except Exception as exc:  # noqa: BLE001
        print(
            f"\nNote: the owner key could not be pre-fetched "
            f"({type(exc).__name__}).\n"
            "This is non-fatal: the shared key alone is sufficient for the Home "
            "Assistant integration, and the owner key is fetched automatically "
            "on first use. The generated secrets.json is ready to use.\n",
            file=sys.stderr,
        )

    # Owner-key versions: optional, self-tested before the single write.
    versions_written = await _ensure_owner_key_versions(cache, sink)
    return sink.shared_key_refreshed or versions_written


async def _clear_stale_adm_token(cache: object) -> None:
    """Clear cached ADM token so the first API request generates a fresh one.

    Unlike Home Assistant (which has a coordinator polling regularly to keep
    tokens fresh), the CLI process exits between uses.  The ADM token stored
    in secrets.json from the previous session has most likely expired (~1 h
    lifetime).  Clearing it here avoids a guaranteed 401 + lengthy retry
    cascade on the very first request.
    """
    username_raw = await cache.get("username")  # type: ignore[attr-defined]
    if not isinstance(username_raw, str) or not username_raw.strip():
        return
    user = username_raw.strip().lower()
    for key in (f"adm_token_{user}", f"adm_token_issued_at_{user}"):
        await cache.set(key, None)  # type: ignore[attr-defined]


async def _setup_fcm_receiver(cache: object) -> Any:
    """Initialize the FCM push-notification receiver for standalone CLI use.

    This is required because Google delivers location data exclusively via
    FCM push notifications, not HTTP responses.  Without a registered FCM
    receiver, location queries would fail with
    ``RuntimeError: FCM receiver provider has not been registered.``
    """
    from types import SimpleNamespace  # noqa: PLC0415

    from custom_components.googlefindmy.Auth.fcm_receiver_ha import (  # noqa: PLC0415
        FcmReceiverHA,
    )
    from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker.location_request import (  # noqa: PLC0415
        register_fcm_receiver_provider as loc_register,
    )

    fcm = FcmReceiverHA()
    await fcm.async_initialize(entry_id="", cache=cache)  # type: ignore[arg-type]

    # Minimal coordinator stub so _select_manual_locate_entry finds an entry.
    # Must provide attributes that fcm_receiver_ha._write_coordinator_payload expects.
    _standalone_loc_data: dict[str, dict[str, object]] = {}
    coordinator_stub = SimpleNamespace(
        config_entry=SimpleNamespace(entry_id=""),
        cache=cache,
        is_device_present=lambda _cid: True,
        get_device_display_name=lambda _cid: None,
        _device_location_data=_standalone_loc_data,
        update_device_cache=lambda device_id, payload, **_kw: (
            _standalone_loc_data.__setitem__(device_id, payload)
        ),
        increment_stat=lambda _name: None,
        push_updated=lambda _ids, **_kw: None,
    )
    fcm.register_coordinator(coordinator_stub)

    def _get_fcm(entry_id: str | None = None) -> FcmReceiverHA:  # noqa: ARG001
        return fcm

    loc_register(_get_fcm)

    # Also register in api.py if available (used by some code paths).
    try:
        from custom_components.googlefindmy.api import (  # noqa: PLC0415
            register_fcm_receiver_provider as api_register,
        )

        api_register(_get_fcm)
    except ImportError:
        import logging  # noqa: PLC0415

        # api.py provider hook is optional; the location_request hook
        # registered above is sufficient for the standalone CLI path.
        logging.getLogger(__name__).debug(
            "custom_components.googlefindmy.api not importable; "
            "FCM provider only registered via location_request."
        )
    except Exception:  # noqa: BLE001
        import logging  # noqa: PLC0415

        logging.getLogger(__name__).warning(
            "Failed to register FCM provider via api.py; "
            "falling back to location_request registration.",
            exc_info=True,
        )

    return fcm


#: Keys whose presence means a *new* credential chain has begun. Everything else
#: ``_clear_stale_tokens_for_reauth`` removes hangs off one of these two:
#: ``_ensure_aas_token`` exchanges ``oauth_token`` for ``aas_token``, and the
#: vault keys follow from that exchange. They are the anchors precisely because
#: they are what a later run *reads* to decide the chain is already in place.
_REAUTH_CHAIN_ANCHORS: Final[tuple[str, ...]] = ("oauth_token", "aas_token")


def _credential_is_present(value: object) -> bool:
    """Report whether *value* is a stored credential rather than a placeholder.

    Deliberately as narrow as the checks it stands in for: ``_ensure_aas_token``
    and ``_ensure_authenticated`` both require ``isinstance(value, str)`` and a
    non-blank value before they treat a key as a credential. Anything looser
    here would deny a restore over a value those two would ignore -- a ``0`` or
    a ``{}`` left by a half-written file -- and the user would lose the bundle
    without a new chain having started. ``key in data`` is not enough for the
    same reason.
    """
    return isinstance(value, str) and bool(value.strip())


def _warn_before_replacing_unconsumed_bundle() -> None:
    """Warn before ``--reauth`` replaces a bundle Home Assistant may not have imported.

    There is one ``secrets.json``. A bundle in it that Home Assistant has not
    imported yet is gone once ``--reauth`` clears the file and the sign-in
    writes new keys, possibly for another account: a second run for a second
    account is the usual way to get there, from ``login.sh``, ``login.cmd`` or a
    plain ``docker compose run`` alike. The file cannot tell whether the import
    happened (Home Assistant cannot delete it from a read-only mount), so the
    warning says "if". It runs before anything is written and before the stop
    handler of sign-in 1 of 2 is set, so a stop here costs nothing. When
    ``auth_flow._stdin_is_attended`` sees someone (a terminal, or an IDE console
    with ``GOOGLEFINDMY_ASSUME_INTERACTIVE=1``) it waits for Enter; Ctrl+C or the end of input ends the
    run with ``_EXIT_LOGIN_ABORTED`` and leaves the file as it was.
    """
    import json  # noqa: PLC0415

    bundle_path = _resolve_secrets_path()
    try:
        with open(bundle_path, encoding="utf-8") as fh:
            stored = json.load(fh)
    except (OSError, ValueError):
        return
    if not isinstance(stored, dict):
        return
    # The same keys _clear_stale_tokens_for_reauth removes: ``shared_key`` and
    # its older per-user form ``shared_key_<username>``.
    if not any(
        key.startswith("shared_key") and _credential_is_present(value)
        for key, value in stored.items()
    ):
        return

    from custom_components.googlefindmy.Auth.aas_token_retrieval import (  # noqa: PLC0415
        _mask_email_for_logs,
    )
    from custom_components.googlefindmy.Auth.auth_flow import (  # noqa: PLC0415
        _stdin_is_attended,
    )

    username = stored.get("username")
    account = _mask_email_for_logs(username if isinstance(username, str) else None)
    location = _credential_file_location(bundle_path)
    print(
        f"\nThe credential file ({location}) still holds a bundle for {account}.\n"
        "If Home Assistant has not imported it yet, this run replaces it: "
        "import it first, or copy the file.",
        file=sys.stderr,
        flush=True,
    )
    # The same test as the sign-in prompts: a terminal, or an IDE console that
    # sets GOOGLEFINDMY_ASSUME_INTERACTIVE=1; a closed stdin counts as nobody.
    if not _stdin_is_attended():
        return
    try:
        input("Press Enter to continue, or Ctrl+C to stop. ")
    except (KeyboardInterrupt, EOFError):
        # Ctrl+C reaches the whole process group in the container, and the
        # entrypoint forwards another one; a second KeyboardInterrupt must not
        # cut the message short.
        with contextlib.suppress(ValueError):
            signal.signal(signal.SIGINT, signal.SIG_IGN)
        print("\nStopped. Nothing was changed.", file=sys.stderr, flush=True)
        sys.exit(_EXIT_LOGIN_ABORTED)


def _clear_stale_tokens_for_reauth() -> Callable[[], None] | None:
    """Clear cached tokens from secrets.json to force re-authentication.

    Called when ``--reauth`` is passed on the CLI. Removes ``oauth_token``,
    ``aas_token``, and all derived ``adm_token_*`` / timestamp keys so that
    ``_ensure_authenticated()`` triggers the Chrome login flow.

    Returns a callable that puts those keys back, or ``None`` when there was
    nothing to clear. The clearing has to happen *before* the login -- an empty
    cache is what makes ``_ensure_authenticated`` start the flow at all -- so a
    login the user then cancels would leave the account signed out as the price
    of a decision that was meant to change nothing. The caller invokes the
    returned callable on every path that ends without a fresh token.

    The restore re-reads the file rather than writing the snapshot back, and it
    treats the cleared keys as one bundle. If the login stored a fresh chain
    anchor (``_REAUTH_CHAIN_ANCHORS``) before it was cut short, nothing goes
    back: the cleared values all belong to the chain that anchor replaces, and
    mixing the two is worse than losing the old one. Otherwise the snapshot is
    put back over the gaps. Both writes go through ``_atomic_write_json``, so an
    interrupted write cannot truncate the token file and the 0600 mode holds.
    """
    import json  # noqa: PLC0415

    secrets_path = _resolve_secrets_path()
    if not secrets_path.is_file():
        return None

    try:
        with open(secrets_path, encoding="utf-8") as fh:
            data = json.load(fh)
        if not isinstance(data, dict):
            return None
    except Exception:  # noqa: BLE001
        return None

    keys_to_remove = [
        k
        for k in data
        if k.startswith(
            (
                "oauth_token",
                "aas_token",
                "adm_token_",
                "adm_token_issued_at_",
                "aas_token_issued_at_",
                "adm_probe_",
                "owner_key",
                "shared_key",
            )
        )
    ]
    if not keys_to_remove:
        return None

    removed = {k: data.pop(k) for k in keys_to_remove}
    _atomic_write_json(secrets_path, data)

    # The tokens are gone from the file now. A failing print (closed stdout,
    # ``BrokenPipeError``) must not keep the caller from getting the callable
    # that puts them back (AP17 review, finding 5).
    with contextlib.suppress(OSError, ValueError):
        print(
            f"Cleared {len(keys_to_remove)} cached token(s). "
            "Re-authentication required.\n"
        )

    def _restore_cleared_tokens() -> None:
        """Put the cleared tokens back after a login that produced none."""
        if secrets_path.is_file():
            try:
                with open(secrets_path, encoding="utf-8") as fh:
                    current = json.load(fh)
            except (OSError, ValueError):
                current = None
            if not isinstance(current, dict):
                # The file is there but unreadable. Overwriting it with the
                # snapshot alone would drop whatever else it holds, so the
                # cautious move is to touch nothing and say so.
                print(
                    "Could not read secrets.json to restore the previous "
                    "tokens; sign in again with --reauth.\n"
                )
                return
        else:
            # No file at all: nothing to preserve, so the snapshot is the whole
            # truth and writing it back is safe.
            current = {}

        fresh_anchor = next(
            (
                k
                for k in _REAUTH_CHAIN_ANCHORS
                if _credential_is_present(current.get(k))
            ),
            None,
        )
        if fresh_anchor is not None:
            # The login got far enough to store a new anchor before it was cut
            # short. Everything this function holds belongs to the chain that
            # anchor replaces, so putting it back would leave the old
            # ``aas_token`` and vault keys beside the new ``oauth_token``.
            # ``_ensure_aas_token`` returns early on any cached ``aas_token``,
            # so the next run would never exchange the fresh one and would keep
            # using the very chain ``--reauth`` was asked to end -- with the old
            # account's vault keys, if the user was switching accounts. Little
            # is lost by declining: ``_ensure_authenticated`` drops the derived
            # tokens itself when it writes the new anchor, so those were gone
            # either way. The vault keys it does *not* touch are gone too, but a
            # completed ``--reauth`` would have replaced them just the same.
            #
            # The advice is deliberately not "--reauth again": that flag would
            # clear the fresh anchor and force a second Chrome login, while a
            # plain re-run finds ``username`` plus the new ``oauth_token``,
            # returns early from ``_ensure_authenticated`` and lets
            # ``_ensure_aas_token`` finish the exchange.
            print(
                f"A new {fresh_anchor} was stored before the run ended, so the "
                "previous tokens were not put back (they belong to the old "
                "sign-in). Run the login again (without --reauth) to finish "
                "signing in with the new one.\n"
            )
            return

        for key, value in removed.items():
            current.setdefault(key, value)

        try:
            _atomic_write_json(secrets_path, current)
        except OSError:
            print(
                "Could not restore the previous tokens; sign in again with --reauth.\n"
            )
            return

        print(f"Login did not complete; restored {len(removed)} cached token(s).\n")

    return _restore_cleared_tokens


def _resolve_effective_entry_id(cli_entry: str | None, env_entry: str | None) -> str:
    """Resolve the effective entry id from CLI flag and env var.

    Priority: ``--entry`` > ``GOOGLEFINDMY_ENTRY_ID`` > "" (default).
    Returns the stripped value; whitespace-only input collapses to "".

    Extracted from the ``__main__`` block so the resolution rule is unit-
    testable without spawning a subprocess.
    """
    if cli_entry is not None:
        return cli_entry.strip()
    if env_entry:
        return env_entry.strip()
    return ""


def _deferred_writes(cache: object) -> contextlib.AbstractContextManager[None]:
    """Return the cache's ``deferred_writes`` block, or a no-op for other caches.

    Only the file-backed cache of the standalone CLI writes on every change;
    a cache without the method is left as it is.
    """
    method = getattr(cache, "deferred_writes", None)
    if callable(method):
        return cast("contextlib.AbstractContextManager[None]", method())
    return contextlib.nullcontext()


# How long the login waits for the push registration before it saves the keys
# without it. The receiver registers in a background task, over the network; a
# reachable endpoint answers within seconds.
_PUSH_REGISTRATION_WAIT_S: Final = 60.0
_PUSH_REGISTRATION_POLL_S: Final = 0.2
# Once the registration carries its token, the receiver stores the token's
# routing entry in a task of this process, without network; it is best-effort,
# so its absence costs this grace and nothing else.
_ROUTING_ENTRY_GRACE_S: Final = 2.0


def _push_token(credentials: object) -> str | None:
    """Return the push token of a stored registration, or ``None``.

    Like the receiver, a registration stored as JSON text is read as well.
    """
    if isinstance(credentials, str):
        import json  # noqa: PLC0415

        try:
            credentials = json.loads(credentials)
        except ValueError:
            return None
    if not isinstance(credentials, dict):
        return None
    fcm = credentials.get("fcm")
    registration = fcm.get("registration") if isinstance(fcm, dict) else None
    token = registration.get("token") if isinstance(registration, dict) else None
    return token if isinstance(token, str) and token else None


async def _await_push_credentials(cache: object) -> None:
    """Wait until the push receiver has stored its registration in ``cache``.

    ``_setup_fcm_receiver`` returns before the registration exists: the
    receiver's supervisor runs as a task and stores ``fcm_credentials`` once
    Google has answered. Leaving the write block earlier published the keys
    without push data, and the push data followed in a second write (Codex,
    PR #1482). When the wait runs out it says so in the terminal and returns;
    the keys are saved then. Push data that arrive before the run ends are still
    saved, but the menu's ``input()`` blocks the event loop they need. A cache
    without ``get`` is not waited for.

    The registration counts as finished once it carries its push token; push
    data from an earlier run or a registration in progress without the token
    do not end the wait. The block then also waits, for at most
    ``_ROUTING_ENTRY_GRACE_S``, until the receiver has stored the token's
    routing entry, which it does in a task of its own; with push data from an
    earlier run that entry otherwise followed in a write after the block
    (review of PR #1482). The receiver storing the same registration again
    leaves the file alone, because the cache skips unchanged values.
    """
    get = getattr(cache, "get", None)
    if not callable(get):
        return
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _PUSH_REGISTRATION_WAIT_S
    while (token := _push_token(await get("fcm_credentials"))) is None:
        if loop.time() >= deadline:
            print(
                "The push registration did not finish within "
                f"{_PUSH_REGISTRATION_WAIT_S:.0f} s; saving the keys now, "
                "without the push data. Start the login again to retry.",
                flush=True,
            )
            return
        await asyncio.sleep(_PUSH_REGISTRATION_POLL_S)
    grace = loop.time() + _ROUTING_ENTRY_GRACE_S
    while token not in (await get("fcm_routing_tokens") or ()):
        if loop.time() >= grace:
            return
        await asyncio.sleep(_PUSH_REGISTRATION_POLL_S)


# ``docker stop`` sends SIGTERM; a run that ends on it reports 128 + 15, as the
# shell does for a process the signal killed.
_EXIT_TERMINATED: Final = 143


def _end_process_now(code: int) -> NoReturn:
    """End the process with ``code`` without waiting for executor threads.

    The browser flow of sign-in 2 runs in an executor thread that cancelling
    the task cannot stop. Ending through ``SystemExit`` let ``asyncio.run``
    wait for that thread, up to the sign-in deadline, and ``docker stop``
    killed the container before ``entrypoint.sh`` handed the file over (Codex,
    PR #1482). The file is written by then, so nothing else is left to save.
    ``os._exit`` drops buffered output, so stdout is flushed first (stderr is
    line-buffered, and the stop message is flushed where it is printed). A
    closed stdout must not keep the process from ending.
    """
    with contextlib.suppress(OSError, ValueError):
        sys.stdout.flush()
    os._exit(code)


class _StopRequest:
    """Whether the SIGTERM handler of ``_cancel_on_sigterm`` has fired."""

    def __init__(self) -> None:
        self.fired = False


# Windows' event loop has no signal handlers, and the login there never had a
# SIGTERM handler during sign-in 2 of 2; it keeps running as it did.
_CANCEL_ON_SIGTERM_SUPPORTED: Final = sys.platform != "win32"


def _wake_loop_on_signals(loop: asyncio.AbstractEventLoop) -> Callable[[], None]:
    """Let a caught signal wake ``loop`` out of ``select``; return the undo.

    A Python signal handler runs in the main thread, between two bytecodes. The
    C-level handler only marks the signal, and while the loop sleeps in
    ``select`` nothing runs the Python one unless the system call is
    interrupted. It is not when the kernel hands the signal to another thread
    (the process-directed SIGTERM of ``docker stop`` goes to any thread that
    does not block it), and not when it lands just before the loop enters
    ``select``. The handler then ran only when the next timer woke the loop,
    up to a whole poll step later (60.1 s in CI, PR #1515).
    ``signal.set_wakeup_fd`` closes both gaps: the C-level handler writes a
    byte to that socket in whatever thread it runs, and the loop watches the
    other end. asyncio sets such a socket only in ``add_signal_handler``,
    which ``_cancel_on_sigterm`` does not use (see its docstring).

    A wakeup socket that is already set stays as it is: in the main thread it
    usually belongs to the running loop's ``add_signal_handler``, which already
    wakes that loop. One that code inside the block sets is left in place too.
    Outside the main thread ``set_wakeup_fd`` refuses; nothing changes then.
    """
    reader, writer = socket.socketpair()
    reader.setblocking(False)
    writer.setblocking(False)

    def _close() -> None:
        reader.close()
        writer.close()

    try:
        previous = signal.set_wakeup_fd(writer.fileno(), warn_on_full_buffer=False)
    except ValueError:  # outside the main thread
        _close()
        return lambda: None
    if previous != -1:
        signal.set_wakeup_fd(previous)
        _close()
        return lambda: None

    def _drain() -> None:
        # The bytes only wake the loop; the Python handler does the work. What
        # one read leaves keeps the socket readable for the next iteration.
        with contextlib.suppress(OSError):
            reader.recv(4096)

    loop.add_reader(reader.fileno(), _drain)

    def _undo() -> None:
        current = signal.set_wakeup_fd(-1)
        if current not in (-1, writer.fileno()):
            signal.set_wakeup_fd(current)  # set inside the block; not ours
        loop.remove_reader(reader.fileno())
        _close()

    return _undo


@contextlib.contextmanager
def _cancel_on_sigterm() -> Iterator[_StopRequest]:
    """While the block runs, let SIGTERM cancel the current task instead of killing.

    Killed by the signal, the process never reached the end of the write block,
    and the vault keys of sign-in 2 of 2 were lost (``docker stop`` during the
    vault read or the push wait). Cancelled, the task unwinds through the
    block's ``finally``, which writes what it holds.

    The handler is a Python signal handler: it runs in the main thread between
    two bytecodes, marks the request and schedules the cancellation. During the
    one write of the bundle ``_hold_stop_signals`` holds SIGTERM back and calls
    this handler once the write is done. The block can then end before the
    scheduled cancellation runs; that cancellation is withdrawn, and the caller
    ends the run from ``request.fired`` instead. The event loop's own handler
    could not do that: removed at the end of the block, it dropped a signal
    that the loop had not read yet (R-F3). The previous handler comes back
    when the block ends, so outside it SIGTERM keeps its default.

    While the block runs, ``_wake_loop_on_signals`` makes the signal wake the
    event loop, so a stop during the push wait ends the run at once and not at
    the next poll step, whichever thread the kernel hands the signal to.

    Outside the main thread ``signal.signal`` refuses with ``ValueError``, and
    on Windows there is no handler; in both cases the login runs as before.
    Not decidable without CPython's C sources: whether swapping the handler
    drops a signal that has been received but not yet handled.
    """
    request = _StopRequest()
    if not _CANCEL_ON_SIGTERM_SUPPORTED:
        yield request
        return
    loop = asyncio.get_running_loop()
    # Entered from the bootstrap coroutine, so a current task always exists.
    task = cast("asyncio.Task[Any]", asyncio.current_task())
    scheduled: list[asyncio.Handle] = []

    def _on_sigterm(signum: int, frame: types.FrameType | None) -> None:
        request.fired = True
        scheduled.append(loop.call_soon_threadsafe(task.cancel))

    try:
        previous = signal.signal(signal.SIGTERM, _on_sigterm)
    except ValueError:  # outside the main thread
        yield request
        return
    stop_waking = _wake_loop_on_signals(loop)
    try:
        yield request
    finally:
        signal.signal(signal.SIGTERM, previous)
        stop_waking()
        # A cancellation still waiting in the loop must not outlive the block.
        # When ``fired`` is set, the caller ends the run before the loop could
        # run it; this matters only when the block ends on another exception
        # while the signal is pending, so that exception is what propagates.
        for handle in scheduled:
            handle.cancel()


class _LoginTerminated(BaseException):
    """SIGTERM arrived during sign-in 1 of 2 of a ``--reauth`` run.

    A ``BaseException`` so that no ``except Exception`` on the way swallows
    it; ``_main`` catches it beside the other endings of sign-in 1 of 2.
    """


@contextlib.contextmanager
def _raise_on_sigterm() -> Iterator[None]:
    """While the block runs, turn SIGTERM into ``_LoginTerminated``.

    ``--reauth`` clears the cached tokens before sign-in 1 of 2 and puts them
    back when the sign-in ends without a new token. Sign-in 1 of 2 runs before
    any event loop, so ``_cancel_on_sigterm`` cannot cover it, and SIGTERM's
    default ended the process before the restore could run: ``docker stop``
    left the account signed out. A Python handler that raises unwinds the
    stack instead, through the ``finally`` that quits Chrome, into the restore
    in ``_main``. The previous handler comes back when the block ends; the
    restore itself then runs with the stop signals held and dropped
    (``_hold_stop_signals(deliver=False)``). Outside the main thread ``signal.signal`` refuses with
    ``ValueError``; the block then runs without the handler, as
    ``_cancel_on_sigterm`` does, instead of refusing the sign-in.
    """

    def _on_sigterm(signum: int, frame: types.FrameType | None) -> None:
        raise _LoginTerminated

    try:
        previous = signal.signal(signal.SIGTERM, _on_sigterm)
    except ValueError:  # outside the main thread
        yield
        return
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


@contextlib.contextmanager
def _hold_stop_signals(*, deliver: bool = True) -> Iterator[None]:
    """Hold SIGTERM and SIGINT back while the block runs, then deliver them.

    ``--reauth`` clears the cached tokens, and only then does ``_main`` hold
    the callable that puts them back. A stop between the two left the account
    signed out with nothing to restore it (review of PR #1485). Inside the
    block each of the two signals only marks itself as pending. When the block
    ends, the previous handlers come back and every pending signal is raised
    again, so it meets them -- ``_LoginTerminated`` or ``KeyboardInterrupt`` --
    with the restore in place. Python runs signal handlers in the main thread
    whichever thread the signal reached, so the mark holds for a process-wide
    signal too. An exception from the block wins over a pending signal; the
    run ends on it either way. Outside the main thread nothing can be held, and
    the block runs as it is.

    With ``deliver=False`` the pending signals are dropped instead. That is
    for a block that runs while the run is already ending, such as the restore
    in ``_main``: in the container ``Ctrl+C`` arrives twice (the process group
    and the entrypoint's forward), and the second one must not cut the restore
    short, nor replace the ending already under way -- a ``KeyboardInterrupt``
    raised over ``_LoginTerminated`` would turn the process's status 143 into
    130 (AP17 review, finding 1).
    """
    pending: list[int] = []

    def _mark(signum: int, frame: types.FrameType | None) -> None:
        if signum not in pending:
            pending.append(signum)

    previous: dict[int, Any] = {}
    try:
        try:
            for stop_signal in (signal.SIGTERM, signal.SIGINT):
                previous[stop_signal] = signal.signal(stop_signal, _mark)
        except ValueError:  # not the main thread: there is nothing to hold
            pass
        yield
    finally:
        for restored, handler in previous.items():
            signal.signal(restored, handler)
    if not deliver:
        return
    for held in pending:
        signal.raise_signal(held)


def _ends_after_login(*, signed_in: bool) -> bool:
    """Return True when the run ends after the tracker list, without the menu.

    The login container exists to sign in. Once that is done, waiting at the
    tracker menu left users with an open container and no hint that they were
    finished. A run that found a complete credential file still opens the menu,
    and so does every run outside the container.
    """
    from custom_components.googlefindmy.KeyBackup.shared_key_retrieval import (  # noqa: PLC0415
        _ENV_CONTAINER_LOGIN,
    )

    return signed_in and os.environ.get(_ENV_CONTAINER_LOGIN) == "1"


async def _print_closing_text(cache: object) -> None:
    """Tell the user that the login is over, and what is missing if anything is.

    Missing push data are no reason to open the menu instead: its ``input()``
    blocks the event loop, so the receiver could not finish while it waits. The
    next start waits for them again. ``Goodbye!`` comes last either way, the
    Home Assistant login add-on names it as the sign that the login is done.
    """
    addon = _is_addon_login()
    if _push_token(await cache.get("fcm_credentials")) is None:  # type: ignore[attr-defined]
        again = (
            "Start the add-on again with the option reauth switched off"
            if addon
            else "Start the login again without --reauth"
        )
        text = (
            "The keys are saved, but the push registration is still missing.\n"
            f"{again} to complete it."
        )
    else:
        text = "The login is complete; this run ends now."
        # entrypoint.sh prints the bundle after this process and removes the
        # file, so a later start signs in again and never reaches the menu.
        if os.environ.get("GFMY_CLEARTEXT") == "1":
            text += (
                "\nCopy the secrets.json block printed below into Home Assistant; "
                "the file is removed afterwards."
            )
        elif not addon:
            text += (
                "\nTo locate a tracker or to register a new one, start the login "
                "again without --reauth:\nwith a complete credential file the "
                "tracker menu opens."
            )
    print(f"\n{text}\nGoodbye!")


async def _run_cli_bootstrap(
    file_cache: object, entry_id: str | None, signed_in: bool = False
) -> None:
    """Run the standalone token bootstrap, then hand off to the interactive CLI.

    ``signed_in`` says whether sign-in 1 of 2 ran in this process. In the login
    container a run that signed in prints the trackers and ends instead of
    waiting at the menu (``_ends_after_login``).

    A single aiohttp session is shared across the whole flow and managed by
    ``async with`` so it is closed deterministically on *every* exit path,
    including the ``sys.exit(1)`` that ``_ensure_vault_keys`` raises on a fatal
    shared-key failure: ``__aexit__`` runs for ``BaseException`` (``SystemExit``,
    ``KeyboardInterrupt``) too.  Previously the session was created before the
    ``try`` and closed only in a ``finally``, so any ``sys.exit`` from the eager
    key-retrieval steps leaked it, producing 'Unclosed client session' warnings
    and the WinError-6 teardown noise on Windows.

    Extracted from the ``__main__`` block so the session lifecycle is testable
    without spawning a subprocess (mirrors ``_resolve_effective_entry_id``).
    """
    import contextlib  # noqa: PLC0415

    import aiohttp  # noqa: PLC0415

    from custom_components.googlefindmy.NovaApi.ListDevices.nbe_list_devices import (  # noqa: PLC0415
        _async_cli_main,
    )

    async with aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(limit=16, enable_cleanup_closed=True)
    ) as session:
        # Exchange the single-use OAuth cookie for an AAS master token BEFORE
        # opening Chrome again for the shared key flow.  The OAuth cookie has a
        # very short TTL and is invalidated once a new Chrome session is opened,
        # so the exchange must happen immediately.
        await _ensure_aas_token(file_cache)
        # Eagerly obtain both vault keys (shared + owner); a vault failure exits
        # cleanly without deleting the durable AAS/oauth tokens. The AAS token
        # above stays outside the block: it is written at once so a later
        # failure cannot lose it. Everything below lands in one write, so a
        # login that runs to the end never shows Home Assistant a bundle with
        # keys but no push credentials. The push data are created by a task of
        # the receiver, so the block waits for them before it ends.
        # A SIGTERM (docker stop) inside the block cancels it; the block then
        # writes what it holds and the run ends with status 143. That write
        # can be exactly such a bundle -- ``shared_key`` read, push data not
        # yet there -- and because it has ``shared_key``, the entrypoint's
        # note about an incomplete file stays silent. Keeping what was read is
        # deliberate; the stop message says so (AP17 review, finding 4).
        with _cancel_on_sigterm() as stop:
            try:
                with _deferred_writes(file_cache):
                    vault_stored = await _ensure_vault_keys(file_cache)
                    await _clear_stale_adm_token(file_cache)
                    fcm = await _setup_fcm_receiver(file_cache)
                    await _await_push_credentials(file_cache)
            except asyncio.CancelledError:
                if not stop.fired:
                    raise
        # Checked after the block, not only on the cancellation: a SIGTERM held
        # back during the write reaches the handler when the write is done, and
        # the block may end before the cancellation it scheduled runs.
        if stop.fired:
            # stderr, like the status-130 message of a cancelled step.
            print(
                "\nThe login was stopped (SIGTERM) during sign-in 2 of 2; "
                "whatever it had read by then was saved.\n",
                file=sys.stderr,
                flush=True,
            )
            _end_process_now(_EXIT_TERMINATED)
        finished = _ends_after_login(signed_in=signed_in or vault_stored)
        try:
            await _async_cli_main(entry_id=entry_id, session=session, menu=not finished)
            if finished:
                await _print_closing_text(file_cache)
        finally:
            with contextlib.suppress(Exception):
                await fcm.async_stop()


def _build_cli_parser() -> argparse.ArgumentParser:
    """Build the standalone CLI argument parser.

    Extracted from the ``__main__`` block so the flag surface (and therefore the
    ``--help`` output) is unit-testable without spawning a subprocess.
    """
    import argparse  # noqa: PLC0415

    parser = argparse.ArgumentParser(description="Google Find My Device CLI")
    parser.add_argument(
        "--reauth",
        action="store_true",
        help="Force re-authentication by clearing cached tokens and running Chrome login",
    )
    parser.add_argument(
        "--no-account-check",
        action="store_true",
        help=(
            "Do not compare the signed-in Google account with the credential "
            "file. Only for a check that is wrong about an account that is the "
            "same."
        ),
    )
    parser.add_argument(
        "--entry",
        default=None,
        help=(
            "Target config entry ID. Alternative to GOOGLEFINDMY_ENTRY_ID env var. "
            "Required when secrets.json contains caches for multiple HA config entries."
        ),
    )
    parser.add_argument(
        "--debug",
        action="store_true",
        help=(
            "Enable verbose DEBUG logging for the bootstrap and FCM flow. "
            "Libraries stay at INFO: their DEBUG output carries tokens. "
            "Also enabled via the GOOGLEFINDMY_DEBUG environment variable."
        ),
    )
    parser.add_argument(
        "--diagnose-owner-key-versions",
        nargs="?",
        type=int,
        const=0,
        default=None,
        metavar="N",
        help=(
            "Sign in, list the owner-key versions of the account vault and ask "
            "Spot which version it serves, by default and for version N (without "
            "N: every vault version above the default). Prints domain, version, "
            "epoch and counts only, never key material, and never writes the "
            "owner-key version field. Like any login run it signs in first and "
            "may refresh the login tokens in secrets.json."
        ),
    )
    return parser


async def _spot_owner_key_version(
    eid_info: Callable[..., Awaitable[Any]], cache: object, version: int
) -> str:
    """Return the owner-key version Spot serves for ``version``, or the error class."""
    try:
        response = await eid_info(cache=cache, owner_key_version=version)
        served = response.encryptedOwnerKeyAndMetadata.ownerKeyVersion
    except Exception as exc:  # noqa: BLE001 - diagnosis reports the class only
        return type(exc).__name__
    return str(served)


async def _run_owner_key_diagnosis(
    cache: object,
    requested: int,
    *,
    fetch: Callable[..., Awaitable[Any]] | None = None,
    eid_info: Callable[..., Awaitable[Any]] | None = None,
) -> int:
    """Print the owner-key version diagnosis (issue #246); return the exit code.

    Output, one item per line: ``domain=… version=… epoch=…`` per vault entry,
    ``entries=<n>``, ``cause=<class|none>``, ``spot_default_version=<M>`` and
    ``spot_explicit[N]=<version|error class>``. Never key material. ``requested``
    > 0 asks Spot for that version only; otherwise for every vault version above
    M, or for M+1 when there is none. Returns 0 even for an empty result and 2
    when the session may not open a browser. Never writes the owner-key
    version field; the sign-in and the Spot request may refresh login tokens in
    the cache like any login run.
    """
    from custom_components.googlefindmy.browser_deps import (  # noqa: PLC0415
        BrowserPackagesUnusable,
    )
    from custom_components.googlefindmy.KeyBackup.shared_key_retrieval import (  # noqa: PLC0415
        SharedKeyUnavailableError,
        async_fetch_vault_entries_interactive,
    )
    from custom_components.googlefindmy.KeyBackup.vault_web_api import (  # noqa: PLC0415
        VaultCause,
    )
    from custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices.get_eid_info_request import (  # noqa: PLC0415
        async_get_eid_info,
    )

    fetch = fetch or async_fetch_vault_entries_interactive
    eid_info = eid_info or async_get_eid_info
    entries: tuple[Any, ...] = ()
    cause: VaultCause | None
    try:
        result = await fetch(
            on_start=lambda: print(
                "Signing in to read the account vault (Google sign-in only, no PIN)...\n"
            )
        )
    except SharedKeyUnavailableError:
        print(
            "The owner-key diagnosis needs an attended terminal session.",
            file=sys.stderr,
        )
        return 2
    except BrowserPackagesUnusable as exc:
        print(str(exc), file=sys.stderr)
        cause = VaultCause.HTTP_STATUS
    except Exception:  # noqa: BLE001 - reported as a cause class
        cause = VaultCause.HTTP_STATUS
    else:
        entries, cause = tuple(result.entries), result.cause

    for entry in entries:
        print(f"domain={entry.domain} version={entry.version} epoch={entry.epoch}")
    print(f"entries={len(entries)}")
    print(f"cause={cause.value if cause is not None else 'none'}")

    spot_default = await _spot_owner_key_version(eid_info, cache, -1)
    print(f"spot_default_version={spot_default}")
    if requested > 0:
        targets = [requested]
    else:
        vault_versions = sorted({entry.version for entry in entries})
        if spot_default.lstrip("-").isdigit():
            default_version = int(spot_default)
            targets = [v for v in vault_versions if v > default_version] or [
                default_version + 1
            ]
        else:
            targets = vault_versions
    for version in targets:
        served = await _spot_owner_key_version(eid_info, cache, version)
        print(f"spot_explicit[{version}]={served}")
    return 0


def _owner_key_diagnosis_cli(args: argparse.Namespace) -> int:
    """Sign in, register the file cache and run the owner-key diagnosis."""
    import asyncio  # noqa: PLC0415

    _ensure_authenticated()
    entry_id = _resolve_effective_entry_id(
        args.entry, os.environ.get("GOOGLEFINDMY_ENTRY_ID")
    )
    file_cache = _register_file_cache(entry_id)

    async def _run() -> int:
        await _ensure_aas_token(file_cache)
        return await _run_owner_key_diagnosis(
            file_cache, args.diagnose_owner_key_versions
        )

    return asyncio.run(_run())


def _configure_cli_logging(*, debug_flag: bool, env: Mapping[str, str]) -> None:
    """Configure logging for the standalone CLI.

    The package never calls ``logging.basicConfig``; without it the root logger's
    last-resort handler discards everything below WARNING, so every
    ``_LOGGER.debug``/``info`` in the bootstrap and FCM path is invisible and the
    first-run locate timeout cannot be diagnosed from a log.  DEBUG is enabled
    when ``--debug`` is passed or ``GOOGLEFINDMY_DEBUG`` is truthy; otherwise the
    default keeps normal runs at WARNING so the critical readiness warning still
    surfaces without extra noise.

    DEBUG applies to this package only, every library stays at INFO. Naming the
    noisy libraries instead would leave the next one open: ``hpack`` logs each
    HTTP/2 header, the Google bearer token included, and ``urllib3`` one line per
    browser poll, which buried the sign-in instructions in the terminal.

    Must be called before the bootstrap so the auth and FCM steps emit under the
    configured level.
    """
    import logging  # noqa: PLC0415

    env_value = env.get("GOOGLEFINDMY_DEBUG", "").strip().lower()
    debug_enabled = debug_flag or env_value not in ("", "0", "false", "no", "off")
    logging.basicConfig(
        level=logging.INFO if debug_enabled else logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    if debug_enabled:
        # Run as a script, this module logs as "__main__", outside the package.
        for name in ("custom_components.googlefindmy", "__main__"):
            logging.getLogger(name).setLevel(logging.DEBUG)
    # Selenium logs every command and every response body at DEBUG (its
    # remote_connection, and the BiDi websocket the same way): session cookies,
    # the OAuth token, the shared key read from the page. Its package logger is
    # set explicitly, so that a root level changed later cannot open it.
    logging.getLogger("selenium").setLevel(logging.INFO)
    if not debug_enabled:
        # Selenium talks to the local ChromeDriver through urllib3, which warns
        # once per retry when that process is gone. Ctrl+C ends it together
        # with the program, so a cancelled sign-in printed three "Retrying"
        # lines ahead of "Exiting." (host run 2026-11-27, F-H3). The failure
        # itself still surfaces as a single line; --debug shows the retries.
        logging.getLogger("urllib3.connectionpool").setLevel(logging.ERROR)


def _main(argv: Sequence[str] | None = None) -> None:
    """Standalone CLI entry point.

    Extracted from the ``__main__`` guard so flag parsing, logging setup, and the
    bootstrap call order are unit-testable (the guard itself cannot be imported).
    Logging is configured *before* ``_ensure_authenticated`` so the Chrome/FCM
    diagnostics are captured from the very first step.
    """
    # Mark this process as the command-line tool before anything else runs. The
    # interactive key-backup fallback used to ask "is a terminal attached",
    # which a foreground Home Assistant also answers with yes; it now asks for
    # this marker instead. Home Assistant never sets it, the user never has to.
    from custom_components.googlefindmy.KeyBackup.shared_key_retrieval import (  # noqa: PLC0415
        _ENV_CLI_PROCESS,
    )

    os.environ[_ENV_CLI_PROCESS] = "1"

    args = _build_cli_parser().parse_args(argv)
    _configure_cli_logging(debug_flag=args.debug, env=os.environ)

    # Set before the diagnosis branch: it signs in too. getattr: callers that
    # build their own namespace predate these flags.
    options_token = _RUN_OPTIONS.set(
        _RunOptions(
            reauth=bool(args.reauth),
            account_check=not getattr(args, "no_account_check", False),
            diagnosis=getattr(args, "diagnose_owner_key_versions", None) is not None,
        )
    )
    try:
        _run_cli(args)
    finally:
        _RUN_OPTIONS.reset(options_token)


def _run_cli(args: argparse.Namespace) -> None:
    """Run the sign-in and the bootstrap with the options ``_main`` set."""
    # getattr: callers that build their own namespace predate this flag.
    if getattr(args, "diagnose_owner_key_versions", None) is not None:
        # Read-only diagnosis (issue #246): sign-in, vault listing and Spot
        # versions, then exit; the bootstrap and the CLI menu do not run.
        sys.exit(_owner_key_diagnosis_cli(args))

    # Always run the token-bootstrap pipeline, regardless of flat vs. repo
    # directory layout.  When a usable cache already exists, _ensure_authenticated
    # returns early so no Chrome login is launched; --reauth forces a fresh login.
    # This replaces the earlier branch gates (first the _standalone directory name,
    # then a cache-signal check that was always empty for a fresh shell start),
    # both of which could dead-end a repo-layout start in an opaque
    # MissingTokenCacheError instead of bootstrapping.
    if args.reauth:
        _warn_before_replacing_unconsumed_bundle()
    restore_cleared_tokens: Callable[[], None] | None = None
    try:
        # Only a --reauth run can have tokens to put back; without it SIGTERM
        # keeps its default and the signal ends the process (a shell or docker
        # then reports 143). The handler is in place before the tokens are
        # cleared, and the clearing runs with the stop signals held until the
        # restore callable is assigned: a stop in between used to find the
        # tokens gone and nothing to put them back.
        with _raise_on_sigterm() if args.reauth else contextlib.nullcontext():
            if args.reauth:
                with _hold_stop_signals():
                    restore_cleared_tokens = _clear_stale_tokens_for_reauth()
            signed_in = _ensure_authenticated()
    except BaseException as err:
        # A cancelled login, a Ctrl+C, the sys.exit from a driver failure, or a
        # stop from outside (docker stop) all end the run without a new token
        # -- and --reauth has already taken the old ones away. Put them back,
        # so stopping the login costs the user nothing. BaseException is
        # deliberate: SystemExit and KeyboardInterrupt are exactly the two
        # paths that reach here most often. The restore runs with the stop
        # signals held and dropped: the second Ctrl+C the container delivers
        # (or a docker stop) would otherwise abort it and leave the account
        # signed out after all. Nothing is lost by dropping them: every path
        # below ends the run, with ``raise`` or ``_end_process_now``.
        if restore_cleared_tokens is not None:
            with _hold_stop_signals(deliver=False):
                restore_cleared_tokens()
        if isinstance(err, _LoginTerminated):
            # The restore has said what it did on stdout; flush that first so
            # the two lines arrive in order.
            with contextlib.suppress(OSError, ValueError):
                sys.stdout.flush()
            print(
                "The login was stopped (SIGTERM) during sign-in 1 of 2.",
                file=sys.stderr,
                flush=True,
            )
            _end_process_now(_EXIT_TERMINATED)
        raise
    # Resolve the effective entry id once (CLI > env > "") and use the SAME
    # value for both registration and hand-off, so the registry key and the
    # lookup hint can never diverge.  Forwarding the raw args.entry instead
    # would re-trigger _async_cli_main's env fallback for an explicit
    # --entry "" (empty string is falsy), making _resolve_cli_cache reject the
    # env value as "Unknown entry_id" although the cache was registered under
    # "".  Codex reviews on 694f6883aa and 17669c7ff2.
    effective_entry_id = _resolve_effective_entry_id(
        args.entry, os.environ.get("GOOGLEFINDMY_ENTRY_ID")
    )
    file_cache = _register_file_cache(effective_entry_id)

    try:
        asyncio.run(_run_cli_bootstrap(file_cache, effective_entry_id, signed_in))
    except KeyboardInterrupt:
        print("\nExiting.")


if __name__ == "__main__":
    _main()
