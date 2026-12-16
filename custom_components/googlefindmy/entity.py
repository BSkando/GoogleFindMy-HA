# custom_components/googlefindmy/entity.py
"""Common entity helpers for the Google Find My Device integration.

This module centralizes boilerplate shared across the integration's entity
platforms.  Use :class:`GoogleFindMyEntity` (or the per-device
:class:`GoogleFindMyDeviceEntity`) whenever a platform needs to expose an
entity backed by :class:`~custom_components.googlefindmy.coordinator.GoogleFindMyCoordinator`.

Highlights for contributors:

* All entities share ``_attr_has_entity_name = True`` unless a subclass opts
  out (for example, the device tracker sets its own display name).
* Unique IDs should be generated via :meth:`GoogleFindMyEntity.join_parts`
  (or wrappers) so the canonical ``"<entry_id>:<subentry>:<...>"`` schema stays
  consistent across platforms.
* Device registry metadata (identifiers, ``DeviceInfo`` for the service device,
  and best-effort name synchronization) is provided here—avoid duplicating the
  logic in individual platforms.
* Per-device entities should inherit :class:`GoogleFindMyDeviceEntity` to gain
  the map-token helpers and label refresh utilities used by the button, sensor,
  and device_tracker platforms.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from collections.abc import (
    Awaitable,
    Callable,
    Collection,
    Coroutine,
    Iterable,
    Mapping,
    MutableMapping,
)
from typing import TYPE_CHECKING, Any, cast

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.entity import DeviceInfo
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.network import NoURLAvailableError, get_url

if TYPE_CHECKING:
    from homeassistant.helpers.entity import Entity
else:  # pragma: no cover - fallback for environments with stubbed helpers
    try:
        from homeassistant.helpers.entity import Entity
    except (ImportError, AttributeError):

        class Entity:  # type: ignore[too-many-ancestors, override]
            """Minimal stand-in for Home Assistant's Entity base class."""

            __slots__ = ()


from .const import (
    CONF_GOOGLE_EMAIL,
    DEFAULT_MAP_VIEW_TOKEN_EXPIRATION,
    DOMAIN,
    INTEGRATION_VERSION,
    OPT_MAP_VIEW_TOKEN_EXPIRATION,
    SERVICE_DEVICE_MANUFACTURER,
    SERVICE_DEVICE_MODEL,
    SERVICE_DEVICE_NAME,
    SERVICE_DEVICE_TRANSLATION_KEY,
    map_token_hex_digest,
    map_token_secret_seed,
    service_device_identifier,
)
from .coordinator import GoogleFindMyCoordinator
from .ha_typing import CoordinatorEntity, callback
from .map_view import _is_map_view_enabled_for_entry
from .shared_helpers import (  # noqa: F401 - re-exported for platform modules
    known_ids_for_subentry_type as known_ids_for_subentry_type,
)
from .shared_helpers import (
    normalize_fcm_entry_snapshot as normalize_fcm_entry_snapshot,
)
from .shared_helpers import (
    safe_fcm_health_snapshots as safe_fcm_health_snapshots,
)
from .shared_helpers import (
    sanitize_state_text as sanitize_state_text,
)
from .shared_helpers import (
    subentry_type as subentry_type,
)

_LOGGER = logging.getLogger(__name__)


def resolve_coordinator(entry: ConfigEntry) -> GoogleFindMyCoordinator:
    """Return the coordinator stored on ``entry.runtime_data``.

    Raises ``HomeAssistantError`` if the coordinator is not ready yet.  All
    platforms use this helper to keep runtime-data handling consistent.
    """

    runtime = getattr(entry, "runtime_data", None)
    if isinstance(runtime, GoogleFindMyCoordinator):
        return runtime

    if runtime is not None:
        coordinator = getattr(runtime, "coordinator", None)
        if coordinator is not None:
            return cast(GoogleFindMyCoordinator, coordinator)

    raise HomeAssistantError("googlefindmy coordinator not ready")


def _entry_option(entry: ConfigEntry | None, key: str, default: Any) -> Any:
    """Read an entry option with data fallback (mirrors ``__init__._opt``)."""

    if entry is None:
        return default
    options = getattr(entry, "options", {})
    if isinstance(options, Mapping) and key in options:
        return options.get(key, default)
    data = getattr(entry, "data", {})
    if isinstance(data, Mapping):
        return data.get(key, default)
    return default


def known_config_subentry_ids(entry: ConfigEntry) -> set[str]:
    """Return the set of known ``config_subentry_id`` values for ``entry``."""

    known_ids: set[str] = set()

    subentries = getattr(entry, "subentries", None)
    if isinstance(subentries, Mapping):
        for subentry_id, subentry in subentries.items():
            if isinstance(subentry_id, str) and subentry_id:
                known_ids.add(subentry_id)

            candidate = getattr(subentry, "subentry_id", None) or getattr(
                subentry, "entry_id", None
            )
            if isinstance(candidate, str) and candidate:
                known_ids.add(candidate)

    runtime_data = getattr(entry, "runtime_data", None)
    subentry_manager = getattr(runtime_data, "subentry_manager", None)
    managed_subentries = getattr(subentry_manager, "managed_subentries", None)
    if isinstance(managed_subentries, Mapping):
        for subentry in managed_subentries.values():
            candidate = getattr(subentry, "subentry_id", None) or getattr(
                subentry, "entry_id", None
            )
            if isinstance(candidate, str) and candidate:
                known_ids.add(candidate)

    return known_ids


def ensure_config_subentry_id(
    entry: ConfigEntry,
    platform: str,
    candidate: str | None,
    *,
    known_ids: Collection[str] | None = None,
) -> str | None:
    """Return a sanitized config_subentry_id or log why it is unavailable."""

    valid_ids = {item for item in known_ids or () if isinstance(item, str) and item}

    if isinstance(candidate, str):
        normalized = candidate.strip()
        if normalized:
            if valid_ids and normalized not in valid_ids:
                _LOGGER.debug(
                    "[%s] %s platform deferred because config_subentry_id '%s' is not registered (known: %s)",
                    getattr(entry, "entry_id", "<unknown>"),
                    platform,
                    normalized,
                    ", ".join(sorted(valid_ids)),
                )
                return None
            return normalized

    if valid_ids:
        _LOGGER.debug(
            "[%s] %s platform deferred because config_subentry_id is unavailable (known: %s)",
            getattr(entry, "entry_id", "<unknown>"),
            platform,
            ", ".join(sorted(valid_ids)),
        )
        return None

    _LOGGER.warning(
        "[%s] %s platform deferred because config_subentry_id is unavailable; "
        "metadata may be stale or Home Assistant has not finished registering "
        "subentries yet.",
        getattr(entry, "entry_id", "<unknown>"),
        platform,
    )
    return None


def ensure_dispatcher_dependencies(hass: HomeAssistant) -> None:
    """Ensure dispatcher helpers can bind to the provided Home Assistant stub."""

    if not hasattr(hass, "data"):
        hass.data = {}
    if not hasattr(hass, "verify_event_loop_thread"):
        hass.verify_event_loop_thread = lambda *_args: None

    if not hasattr(hass, "async_run_hass_job"):
        hass.async_run_hass_job = _default_async_run_hass_job(hass)


def _default_async_run_hass_job(hass: HomeAssistant) -> Callable[..., Any]:
    """Return a dispatcher-compatible runner that schedules coroutines."""

    def _run(job: Any, *args: Any) -> Any:
        target = getattr(job, "target", None)
        callable_job = target if callable(target) else (job if callable(job) else None)
        if callable_job is None:
            return None

        result = callable_job(*args)
        if inspect.isawaitable(result):
            awaitable_result: Awaitable[Any] = result
            loop = getattr(hass, "loop", None)
            if loop is None:
                try:
                    loop = asyncio.get_running_loop()
                except RuntimeError:
                    loop = None

            if inspect.iscoroutine(result):
                coroutine = cast(Coroutine[Any, Any, Any], result)
                if loop is not None:
                    return loop.create_task(coroutine)
                return asyncio.create_task(coroutine)

            return asyncio.ensure_future(awaitable_result)

        return result

    return _run


def schedule_add_entities(
    hass: HomeAssistant,
    async_add_entities: AddEntitiesCallback,
    *,
    entities: Iterable[Entity],
    update_before_add: bool = True,
    config_subentry_id: str | None = None,
    log_owner: str,
    logger: logging.Logger | None = None,
) -> None:
    """Call ``async_add_entities`` safely and await coroutine returns if needed."""

    entity_list = list(entities)

    kwargs: dict[str, Any] = {"update_before_add": update_before_add}
    result: Any = None

    if config_subentry_id is not None:
        kwargs["config_subentry_id"] = config_subentry_id

    try:
        result = async_add_entities(entity_list, **kwargs)
    except TypeError as err:
        if config_subentry_id is None or "config_subentry_id" not in str(err):
            raise
        log = logger or _LOGGER
        log.debug(
            "%s: AddEntitiesCallback rejected config_subentry_id; retrying without (error=%s)",
            log_owner,
            err,
        )
        result = async_add_entities(
            entity_list,
            update_before_add=update_before_add,
        )

    if inspect.isawaitable(result):
        if inspect.iscoroutine(result):
            hass.async_create_task(cast(Coroutine[Any, Any, Any], result))
            return

        asyncio.ensure_future(result)


class GoogleFindMyEntity(CoordinatorEntity[GoogleFindMyCoordinator]):
    """Base entity for Google Find My Device platforms.

    Service-scoped diagnostics **must** pass ``SERVICE_SUBENTRY_KEY`` while
    per-device entities **must** pass ``TRACKER_SUBENTRY_KEY`` when invoking the
    constructor.  The coordinator and device-registry helpers assume every
    entity declares its subentry bucket explicitly so Home Assistant can group
    diagnostics under the shared service device and attach tracker entities to
    their dedicated device entries.
    """

    _attr_has_entity_name = True
    _attr_should_poll = False

    def __init__(
        self,
        coordinator: GoogleFindMyCoordinator,
        *,
        subentry_key: str | None = None,
        subentry_identifier: str | None = None,
    ) -> None:
        super().__init__(coordinator)
        self._subentry_key = subentry_key
        self._subentry_identifier = subentry_identifier
        self._base_url_warning_emitted = False

    async def async_added_to_hass(self) -> None:
        """Register coordinator listener and publish the initial state."""

        await super().async_added_to_hass()

        handler = getattr(self, "_handle_coordinator_update", None)
        if callable(handler):
            handler()
        else:
            self.async_write_ha_state()

    @callback
    def _handle_coordinator_update(self) -> None:
        """Bridge coordinator updates even when stubs omit the helper."""

        parent_handler = getattr(super(), "_handle_coordinator_update", None)
        if callable(parent_handler):
            parent_handler()
            return

        self.async_write_ha_state()

    @property
    def available(self) -> bool:
        """Return coordinator availability with stub-friendly fallback."""

        try:
            return bool(getattr(super(), "available"))
        except AttributeError:
            pass
        except Exception as err:  # pragma: no cover - defensive fallback
            _LOGGER.debug(
                "Coordinator availability probe failed for %s: %s", self.entity_id, err
            )

        for attr in ("last_update_success", "_last_update_success"):
            status = getattr(self.coordinator, attr, None)
            if isinstance(status, bool):
                return status

        return True

    @property
    def entry_id(self) -> str | None:
        """Return the config entry identifier, if known."""

        entry = getattr(self.coordinator, "config_entry", None)
        entry_id = getattr(entry, "entry_id", None)
        return entry_id if isinstance(entry_id, str) and entry_id else None

    @property
    def subentry_identifier(self) -> str | None:
        """Return the coordinator-provided subentry identifier (if set)."""

        return self._subentry_identifier

    @property
    def subentry_key(self) -> str | None:
        """Return the coordinator subentry key for this entity, if known."""

        return getattr(self, "_subentry_key", None)

    @staticmethod
    def join_parts(*parts: str | None, separator: str = ":") -> str:
        """Join truthy string parts with ``separator`` (skipping empty values)."""

        values = [part for part in parts if isinstance(part, str) and part]
        return separator.join(values)

    def build_unique_id(self, *parts: str | None, separator: str = ":") -> str:
        """Helper to compose the canonical unique_id string."""

        return self.join_parts(*parts, separator=separator)

    def service_device_info(
        self, *, include_subentry_identifier: bool = False
    ) -> DeviceInfo:
        """Return the ``DeviceInfo`` for the per-entry service device."""

        entry_id = self.entry_id
        effective_entry_id = entry_id or "default"
        identifiers: set[tuple[str, str]] = {
            service_device_identifier(effective_entry_id)
        }
        if include_subentry_identifier and self._subentry_identifier:
            identifiers.add(
                (
                    DOMAIN,
                    f"{effective_entry_id}:{self._subentry_identifier}:service",
                )
            )

        entry = getattr(self.coordinator, "config_entry", None)
        entry_title: str | None = None
        if entry is not None:
            raw_title = getattr(entry, "title", None)
            if isinstance(raw_title, str) and raw_title.strip():
                entry_title = raw_title.strip()
            else:
                raw_data = getattr(entry, "data", {})
                if isinstance(raw_data, Mapping):
                    email = raw_data.get(CONF_GOOGLE_EMAIL)
                    if isinstance(email, str) and email.strip():
                        entry_title = email.strip()

        service_name = f"{entry_title or SERVICE_DEVICE_NAME} – Service"

        info_kwargs: dict[str, Any] = {
            "identifiers": identifiers,
            "manufacturer": SERVICE_DEVICE_MANUFACTURER,
            "model": SERVICE_DEVICE_MODEL,
            "sw_version": INTEGRATION_VERSION,
            "configuration_url": "https://github.com/BSkando/GoogleFindMy-HA",
            "entry_type": dr.DeviceEntryType.SERVICE,
            "name": service_name,
            "translation_key": SERVICE_DEVICE_TRANSLATION_KEY,
            "translation_placeholders": {},
        }
        return DeviceInfo(**info_kwargs)

    def maybe_update_device_registry_name(self, new_name: str | None) -> None:
        """Best-effort registry name sync while respecting user overrides."""

        if not new_name or not self.entity_id:
            return

        try:
            ent_reg = er.async_get(self.hass)
            ent = ent_reg.async_get(self.entity_id)
            if not ent or not ent.device_id:
                return
            dev_reg = dr.async_get(self.hass)
            dev = dev_reg.async_get(ent.device_id)
        except Exception as err:  # pragma: no cover - defensive best effort
            _LOGGER.debug(
                "Device registry lookup failed for %s: %s", self.entity_id, err
            )
            return

        if not dev or dev.name_by_user or dev.name == new_name:
            return

        try:
            dev_reg.async_update_device(device_id=ent.device_id, name=new_name)
        except Exception as err:  # pragma: no cover - defensive best effort
            _LOGGER.debug(
                "Device registry update failed for %s (%s): %s",
                self.entity_id,
                ent.device_id,
                err,
            )


class GoogleFindMyDeviceEntity(GoogleFindMyEntity):
    """Base class for entities representing a concrete Google device.

    Callers must provide ``subentry_key=TRACKER_SUBENTRY_KEY`` so the entity can
    expose tracker-specific ``DeviceInfo`` identifiers.  Service diagnostics
    should continue using :class:`GoogleFindMyEntity` directly.
    """

    _DEFAULT_DEVICE_LABEL = "Google Find My Device"

    def __init__(
        self,
        coordinator: GoogleFindMyCoordinator,
        device: MutableMapping[str, Any],
        *,
        subentry_key: str,
        subentry_identifier: str,
        fallback_label: str | None = None,
    ) -> None:
        super().__init__(
            coordinator,
            subentry_key=subentry_key,
            subentry_identifier=subentry_identifier,
        )
        self._device = device
        self._subentry_key: str = subentry_key
        self._fallback_label = fallback_label

    @property
    def subentry_key(self) -> str:
        """Return the coordinator subentry key for this entity."""

        return self._subentry_key

    @property
    def device_id(self) -> str:
        """Return the Google device identifier (raises if missing)."""

        raw = self._device.get("id")
        if isinstance(raw, str) and raw:
            return raw
        raise ValueError("Device dictionary is missing a string 'id'")

    def device_label(self) -> str:
        """Return the best-available label for the device.

        The device id is never a label: ``device_info`` would send it to the
        registry as the device name. The coordinator snapshot fills a missing
        name with the id, so a name equal to the id counts as no name.
        """

        device_id = self._device.get("id")
        for candidate in (self._device.get("name"), self._fallback_label):
            if not isinstance(candidate, str):
                continue
            stripped = candidate.strip()
            if stripped and stripped != device_id:
                return stripped

        return self._DEFAULT_DEVICE_LABEL

    def maybe_update_device_registry_name(self, new_name: str | None) -> None:
        """Sync the registry name, but never from the device id.

        The coordinator snapshot fills a missing name with the id; written to
        the registry it would replace the name the registry sync chose.
        """

        if new_name is not None and new_name.strip() == self._device.get("id"):
            return
        super().maybe_update_device_registry_name(new_name)

    def _resolve_absolute_base_url(self) -> str | None:
        """Return the Home Assistant base URL (prefers external, falls back to internal)."""

        try:
            base_url = cast(
                str,
                get_url(
                    self.hass,
                    prefer_external=True,
                    allow_cloud=True,
                    allow_internal=True,
                ),
            )
        except (HomeAssistantError, NoURLAvailableError) as err:
            if not self._base_url_warning_emitted:
                _LOGGER.warning(
                    "Unable to resolve any Home Assistant URL for map view: %s",
                    err,
                )
                self._base_url_warning_emitted = True
            return None

        if not base_url or "://" not in base_url:
            if not self._base_url_warning_emitted:
                _LOGGER.warning(
                    "Unable to resolve any Home Assistant URL for map view: %s",
                    base_url,
                )
                self._base_url_warning_emitted = True
            return None

        if not self._base_url_warning_emitted:
            try:
                internal_url = get_url(
                    self.hass,
                    allow_external=False,
                    allow_cloud=False,
                    allow_internal=True,
                )
            except (HomeAssistantError, NoURLAvailableError):
                internal_url = None
            if base_url.rstrip("/") == (internal_url or "").rstrip("/"):
                _LOGGER.info(
                    "Using internal URL for map view links; "
                    "set an external URL in Home Assistant settings for remote access",
                )
                self._base_url_warning_emitted = True

        return base_url.rstrip("/")

    def _get_map_token(self) -> str:
        """Generate a hardened map token (entry-scoped and optionally time-bound)."""

        config_entry = getattr(self.coordinator, "config_entry", None)

        token_expiration_enabled = bool(
            _entry_option(
                config_entry,
                OPT_MAP_VIEW_TOKEN_EXPIRATION,
                DEFAULT_MAP_VIEW_TOKEN_EXPIRATION,
            )
        )

        entry_id = getattr(config_entry, "entry_id", "") if config_entry else ""
        ha_uuid = str(getattr(self.hass, "data", {}).get("core.uuid", "ha"))
        if token_expiration_enabled:
            seed = map_token_secret_seed(
                ha_uuid,
                entry_id,
                True,
                now=int(time.time()),
            )
        else:
            seed = map_token_secret_seed(ha_uuid, entry_id, False)
        return map_token_hex_digest(seed)

    @staticmethod
    def _build_map_path(device_id: str, token: str, *, redirect: bool = False) -> str:
        """Return the path component for the map view endpoint."""

        suffix = "redirect_map" if redirect else "map"
        return f"/api/googlefindmy/{suffix}/{device_id}?token={token}"

    def device_configuration_url(
        self, *, redirect: bool = False, absolute: bool = False
    ) -> str | None:
        """Return a stable configuration URL for the device if resolvable.

        Returns None when Map View is disabled for this entry, rather than a
        link to an endpoint that was never registered.
        """

        config_entry = getattr(self.coordinator, "config_entry", None)
        if not _is_map_view_enabled_for_entry(config_entry):
            return None

        token = self._get_map_token()
        path = self._build_map_path(self.device_id, token, redirect=redirect)

        if not absolute:
            # Relative URLs let the browser supply the scheme/host/port so NAT
            # loopback or proxy rewrites do not break the link target.
            return path

        base_url = self._resolve_absolute_base_url()
        if not base_url or "://" not in base_url:
            return None

        return f"{base_url.rstrip('/')}{path}"

    def _device_identifiers(self) -> set[tuple[str, str]]:
        """Return the entry-scoped identifiers for this device."""

        entry_id = self.entry_id
        subentry_identifier = self.subentry_identifier or self._subentry_key
        identifiers: set[tuple[str, str]] = {
            (
                DOMAIN,
                self.join_parts(entry_id, subentry_identifier, self.device_id),
            )
        }
        if entry_id:
            identifiers.add((DOMAIN, f"{entry_id}:{self.device_id}"))
        else:
            identifiers.add((DOMAIN, self.device_id))
        return identifiers

    @property
    def device_info(self) -> DeviceInfo:
        """Return ``DeviceInfo`` describing the Google device."""

        label = self.device_label()
        name = label if label and label != self._DEFAULT_DEVICE_LABEL else None
        # Tracker devices intentionally omit ``via_device`` so Home Assistant
        # can attach them to the correct parent device automatically.
        # ``manufacturer`` and ``model`` stay out: Home Assistant writes every
        # explicit value from ``device_info`` on each start, which would replace
        # what the registry sync took from Google's device list. The sync owns
        # both, including the fallback for a value Google leaves out.
        info: dict[str, Any] = {
            "identifiers": self._device_identifiers(),
            "serial_number": self.device_id,
        }
        # Without a name the key stays out: Home Assistant keeps the name the
        # registry sync wrote (from Google, the model or the type's translation),
        # where ``None`` would clear it.
        if name:
            info["name"] = name
        config_entry = getattr(self.coordinator, "config_entry", None)
        if _is_map_view_enabled_for_entry(config_entry):
            info["configuration_url"] = self.device_configuration_url(absolute=True)
        # A disabled entry leaves ``configuration_url`` out instead of passing
        # ``None``: Home Assistant forwards ``device_info`` as keyword arguments
        # to ``DeviceRegistry.async_get_or_create``, where ``None`` clears the
        # link and a missing key keeps it. On Home Assistant before 2026.8 one
        # registry device can belong to two entries, and the link an enabled
        # owner set must survive the disabled owner's entity registration.
        # Clearing a link no enabled owner backs is the URL refresh's job,
        # which checks every owner.
        return DeviceInfo(**info)

    def _coordinator_device_label(self, device_id: str) -> str | None:
        """Return the coordinator's label for ``device_id``, or ``None``.

        Prefers the coordinator's allocation-free accessor and falls back to a
        scan of ``get_subentry_snapshot()`` for coordinator doubles that do not
        implement it.  Both branches share one contract: a ``str`` when the
        snapshot carries a string name for this device, ``None`` otherwise.

        ``device_id`` is passed in rather than read from ``self`` so the caller
        can resolve it outside its ``except`` block: a device dictionary without
        a string ``id`` must keep raising instead of turning into a silent
        no-op.
        """

        getter = getattr(self.coordinator, "get_device_label_in_subentry", None)
        if callable(getter):
            label = getter(self._subentry_key, device_id)
            if isinstance(label, str):
                return label
            if label is None:
                return None
            # A non-str, non-None answer means the coordinator is a double whose
            # attribute was auto-created rather than implemented.  Fall through
            # to its real snapshot instead of treating the proxy as an answer.
        for candidate in self.coordinator.get_subentry_snapshot(self._subentry_key):
            if candidate.get("id") != device_id:
                continue
            name = candidate.get("name")
            return name if isinstance(name, str) else None
        return None

    def refresh_device_label_from_coordinator(
        self, *, log_prefix: str | None = None
    ) -> None:
        """Update the cached device label from the coordinator snapshot."""

        device_id = self.device_id
        try:
            new_name = self._coordinator_device_label(device_id)
        except Exception as err:
            # Wider than the snapshot call it replaces: this also covers the
            # accessor and the fallback scan.  Deliberate, because a broken
            # coordinator must not take the entity down mid-update.
            _LOGGER.debug(
                "Failed to read the device label for %s from the coordinator: %s",
                device_id,
                err,
            )
            return

        # The snapshot fills a missing name with the id; that is not a name.
        if new_name is None or new_name.strip() in ("", device_id):
            return
        current = self._device.get("name")
        if current == new_name:
            return
        self._device["name"] = new_name
        self._fallback_label = new_name
        self.maybe_update_device_registry_name(new_name)
        if log_prefix:
            _LOGGER.debug(
                "%s device label refreshed for %s: '%s' -> '%s'",
                log_prefix,
                device_id,
                current,
                new_name,
            )

    def coordinator_has_device(self) -> bool:
        """Return ``True`` if the device is currently visible in the coordinator."""

        try:
            return bool(
                self.coordinator.is_device_visible_in_subentry(
                    self._subentry_key, self.device_id
                )
            )
        except Exception:  # pragma: no cover - defensive best effort
            return True
