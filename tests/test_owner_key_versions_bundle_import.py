# tests/test_owner_key_versions_bundle_import.py
"""The bundle field ``owner_key_versions`` through the HA import.

``_async_save_secrets_data`` stores every field a bundle carries, so the field
reaches the ``TokenCache`` without a dedicated branch. What the import adds
is the removal: after a bundle that carries a ``shared_key`` and no versions,
versions an earlier import left in the cache go if the shared key now in the
cache opens none of them, or if the field is empty or has a foreign shape. They
stay if one version opens, or if reading, parsing or decrypting fails for a
reason other than a wrong key. A bundle without a ``shared_key`` leaves them
alone.

The cache is a real ``TokenCache`` on the Store stub of ``tests/conftest.py``, so
"the same bytes in the cache" is read back from the class the integration uses.
"""

from __future__ import annotations

import asyncio
import logging
from types import SimpleNamespace
from typing import Any

import pytest

import custom_components.googlefindmy as integration_init
from custom_components.googlefindmy.Auth.token_cache import TokenCache
from custom_components.googlefindmy.KeyBackup.vault_web_api import (
    OWNER_KEY_VERSIONS_FIELD,
    VaultEntry,
    from_bundle_field,
    to_bundle_field,
)
from custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices import (
    get_owner_key,
)
from custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices.get_owner_key import (
    async_get_vault_owner_key,
)
from tests.helpers import owner_key_vault_fixtures as fixtures
from tests.helpers.owner_key_vault_fixtures import VaultWorld, make_vault_world

_HYGIENE_WINDOW = 16  # 16 hex or Base64 characters, at least 8 bytes


async def _new_cache(entry_id: str = "entry-okv") -> TokenCache:
    hass = SimpleNamespace(loop=asyncio.get_running_loop(), data={})
    return await TokenCache.create(hass, entry_id)  # type: ignore[arg-type]


def _bundle(world: VaultWorld, **extra: Any) -> dict[str, Any]:
    bundle: dict[str, Any] = {
        "username": "user@example.com",
        "owner_key": world.owner_keys[world.spot_version].hex(),
        "shared_key": world.shared_key.hex(),
    }
    bundle.update(extra)
    return bundle


def _leaked_windows(text: str, world: VaultWorld) -> list[str]:
    hits: list[str] = []
    for form in world.all_secret_strings():
        for start in range(len(form) - _HYGIENE_WINDOW + 1):
            window = form[start : start + _HYGIENE_WINDOW]
            if window in text:
                hits.append(window)
                break
    return hits


def _assert_clean_log(text: str, *worlds: VaultWorld) -> None:
    for world in worlds:
        assert _leaked_windows(text, world) == []
    assert "user@example.com" not in text


@pytest.fixture
def debug_log(caplog: pytest.LogCaptureFixture) -> pytest.LogCaptureFixture:
    """Capture the whole integration at DEBUG, helper modules included."""
    caplog.set_level(logging.DEBUG, logger="custom_components.googlefindmy")
    return caplog


def test_the_fixture_and_the_module_name_the_same_field() -> None:
    """Tests seed the field under the fixture's constant; it must be the real one."""

    assert fixtures.OWNER_KEY_VERSIONS_FIELD == OWNER_KEY_VERSIONS_FIELD


def test_the_field_name_is_loggable_and_not_runtime_refreshed() -> None:
    """Nothing renews the field at run time, so a bundle's copy is final.

    In ``_RUNTIME_REFRESHED_BUNDLE_FIELDS`` the field would be skipped when the
    entry is seeded from the cache's bundle copy. In ``_LOGGABLE_BUNDLE_FIELDS``
    it is, so a failed save names it instead of "other field".
    """

    assert OWNER_KEY_VERSIONS_FIELD not in (
        integration_init._RUNTIME_REFRESHED_BUNDLE_FIELDS
    )
    assert OWNER_KEY_VERSIONS_FIELD in integration_init._LOGGABLE_BUNDLE_FIELDS


@pytest.mark.asyncio
async def test_every_vault_entry_lands_with_the_same_bytes() -> None:
    """Each entry stays encrypted and byte-identical in the TokenCache."""

    world = make_vault_world(versions=(1, 2, 3), spot_version=3)
    cache = await _new_cache()

    await integration_init._async_save_secrets_data(
        cache, _bundle(world, **{OWNER_KEY_VERSIONS_FIELD: world.bundle_field})
    )

    stored = await cache.async_get_cached_value(OWNER_KEY_VERSIONS_FIELD)
    assert stored == world.bundle_field
    entries = from_bundle_field(stored)
    assert entries is not None
    assert {entry.version: entry.key for entry in entries} == (world.wrapped_owner_keys)


@pytest.mark.asyncio
async def test_two_epochs_of_one_version_keep_only_the_higher() -> None:
    """``to_bundle_field`` keeps the higher epoch, and the import keeps it."""

    world = make_vault_world(versions=(1, 2), spot_version=2)
    older = VaultEntry(2, 100, "finder_hw", world.wrapped_owner_keys[1])
    newer = VaultEntry(2, 200, "finder_hw", world.wrapped_owner_keys[2])
    first = VaultEntry(1, 50, "finder_hw", world.wrapped_owner_keys[1])
    field = to_bundle_field([first, newer, older])
    cache = await _new_cache()

    await integration_init._async_save_secrets_data(
        cache, _bundle(world, **{OWNER_KEY_VERSIONS_FIELD: field})
    )

    entries = from_bundle_field(
        await cache.async_get_cached_value(OWNER_KEY_VERSIONS_FIELD)
    )
    assert entries is not None
    by_version = {entry.version: entry for entry in entries}
    assert sorted(by_version) == [1, 2]
    assert by_version[2].epoch == 200
    assert by_version[2].key == world.wrapped_owner_keys[2]


@pytest.mark.asyncio
async def test_a_bundle_without_the_field_into_an_empty_cache_adds_nothing() -> None:
    """Without the field the import writes what it wrote before."""

    world = make_vault_world()
    cache = await _new_cache()
    bundle = _bundle(world)

    await integration_init._async_save_secrets_data(cache, bundle)

    snapshot = await cache.all()
    assert OWNER_KEY_VERSIONS_FIELD not in snapshot
    for name, value in bundle.items():
        assert snapshot[name] == value, name


@pytest.mark.asyncio
async def test_a_new_field_replaces_the_old_one_whole() -> None:
    """A successful fetch replaces the field, never mixes in old entries."""

    old_world = make_vault_world(versions=(1, 2), spot_version=2)
    new_world = make_vault_world(versions=(3,), spot_version=3)
    cache = await _new_cache()
    await cache.async_set_cached_value(OWNER_KEY_VERSIONS_FIELD, old_world.bundle_field)

    await integration_init._async_save_secrets_data(
        cache,
        _bundle(new_world, **{OWNER_KEY_VERSIONS_FIELD: new_world.bundle_field}),
    )

    stored = await cache.async_get_cached_value(OWNER_KEY_VERSIONS_FIELD)
    assert stored == new_world.bundle_field


@pytest.mark.asyncio
async def test_stale_field_removed_by_a_bundle_with_shared_key_and_no_versions(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Versions of an older shared_key go; the log names only the field."""

    old_world = make_vault_world(versions=(1, 2), spot_version=2)
    new_world = make_vault_world(versions=(1,), spot_version=1)
    cache = await _new_cache()
    await cache.async_set_cached_value(OWNER_KEY_VERSIONS_FIELD, old_world.bundle_field)

    with caplog.at_level(logging.DEBUG, logger=integration_init._LOGGER.name):
        await integration_init._async_save_secrets_data(
            cache, _bundle(new_world), account_label="u***@example.com"
        )

    assert await cache.async_get_cached_value(OWNER_KEY_VERSIONS_FIELD) is None
    assert OWNER_KEY_VERSIONS_FIELD not in await cache.all()
    removal = [
        record.getMessage()
        for record in caplog.records
        if "removed bundle field owner_key_versions" in record.getMessage()
    ]
    assert len(removal) == 1
    assert _leaked_windows(caplog.text, old_world) == []
    assert _leaked_windows(caplog.text, new_world) == []


@pytest.mark.asyncio
async def test_no_field_in_the_cache_means_no_removal_log(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """No field in the cache: no removal and no log line claiming one."""

    world = make_vault_world()
    cache = await _new_cache()

    with caplog.at_level(logging.DEBUG, logger=integration_init._LOGGER.name):
        await integration_init._async_save_secrets_data(cache, _bundle(world))

    assert "owner_key_versions" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "shared_key",
    [pytest.param(None, id="absent"), pytest.param("  \n ", id="blank")],
)
async def test_bundle_without_shared_key_keeps_field(shared_key: str | None) -> None:
    """A bundle without a shared_key says nothing about the versions' key."""

    world = make_vault_world(versions=(1, 2), spot_version=2)
    cache = await _new_cache()
    await cache.async_set_cached_value(OWNER_KEY_VERSIONS_FIELD, world.bundle_field)
    bundle = _bundle(world)
    del bundle["shared_key"]
    if shared_key is not None:
        bundle["shared_key"] = shared_key

    await integration_init._async_save_secrets_data(cache, bundle)

    stored = await cache.async_get_cached_value(OWNER_KEY_VERSIONS_FIELD)
    assert stored == world.bundle_field


class _RemovalFailsCache:
    """Holds the field and rejects its removal, as a closed or broken cache would."""

    def __init__(self, field: dict[str, Any], error: Exception | None = None) -> None:
        self.entry_id = "entry-okv"
        self.error = error or OSError("store unavailable")
        self.values: dict[str, Any] = {OWNER_KEY_VERSIONS_FIELD: field}

    async def get(self, name: str) -> Any:
        return self.values.get(name)

    async def async_get_cached_value(self, name: str) -> Any:
        return await self.get(name)

    async def async_set_cached_value(self, name: str, value: Any) -> None:
        if name == OWNER_KEY_VERSIONS_FIELD and value is None:
            raise self.error
        self.values[name] = value


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        pytest.param(OSError("store unavailable"), id="store_error"),
        pytest.param(RuntimeError("TokenCache is closed"), id="closed_during_check"),
    ],
)
async def test_a_failed_removal_is_logged_and_does_not_raise(
    caplog: pytest.LogCaptureFixture, error: Exception
) -> None:
    """The import goes on; the warning names the field and no secret."""

    old_world = make_vault_world(versions=(1, 2), spot_version=2)
    new_world = make_vault_world(versions=(1,), spot_version=1)
    cache = _RemovalFailsCache(old_world.bundle_field, error)

    with caplog.at_level(logging.DEBUG, logger=integration_init._LOGGER.name):
        await integration_init._async_save_secrets_data(
            cache,  # type: ignore[arg-type]
            _bundle(new_world),
        )

    warnings = [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING
        and "owner_key_versions" in record.getMessage()
    ]
    assert len(warnings) == 1
    assert "entry entry-okv" in warnings[0]
    assert _leaked_windows(caplog.text, old_world) == []
    assert _leaked_windows(caplog.text, new_world) == []


@pytest.mark.asyncio
async def test_same_shared_key_keeps_versions(
    debug_log: pytest.LogCaptureFixture,
) -> None:
    """A login run whose vault fetch failed must not cost the stored versions.

    Imported repeatedly, because every start saves the entry's bundle again.
    """

    world = make_vault_world(versions=(1, 2), spot_version=1)
    cache = await _new_cache()
    await integration_init._async_save_secrets_data(
        cache, _bundle(world, **{OWNER_KEY_VERSIONS_FIELD: world.bundle_field})
    )

    for _ in range(3):
        await integration_init._async_save_secrets_data(cache, _bundle(world))

    stored = await cache.async_get_cached_value(OWNER_KEY_VERSIONS_FIELD)
    assert stored == world.bundle_field
    lookup = await async_get_vault_owner_key(cache=cache, version=2)
    assert lookup.key == world.owner_keys[2]
    assert "kept bundle field owner_key_versions" in debug_log.text
    _assert_clean_log(debug_log.text, world)


@pytest.mark.asyncio
async def test_one_damaged_version_does_not_cost_the_others() -> None:
    """One version that opens proves the key; the rest of the field stays too."""

    world = make_vault_world(versions=(1, 2), spot_version=1)
    other = make_vault_world(versions=(1,), spot_version=1)
    field = {**world.bundle_field, "1": other.bundle_field["1"]}
    cache = await _new_cache()
    await cache.async_set_cached_value(OWNER_KEY_VERSIONS_FIELD, field)

    await integration_init._async_save_secrets_data(cache, _bundle(world))

    assert await cache.async_get_cached_value(OWNER_KEY_VERSIONS_FIELD) == field


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field",
    [
        pytest.param({}, id="empty"),
        pytest.param({"1": {"version": 1}}, id="foreign"),
    ],
)
@pytest.mark.parametrize(
    "shared_key", [None, "not a key"], ids=["usable", "unreadable"]
)
async def test_unusable_shape_is_removed(
    field: dict[str, Any],
    shared_key: str | None,
    debug_log: pytest.LogCaptureFixture,
) -> None:
    """A field no lookup can use goes, whatever the shared key is.

    The log line must not blame the shared key alone: here it was never tried.
    """

    world = make_vault_world()
    cache = await _new_cache()
    await cache.async_set_cached_value(OWNER_KEY_VERSIONS_FIELD, field)
    bundle = _bundle(world)
    if shared_key is not None:
        bundle["shared_key"] = shared_key

    await integration_init._async_save_secrets_data(cache, bundle)

    assert OWNER_KEY_VERSIONS_FIELD not in await cache.all()
    removal = [
        record.getMessage()
        for record in debug_log.records
        if "removed bundle field owner_key_versions" in record.getMessage()
    ]
    assert len(removal) == 1
    assert "the stored field is empty or malformed, or" in removal[0]
    assert "opens none of its versions" in removal[0]
    _assert_clean_log(debug_log.text, world)


@pytest.mark.asyncio
async def test_failed_parse_keeps_versions(
    monkeypatch: pytest.MonkeyPatch, debug_log: pytest.LogCaptureFixture
) -> None:
    """The parser rejects a foreign shape with ``None``; an exception is no verdict."""

    world = make_vault_world(versions=(1, 2), spot_version=2)
    cache = await _new_cache()
    await cache.async_set_cached_value(OWNER_KEY_VERSIONS_FIELD, world.bundle_field)

    def _fail(_value: object) -> None:
        raise MemoryError

    with monkeypatch.context() as patch:
        patch.setattr(get_owner_key, "from_bundle_field", _fail)
        await integration_init._async_save_secrets_data(cache, _bundle(world))

    stored = await cache.async_get_cached_value(OWNER_KEY_VERSIONS_FIELD)
    assert stored == world.bundle_field
    assert "field read or parse failed (MemoryError)" in debug_log.text
    _assert_clean_log(debug_log.text, world)


@pytest.mark.asyncio
@pytest.mark.parametrize("unreadable", [OWNER_KEY_VERSIONS_FIELD, "shared_key"])
async def test_unreadable_cache_value_keeps_versions(
    unreadable: str,
    monkeypatch: pytest.MonkeyPatch,
    debug_log: pytest.LogCaptureFixture,
) -> None:
    """A read error proves nothing about the versions, so nothing is removed."""

    old_world = make_vault_world(versions=(1, 2), spot_version=2)
    new_world = make_vault_world(versions=(1,), spot_version=1)
    cache = await _new_cache()
    await cache.async_set_cached_value(OWNER_KEY_VERSIONS_FIELD, old_world.bundle_field)
    real_get = cache.get

    async def _get(name: str) -> Any:
        if name == unreadable:
            raise OSError("store unavailable")
        return await real_get(name)

    with monkeypatch.context() as patch:
        patch.setattr(cache, "get", _get)
        await integration_init._async_save_secrets_data(cache, _bundle(new_world))

    stored = await cache.async_get_cached_value(OWNER_KEY_VERSIONS_FIELD)
    assert stored == old_world.bundle_field
    _assert_clean_log(debug_log.text, old_world, new_world)


@pytest.mark.asyncio
async def test_unreadable_shared_key_text_keeps_versions() -> None:
    """A shared key that is neither hex nor Base64 cannot judge the versions."""

    world = make_vault_world(versions=(1, 2), spot_version=2)
    cache = await _new_cache()
    await cache.async_set_cached_value(OWNER_KEY_VERSIONS_FIELD, world.bundle_field)

    await integration_init._async_save_secrets_data(
        cache, _bundle(world, shared_key="not a key")
    )

    stored = await cache.async_get_cached_value(OWNER_KEY_VERSIONS_FIELD)
    assert stored == world.bundle_field


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        pytest.param(RuntimeError("cannot schedule new futures"), id="executor"),
        pytest.param(ValueError("unsupported key"), id="value"),
    ],
)
async def test_failed_decryption_without_verdict_keeps_versions(
    error: Exception,
    monkeypatch: pytest.MonkeyPatch,
    debug_log: pytest.LogCaptureFixture,
) -> None:
    """Only ``InvalidTag`` proves a wrong key; any other failure keeps the field."""

    world = make_vault_world(versions=(1, 2), spot_version=2)
    cache = await _new_cache()
    await cache.async_set_cached_value(OWNER_KEY_VERSIONS_FIELD, world.bundle_field)

    async def _fail(*_args: Any) -> bytes:
        raise error

    with monkeypatch.context() as patch:
        patch.setattr(get_owner_key, "_run_in_executor", _fail)
        await integration_init._async_save_secrets_data(cache, _bundle(world))

    stored = await cache.async_get_cached_value(OWNER_KEY_VERSIONS_FIELD)
    assert stored == world.bundle_field
    assert f"check failed ({type(error).__name__})" in debug_log.text
    _assert_clean_log(debug_log.text, world)


@pytest.mark.asyncio
@pytest.mark.parametrize("shared_key", ["", "  ", None])
async def test_lookup_without_a_usable_shared_key_is_field_missing(
    shared_key: str | None,
) -> None:
    """Reading a missing or empty shared key raises, as the docstring says."""

    world = make_vault_world(versions=(1,), spot_version=1)
    cache = await _new_cache()
    await cache.async_set_cached_value(OWNER_KEY_VERSIONS_FIELD, world.bundle_field)
    await cache.async_set_cached_value("shared_key", shared_key)

    lookup = await async_get_vault_owner_key(cache=cache, version=1)
    assert lookup.status == "field_missing"


@pytest.mark.asyncio
async def test_shared_key_save_fails_keeps_versions_of_the_old_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The versions are checked against the key in the cache, not the bundle's."""

    old_world = make_vault_world(versions=(1, 2), spot_version=2)
    new_world = make_vault_world(versions=(1,), spot_version=1)
    cache = await _new_cache()
    await cache.async_set_cached_value("shared_key", old_world.shared_key.hex())
    await cache.async_set_cached_value(OWNER_KEY_VERSIONS_FIELD, old_world.bundle_field)
    real_set = cache.set

    async def _set(name: str, value: Any) -> None:
        if name == "shared_key":
            raise OSError("store unavailable")
        await real_set(name, value)

    with monkeypatch.context() as patch:
        patch.setattr(cache, "set", _set)
        await integration_init._async_save_secrets_data(cache, _bundle(new_world))

    stored = await cache.async_get_cached_value(OWNER_KEY_VERSIONS_FIELD)
    assert stored == old_world.bundle_field
    lookup = await async_get_vault_owner_key(cache=cache, version=2)
    assert lookup.key == old_world.owner_keys[2]


@pytest.mark.asyncio
async def test_gap_after_import_reports_a_missing_version() -> None:
    """A tracker newer than the kept versions gets the vault remedy.

    ``version_missing`` refers to the last vault read that was imported, not to
    the login run of the latest bundle.
    """

    world = make_vault_world(versions=(1, 2), spot_version=1)
    cache = await _new_cache()
    await cache.async_set_cached_value(OWNER_KEY_VERSIONS_FIELD, world.bundle_field)

    await integration_init._async_save_secrets_data(cache, _bundle(world))

    lookup = await async_get_vault_owner_key(cache=cache, version=3)
    assert (lookup.status, lookup.versions) == ("version_missing", (1, 2))
