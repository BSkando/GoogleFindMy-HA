# tests/test_owner_key_version_gap_trackers.py
"""Owner-key version gaps are kept per tracker (jleinenbach/GoogleFindMy-HA#1470)."""

from __future__ import annotations

import secrets
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

import pytest

from custom_components.googlefindmy import eid_resolver
from custom_components.googlefindmy.const import ISSUE_OWNER_KEY_VERSION_REPORT_KEY
from custom_components.googlefindmy.coordinator.helpers.stats import CryptoStatus
from custom_components.googlefindmy.eid_resolver import DeviceIdentity
from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker import (
    decrypt_locations as _dl,
)
from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2
from custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices import (
    get_owner_key as _gok,
)
from tests.helpers.owner_key_vault_fixtures import (
    VaultWorld,
    make_vault_world,
    wrap_aes_gcm,
)
from tests.helpers.polling_mixin_stub import PollingStub
from tests.test_owner_key_version_fallback import _install, _ScopedCache
from tests.test_owner_key_version_repairs import (
    _ENTRY_ID,
    _gap_error,
    _issue_id,
    _make_stub,
    _owner_key_issues,
    _Scope,
)


@pytest.fixture(autouse=True)
def _isolate_eik_cache() -> Iterator[None]:
    _dl.clear_eik_cache()
    yield
    _dl.clear_eik_cache()


def _open(version: int, device_id: str | None, mismatch: bool = False) -> None:
    _gok.record_owner_key_version_gap(
        _Scope(), version, device_id=device_id, mismatch=mismatch
    )


def _gaps() -> tuple[int, ...]:
    return _gok.open_owner_key_version_gaps(_ENTRY_ID)


def _resolved() -> tuple[int, ...]:
    return _gok.consume_resolved_owner_key_versions(_ENTRY_ID)


def _report(stub: PollingStub, version: int, device_id: str | None) -> None:
    """Open the gap and report the failure, as the decrypt path does."""
    _open(version, device_id)
    stub.note_decrypt_failure(stale=False, error=_gap_error(version), device="tag")


def _world_cache(
    monkeypatch: pytest.MonkeyPatch, *, field: bool = True
) -> tuple[VaultWorld, Any, _ScopedCache]:
    world = make_vault_world(versions=(1, 2), spot_version=1)
    spot = _install(monkeypatch, world)
    cache = _ScopedCache(_ENTRY_ID)
    world.seed_entry_cache(cache.values, world.bundle_field if field else None)
    return world, spot, cache


def _misfit(world: VaultWorld) -> Any:
    """Return a tracker of version 2 whose identity key no version-2 key opens."""
    registration = world.tracker_registration(2)
    registration.encryptedUserSecrets.encryptedIdentityKey = wrap_aes_gcm(
        secrets.token_bytes(32), secrets.token_bytes(32)
    )
    return registration


# --- register -------------------------------------------------------------------


def test_success_clears_missing_trackers_but_not_mismatched_ones() -> None:
    _open(2, "a", mismatch=True)
    _open(2, "b")
    _open(2, "c")
    _gok.record_owner_key_version_resolved(_Scope(), 2, device_id="b")
    assert _gaps() == (2,)
    assert _resolved() == ()
    _gok.record_owner_key_version_resolved(_Scope(), 2, device_id="a")
    assert _gaps() == ()
    assert _resolved() == (2,)


def test_success_without_the_key_clears_only_its_own_tracker() -> None:
    _open(2, "a")
    _open(2, "b")
    _gok.record_owner_key_version_resolved(
        _Scope(), 2, device_id="b", key_available=False
    )
    assert _gaps() == (2,)
    _gok.forget_owner_key_version_gaps(_ENTRY_ID, "a")
    assert _gaps() == ()


@pytest.mark.parametrize("version", [1, 3, None, 0])
def test_success_ends_every_gap_of_a_known_tracker(version: int | None) -> None:
    """The version it opens with, or the lack of one, does not matter."""
    _open(2, "a", mismatch=True)
    _gok.record_owner_key_version_resolved(_Scope(), version, device_id="a")
    assert _gaps() == ()
    assert _resolved() == (2,)

    # A sibling still needs version 2: the success says nothing about it.
    _open(2, "a")
    _open(2, "b")
    _gok.record_owner_key_version_resolved(_Scope(), version, device_id="a")
    assert _gaps() == (2,)
    _gok.forget_owner_key_version_gaps(_ENTRY_ID, "b")
    assert _gaps() == ()


def test_success_of_the_unknown_tracker_ends_only_its_gap_of_that_version() -> None:
    _open(2, None, mismatch=True)
    _open(3, None)
    _gok.record_owner_key_version_resolved(_Scope(), None)
    assert _gaps() == (2, 3)
    _gok.record_owner_key_version_resolved(_Scope(), 2)
    assert _gaps() == (3,)


def test_success_leaves_other_versions_open() -> None:
    _open(2, "a")
    _open(3, "b")
    _gok.record_owner_key_version_resolved(_Scope(), 2, device_id="a")
    assert _gaps() == (3,)


def test_unclassified_attempt_keeps_the_mismatch() -> None:
    """The entry into a new attempt must not turn a mismatch into a missing key."""
    _open(2, "a", mismatch=True)
    _gok.record_owner_key_version_gap(_Scope(), 2, device_id="a")
    _gok.record_owner_key_version_resolved(_Scope(), 2, device_id="b")
    assert _gaps() == (2,)


def test_reopened_version_is_no_longer_resolved() -> None:
    _open(2, "a")
    _gok.record_owner_key_version_resolved(_Scope(), 2, device_id="a")
    _open(2, "b")
    assert _resolved() == ()


def test_tracker_with_another_version_leaves_the_old_gap() -> None:
    _open(2, "a")
    _open(3, "a")
    assert _gaps() == (3,)
    assert _resolved() == (2,)


def test_unknown_tracker_keeps_gaps_of_other_versions() -> None:
    _open(2, None)
    _open(3, None)
    assert _gaps() == (2, 3)
    _gok.end_owner_key_version_gap(_Scope(), 2)
    assert _gaps() == (3,)


def test_end_gap_ignores_an_unset_version_and_an_unknown_scope() -> None:
    _gok.end_owner_key_version_gap(_Scope(), 2, device_id="a")
    _open(2, "a")
    _gok.end_owner_key_version_gap(_Scope(), 0, device_id="a")
    assert _gaps() == (2,)


@pytest.mark.parametrize("listed", ["AbC", "abc", "entry-id:ABC", " abc "])
def test_list_and_register_agree_on_the_spelling(listed: str) -> None:
    _open(2, "aBc")
    _gok.retain_owner_key_version_gaps(_ENTRY_ID, {listed})
    assert _gaps() == (2,)


def test_list_drops_missing_trackers_and_keeps_the_unknown_one() -> None:
    _open(2, "gone")
    _open(3, None)
    _gok.retain_owner_key_version_gaps(_ENTRY_ID, {"other"})
    assert _gaps() == (3,)
    _gok.forget_owner_key_version_gaps(_ENTRY_ID, "")
    assert _gaps() == (3,)


# --- decrypt path ---------------------------------------------------------------


@pytest.mark.asyncio
async def test_vault_key_that_does_not_fit_asks_for_a_report(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world, spot, cache = _world_cache(monkeypatch)
    stub = _make_stub()
    with pytest.raises(_dl.OwnerKeyVersionUnavailableError) as ei:
        await _dl.async_retrieve_identity_key(
            _misfit(world), cache=cache, device_id="a"
        )
    assert ei.value.remedy == "report"
    stub.note_decrypt_failure(stale=False, error=ei.value, device="tag")
    issue = _owner_key_issues(stub.hass)[_issue_id(2)]
    assert issue["translation_key"] == ISSUE_OWNER_KEY_VERSION_REPORT_KEY

    # A sibling that the same key fits heals neither the issue nor the status.
    await _dl.async_retrieve_identity_key(
        world.tracker_registration(2), cache=cache, device_id="b"
    )
    stub.note_background_decrypt_success()
    assert _issue_id(2) in _owner_key_issues(stub.hass)
    assert stub.crypto_status.state == CryptoStatus.OWNER_KEY_VERSION_UNAVAILABLE
    assert spot.force_refresh_calls == 0


@pytest.mark.asyncio
async def test_cached_identity_key_does_not_prove_the_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B opens from the identity-key cache while the key of N is missing."""
    world, _spot, cache = _world_cache(monkeypatch)
    registration = world.tracker_registration(2)
    monkeypatch.setattr(_dl, "flip_bits", lambda blob, _flip: blob)
    await _dl.async_retrieve_identity_key(registration, cache=cache, device_id="b")
    del cache.values["owner_key_versions"]
    _open(2, "a")
    await _dl.async_retrieve_identity_key(registration, cache=cache, device_id="b")
    assert _gaps() == (2,)


@pytest.mark.asyncio
async def test_served_version_ends_the_gap_of_a_tracker_that_still_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world, spot, cache = _world_cache(monkeypatch, field=False)
    with pytest.raises(_dl.OwnerKeyVersionUnavailableError):
        await _dl.async_retrieve_identity_key(
            world.tracker_registration(2), cache=cache, device_id="a"
        )
    assert _gaps() == (2,)
    spot.refresh_version = 2
    _gok.begin_owner_key_poll_cycle(_ENTRY_ID)
    with pytest.raises(_dl.DecryptionError) as ei:
        await _dl.async_retrieve_identity_key(
            _misfit(world), cache=cache, device_id="a"
        )
    assert not isinstance(ei.value, _dl.OwnerKeyVersionUnavailableError)
    assert _gaps() == ()


@pytest.mark.asyncio
async def test_unknown_spot_version_changes_no_gap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world, _spot, cache = _world_cache(monkeypatch)

    async def _unversioned(**_kwargs: object) -> _gok.OwnerKeyInfo:
        return _gok.OwnerKeyInfo(world.owner_keys[1], None)

    monkeypatch.setattr(_dl, "async_get_owner_key", _unversioned)
    _open(2, "a")
    with pytest.raises(_dl.DecryptionError):
        await _dl.async_retrieve_identity_key(
            world.tracker_registration(2), cache=cache, device_id="a"
        )
    assert _gaps() == (2,)


@pytest.mark.asyncio
async def test_fast_pair_tracker_is_registered_under_its_listed_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The list reads a Fast Pair id from field 5, not from field 3."""
    update = DeviceUpdate_pb2.DeviceUpdate()
    ident = update.deviceMetadata.identifierInformation
    ident.type = DeviceUpdate_pb2.IDENTIFIER_FASTPAIR
    block = DeviceUpdate_pb2.FastPairInformation()
    block.canonicIds.canonicId.add().id = "Listed-Id"
    ident.fastPairInformation = block.SerializeToString()
    world, _spot, cache = _world_cache(monkeypatch)
    registration = update.deviceMetadata.information.deviceRegistration
    registration.CopyFrom(_misfit(world))

    with pytest.raises(_dl.OwnerKeyVersionUnavailableError):
        await _dl.async_decrypt_location_response_locations(update, cache=cache)
    assert _gaps() == (2,)
    _gok.retain_owner_key_version_gaps(_ENTRY_ID, {"listed-id"})
    assert _gaps() == (2,)
    _gok.retain_owner_key_version_gaps(_ENTRY_ID, {"other"})
    assert _gaps() == ()


@pytest.mark.asyncio
async def test_tracker_that_opens_with_the_current_key_leaves_no_gap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """It states version 2, but the key of version 1 opens it: nothing is missing."""
    world, _spot, cache = _world_cache(monkeypatch)
    update = DeviceUpdate_pb2.DeviceUpdate()
    ident = update.deviceMetadata.identifierInformation
    ident.canonicIds.canonicId.add().id = "a"
    registration = update.deviceMetadata.information.deviceRegistration
    registration.CopyFrom(world.tracker_registration(2))
    registration.encryptedUserSecrets.encryptedIdentityKey = world.encrypted_eik(1)
    _open(2, "b")

    await _dl.async_decrypt_location_response_locations(update, cache=cache)
    assert _gaps() == (2,)
    _gok.forget_owner_key_version_gaps(_ENTRY_ID, "b")
    assert _gaps() == ()


@pytest.mark.parametrize(
    "message", [SimpleNamespace(), DeviceUpdate_pb2.DeviceUpdate()]
)
def test_message_without_id_names_no_tracker(message: Any) -> None:
    assert _dl._listed_canonic_id(message) is None


def test_blank_id_is_skipped() -> None:
    update = DeviceUpdate_pb2.DeviceUpdate()
    canonic_ids = update.deviceMetadata.identifierInformation.canonicIds.canonicId
    canonic_ids.add().id = ""
    assert _dl._listed_canonic_id(update) is None
    canonic_ids.add().id = "a"
    assert _dl._listed_canonic_id(update) == "a"


# --- EID resolver ---------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(("served", "still_open"), [(2, ()), (1, (2,)), (None, (2,))])
async def test_resolver_success_heals_siblings_only_with_the_key(
    monkeypatch: pytest.MonkeyPatch, served: int | None, still_open: tuple[int, ...]
) -> None:
    async def _owner_key(*_args: Any, **_kwargs: Any) -> _gok.OwnerKeyInfo:
        return _gok.OwnerKeyInfo(b"\x02" * 32, served)

    resolver = object.__new__(eid_resolver.GoogleFindMyEIDResolver)
    resolver._decryption_status = {}
    monkeypatch.setattr(
        eid_resolver.GoogleFindMyEIDResolver, "_resolve_owner_key", _owner_key
    )
    monkeypatch.setattr(eid_resolver, "decrypt_eik", lambda *_args: b"decoded")
    cache = _ScopedCache(_ENTRY_ID)
    _open(2, "can-1", mismatch=True)
    _open(2, "sibling")
    identity = DeviceIdentity(
        registry_id="reg-1",
        canonical_id="CAN-1",
        identity_key=None,
        encrypted_identity_key=b"\x01" * 32,
        owner_key_version=2,
        device_type=None,
        config_entry_id=_ENTRY_ID,
    )
    assert await resolver._try_decrypt_identity_key(identity, cache=cache) is not None
    assert _gaps() == still_open
    _gok.forget_owner_key_version_gaps(_ENTRY_ID, "sibling")
    assert _gaps() == ()


# --- coordinator ----------------------------------------------------------------


def test_removed_tracker_no_longer_blocks_the_push_heal() -> None:
    stub = _make_stub()
    _report(stub, 2, "a")
    _report(stub, 3, "gone")
    stub._forget_owner_key_version_gaps("gone")
    assert set(_owner_key_issues(stub.hass)) == {_issue_id(2)}
    assert stub.crypto_status.state == CryptoStatus.OWNER_KEY_VERSION_UNAVAILABLE

    _gok.record_owner_key_version_resolved(_Scope(), 2, device_id="a")
    stub.note_background_decrypt_success()
    assert _owner_key_issues(stub.hass) == {}
    assert stub.crypto_status.state == CryptoStatus.OK


def test_removal_alone_does_not_set_the_status_to_ok() -> None:
    stub = _make_stub()
    _report(stub, 2, "gone")
    stub._retain_owner_key_version_gaps({"other"})
    assert _owner_key_issues(stub.hass) == {}
    assert stub.crypto_status.state == CryptoStatus.OWNER_KEY_VERSION_UNAVAILABLE


def test_push_heals_after_a_cycle_consumed_the_resolved_version() -> None:
    stub = _make_stub()
    _report(stub, 2, "a")
    _gok.record_owner_key_version_resolved(_Scope(), 2, device_id="a")
    stub._delete_resolved_owner_key_version_issues()
    stub.note_background_decrypt_success()
    assert stub.crypto_status.state == CryptoStatus.OK


def _cycle_with_a_success(stub: PollingStub) -> None:
    """End a poll cycle in which only a tracker without a gap was asked."""
    stub._delete_resolved_owner_key_version_issues()
    stub._finalize_cycle_decrypt_state(
        cycle_decrypt_error=None,
        cycle_had_successful_decrypt=True,
        cycle_had_stale_key=False,
        cycle_failed=False,
        last_exception=None,
    )


def test_cycle_keeps_the_status_until_the_last_gap_ends() -> None:
    """The success of B says nothing about A, which the cycle did not ask."""
    stub = _make_stub()
    _report(stub, 2, "a")
    before = stub._last_decrypt_error
    assert before is not None
    stub._consecutive_decrypt_failures = 1

    _cycle_with_a_success(stub)
    assert stub.crypto_status.state == CryptoStatus.OWNER_KEY_VERSION_UNAVAILABLE
    assert stub._last_decrypt_error == before
    assert set(_owner_key_issues(stub.hass)) == {_issue_id(2)}
    assert stub._consecutive_decrypt_failures == 0

    _gok.record_owner_key_version_resolved(_Scope(), 2, device_id="a")
    _cycle_with_a_success(stub)
    assert stub.crypto_status.state == CryptoStatus.OK
    assert stub._last_decrypt_error is None
    assert _owner_key_issues(stub.hass) == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("version", [1, 3, None])
async def test_resolver_success_with_another_version_lets_the_cycle_heal(
    monkeypatch: pytest.MonkeyPatch, version: int | None
) -> None:
    """A needed version 2, then opens with another one: its old gap must end."""

    async def _owner_key(*_args: Any, **_kwargs: Any) -> _gok.OwnerKeyInfo:
        return _gok.OwnerKeyInfo(b"\x02" * 32, version or 1)

    resolver = object.__new__(eid_resolver.GoogleFindMyEIDResolver)
    resolver._decryption_status = {}
    monkeypatch.setattr(
        eid_resolver.GoogleFindMyEIDResolver, "_resolve_owner_key", _owner_key
    )
    monkeypatch.setattr(eid_resolver, "decrypt_eik", lambda *_args: b"decoded")
    stub = _make_stub()
    _report(stub, 2, "a")
    identity = DeviceIdentity(
        registry_id="reg-1",
        canonical_id="a",
        identity_key=None,
        encrypted_identity_key=b"\x01" * 32,
        owner_key_version=version,
        device_type=None,
        config_entry_id=_ENTRY_ID,
    )
    cache = _ScopedCache(_ENTRY_ID)
    assert await resolver._try_decrypt_identity_key(identity, cache=cache) is not None
    _cycle_with_a_success(stub)
    assert stub.crypto_status.state == CryptoStatus.OK
    assert _owner_key_issues(stub.hass) == {}


@pytest.mark.parametrize(
    "status",
    [
        CryptoStatus.SHARED_KEY_INVALID,
        CryptoStatus.SHARED_KEY_MISSING,
        CryptoStatus.TRACKER_KEY_OUTDATED,
        CryptoStatus.UNKNOWN,
    ],
)
def test_cycle_heals_any_other_status_while_a_gap_is_open(status: str) -> None:
    """An open gap must not hold a failure that the success refutes."""
    stub = _make_stub()
    _open(2, "a")
    stub._set_crypto_status(status)
    stub._last_decrypt_error = "SharedKeyMismatchError: test"

    _cycle_with_a_success(stub)
    assert stub.crypto_status.state == CryptoStatus.OK
    assert stub._last_decrypt_error is None
    assert _gaps() == (2,)


def test_failure_for_another_version_retires_the_old_issue() -> None:
    stub = _make_stub()
    _report(stub, 2, "a")
    _report(stub, 3, "a")
    assert set(_owner_key_issues(stub.hass)) == {_issue_id(3)}


def test_cleanup_without_config_entry_touches_nothing() -> None:
    stub = _make_stub()
    stub.config_entry = None
    _open(2, "a")
    stub._forget_owner_key_version_gaps("a")
    stub._retain_owner_key_version_gaps({"other"})
    assert _gaps() == (2,)
