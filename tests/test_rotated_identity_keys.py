# tests/test_rotated_identity_keys.py
"""Rotated identity keys (``keyRotationInformation``) as key candidates.

A tracker whose identity key Google rotated keeps the key from pairing in
``encryptedUserSecrets`` and lists the new key in ``keyRotationInformation``,
encrypted under SHA-256 of the key before it (the scheme leonboe1/Spot
implements). The decrypt path follows that chain and puts the newest rotated
key in front of the key from pairing unless the stored derived keys
contradict it; the key check reports whether the stored derived keys belong
to a rotated key. All key bytes here are arbitrary test values.
"""

from __future__ import annotations

import hashlib
import json
import logging
import threading
from collections.abc import Sequence
from types import SimpleNamespace
from typing import Any

import pytest

from custom_components.googlefindmy.FMDNCrypto import foreign_tracker_cryptor as cryptor
from custom_components.googlefindmy.FMDNCrypto.eid_generator import (
    EidVariant,
    derive_component_key,
    generate_eid_variant,
)
from custom_components.googlefindmy.FMDNCrypto.foreign_tracker_cryptor import (
    SECP160R1_FOREIGN_READINGS,
    ForeignDecryptResult,
)
from custom_components.googlefindmy.FMDNCrypto.mcu_utils import flip_bits
from custom_components.googlefindmy.FMDNCrypto.sha import calculate_truncated_sha256
from custom_components.googlefindmy.key_check import (
    async_check_device_keys,
    fingerprint,
    registration_report,
)
from custom_components.googlefindmy.KeyBackup.cloud_key_decryptor import (
    decrypt_eik,
    encrypt_aes_gcm,
)
from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker import (
    decrypt_locations,
)
from custom_components.googlefindmy.ProtoDecoders import Common_pb2, DeviceUpdate_pb2
from tests.test_decrypt_locations import _add_report, _valid_location_bytes

PAIRED_KEY = bytes(range(32))
ROTATED_KEY = bytes(range(64, 96))
SECOND_ROTATED_KEY = bytes(range(128, 160))
UNRELATED_KEY = b"\x5a" * 32
# A 32-byte candidate that opens nothing: what pairing hands out first when a
# 48-byte blob "decrypts" under the wrong key source or bit order.
NOISE_KEY = b"\x77" * 32
CANONICAL_ID = "account:device-1"
DEVICE_NAME = "a test tracker"
_LATITUDE_E7 = 491_234_567

# 2026-12-05 and 2026-12-07 00:00:00 UTC.
DAY_ONE = 1_796_428_800
DAY_THREE = 1_796_601_600


def _wrap(new_key: bytes, previous_key: bytes) -> bytes:
    """Encrypt ``new_key`` the way a rotation stores it: under SHA-256(previous)."""
    return encrypt_aes_gcm(hashlib.sha256(previous_key).digest(), new_key)


def _rotation(*entries: tuple[bytes, int]) -> bytes:
    rotation = DeviceUpdate_pb2.DeviceRegistration.KeyRotationInformation()
    for encrypted, created in entries:
        entry = rotation.rotatedEIKs.add()
        entry.encryptedEIK = encrypted
        if created:
            entry.creationDate.seconds = created
    return rotation.SerializeToString()


def _registration(*entries: tuple[bytes, int], derived_from: bytes) -> Any:
    registration = DeviceUpdate_pb2.DeviceRegistration()
    registration.encryptedUserSecrets.encryptedIdentityKey = b"\xa1" * 60
    registration.encryptedUserSecrets.ownerKeyVersion = 1
    registration.recoveryKey = calculate_truncated_sha256(derived_from, 0x01)
    registration.ringKey = calculate_truncated_sha256(derived_from, 0x02)
    registration.unwantedTrackingKey = calculate_truncated_sha256(derived_from, 0x03)
    if entries:
        registration.keyRotationInformation = _rotation(*entries)
    return registration


# --- reading and decrypting the field ---


def test_an_absent_empty_or_unparsable_field_yields_no_rotated_key() -> None:
    registration = DeviceUpdate_pb2.DeviceRegistration()
    assert decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY]) == {}
    assert decrypt_locations.rotated_identity_keys(None, [PAIRED_KEY]) == {}
    registration.keyRotationInformation = b""
    assert decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY]) == {}
    registration.keyRotationInformation = b"\xff\xff\xff"
    assert decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY]) == {}


def test_an_entry_without_an_encrypted_key_is_skipped_and_the_chain_followed() -> None:
    later = _wrap(SECOND_ROTATED_KEY, ROTATED_KEY)
    earlier = _wrap(ROTATED_KEY, PAIRED_KEY)
    registration = _registration(
        (later, DAY_THREE), (b"", DAY_ONE), (earlier, DAY_ONE), derived_from=PAIRED_KEY
    )
    keys = decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY])
    assert list(keys.items()) == [
        (earlier, ROTATED_KEY),
        (later, SECOND_ROTATED_KEY),
    ]


def test_one_rotation_decrypts_under_the_hash_of_the_paired_key() -> None:
    encrypted = _wrap(ROTATED_KEY, PAIRED_KEY)
    registration = _registration((encrypted, DAY_ONE), derived_from=ROTATED_KEY)

    assert decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY]) == {
        encrypted: ROTATED_KEY
    }


def test_two_rotations_are_followed_along_the_chain_in_date_order() -> None:
    first = _wrap(ROTATED_KEY, PAIRED_KEY)
    second = _wrap(SECOND_ROTATED_KEY, ROTATED_KEY)
    # Listed newest first: the chain still runs oldest first.
    registration = _registration(
        (second, DAY_THREE), (first, DAY_ONE), derived_from=SECOND_ROTATED_KEY
    )

    keys = decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY])

    assert list(keys.values()) == [ROTATED_KEY, SECOND_ROTATED_KEY]


def test_a_chain_from_another_key_or_under_the_bare_key_yields_nothing() -> None:
    under_bare_key = encrypt_aes_gcm(PAIRED_KEY, ROTATED_KEY)
    registration = _registration(
        (_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE), derived_from=ROTATED_KEY
    )
    assert decrypt_locations.rotated_identity_keys(registration, [UNRELATED_KEY]) == {}
    assert (
        decrypt_locations.rotated_identity_keys(
            _registration((under_bare_key, DAY_ONE), derived_from=ROTATED_KEY),
            [PAIRED_KEY],
        )
        == {}
    )
    # A start key of another length is no identity key and is skipped.
    assert decrypt_locations.rotated_identity_keys(registration, [b"\x01" * 60]) == {}


def test_a_48_byte_entry_is_no_rotated_key() -> None:
    """Only the authenticated GCM form counts.

    ``decrypt_eik`` reads 48 bytes as AES-CBC without a tag, which yields 32
    bytes under any key; such an entry must not become a candidate.
    """
    unauthenticated = b"\x33" * 48
    assert len(decrypt_eik(hashlib.sha256(PAIRED_KEY).digest(), unauthenticated)) == 32
    first = _wrap(ROTATED_KEY, PAIRED_KEY)
    registration = _registration(
        (unauthenticated, DAY_ONE), (first, DAY_THREE), derived_from=ROTATED_KEY
    )

    assert decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY]) == {
        first: ROTATED_KEY
    }


def test_an_entry_that_opens_under_no_key_does_not_end_the_chain() -> None:
    first = _wrap(ROTATED_KEY, PAIRED_KEY)
    junk = _wrap(b"\x77" * 32, UNRELATED_KEY)
    second = _wrap(SECOND_ROTATED_KEY, ROTATED_KEY)
    registration = _registration(
        (first, DAY_ONE),
        (junk, DAY_ONE + 86_400),
        (second, DAY_THREE),
        derived_from=SECOND_ROTATED_KEY,
    )

    keys = decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY])

    assert keys == {first: ROTATED_KEY, second: SECOND_ROTATED_KEY}
    assert list(keys.values()) == [ROTATED_KEY, SECOND_ROTATED_KEY]


def test_a_newest_entry_without_a_date_is_found_and_stays_newest() -> None:
    first = _wrap(ROTATED_KEY, PAIRED_KEY)
    second = _wrap(SECOND_ROTATED_KEY, ROTATED_KEY)
    # No creationDate reads as 0, which sorts before every dated entry.
    registration = _registration(
        (first, DAY_ONE), (second, 0), derived_from=SECOND_ROTATED_KEY
    )

    keys = decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY])

    assert list(keys.values()) == [ROTATED_KEY, SECOND_ROTATED_KEY]


def test_equal_dates_listed_newest_first_keep_the_chain_order() -> None:
    first = _wrap(ROTATED_KEY, PAIRED_KEY)
    second = _wrap(SECOND_ROTATED_KEY, ROTATED_KEY)
    registration = _registration(
        (second, DAY_ONE), (first, DAY_ONE), derived_from=SECOND_ROTATED_KEY
    )

    keys = decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY])

    assert list(keys.values()) == [ROTATED_KEY, SECOND_ROTATED_KEY]


def test_a_rotated_key_that_is_already_a_candidate_is_listed_once() -> None:
    """A rotated key handed in as a candidate is still mapped, not re-tried.

    Once a rotation is complete Google carries the rotated key as the regular
    identity key; a registration that still lists the rotation then opens an
    entry to a key the caller already knows.
    """
    encrypted = _wrap(ROTATED_KEY, PAIRED_KEY)
    registration = _registration((encrypted, DAY_ONE), derived_from=ROTATED_KEY)

    keys = decrypt_locations.rotated_identity_keys(
        registration, [PAIRED_KEY, ROTATED_KEY]
    )

    assert keys == {encrypted: ROTATED_KEY}


def test_the_chain_starts_from_whichever_candidate_opens_it() -> None:
    encrypted = _wrap(ROTATED_KEY, PAIRED_KEY)
    registration = _registration((encrypted, DAY_ONE), derived_from=ROTATED_KEY)

    keys = decrypt_locations.rotated_identity_keys(
        registration, [UNRELATED_KEY, PAIRED_KEY]
    )

    assert keys == {encrypted: ROTATED_KEY}


# --- the decrypt path ---


def _update_with_own_report(
    key: bytes | None,
    *,
    rotation: bytes | None,
    derived_from: bytes | None = None,
    network_key: bytes | None = None,
    network_keys: Sequence[bytes] = (),
) -> Any:
    """Build a DeviceUpdate with one own report sealed with ``key``.

    ``key=None`` leaves the response without a report, as a sound action
    acknowledgement or a metadata-only push carries none. ``derived_from``
    stores the derived keys of that identity key in the registration.
    ``network_key`` adds an own network report sealed with that key, which the
    decrypt path handles before the recent report; ``network_keys`` adds one
    per key, in that order, after it.
    """
    update = DeviceUpdate_pb2.DeviceUpdate()
    update.deviceMetadata.userDefinedDeviceName = DEVICE_NAME
    update.deviceMetadata.identifierInformation.canonicIds.canonicId.add().id = (
        "device-1"
    )
    registration = update.deviceMetadata.information.deviceRegistration
    # 32 bytes: the 60-byte early unwrap of the paired key stays out of the run.
    registration.encryptedUserSecrets.encryptedIdentityKey = b"\x11" * 32
    if rotation is not None:
        registration.keyRotationInformation = rotation
    if derived_from is not None:
        registration.recoveryKey = calculate_truncated_sha256(derived_from, 0x01)
        registration.ringKey = calculate_truncated_sha256(derived_from, 0x02)
        registration.unwantedTrackingKey = calculate_truncated_sha256(
            derived_from, 0x03
        )
    if key is None:
        return update
    reports = update.deviceMetadata.information.locationInformation.reports
    recent = reports.recentLocationAndNetworkLocations
    for sealing_key in (
        *(() if network_key is None else (network_key,)),
        *network_keys,
    ):
        _seal_own_report(recent.networkLocations.add(), sealing_key)
        recent.networkLocationTimestamps.add().seconds = 1_700_000_100
    recent.recentLocationTimestamp.seconds = 1_700_000_000
    _seal_own_report(recent.recentLocation, key)
    return update


def _seal_own_report(location: Any, key: bytes) -> None:
    """Fill ``location`` with an own report sealed with ``key``."""
    location.status = Common_pb2.Status.LAST_KNOWN
    location.geoLocation.accuracy = 5.0
    plaintext = DeviceUpdate_pb2.Location()
    plaintext.latitude = _LATITUDE_E7
    plaintext.longitude = 108_765_432
    report = location.geoLocation.encryptedReport
    report.publicKeyRandom = b""  # empty -> own report
    report.encryptedLocation = encrypt_aes_gcm(
        hashlib.sha256(key).digest(), plaintext.SerializeToString()
    )
    report.isOwnReport = True


def _patch_paired_key(
    monkeypatch: pytest.MonkeyPatch, candidates: Sequence[bytes] = (PAIRED_KEY,)
) -> list[bytes]:
    """Hand out ``candidates`` (the paired key alone by default) as the
    retrieved identity key candidates; record the keys AES is tried with."""
    tried: list[bytes] = []
    real_offload = decrypt_locations._offload_decrypt_aes

    async def fake_retrieve(*_args: object, **_kwargs: object) -> list[bytes]:
        return list(candidates)

    async def spy_offload(identity_key: bytes, encrypted: bytes) -> bytes:
        tried.append(bytes(identity_key))
        return await real_offload(identity_key, encrypted)

    monkeypatch.setattr(decrypt_locations, "async_retrieve_identity_key", fake_retrieve)
    monkeypatch.setattr(decrypt_locations, "_offload_decrypt_aes", spy_offload)
    return tried


async def _decrypt(update: Any) -> list[dict[str, Any]]:
    return await decrypt_locations.async_decrypt_location_response_locations(
        update, cache=object()
    )


@pytest.mark.asyncio
async def test_an_own_report_sealed_with_the_rotated_key_is_decrypted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tried = _patch_paired_key(monkeypatch)
    rotation = _rotation((_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE))

    result = await _decrypt(_update_with_own_report(ROTATED_KEY, rotation=rotation))

    # The newest rotated key leads, so it opens the report at once.
    assert tried == [ROTATED_KEY]
    assert len(result) == 1
    assert result[0]["latitude"] == pytest.approx(_LATITUDE_E7 / 1e7)
    # Both reach the candidates the Bluetooth matching derives EIDs from.
    assert result[0]["identity_key"] == ROTATED_KEY
    assert result[0]["identity_key_candidates"] == [ROTATED_KEY, PAIRED_KEY]


@pytest.mark.asyncio
async def test_a_response_without_a_report_names_the_same_identity_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The identity key must not flip between responses of one device.

    The coordinator treats every change of ``identity_key`` as a new identity
    (resolver refresh, offset reset), so a sound action acknowledgement or a
    metadata-only response has to name the key a report response names.
    """
    _patch_paired_key(monkeypatch)
    rotation = _rotation((_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE))

    with_report = await _decrypt(
        _update_with_own_report(ROTATED_KEY, rotation=rotation)
    )
    (without_report,) = await _decrypt(_update_with_own_report(None, rotation=rotation))

    assert without_report["metadata_only"] is True
    assert without_report["identity_key"] == with_report[0]["identity_key"]
    assert without_report["identity_key"] == ROTATED_KEY
    assert without_report["identity_key_candidates"] == [ROTATED_KEY, PAIRED_KEY]


@pytest.mark.asyncio
async def test_stored_derived_keys_of_the_paired_key_keep_it_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tried = _patch_paired_key(monkeypatch)
    rotation = _rotation((_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE))

    result = await _decrypt(
        _update_with_own_report(PAIRED_KEY, rotation=rotation, derived_from=PAIRED_KEY)
    )
    (without_report,) = await _decrypt(
        _update_with_own_report(None, rotation=rotation, derived_from=PAIRED_KEY)
    )

    assert tried == [PAIRED_KEY]
    assert result[0]["identity_key"] == PAIRED_KEY
    assert result[0]["identity_key_candidates"] == [PAIRED_KEY, ROTATED_KEY]
    assert without_report["identity_key"] == PAIRED_KEY


@pytest.mark.asyncio
async def test_stored_derived_keys_of_the_rotated_key_put_it_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tried = _patch_paired_key(monkeypatch)
    rotation = _rotation((_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE))

    result = await _decrypt(
        _update_with_own_report(
            ROTATED_KEY, rotation=rotation, derived_from=ROTATED_KEY
        )
    )

    assert tried == [ROTATED_KEY]
    assert result[0]["identity_key_candidates"] == [ROTATED_KEY, PAIRED_KEY]


@pytest.mark.asyncio
async def test_a_tracker_still_on_the_paired_key_keeps_decrypting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without stored derived keys nothing contradicts the rotated key.

    The paired key stays a candidate, so a report sealed with it still opens,
    one attempt later. The identity key stays the registration's choice, as
    in a response without a report.
    """
    tried = _patch_paired_key(monkeypatch)
    rotation = _rotation((_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE))

    result = await _decrypt(_update_with_own_report(PAIRED_KEY, rotation=rotation))

    assert tried == [ROTATED_KEY, PAIRED_KEY]
    assert len(result) == 1
    assert result[0]["identity_key"] == ROTATED_KEY
    assert result[0]["identity_key_candidates"] == [ROTATED_KEY, PAIRED_KEY]


@pytest.mark.asyncio
async def test_reports_under_both_keys_keep_the_registration_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A response with reports under both keys names the registration's key.

    A report sealed with the rotated key followed by an older one sealed with
    the paired key opens with both, the second after the paired key moved up
    in the order of tries; the identity key and the candidate order stay what
    a response without a report names, so the coordinator sees no identity
    change between the two.
    """
    tried = _patch_paired_key(monkeypatch)
    rotation = _rotation((_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE))

    result = await _decrypt(
        _update_with_own_report(PAIRED_KEY, rotation=rotation, network_key=ROTATED_KEY)
    )
    (without_report,) = await _decrypt(_update_with_own_report(None, rotation=rotation))

    assert tried[0] == ROTATED_KEY
    assert tried[-1] == PAIRED_KEY
    assert len(result) == 2
    for record in result:
        assert record["identity_key"] == without_report["identity_key"] == ROTATED_KEY
        assert record["identity_key_candidates"] == [ROTATED_KEY, PAIRED_KEY]


@pytest.mark.asyncio
async def test_a_foreign_report_under_the_paired_key_keeps_the_registration_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The foreign path keeps the registration's identity key as the own path does.

    Two foreign reports open under the paired key, the second of them because
    the first moved the paired key up in the order of tries; the identity key
    and the candidate order stay the registration's.
    """
    _patch_paired_key(monkeypatch)
    rotation = _rotation((_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE))
    orders: list[list[bytes]] = []
    plaintext = DeviceUpdate_pb2.Location()
    plaintext.latitude = _LATITUDE_E7
    plaintext.longitude = 108_765_432

    async def fake_foreign(
        identity_keys: list[bytes], *_args: object
    ) -> ForeignDecryptResult:
        orders.append([bytes(key) for key in identity_keys[:2]])
        return ForeignDecryptResult(
            plaintext.SerializeToString(),
            identity_keys.index(PAIRED_KEY),
            SECP160R1_FOREIGN_READINGS[0],
        )

    monkeypatch.setattr(decrypt_locations, "_offload_decrypt_foreign", fake_foreign)
    update = _update_with_own_report(None, rotation=rotation)
    recent = (
        update.deviceMetadata.information.locationInformation.reports
    ).recentLocationAndNetworkLocations
    for offset, location in enumerate(
        (recent.networkLocations.add(), recent.recentLocation)
    ):
        location.status = Common_pb2.Status.LAST_KNOWN
        location.geoLocation.accuracy = 5.0
        report = location.geoLocation.encryptedReport
        report.publicKeyRandom = b"\x20" * 20
        report.encryptedLocation = b"foreign"
        report.isOwnReport = False
        if offset == 0:
            recent.networkLocationTimestamps.add().seconds = 1_700_000_100
    recent.recentLocationTimestamp.seconds = 1_700_000_000

    result = await _decrypt(update)

    assert orders == [[ROTATED_KEY, PAIRED_KEY], [PAIRED_KEY, ROTATED_KEY]]
    assert len(result) == 2
    for record in result:
        assert record["identity_key"] == ROTATED_KEY
        assert record["identity_key_candidates"] == [ROTATED_KEY, PAIRED_KEY]


@pytest.mark.asyncio
async def test_only_the_newest_of_several_rotated_keys_leads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_paired_key(monkeypatch)
    rotation = _rotation(
        (_wrap(SECOND_ROTATED_KEY, ROTATED_KEY), DAY_THREE),
        (_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE),
    )

    (result,) = await _decrypt(_update_with_own_report(None, rotation=rotation))

    assert result["identity_key_candidates"] == [
        SECOND_ROTATED_KEY,
        PAIRED_KEY,
        ROTATED_KEY,
    ]


@pytest.mark.asyncio
async def test_a_rotation_that_does_not_decrypt_changes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tried = _patch_paired_key(monkeypatch)
    rotation = _rotation((_wrap(ROTATED_KEY, UNRELATED_KEY), DAY_ONE))

    with pytest.raises(decrypt_locations.OwnReportIdentityMismatchError):
        await _decrypt(_update_with_own_report(ROTATED_KEY, rotation=rotation))

    assert tried == [PAIRED_KEY]


@pytest.mark.asyncio
async def test_the_chain_runs_in_a_worker_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_paired_key(monkeypatch)
    threads: list[threading.Thread] = []
    real = decrypt_locations.rotated_identity_keys

    def spy(*args: Any) -> dict[bytes, bytes]:
        threads.append(threading.current_thread())
        return real(*args)

    monkeypatch.setattr(decrypt_locations, "rotated_identity_keys", spy)
    rotation = _rotation((_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE))

    await _decrypt(_update_with_own_report(ROTATED_KEY, rotation=rotation))

    assert len(threads) == 1
    assert threads[0] is not threading.main_thread()


@pytest.mark.asyncio
async def test_the_debug_record_names_the_device_and_no_key(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _patch_paired_key(monkeypatch)
    rotation = _rotation((_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE))

    with caplog.at_level(logging.DEBUG, logger=decrypt_locations.__name__):
        await _decrypt(_update_with_own_report(ROTATED_KEY, rotation=rotation))

    (record,) = [
        r for r in caplog.records if "rotated identity key candidate" in r.message
    ]
    assert record.levelno == logging.DEBUG
    assert DEVICE_NAME in record.message
    assert "newest first: True" in record.message
    for value in (PAIRED_KEY, ROTATED_KEY):
        assert value.hex() not in caplog.text
        assert repr(value) not in caplog.text


@pytest.mark.asyncio
async def test_a_failing_rotation_lookup_does_not_cost_the_paired_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tried = _patch_paired_key(monkeypatch)

    def broken(*_args: object, **_kwargs: object) -> dict[bytes, bytes]:
        raise RuntimeError("unexpected")

    monkeypatch.setattr(decrypt_locations, "rotated_identity_keys", broken)
    rotation = _rotation((_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE))

    result = await decrypt_locations.async_decrypt_location_response_locations(
        _update_with_own_report(PAIRED_KEY, rotation=rotation), cache=object()
    )

    assert tried == [PAIRED_KEY]
    assert result[0]["identity_key_candidates"] == [PAIRED_KEY]


# --- the order of tries within one response ---


@pytest.mark.asyncio
async def test_a_report_after_the_moved_up_key_tries_it_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The key that opened a report is tried first for the reports after it.

    Network reports come before the recent report. The second network report
    opens under the paired key after the rotated key failed; the recent
    report, sealed with the paired key too, then opens at the first try. The
    identity key and the candidates stay the registration's.
    """
    tried = _patch_paired_key(monkeypatch)
    rotation = _rotation((_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE))

    result = await _decrypt(
        _update_with_own_report(
            PAIRED_KEY, rotation=rotation, network_keys=(ROTATED_KEY, PAIRED_KEY)
        )
    )

    assert tried == [ROTATED_KEY, ROTATED_KEY, PAIRED_KEY, PAIRED_KEY]
    assert len(result) == 3
    for record in result:
        assert record["identity_key"] == ROTATED_KEY
        assert record["identity_key_candidates"] == [ROTATED_KEY, PAIRED_KEY]


@pytest.mark.asyncio
async def test_a_report_under_the_rotated_key_keeps_a_contradicted_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stored derived keys of the paired key put the rotated key behind it.

    A report sealed with the rotated key, handled last, opens one try later
    and leaves the identity key on the paired key, as a response without a
    report names it.
    """
    tried = _patch_paired_key(monkeypatch)
    rotation = _rotation((_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE))

    result = await _decrypt(
        _update_with_own_report(
            ROTATED_KEY,
            rotation=rotation,
            derived_from=PAIRED_KEY,
            network_key=PAIRED_KEY,
        )
    )
    (without_report,) = await _decrypt(
        _update_with_own_report(None, rotation=rotation, derived_from=PAIRED_KEY)
    )

    assert tried == [PAIRED_KEY, PAIRED_KEY, ROTATED_KEY]
    assert len(result) == 2
    for record in result:
        assert record["identity_key"] == without_report["identity_key"] == PAIRED_KEY
        assert record["identity_key_candidates"] == [PAIRED_KEY, ROTATED_KEY]
        assert without_report["identity_key_candidates"] == [PAIRED_KEY, ROTATED_KEY]


# --- foreign reports ---

_FOREIGN_NOW = 1_700_000_200
_FOREIGN_COUNTER = 5 * 1024


def _add_foreign_report(update: Any, identity_key: bytes) -> None:
    """Append a crowdsourced report encrypted to the EID of ``identity_key``."""
    eid = generate_eid_variant(
        identity_key, _FOREIGN_COUNTER, EidVariant.LEGACY_SECP160R1_X20_BE
    )
    encrypted, public_key_random = cryptor.encrypt(
        _valid_location_bytes(), b"\x03" * 32, eid
    )
    _add_report(
        update,
        public_key_random=public_key_random,
        encrypted_location=encrypted,
        is_own_report=False,
        base_now=_FOREIGN_NOW,
    )
    recent = update.deviceMetadata.information.locationInformation.reports
    recent.recentLocationAndNetworkLocations.networkLocations[
        -1
    ].geoLocation.deviceTimeOffset = _FOREIGN_COUNTER


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["paired key", "component key", "after own report"])
async def test_a_real_foreign_report_under_the_paired_key_keeps_the_identity_key(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, case: str
) -> None:
    """A crowdsourced report under the paired key does not change the identity key.

    Unlike the test above, the report is encrypted for real, so the candidate
    index comes from the actual EID search. It opens under the paired key
    itself, under a per-component key derived from it, or after an own report
    opened under the rotated key; each time the paired key only moves up in
    the order of tries.
    """
    _patch_paired_key(monkeypatch)
    monkeypatch.setattr(decrypt_locations.time, "time", lambda: _FOREIGN_NOW)
    monkeypatch.setattr(decrypt_locations, "is_mcu_tracker", lambda *_a: False)
    rotation = _rotation((_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE))
    update = _update_with_own_report(None, rotation=rotation)
    if case == "component key":
        registration = update.deviceMetadata.information.deviceRegistration
        registration.capabilities = DeviceUpdate_pb2.DeviceCapabilities(
            trackableComponents=3
        ).SerializeToString()
        _add_foreign_report(update, derive_component_key(PAIRED_KEY, 2))
    else:
        if case == "after own report":
            recent = update.deviceMetadata.information.locationInformation.reports
            reports = recent.recentLocationAndNetworkLocations
            _seal_own_report(reports.networkLocations.add(), ROTATED_KEY)
            reports.networkLocationTimestamps.add().seconds = _FOREIGN_NOW - 20
        _add_foreign_report(update, PAIRED_KEY)

    with caplog.at_level(logging.DEBUG, logger=decrypt_locations.__name__):
        result = await _decrypt(update)

    records = [r for r in result if decrypt_locations.is_real_location_record(r)]
    assert len(records) == (2 if case == "after own report" else 1)
    for record in records:
        assert record["identity_key"] == ROTATED_KEY
        assert record["identity_key_candidates"] == [ROTATED_KEY, PAIRED_KEY]
    assert (
        "Foreign decryption succeeded with identity key candidate (index=1); "
        "identity key kept in registration order"
    ) in caplog.text
    assert "alternate identity key candidate" not in caplog.text


# --- a contradicted registration with several pairing candidates ---


@pytest.mark.asyncio
async def test_a_contradicted_registration_names_the_pairing_candidate_its_derived_keys_confirm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The stored derived keys pick the pairing candidate that leads.

    Pairing hands out a noise candidate first and the paired key second. The
    stored derived keys belong to the paired key and contradict the rotated
    key, so the paired key leads, with and without a report.
    """
    tried = _patch_paired_key(monkeypatch, (NOISE_KEY, PAIRED_KEY))
    rotation = _rotation((_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE))

    result = await _decrypt(
        _update_with_own_report(PAIRED_KEY, rotation=rotation, derived_from=PAIRED_KEY)
    )
    (without_report,) = await _decrypt(
        _update_with_own_report(None, rotation=rotation, derived_from=PAIRED_KEY)
    )

    assert tried == [PAIRED_KEY]
    expected = [PAIRED_KEY, NOISE_KEY, ROTATED_KEY]
    for record in (*result, without_report):
        assert record["identity_key"] == PAIRED_KEY
        assert record["identity_key_candidates"] == expected


def test_a_registration_that_confirms_no_candidate_keeps_the_pairing_order() -> None:
    registration = _registration(derived_from=UNRELATED_KEY)

    ordered, rotated_first = decrypt_locations.with_rotated_identity_keys(
        registration, [NOISE_KEY, PAIRED_KEY], [ROTATED_KEY]
    )

    assert ordered == [NOISE_KEY, PAIRED_KEY, ROTATED_KEY]
    assert rotated_first is False


# --- edges of the chain ---


def test_an_authentic_entry_of_another_length_is_no_rotated_key() -> None:
    """An entry that opens under the chain but holds no 32-byte key is skipped.

    The opener returns whatever authenticates, so the 60-byte length check is
    what keeps a 31- or 48-byte plaintext out of the identity key candidates.
    """
    short = _wrap(b"\x31" * 31, PAIRED_KEY)
    long = _wrap(b"\x48" * 48, PAIRED_KEY)
    first = _wrap(ROTATED_KEY, PAIRED_KEY)
    registration = _registration(
        (short, DAY_ONE), (long, DAY_ONE), (first, DAY_THREE), derived_from=ROTATED_KEY
    )

    assert decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY]) == {
        first: ROTATED_KEY
    }


def test_two_entries_with_the_same_key_add_it_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two entries sealing one key (another IV) yield one candidate.

    An entry that opens under no key keeps the chain going for one more
    round, so a key learned twice would be tried twice as a previous key.
    """
    first = _wrap(ROTATED_KEY, PAIRED_KEY)
    second = _wrap(ROTATED_KEY, PAIRED_KEY)
    assert first != second
    unopenable = _wrap(ROTATED_KEY, UNRELATED_KEY)
    registration = _registration(
        (first, DAY_ONE),
        (second, DAY_THREE),
        (unopenable, DAY_THREE),
        derived_from=ROTATED_KEY,
    )
    attempts: list[bytes] = []
    real_opener = decrypt_locations._decrypt_rotated_identity_key

    def counting_opener(previous_key: bytes, encrypted: bytes) -> bytes | None:
        attempts.append(previous_key)
        return real_opener(previous_key, encrypted)

    monkeypatch.setattr(
        decrypt_locations, "_decrypt_rotated_identity_key", counting_opener
    )

    keys = decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY])
    ordered, rotated_first = decrypt_locations.with_rotated_identity_keys(
        registration, [PAIRED_KEY], list(keys.values())
    )

    assert keys == {first: ROTATED_KEY, second: ROTATED_KEY}
    # Round one: three entries under the paired key; round two: the entry
    # that did not open, once under the one new key.
    assert attempts == [PAIRED_KEY, PAIRED_KEY, PAIRED_KEY, ROTATED_KEY]
    assert ordered == [ROTATED_KEY, PAIRED_KEY]
    assert rotated_first is True


# --- the limit on rotation entries ---


def _chain(length: int) -> list[tuple[bytes, bytes]]:
    """``(encrypted, key)`` of ``length`` rotations, oldest first.

    The first key is sealed under the paired key, every later one under the
    key before it, so the whole chain opens from ``PAIRED_KEY``.
    """
    links: list[tuple[bytes, bytes]] = []
    previous = PAIRED_KEY
    for step in range(length):
        key = hashlib.sha256(b"rotation" + step.to_bytes(2, "big")).digest()
        links.append((_wrap(key, previous), key))
        previous = key
    return links


def _chain_rotation(links: list[tuple[bytes, bytes]], *extra: bytes) -> bytes:
    """A rotation field listing ``links`` one day apart, then ``extra`` entries."""
    dated = [
        (encrypted, DAY_ONE + step * 86_400)
        for step, (encrypted, _key) in enumerate(links)
    ]
    return _rotation(*dated, *((entry, DAY_THREE) for entry in extra))


def test_a_chain_at_the_limit_is_followed() -> None:
    links = _chain(32)
    registration = _registration(derived_from=links[-1][1])
    registration.keyRotationInformation = _chain_rotation(links)

    keys = decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY])

    assert list(keys.items()) == links
    assert list(keys.values())[-1] == links[-1][1]


def test_an_empty_entry_does_not_count_towards_the_limit() -> None:
    """Entries without an encrypted key are dropped before the limit is counted.

    ``docs/FMDN.md`` S6.4: "empty entries are dropped before counting". A full
    chain of 32 links plus one empty entry lists 33 entries but only 32 that
    carry a key, so the chain is still followed.
    """
    links = _chain(32)
    registration = _registration(derived_from=links[-1][1])
    registration.keyRotationInformation = _chain_rotation(links, b"")

    keys = decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY])

    assert list(keys.items()) == links


def test_more_entries_than_the_limit_yield_no_rotated_key(
    caplog: pytest.LogCaptureFixture,
) -> None:
    links = _chain(33)
    registration = _registration(derived_from=links[-1][1])
    registration.keyRotationInformation = _chain_rotation(links)

    with caplog.at_level(logging.DEBUG, logger=decrypt_locations.__name__):
        keys = decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY])

    assert keys == {}
    (record,) = [r for r in caplog.records if "not followed" in r.message]
    assert record.levelno == logging.DEBUG
    assert "33" in record.message
    assert "32" in record.message
    for value in (PAIRED_KEY, *(key for _encrypted, key in links)):
        assert value.hex() not in caplog.text


def test_entries_of_another_form_count_towards_the_limit() -> None:
    """The limit counts every listed entry, not only those of the 60-byte form."""
    links = _chain(32)
    registration = _registration(derived_from=links[-1][1])
    registration.keyRotationInformation = _chain_rotation(links, b"\x33" * 48)

    assert decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY]) == {}


@pytest.mark.asyncio
async def test_an_over_limit_rotation_keeps_the_paired_key_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tried = _patch_paired_key(monkeypatch)
    rotation = _chain_rotation(_chain(33))

    result = await _decrypt(_update_with_own_report(PAIRED_KEY, rotation=rotation))

    assert tried == [PAIRED_KEY]
    assert len(result) == 1
    assert result[0]["latitude"] == pytest.approx(_LATITUDE_E7 / 1e7)
    assert result[0]["identity_key"] == PAIRED_KEY
    assert result[0]["identity_key_candidates"] == [PAIRED_KEY]


# --- bit-flipped rotation entries ---


def test_a_bit_flipped_rotated_entry_opens_under_the_previous_key() -> None:
    """An entry stored bitwise inverted opens like the key from pairing does."""
    entry = flip_bits(_wrap(ROTATED_KEY, PAIRED_KEY), True)
    registration = _registration((entry, DAY_ONE), derived_from=ROTATED_KEY)

    assert decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY]) == {
        entry: ROTATED_KEY
    }


def test_a_chain_of_plain_and_bit_flipped_entries_is_followed() -> None:
    first = _wrap(ROTATED_KEY, PAIRED_KEY)
    second = flip_bits(_wrap(SECOND_ROTATED_KEY, ROTATED_KEY), True)
    registration = _registration(
        (first, DAY_ONE), (second, DAY_THREE), derived_from=SECOND_ROTATED_KEY
    )

    keys = decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY])

    assert list(keys.items()) == [(first, ROTATED_KEY), (second, SECOND_ROTATED_KEY)]


def test_a_bit_flipped_entry_under_another_key_yields_nothing() -> None:
    """Inverting is no way around the authentication: the wrong key opens nothing."""
    entry = flip_bits(_wrap(ROTATED_KEY, UNRELATED_KEY), True)
    registration = _registration((entry, DAY_ONE), derived_from=ROTATED_KEY)

    assert decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY]) == {}


# --- review round of the whole pull request ---


def test_an_older_rotated_key_does_not_lead_when_the_newest_is_already_a_candidate() -> (
    None
):
    """Only the older key is added when the newest one is already a candidate.

    The chain is ``ROTATED_KEY`` then ``SECOND_ROTATED_KEY``, and pairing already
    hands out ``SECOND_ROTATED_KEY``. The one key added is then the older
    ``ROTATED_KEY``; putting it in front as the newest key would name a key the
    tracker has rotated away from. The registration stores no derived keys, so
    nothing contradicts it either way.
    """
    registration = DeviceUpdate_pb2.DeviceRegistration()

    ordered, rotated_first = decrypt_locations.with_rotated_identity_keys(
        registration,
        [PAIRED_KEY, SECOND_ROTATED_KEY],
        [ROTATED_KEY, SECOND_ROTATED_KEY],
    )

    assert rotated_first is False
    assert ordered[0] != ROTATED_KEY
    assert sorted(ordered) == sorted([PAIRED_KEY, SECOND_ROTATED_KEY, ROTATED_KEY])


def test_a_stored_derived_key_of_another_length_contradicts_nothing() -> None:
    """A stored field of another length says nothing, so the newest key still leads.

    ``docs/FMDN.md`` S6.4: "A missing field, or one of another length, says
    nothing". Each field holds 16 bytes instead of the 8 the specification
    derives, none of them derived from ``ROTATED_KEY``.
    """
    registration = DeviceUpdate_pb2.DeviceRegistration()
    registration.recoveryKey = b"\x11" * 16
    registration.ringKey = b"\x22" * 16
    registration.unwantedTrackingKey = b"\x33" * 16

    ordered, rotated_first = decrypt_locations.with_rotated_identity_keys(
        registration, [PAIRED_KEY], [ROTATED_KEY]
    )

    assert ordered == [ROTATED_KEY, PAIRED_KEY]
    assert rotated_first is True


# --- a confirmed rotated key in the middle of the chain ---


def test_a_rotated_key_the_derived_keys_confirm_leads_over_the_paired_key() -> None:
    """The stored derived keys pick a rotated key when they confirm no candidate.

    The chain is ``PAIRED_KEY`` -> ``ROTATED_KEY`` -> ``SECOND_ROTATED_KEY``,
    and the registration stores the keys derived from the middle one. The
    newest key is contradicted and so is the key from pairing; the confirmed
    ``ROTATED_KEY`` leads, the others keep their order.
    """
    registration = _registration(
        (_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE),
        (_wrap(SECOND_ROTATED_KEY, ROTATED_KEY), DAY_THREE),
        derived_from=ROTATED_KEY,
    )
    rotated = list(
        decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY]).values()
    )
    assert rotated == [ROTATED_KEY, SECOND_ROTATED_KEY]

    ordered, rotated_first = decrypt_locations.with_rotated_identity_keys(
        registration, [PAIRED_KEY], rotated
    )

    assert ordered == [ROTATED_KEY, PAIRED_KEY, SECOND_ROTATED_KEY]
    assert rotated_first is False


def test_derived_keys_that_confirm_no_key_keep_the_pairing_order() -> None:
    """Nothing moves when the stored derived keys confirm none of the keys."""
    registration = _registration(
        (_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE),
        (_wrap(SECOND_ROTATED_KEY, ROTATED_KEY), DAY_THREE),
        derived_from=UNRELATED_KEY,
    )

    ordered, rotated_first = decrypt_locations.with_rotated_identity_keys(
        registration, [PAIRED_KEY], [ROTATED_KEY, SECOND_ROTATED_KEY]
    )

    assert ordered == [PAIRED_KEY, ROTATED_KEY, SECOND_ROTATED_KEY]
    assert rotated_first is False


# --- the key check ---


def test_the_report_tells_which_key_the_derived_keys_belong_to() -> None:
    encrypted = _wrap(ROTATED_KEY, PAIRED_KEY)
    foreign = _wrap(ROTATED_KEY, UNRELATED_KEY)
    registration = _registration(
        (encrypted, DAY_ONE), (foreign, DAY_THREE), derived_from=ROTATED_KEY
    )

    report = registration_report(
        registration,
        [PAIRED_KEY],
        decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY]),
    )

    assert report["derived_keys"]["ring_key"]["matches"] is False
    first, second = report["key_rotation"]["rotated_keys"]
    assert first["decrypted"] is True
    assert first["fingerprint"] == fingerprint(ROTATED_KEY)
    assert {name: item["matches"] for name, item in first["derived_keys"].items()} == {
        "recovery_key": True,
        "ring_key": True,
        "unwanted_tracking_key": True,
    }
    assert second == {
        "encrypted_key_length": 60,
        "creation_date": "2026-12-07",
        "rotation_request_date": None,
        "decrypted": False,
        "chain_position": None,
        "fingerprint": None,
        "derived_keys": None,
        "resolver_key_found": None,
    }
    assert first["chain_position"] == 1
    text = json.dumps(report)
    for value in (PAIRED_KEY, ROTATED_KEY, encrypted, foreign):
        assert value.hex() not in text
        assert repr(value) not in text


def test_without_decryption_the_rotated_entries_keep_their_old_form() -> None:
    registration = _registration(
        (_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE), derived_from=PAIRED_KEY
    )
    (entry,) = registration_report(registration, [PAIRED_KEY])["key_rotation"][
        "rotated_keys"
    ]
    assert set(entry) == {
        "encrypted_key_length",
        "creation_date",
        "rotation_request_date",
    }


@pytest.mark.asyncio
async def test_the_check_follows_the_chain_from_the_fresh_key() -> None:
    registration = _registration(
        (_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE), derived_from=ROTATED_KEY
    )

    async def decrypt(_blob: bytes, _version: int | None) -> list[bytes]:
        return [PAIRED_KEY]

    async def fetch() -> Any:
        device_list = DeviceUpdate_pb2.DevicesList()
        device = device_list.deviceMetadata.add()
        device.identifierInformation.canonicIds.canonicId.add().id = "device-1"
        device.information.deviceRegistration.CopyFrom(registration)
        return device_list

    report = await async_check_device_keys(
        SimpleNamespace(_device_location_data={}, data=[], _last_device_list=[]),
        canonical_id=CANONICAL_ID,
        registry_id=None,
        resolver_identities=[],
        decrypt=decrypt,
        fetch_device_list=fetch,
    )

    (entry,) = report["registration"]["key_rotation"]["rotated_keys"]
    assert entry["decrypted"] is True
    assert entry["fingerprint"] == fingerprint(ROTATED_KEY)
    assert entry["derived_keys"]["ring_key"]["matches"] is True
    # The resolver holds no key here: nothing to compare, not a missing key.
    assert entry["resolver_key_found"] is None
    assert report["registration"]["identity_order"]["resolver_key_found"] is None


def _chain_report(
    registration: Any, keys: list[bytes], resolver_keys: list[bytes] | None
) -> dict[str, Any]:
    return registration_report(
        registration,
        keys,
        decrypt_locations.rotated_identity_keys(registration, keys),
        resolver_keys,
    )


def test_the_report_names_the_key_a_location_response_leads_with() -> None:
    """After a restart the resolver may hold only the key from pairing.

    Every source then agrees with the resolver, so only the order the
    location path computes shows that the key the tracker runs on is
    missing.
    """
    registration = _registration(
        (_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE), derived_from=ROTATED_KEY
    )

    report = _chain_report(registration, [PAIRED_KEY], [PAIRED_KEY])

    assert report["identity_order"] == {
        "leading_key": fingerprint(ROTATED_KEY),
        "rotated_key_leads": True,
        "newest_rotated_key_leads": True,
        "resolver_key_found": False,
    }
    (entry,) = report["key_rotation"]["rotated_keys"]
    assert entry["chain_position"] == 1
    assert entry["resolver_key_found"] is False
    held = _chain_report(registration, [PAIRED_KEY], [PAIRED_KEY, ROTATED_KEY])
    assert held["identity_order"]["resolver_key_found"] is True
    assert held["key_rotation"]["rotated_keys"][0]["resolver_key_found"] is True


def test_the_leading_key_follows_the_derived_keys_like_the_location_path() -> None:
    contradicted = _registration(
        (_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE), derived_from=PAIRED_KEY
    )
    assert _chain_report(contradicted, [PAIRED_KEY], [PAIRED_KEY])[
        "identity_order"
    ] == {
        "leading_key": fingerprint(PAIRED_KEY),
        "rotated_key_leads": False,
        "newest_rotated_key_leads": False,
        "resolver_key_found": True,
    }

    # The derived keys belong to the middle of the chain: that key leads,
    # not the newest one, and the chain order says which is which.
    middle = _registration(
        (_wrap(SECOND_ROTATED_KEY, ROTATED_KEY), DAY_ONE),
        (_wrap(ROTATED_KEY, PAIRED_KEY), DAY_THREE),
        derived_from=ROTATED_KEY,
    )
    report = _chain_report(middle, [PAIRED_KEY], None)
    assert report["identity_order"] == {
        "leading_key": fingerprint(ROTATED_KEY),
        "rotated_key_leads": True,
        "newest_rotated_key_leads": False,
        "resolver_key_found": None,
    }
    newer, older = report["key_rotation"]["rotated_keys"]
    assert (newer["chain_position"], older["chain_position"]) == (2, 1)
    assert newer["resolver_key_found"] is None


def test_without_any_key_no_key_leads() -> None:
    registration = _registration(
        (_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE), derived_from=ROTATED_KEY
    )
    report = _chain_report(registration, [], [])
    assert report["identity_order"] == {
        "leading_key": None,
        "rotated_key_leads": None,
        "newest_rotated_key_leads": None,
        "resolver_key_found": None,
    }
    # The chain had no key to start from: not tried, so not "did not decrypt".
    assert report["key_rotation"]["rotated_keys"][0]["decrypted"] is None


@pytest.mark.asyncio
async def test_a_chain_over_the_limit_is_reported_as_not_followed(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    from custom_components.googlefindmy import key_check  # noqa: PLC0415

    entries = [
        (_wrap(bytes([index]) * 32, PAIRED_KEY), DAY_ONE)
        for index in range(decrypt_locations._MAX_ROTATED_EIKS + 1)
    ]
    registration = _registration(*entries, derived_from=PAIRED_KEY)

    followed: list[Any] = []

    def _not_followed(*args: Any) -> dict[bytes, bytes]:
        # Recorded, not raised: the check turns an exception here into an
        # empty chain, which would hide that the chain was followed.
        followed.append(args)
        return {}

    monkeypatch.setattr(key_check, "rotated_identity_keys", _not_followed)

    async def decrypt(_blob: bytes, _version: int | None) -> list[bytes]:
        return [PAIRED_KEY]

    async def fetch() -> Any:
        device_list = DeviceUpdate_pb2.DevicesList()
        device = device_list.deviceMetadata.add()
        device.identifierInformation.canonicIds.canonicId.add().id = "device-1"
        device.information.deviceRegistration.CopyFrom(registration)
        return device_list

    caplog.set_level(logging.DEBUG)
    report = await async_check_device_keys(
        SimpleNamespace(_device_location_data={}, data=[], _last_device_list=[]),
        canonical_id=CANONICAL_ID,
        registry_id=None,
        resolver_identities=[],
        decrypt=decrypt,
        fetch_device_list=fetch,
    )

    rotation = report["registration"]["key_rotation"]
    assert rotation["chain_followed"] is False
    assert rotation["encrypted_entries"] == decrypt_locations._MAX_ROTATED_EIKS + 1
    assert rotation["chain_limit"] == decrypt_locations._MAX_ROTATED_EIKS
    assert all(entry["decrypted"] is None for entry in rotation["rotated_keys"])
    assert report["registration"]["identity_order"]["leading_key"] == fingerprint(
        PAIRED_KEY
    )
    assert followed == []
    assert caplog.records == []


def test_a_resolver_without_keys_leaves_the_comparison_open() -> None:
    registration = _registration(
        (_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE), derived_from=ROTATED_KEY
    )
    report = _chain_report(registration, [PAIRED_KEY], [])
    assert report["identity_order"]["resolver_key_found"] is None
    assert report["key_rotation"]["rotated_keys"][0]["resolver_key_found"] is None


@pytest.mark.asyncio
async def test_the_fresh_fetch_is_not_cut_short_by_the_step_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The transport's handling of an authentication failure outlasts a step.

    Cutting the fetch short there would leave the transport's retry deadline
    in the token cache for the next poll.
    """
    import asyncio  # noqa: PLC0415

    from custom_components.googlefindmy import key_check  # noqa: PLC0415

    monkeypatch.setattr(key_check, "STEP_TIMEOUT_S", 0.01)
    registration = _registration(derived_from=PAIRED_KEY)

    async def decrypt(_blob: bytes, _version: int | None) -> list[bytes]:
        return [PAIRED_KEY]

    async def fetch() -> Any:
        await asyncio.sleep(0.05)
        device_list = DeviceUpdate_pb2.DevicesList()
        device = device_list.deviceMetadata.add()
        device.identifierInformation.canonicIds.canonicId.add().id = "device-1"
        device.information.deviceRegistration.CopyFrom(registration)
        return device_list

    report = await async_check_device_keys(
        SimpleNamespace(_device_location_data={}, data=[], _last_device_list=[]),
        canonical_id=CANONICAL_ID,
        registry_id=None,
        resolver_identities=[],
        decrypt=decrypt,
        fetch_device_list=fetch,
    )
    assert report["fresh_error"] is None
    assert report["registration"] is not None


def test_the_chain_is_followed_up_to_the_limit_and_not_beyond() -> None:
    from custom_components.googlefindmy import key_check  # noqa: PLC0415

    limit = decrypt_locations._MAX_ROTATED_EIKS
    at_limit = _registration(
        *[(_wrap(bytes([n]) * 32, PAIRED_KEY), DAY_ONE) for n in range(limit)],
        derived_from=PAIRED_KEY,
    )
    over = _registration(
        *[(_wrap(bytes([n]) * 32, PAIRED_KEY), DAY_ONE) for n in range(limit + 1)],
        derived_from=PAIRED_KEY,
    )
    assert key_check.chain_followed(at_limit) is True
    assert key_check.chain_followed(over) is False
    assert decrypt_locations.rotated_identity_keys(at_limit, [PAIRED_KEY])
    assert decrypt_locations.rotated_identity_keys(over, [PAIRED_KEY]) == {}


def test_an_entry_without_an_encrypted_key_is_not_reported_as_failed() -> None:
    rotation = DeviceUpdate_pb2.DeviceRegistration.KeyRotationInformation()
    rotation.rotatedEIKs.add().creationDate.seconds = DAY_ONE
    entry = rotation.rotatedEIKs.add()
    entry.encryptedEIK = _wrap(ROTATED_KEY, PAIRED_KEY)
    registration = _registration(derived_from=ROTATED_KEY)
    registration.keyRotationInformation = rotation.SerializeToString()

    report = _chain_report(registration, [PAIRED_KEY], [PAIRED_KEY])
    empty, real = report["key_rotation"]["rotated_keys"]
    assert empty["decrypted"] is None
    assert real["decrypted"] is True
    assert report["key_rotation"]["encrypted_entries"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("entries", "derived_from"),
    [
        ("one", None),
        ("one", "rotated"),
        ("one", "paired"),
        ("two", "rotated"),
        ("two", "second"),
    ],
)
async def test_the_leading_key_is_the_identity_key_the_location_path_names(
    monkeypatch: pytest.MonkeyPatch, entries: str, derived_from: str | None
) -> None:
    """Differential: the check against the location path, same registration."""
    keys = {"rotated": ROTATED_KEY, "paired": PAIRED_KEY, "second": SECOND_ROTATED_KEY}
    chain = [(_wrap(ROTATED_KEY, PAIRED_KEY), DAY_ONE)]
    if entries == "two":
        chain.append((_wrap(SECOND_ROTATED_KEY, ROTATED_KEY), DAY_THREE))
    rotation = _rotation(*chain)
    _patch_paired_key(monkeypatch)
    update = _update_with_own_report(
        None,
        rotation=rotation,
        derived_from=None if derived_from is None else keys[derived_from],
    )
    (location,) = await _decrypt(update)

    registration = update.deviceMetadata.information.deviceRegistration
    report = _chain_report(registration, [PAIRED_KEY], [PAIRED_KEY])
    assert report["identity_order"]["leading_key"] == fingerprint(
        location["identity_key"]
    )
