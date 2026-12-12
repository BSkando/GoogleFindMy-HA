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
from types import SimpleNamespace
from typing import Any

import pytest

from custom_components.googlefindmy.FMDNCrypto.foreign_tracker_cryptor import (
    SECP160R1_FOREIGN_READINGS,
    ForeignDecryptResult,
)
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

PAIRED_KEY = bytes(range(32))
ROTATED_KEY = bytes(range(64, 96))
SECOND_ROTATED_KEY = bytes(range(128, 160))
UNRELATED_KEY = b"\x5a" * 32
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


def test_an_absent_empty_or_unparsable_field_lists_no_rotated_key() -> None:
    registration = DeviceUpdate_pb2.DeviceRegistration()
    assert decrypt_locations.rotated_encrypted_identity_keys(registration) == []
    assert decrypt_locations.rotated_encrypted_identity_keys(None) == []
    registration.keyRotationInformation = b"\xff\xff\xff"
    assert decrypt_locations.rotated_encrypted_identity_keys(registration) == []
    assert decrypt_locations.rotated_identity_keys(registration, [PAIRED_KEY]) == {}


def test_rotated_keys_are_listed_oldest_first_without_empty_entries() -> None:
    later = _wrap(SECOND_ROTATED_KEY, ROTATED_KEY)
    earlier = _wrap(ROTATED_KEY, PAIRED_KEY)
    registration = _registration(
        (later, DAY_THREE), (b"", DAY_ONE), (earlier, DAY_ONE), derived_from=PAIRED_KEY
    )
    assert decrypt_locations.rotated_encrypted_identity_keys(registration) == [
        earlier,
        later,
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
) -> Any:
    """Build a DeviceUpdate with one own report sealed with ``key``.

    ``key=None`` leaves the response without a report, as a sound action
    acknowledgement or a metadata-only push carries none. ``derived_from``
    stores the derived keys of that identity key in the registration.
    ``network_key`` adds an own network report sealed with that key, which the
    decrypt path handles before the recent report.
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
    if network_key is not None:
        _seal_own_report(recent.networkLocations.add(), network_key)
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


def _patch_paired_key(monkeypatch: pytest.MonkeyPatch) -> list[bytes]:
    """Hand out the paired key as the only retrieved candidate; record AES keys."""
    tried: list[bytes] = []
    real_offload = decrypt_locations._offload_decrypt_aes

    async def fake_retrieve(*_args: object, **_kwargs: object) -> list[bytes]:
        return [PAIRED_KEY]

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
        "fingerprint": None,
        "derived_keys": None,
    }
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
