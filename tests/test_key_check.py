# tests/test_key_check.py
"""Tests for the read-only key comparison behind ``check_device_keys``."""

from __future__ import annotations

import hashlib
import json
import logging
from types import SimpleNamespace
from typing import Any, cast

import pytest

from custom_components.googlefindmy import key_check
from custom_components.googlefindmy.FMDNCrypto.mcu_utils import flip_bits
from custom_components.googlefindmy.FMDNCrypto.sha import calculate_truncated_sha256
from custom_components.googlefindmy.key_check import (
    FRESH_NO_REGISTRATION,
    FRESH_NOT_LISTED,
    SOURCE_CACHE,
    SOURCE_FRESH,
    SOURCE_LAST,
    SOURCE_LIVE,
    async_check_device_keys,
    find_device,
    fingerprint,
    read_row,
    registration_report,
    utc_date,
)
from custom_components.googlefindmy.ProtoDecoders import Common_pb2, DeviceUpdate_pb2
from google.protobuf.message import DecodeError

# Two identity keys: the one Google stores now and one from before a new
# provisioning. Arbitrary test bytes, no real key material.
EIK_NOW = bytes(range(32))
EIK_OLD = bytes(range(100, 132))
BLOB_NOW = b"\xa1" * 60
BLOB_OLD = b"\xb2" * 60
ACCOUNT_KEY = b"\xc3" * 44

CANONICAL_ID = "account:device-1"
REGISTRY_ID = "ha-device-1"

# 2026-11-16 00:00:00 UTC and 2025-05-01 00:00:00 UTC.
PAIR_NOW = 1794787200
PAIR_OLD = 1746057600


def _time(seconds: int) -> bytes:
    return Common_pb2.Time(seconds=seconds).SerializeToString()


def _registration(
    *,
    blob: bytes = BLOB_NOW,
    key: bytes | None = EIK_NOW,
    pair_date: int = PAIR_NOW,
) -> Any:
    """Build a registration whose stored derived keys belong to ``key``."""
    registration = DeviceUpdate_pb2.DeviceRegistration()
    secrets = registration.encryptedUserSecrets
    secrets.encryptedIdentityKey = blob
    secrets.ownerKeyVersion = 3
    secrets.encryptedAccountKey = ACCOUNT_KEY
    secrets.creationDate.seconds = pair_date
    registration.pairDate = pair_date
    if key is not None:
        registration.recoveryKey = calculate_truncated_sha256(key, 0x01)
        registration.ringKey = calculate_truncated_sha256(key, 0x02)
        registration.unwantedTrackingKey = calculate_truncated_sha256(key, 0x03)
    return registration


def _device_list(registration: Any | None, *, canonical_id: str = "device-1") -> Any:
    device_list = DeviceUpdate_pb2.DevicesList()
    other = device_list.deviceMetadata.add()
    other.identifierInformation.canonicIds.canonicId.add().id = "someone-else"
    device = device_list.deviceMetadata.add()
    device.identifierInformation.canonicIds.canonicId.add().id = canonical_id
    if registration is not None:
        device.information.deviceRegistration.CopyFrom(registration)
    return device_list


def _row(
    *,
    key: bytes | None = None,
    blob: bytes | None = BLOB_NOW,
    pair_date: int | None = PAIR_NOW,
    **extra: Any,
) -> dict[str, Any]:
    row: dict[str, Any] = {"id": CANONICAL_ID, **extra}
    if key is not None:
        row["identity_key"] = key
    if blob is not None:
        row["encrypted_identity_key"] = blob
        row["owner_key_version"] = 3
    if pair_date is not None:
        row["pair_date"] = pair_date
    return row


def _coordinator(
    *,
    cache: dict[str, Any] | None = None,
    live: list[dict[str, Any]] | None = None,
    last: list[dict[str, Any]] | None = None,
) -> Any:
    return SimpleNamespace(
        _device_location_data=cache or {},
        data=live or [],
        _last_device_list=last or [],
    )


class _Decrypt:
    """Decrypt double: a fixed table from encrypted key to identity keys."""

    def __init__(self, table: dict[bytes, list[bytes]] | None = None) -> None:
        self.table = {BLOB_NOW: [EIK_NOW], BLOB_OLD: [EIK_OLD]}
        if table is not None:
            self.table = table
        self.calls: list[tuple[bytes, int | None]] = []
        self.error: Exception | None = None

    async def __call__(self, blob: bytes, version: int | None) -> list[bytes]:
        self.calls.append((blob, version))
        if self.error is not None:
            raise self.error
        return self.table.get(blob, [])


def _identity(key: bytes, pair_date: int = PAIR_NOW) -> Any:
    return SimpleNamespace(
        identity_key=key, pair_date=pair_date, secrets_creation_date=pair_date
    )


async def _check(
    coordinator: Any,
    *,
    resolver: list[Any] | None = None,
    decrypt: key_check.DecryptIdentityKey | None = None,
    fetch: Any = None,
) -> dict[str, Any]:
    return await async_check_device_keys(
        coordinator,
        canonical_id=CANONICAL_ID,
        registry_id=REGISTRY_ID,
        resolver_identities=[_identity(EIK_NOW)] if resolver is None else resolver,
        decrypt=decrypt or _Decrypt(),
        fetch_device_list=fetch,
    )


def _secret_forms(*values: bytes) -> list[str]:
    """Return the text forms a leaked value could take in a report."""
    forms: list[str] = []
    for value in values:
        forms.append(value.hex())
        forms.append(value.hex().upper())
        forms.append(repr(value))
    return forms


# ---------------------------------------------------------------------------
# Fingerprints and dates
# ---------------------------------------------------------------------------


def test_a_fingerprint_is_four_hex_characters_and_stable() -> None:
    value = fingerprint(EIK_NOW)
    assert len(value) == 4
    assert int(value, 16) >= 0
    assert fingerprint(EIK_NOW) == value
    assert fingerprint(bytearray(EIK_NOW)) == value
    assert fingerprint(EIK_OLD) != value


def test_a_fingerprint_is_no_prefix_of_a_hash_used_elsewhere() -> None:
    """SHA-256 over the bare identity key is the key of own location reports."""
    plain = hashlib.sha256(EIK_NOW).hexdigest()
    assert not plain.startswith(fingerprint(EIK_NOW))
    for suffix in (0x01, 0x02, 0x03):
        derived = calculate_truncated_sha256(EIK_NOW, suffix).hex()
        assert not derived.startswith(fingerprint(EIK_NOW))


@pytest.mark.parametrize(
    ("seconds", "expected"),
    [
        (PAIR_NOW, "2026-11-16"),
        (PAIR_NOW + 86399, "2026-11-16"),
        (float(PAIR_OLD), "2025-05-01"),
        (0, None),
        (-5, None),
        (None, None),
        (True, None),
        ("1794787200", None),
        (10**20, None),
        (float("nan"), None),
        (float("inf"), None),
        (float("-inf"), None),
    ],
)
def test_a_date_is_a_utc_calendar_day_or_nothing(
    seconds: object, expected: str | None
) -> None:
    assert utc_date(seconds) == expected


# ---------------------------------------------------------------------------
# Reading a coordinator record
# ---------------------------------------------------------------------------


def test_a_missing_record_is_not_present() -> None:
    source = read_row(SOURCE_LIVE, None)
    assert source.present is False
    assert source.keys == ()


def test_a_record_is_read_under_either_spelling_and_from_hex() -> None:
    source = read_row(
        SOURCE_LIVE,
        {
            "identityKey": EIK_NOW.hex(),
            "identityKeyCandidates": [EIK_NOW, EIK_OLD.hex(), b"short", 7, None],
            "encryptedIdentityKey": BLOB_NOW.hex(),
            "owner_key_version": "3",
            "encryptedAccountKey": ACCOUNT_KEY,
            "pairDate": PAIR_NOW,
        },
    )
    assert source.present is True
    assert source.identity_keys == (EIK_NOW, EIK_OLD)
    assert source.encrypted_identity_key == BLOB_NOW
    assert source.owner_key_version == 3
    assert source.encrypted_account_key == ACCOUNT_KEY
    assert source.pair_date == PAIR_NOW


def test_a_record_without_usable_values_is_present_but_empty() -> None:
    source = read_row(
        SOURCE_LIVE,
        {"identity_key": "not hex", "owner_key_version": True, "last_seen": True},
    )
    assert source.present is True
    assert source.identity_keys == ()
    assert source.encrypted_identity_key is None
    assert source.owner_key_version is None
    assert source.report_time is None


def test_the_key_bytes_stay_out_of_the_repr() -> None:
    source = read_row(SOURCE_CACHE, _row(key=EIK_NOW))
    source.decrypted = (EIK_OLD,)
    text = repr(source)
    for form in _secret_forms(EIK_NOW, EIK_OLD, BLOB_NOW):
        assert form not in text


# ---------------------------------------------------------------------------
# The registration of a fresh device list
# ---------------------------------------------------------------------------


def test_a_device_is_found_with_or_without_the_account_prefix() -> None:
    device_list = _device_list(_registration(), canonical_id="account:device-1")
    assert find_device(device_list, "device-1") is not None
    assert find_device(device_list, "other-account:device-1") is not None
    assert find_device(device_list, "device-2") is None


def test_a_device_is_found_under_the_phone_form_of_its_ids() -> None:
    device_list = DeviceUpdate_pb2.DevicesList()
    device = device_list.deviceMetadata.add()
    device.identifierInformation.type = DeviceUpdate_pb2.IDENTIFIER_ANDROID
    ids = device.identifierInformation.phoneInformation.canonicIds
    ids.canonicId.add().id = "device-1"
    assert find_device(device_list, CANONICAL_ID) is device


def test_a_fast_pair_entry_is_found_under_its_fast_pair_block() -> None:
    """The ids the device list decoder reads (``canonic_id_entries``).

    A Fast Pair entry carries its id in the Fast Pair block (field 5); read
    from field 3 alone, the check reported it as not listed.
    """
    block = DeviceUpdate_pb2.FastPairInformation()
    block.canonicIds.canonicId.add().id = "device-1"
    device_list = DeviceUpdate_pb2.DevicesList()
    device = device_list.deviceMetadata.add()
    device.identifierInformation.type = DeviceUpdate_pb2.IDENTIFIER_FASTPAIR
    device.identifierInformation.fastPairInformation = block.SerializeToString()
    assert find_device(device_list, CANONICAL_ID) is device


def test_an_entry_whose_ids_do_not_read_is_skipped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    device_list = _device_list(None)
    real = key_check.canonic_id_entries

    def _entries(device: Any) -> Any:
        if device is device_list.deviceMetadata[0]:
            raise ValueError("unreadable")
        return real(device)

    monkeypatch.setattr(key_check, "canonic_id_entries", _entries)
    assert find_device(device_list, CANONICAL_ID) is device_list.deviceMetadata[1]


def test_an_empty_spelling_does_not_hide_the_next_one() -> None:
    """The coordinator reads ``a or b``; the check must read the same value."""
    source = key_check.read_row(
        SOURCE_LIVE,
        {
            "identity_key": "",
            "identityKey": EIK_NOW.hex(),
            "encrypted_identity_key": b"",
            "encryptedIdentityKey": BLOB_NOW,
        },
    )
    assert source.identity_keys == (EIK_NOW,)
    assert source.encrypted_identity_key == BLOB_NOW


def test_derived_keys_that_belong_to_the_decrypted_key_match() -> None:
    report = registration_report(_registration(), [EIK_NOW])["derived_keys"]
    assert report == {
        "recovery_key": {"stored_length": 8, "matches": True},
        "ring_key": {"stored_length": 8, "matches": True},
        "unwanted_tracking_key": {"stored_length": 8, "matches": True},
    }


def test_derived_keys_of_another_identity_key_do_not_match() -> None:
    report = registration_report(_registration(key=EIK_OLD), [EIK_NOW])
    assert [item["matches"] for item in report["derived_keys"].values()] == [
        False,
        False,
        False,
    ]


def test_a_derived_key_matches_when_any_candidate_yields_it() -> None:
    report = registration_report(_registration(), [EIK_OLD, EIK_NOW])
    assert report["derived_keys"]["ring_key"]["matches"] is True


def test_derived_keys_are_undecided_without_a_comparison() -> None:
    nothing_stored = registration_report(_registration(key=None), [EIK_NOW])
    assert nothing_stored["derived_keys"]["ring_key"] == {
        "stored_length": 0,
        "matches": None,
    }
    no_key = registration_report(_registration(), [])
    assert no_key["derived_keys"]["ring_key"] == {"stored_length": 8, "matches": None}

    other_form = _registration()
    other_form.ringKey = b"\x01" * 24
    report = registration_report(other_form, [EIK_NOW])["derived_keys"]
    assert report["ring_key"] == {"stored_length": 24, "matches": None}
    assert report["recovery_key"]["matches"] is True


def test_a_registration_without_rotation_information_says_so() -> None:
    report = registration_report(_registration(), [EIK_NOW])
    assert report["key_rotation"] == {
        "present": False,
        "length": 0,
        "parsed": None,
        "rotation_needed": None,
        "encrypted_entries": None,
        "chain_limit": None,
        "chain_followed": None,
        "chain_error": None,
        "rotated_keys": [],
    }
    assert report["is_shared"] is False
    assert report["encrypted_with_shared_secret"] is False
    assert report["previous_key_date"] is None
    assert report["first_secrets_creation_date"] is None


def test_rotated_keys_are_reported_by_length_and_date_only() -> None:
    rotation = DeviceUpdate_pb2.DeviceRegistration.KeyRotationInformation()
    rotation.keyRotationNeeded = True
    first = rotation.rotatedEIKs.add()
    first.encryptedEIK = BLOB_OLD
    first.creationDate.seconds = PAIR_OLD
    first.rotationRequestDate.seconds = PAIR_NOW
    rotation.rotatedEIKs.add().encryptedEIK = b"\x09" * 48

    registration = _registration()
    registration.keyRotationInformation = rotation.SerializeToString()
    registration.firstSecretsCreationDate = _time(PAIR_OLD)
    registration.encryptedUserSecrets.previousEikDate = _time(PAIR_OLD)
    registration.encryptedUserSecrets.encryptedWithSharedSecret = True
    registration.isShared = True

    report = registration_report(registration, [EIK_NOW])
    assert report["key_rotation"] == {
        "present": True,
        "length": len(registration.keyRotationInformation),
        "parsed": True,
        "rotation_needed": True,
        "encrypted_entries": 2,
        "chain_limit": 32,
        "chain_followed": True,
        "chain_error": None,
        "rotated_keys": [
            {
                "encrypted_key_length": 60,
                "creation_date": "2025-05-01",
                "rotation_request_date": "2026-11-16",
            },
            {
                "encrypted_key_length": 48,
                "creation_date": None,
                "rotation_request_date": None,
            },
        ],
    }
    assert report["previous_key_date"] == "2025-05-01"
    assert report["first_secrets_creation_date"] == "2025-05-01"
    assert report["is_shared"] is True
    assert report["encrypted_with_shared_secret"] is True
    text = json.dumps(report)
    for form in _secret_forms(BLOB_OLD, EIK_NOW):
        assert form not in text


def test_rotation_information_that_does_not_parse_is_not_guessed_at() -> None:
    registration = _registration()
    # A length-delimited field that announces more bytes than follow.
    registration.keyRotationInformation = b"\x12\x7f\x01"
    with pytest.raises(DecodeError):
        DeviceUpdate_pb2.DeviceRegistration.KeyRotationInformation().ParseFromString(
            registration.keyRotationInformation
        )
    report = registration_report(registration, [EIK_NOW])["key_rotation"]
    assert report == {
        "present": True,
        "length": 3,
        "parsed": False,
        "rotation_needed": None,
        "encrypted_entries": None,
        "chain_limit": None,
        "chain_followed": None,
        "chain_error": None,
        "rotated_keys": [],
    }


def test_a_date_field_that_is_no_time_message_gives_no_date() -> None:
    registration = _registration()
    registration.firstSecretsCreationDate = b"\x0a\x7f"
    report = registration_report(registration, [EIK_NOW])
    assert report["first_secrets_creation_date"] is None


# ---------------------------------------------------------------------------
# The whole check
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_sources_that_agree_are_reported_consistent() -> None:
    row = _row(encrypted_account_key=ACCOUNT_KEY)
    coordinator = _coordinator(
        cache={
            CANONICAL_ID: _row(
                key=EIK_NOW,
                encrypted_account_key=ACCOUNT_KEY,
                is_own_report=True,
                last_seen=PAIR_NOW + 3600,
            )
        },
        live=[row],
        last=[dict(row)],
    )
    report = await _check(coordinator)

    assert report["refresh"] is False
    assert "registration" not in report
    assert "fresh_error" not in report
    assert set(report["sources"]) == {SOURCE_CACHE, SOURCE_LIVE, SOURCE_LAST}
    assert report["consistent"] == {
        "identity_key": True,
        "encrypted_identity_key": True,
        "encrypted_account_key": True,
        "pair_date": True,
        "secrets_creation_date": None,
    }
    expected = fingerprint(EIK_NOW)
    assert report["resolver"] == {
        "identity_keys": [expected],
        "pair_date": "2026-11-16",
        "secrets_creation_date": "2026-11-16",
        "error": None,
        "not_decrypted": [],
    }
    cache = report["sources"][SOURCE_CACHE]
    assert cache["identity_keys"] == [expected]
    assert cache["decrypts_to"] == [expected]
    assert cache["encrypted_identity_key"] == {
        "length": 60,
        "fingerprint": fingerprint(BLOB_NOW),
    }
    assert cache["owner_key_version"] == 3
    assert cache["pair_date"] == "2026-11-16"
    assert cache["resolver_key_found"] is True
    assert cache["plaintext_matches_encrypted"] is True
    assert cache["newest_report"] == {"own_report": True, "date": "2026-11-16"}
    live = report["sources"][SOURCE_LIVE]
    assert live["identity_keys"] == []
    assert live["decrypts_to"] == [expected]
    assert live["plaintext_matches_encrypted"] is None
    assert "newest_report" not in live


@pytest.mark.asyncio
async def test_a_cached_key_of_an_earlier_registration_is_visible() -> None:
    """The suspicion the check was built for.

    The cache still carries the plaintext key and the pairing date of the
    registration before a new provisioning, the device list the new ones.
    The resolver reads the cache first and so works with the old key.
    """
    coordinator = _coordinator(
        cache={CANONICAL_ID: _row(key=EIK_OLD, blob=BLOB_NOW, pair_date=PAIR_OLD)},
        live=[_row()],
    )
    report = await _check(coordinator, resolver=[_identity(EIK_OLD, PAIR_OLD)])

    cache = report["sources"][SOURCE_CACHE]
    live = report["sources"][SOURCE_LIVE]
    assert cache["identity_keys"] == [fingerprint(EIK_OLD)]
    assert cache["decrypts_to"] == [fingerprint(EIK_NOW)]
    assert cache["plaintext_matches_encrypted"] is False
    assert cache["resolver_key_found"] is True
    assert live["resolver_key_found"] is False
    assert report["sources"][SOURCE_LAST] == {"present": False}
    assert report["resolver"]["pair_date"] == "2025-05-01"
    assert report["consistent"]["identity_key"] is False
    assert report["consistent"]["encrypted_identity_key"] is True
    assert report["consistent"]["pair_date"] is False


@pytest.mark.asyncio
async def test_the_record_is_found_under_each_id_the_coordinator_uses() -> None:
    for key in (CANONICAL_ID, "device-1", REGISTRY_ID):
        report = await _check(_coordinator(cache={key: _row(key=EIK_NOW)}))
        assert report["sources"][SOURCE_CACHE]["present"] is True, key
    report = await _check(_coordinator(cache={"device-2": _row(key=EIK_NOW)}))
    assert report["sources"][SOURCE_CACHE] == {"present": False}


@pytest.mark.asyncio
async def test_a_list_row_is_found_among_the_rows_of_other_devices() -> None:
    other = {**_row(key=EIK_OLD, blob=BLOB_OLD), "id": "account:device-2"}
    report = await _check(_coordinator(live=[other, _row()], last=[other]))
    assert report["sources"][SOURCE_LIVE]["decrypts_to"] == [fingerprint(EIK_NOW)]
    assert report["sources"][SOURCE_LAST] == {"present": False}


@pytest.mark.asyncio
async def test_a_coordinator_before_its_first_poll_has_no_source() -> None:
    """No device list and no cache yet: every source is absent, nothing fails."""
    decrypt = _Decrypt()
    report = await _check(SimpleNamespace(data=None), decrypt=decrypt)
    for name in (SOURCE_CACHE, SOURCE_LIVE, SOURCE_LAST):
        assert report["sources"][name] == {"present": False}, name
    assert report["consistent"]["identity_key"] is None
    assert decrypt.calls == []


@pytest.mark.asyncio
async def test_no_resolver_key_leaves_the_comparison_open() -> None:
    report = await _check(_coordinator(live=[_row()]), resolver=[])
    assert report["resolver"] == {
        "identity_keys": [],
        "pair_date": None,
        "secrets_creation_date": None,
        "error": None,
        "not_decrypted": [],
    }
    assert report["sources"][SOURCE_LIVE]["resolver_key_found"] is None
    assert report["consistent"]["identity_key"] is None


@pytest.mark.asyncio
async def test_a_failed_decryption_is_named_by_its_class_only() -> None:
    decrypt = _Decrypt()
    decrypt.error = RuntimeError(f"owner key {EIK_NOW.hex()} rejected")
    report = await _check(_coordinator(live=[_row()]), decrypt=decrypt)
    live = report["sources"][SOURCE_LIVE]
    assert live["decrypt_error"] == "RuntimeError"
    assert live["decrypts_to"] == []
    assert EIK_NOW.hex() not in json.dumps(report)


@pytest.mark.asyncio
async def test_the_decryption_gets_the_blob_and_its_owner_key_version() -> None:
    decrypt = _Decrypt()
    await _check(_coordinator(live=[_row()], last=[_row(blob=None)]), decrypt=decrypt)
    assert decrypt.calls == [(BLOB_NOW, 3)]


@pytest.mark.asyncio
async def test_a_refresh_adds_the_fresh_registration() -> None:
    fetched: list[int] = []

    async def _fetch() -> Any:
        fetched.append(1)
        return _device_list(_registration())

    coordinator = _coordinator(cache={CANONICAL_ID: _row(key=EIK_NOW)}, live=[_row()])
    report = await _check(coordinator, fetch=_fetch)

    assert fetched == [1]
    assert report["refresh"] is True
    assert report["fresh_error"] is None
    fresh = report["sources"][SOURCE_FRESH]
    assert fresh["present"] is True
    assert fresh["identity_keys"] == []
    assert fresh["decrypts_to"] == [fingerprint(EIK_NOW)]
    assert fresh["pair_date"] == "2026-11-16"
    assert fresh["secrets_creation_date"] == "2026-11-16"
    assert fresh["resolver_key_found"] is True
    assert report["registration"]["derived_keys"]["ring_key"]["matches"] is True
    assert report["consistent"]["identity_key"] is True
    assert report["consistent"]["encrypted_identity_key"] is True


@pytest.mark.asyncio
async def test_a_refresh_shows_a_registration_the_records_do_not_have_yet() -> None:
    async def _fetch() -> Any:
        return _device_list(_registration(blob=BLOB_NOW, key=EIK_NOW))

    coordinator = _coordinator(
        cache={CANONICAL_ID: _row(key=EIK_OLD, blob=BLOB_OLD, pair_date=PAIR_OLD)},
        live=[_row(blob=BLOB_OLD, pair_date=PAIR_OLD)],
    )
    report = await _check(
        coordinator, resolver=[_identity(EIK_OLD, PAIR_OLD)], fetch=_fetch
    )
    assert report["sources"][SOURCE_CACHE]["plaintext_matches_encrypted"] is True
    assert report["sources"][SOURCE_FRESH]["resolver_key_found"] is False
    assert report["consistent"] == {
        "identity_key": False,
        "encrypted_identity_key": False,
        "encrypted_account_key": None,
        "pair_date": False,
        "secrets_creation_date": None,
    }


@pytest.mark.asyncio
async def test_a_refresh_that_fails_reports_the_class_and_keeps_the_rest() -> None:
    async def _fetch() -> Any:
        raise ConnectionError("https://example.invalid/token=abc")

    report = await _check(_coordinator(live=[_row()]), fetch=_fetch)
    assert report["fresh_error"] == "ConnectionError"
    assert report["registration"] is None
    assert report["sources"][SOURCE_FRESH] == {"present": False}
    assert report["sources"][SOURCE_LIVE]["decrypts_to"] == [fingerprint(EIK_NOW)]
    assert "example.invalid" not in json.dumps(report)


@pytest.mark.asyncio
async def test_a_refresh_names_a_device_the_list_does_not_carry() -> None:
    async def _not_listed() -> Any:
        return _device_list(_registration(), canonical_id="device-2")

    async def _no_registration() -> Any:
        return _device_list(None)

    report = await _check(_coordinator(), fetch=_not_listed)
    assert report["fresh_error"] == FRESH_NOT_LISTED
    assert report["registration"] is None
    report = await _check(_coordinator(), fetch=_no_registration)
    assert report["fresh_error"] == FRESH_NO_REGISTRATION
    assert report["sources"][SOURCE_FRESH] == {"present": False}


@pytest.mark.asyncio
async def test_a_failing_rotation_chain_reports_its_keys_as_not_decrypted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The chain's failure costs the rotated keys only, not the report."""

    def _failing(*_args: Any) -> dict[bytes, bytes]:
        raise RuntimeError(f"chain broke at {BLOB_OLD.hex()}")

    async def _fetch() -> Any:
        registration = _registration()
        rotation = DeviceUpdate_pb2.DeviceRegistration.KeyRotationInformation()
        rotation.rotatedEIKs.add().encryptedEIK = BLOB_OLD
        registration.keyRotationInformation = rotation.SerializeToString()
        return _device_list(registration)

    monkeypatch.setattr(key_check, "rotated_identity_keys", _failing)
    report = await _check(_coordinator(live=[_row()]), fetch=_fetch)

    assert report["fresh_error"] is None
    assert report["sources"][SOURCE_FRESH]["decrypts_to"] == [fingerprint(EIK_NOW)]
    assert report["registration"]["derived_keys"]["ring_key"]["matches"] is True
    rotation = report["registration"]["key_rotation"]
    # Not tried, so not "did not decrypt"; the class says why.
    assert rotation["chain_error"] == "RuntimeError"
    (rotated,) = rotation["rotated_keys"]
    assert rotated["decrypted"] is None
    assert rotated["fingerprint"] is None
    assert rotated["derived_keys"] is None
    assert BLOB_OLD.hex() not in json.dumps(report)


@pytest.mark.asyncio
async def test_the_report_carries_no_key_and_is_plain_data() -> None:
    """Truth values, counts, dates and fingerprints; nothing else."""

    async def _fetch() -> Any:
        registration = _registration()
        rotation = DeviceUpdate_pb2.DeviceRegistration.KeyRotationInformation()
        rotation.rotatedEIKs.add().encryptedEIK = BLOB_OLD
        registration.keyRotationInformation = rotation.SerializeToString()
        return _device_list(registration)

    coordinator = _coordinator(
        cache={
            CANONICAL_ID: _row(
                key=EIK_OLD,
                identity_key_candidates=[EIK_OLD, EIK_NOW],
                encrypted_account_key=ACCOUNT_KEY,
                name="a tracker name",
            )
        },
        live=[_row(encrypted_account_key=ACCOUNT_KEY)],
    )
    report = await _check(coordinator, fetch=_fetch)

    text = json.dumps(report)  # Serialisable as a service response.
    secrets = _secret_forms(EIK_NOW, EIK_OLD, BLOB_NOW, BLOB_OLD, ACCOUNT_KEY)
    for suffix in (0x01, 0x02, 0x03):
        secrets += _secret_forms(calculate_truncated_sha256(EIK_NOW, suffix))
    for form in secrets:
        assert form not in text
    assert "a tracker name" not in text
    assert CANONICAL_ID not in text
    assert REGISTRY_ID not in text

    def _leaves(value: Any) -> list[Any]:
        if isinstance(value, dict):
            return [leaf for item in value.values() for leaf in _leaves(item)]
        if isinstance(value, list):
            return [leaf for item in value for leaf in _leaves(item)]
        return [value]

    for leaf in _leaves(report):
        assert leaf is None or isinstance(leaf, (bool, int, str)), leaf
        if isinstance(leaf, str):
            # A fingerprint, a date or a class name: never long enough for a key.
            assert len(leaf) <= 32, leaf


# ---------------------------------------------------------------------------
# The two functions that reach outside
# ---------------------------------------------------------------------------


# Arbitrary wrapping keys and an account name for the read-only decryption.
OWNER_KEY = bytes(range(200, 232))
SHARED_KEY = bytes(range(32, 64))
ACCOUNT = "user@example.invalid"


class _RecordingCache:
    """Token cache double: serves ``get`` from a table, records everything else.

    An exception in the table is raised by ``get``, as by an unreadable entry.
    """

    def __init__(self, values: dict[str, Any]) -> None:
        self.values = dict(values)
        self.reads: list[str] = []
        self.writes: list[tuple[str, tuple[Any, ...]]] = []

    async def get(self, name: str) -> Any:
        self.reads.append(name)
        value = self.values.get(name)
        if isinstance(value, Exception):
            raise value
        return value

    def __getattr__(self, name: str) -> Any:
        # set, get_or_set, sync_set, sync_pop, async_set_cached_value, ...
        def _record(*args: Any, **_kwargs: Any) -> None:
            self.writes.append((name, args))

        return _record


def _wrapping_cache(*, owner: bool = True, shared: bool = True) -> _RecordingCache:
    """A cache under the entry names the regular readers use."""
    from custom_components.googlefindmy.KeyBackup import shared_key_retrieval
    from custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices import (
        get_owner_key,
    )

    values: dict[str, Any] = {"username": ACCOUNT}
    if owner:
        values[get_owner_key._user_cache_key(ACCOUNT)] = {
            "key": OWNER_KEY.hex(),
            "version": 3,
        }
    if shared:
        values[shared_key_retrieval._CACHE_KEY_BASE] = SHARED_KEY.hex()
    return _RecordingCache(values)


def _seal(key: bytes, wrapping_key: bytes, *, aad: bytes | None = None) -> bytes:
    from custom_components.googlefindmy.KeyBackup.cloud_key_decryptor import (
        encrypt_aes_gcm,
    )

    return encrypt_aes_gcm(wrapping_key, key, additional_data=aad)


@pytest.fixture
def outside_calls(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Replace every function of the regular key path that reaches outside."""
    from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker import (
        decrypt_locations,
    )
    from custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices import (
        get_owner_key,
    )

    calls: list[str] = []

    def _recorder(name: str) -> Any:
        async def _async(*_args: Any, **_kwargs: Any) -> Any:
            calls.append(name)
            raise AssertionError(name)

        return _async

    for module, names in (
        (
            decrypt_locations,
            (
                "async_retrieve_identity_key",
                "async_get_owner_key",
                "async_get_shared_key",
                "async_get_eid_info",
                "async_get_vault_owner_key",
            ),
        ),
        (get_owner_key, ("async_get_eid_info",)),
        (key_check, ("async_request_device_list",)),
    ):
        for name in names:
            monkeypatch.setattr(module, name, _recorder(name))
    for name in (
        "claim_owner_key_spot_refresh",
        "record_owner_key_version_gap",
        "record_owner_key_version_resolved",
    ):

        def _sync(*_args: Any, _name: str = name, **_kwargs: Any) -> Any:
            calls.append(_name)
            raise AssertionError(_name)

        monkeypatch.setattr(decrypt_locations, name, _sync)
    return calls


@pytest.mark.asyncio
async def test_the_read_only_decryption_reads_the_cache_once_and_writes_nothing(
    outside_calls: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    """The check decrypts without the regular path's side effects.

    One blob opens under the owner key, one under nothing at all. Neither
    writes to or deletes from the token cache, sends a request, takes a
    refresh claim or logs an ERROR.
    """
    cache = _wrapping_cache()
    decryptor = key_check.ReadOnlyKeyDecryptor(cache)
    good = _seal(EIK_NOW, OWNER_KEY)
    hopeless = _seal(EIK_OLD, b"\x77" * 32)
    rows = [_row(blob=good), _row(blob=hopeless), _row(blob=good)]
    coordinator = _coordinator(
        cache={CANONICAL_ID: rows[0]}, live=[rows[1]], last=[rows[2]]
    )

    async def _decrypt(blob: bytes, version: int | None) -> list[bytes]:
        return await decryptor.decrypt(blob, version, envelope_aad="device-1")

    with caplog.at_level(logging.DEBUG):
        report = await _check(coordinator, decrypt=_decrypt)
        with pytest.raises(key_check.IdentityKeyNotDecryptedError):
            await decryptor.decrypt(hopeless)

    assert report["sources"][SOURCE_CACHE]["decrypts_to"] == [fingerprint(EIK_NOW)]
    assert report["sources"][SOURCE_LAST]["decrypts_to"] == [fingerprint(EIK_NOW)]
    live = report["sources"][SOURCE_LIVE]
    assert live["decrypts_to"] == []
    assert live["decrypt_error"] == "IdentityKeyNotDecryptedError"
    assert cache.writes == []
    assert outside_calls == []
    # Nothing logs, at any level.
    assert caplog.records == []
    # Read once: the account name, then the first owner and shared key entry.
    assert cache.reads == ["username", f"owner_key_{ACCOUNT}", "shared_key"]


@pytest.mark.asyncio
async def test_each_distinct_blob_is_decrypted_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    offloaded: list[Any] = []
    real_to_thread = asyncio.to_thread

    async def _counting(func: Any, /, *args: Any, **kwargs: Any) -> Any:
        offloaded.append(func)
        return await real_to_thread(func, *args, **kwargs)

    monkeypatch.setattr(asyncio, "to_thread", _counting)
    decryptor = key_check.ReadOnlyKeyDecryptor(_wrapping_cache())
    blob = _seal(EIK_NOW, OWNER_KEY)
    for version in (3, None, 3):
        assert await decryptor.decrypt(blob, version) == [EIK_NOW]
    assert offloaded == [key_check.unwrap_identity_key]


@pytest.mark.asyncio
async def test_the_read_only_decryption_tries_the_forms_of_the_regular_path() -> None:
    from custom_components.googlefindmy.FMDNCrypto.mcu_utils import flip_bits

    decryptor = key_check.ReadOnlyKeyDecryptor(_wrapping_cache())
    # Shared key, bit-inverted blob (MCU tracker).
    assert await decryptor.decrypt(flip_bits(_seal(EIK_NOW, SHARED_KEY), True)) == [
        EIK_NOW
    ]
    # Envelope form bound to the device id.
    envelope = _seal(EIK_OLD, OWNER_KEY, aad=b"device-1")
    assert await decryptor.decrypt(envelope, envelope_aad="device-1") == [EIK_OLD]
    with pytest.raises(key_check.IdentityKeyNotDecryptedError):
        await decryptor.decrypt(envelope, envelope_aad="device-2")


@pytest.mark.asyncio
async def test_without_a_cached_owner_key_nothing_is_fetched(
    outside_calls: list[str],
) -> None:
    cache = _wrapping_cache(owner=False)
    decryptor = key_check.ReadOnlyKeyDecryptor(cache)
    # The shared key alone still opens what it wraps.
    assert await decryptor.decrypt(_seal(EIK_NOW, SHARED_KEY)) == [EIK_NOW]
    with pytest.raises(key_check.OwnerKeyNotCachedError):
        await decryptor.decrypt(_seal(EIK_NOW, OWNER_KEY))
    empty = key_check.ReadOnlyKeyDecryptor(_RecordingCache({}))
    with pytest.raises(key_check.OwnerKeyNotCachedError):
        await empty.decrypt(_seal(EIK_NOW, OWNER_KEY))
    assert cache.writes == []
    assert outside_calls == []


@pytest.mark.asyncio
async def test_a_stored_key_in_another_form_is_read_and_left_alone() -> None:
    import base64

    cache = _RecordingCache(
        {
            "owner_key": base64.b64encode(OWNER_KEY).decode(),
            "shared_key": "not a key",
        }
    )
    decryptor = key_check.ReadOnlyKeyDecryptor(cache)
    assert await decryptor.decrypt(_seal(EIK_NOW, OWNER_KEY)) == [EIK_NOW]
    assert cache.writes == []


@pytest.mark.asyncio
async def test_a_prefixed_hex_key_is_read_and_a_truncated_one_is_not() -> None:
    import base64

    cache = _RecordingCache(
        {
            "owner_key": f"0x{OWNER_KEY.hex()}",
            # Neither hex nor base64: one character too many for whole bytes.
            "shared_key": base64.b64encode(SHARED_KEY).decode()[:41],
        }
    )
    decryptor = key_check.ReadOnlyKeyDecryptor(cache)
    assert await decryptor.decrypt(_seal(EIK_NOW, OWNER_KEY)) == [EIK_NOW]
    with pytest.raises(key_check.IdentityKeyNotDecryptedError):
        await decryptor.decrypt(_seal(EIK_NOW, SHARED_KEY))
    assert cache.writes == []


@pytest.mark.asyncio
async def test_an_unreadable_cache_entry_holds_no_key() -> None:
    """A failing read is skipped like an empty entry and nothing is repaired.

    Without the account name, only the entries named without it are read.
    """
    cache = _RecordingCache(
        {
            "username": OSError("store not readable"),
            "owner_key": OWNER_KEY.hex(),
            "shared_key": OSError("store not readable"),
        }
    )
    decryptor = key_check.ReadOnlyKeyDecryptor(cache)
    assert await decryptor.decrypt(_seal(EIK_NOW, OWNER_KEY)) == [EIK_NOW]
    with pytest.raises(key_check.IdentityKeyNotDecryptedError):
        await decryptor.decrypt(_seal(EIK_NOW, SHARED_KEY))
    assert cache.reads == ["username", "owner_key", "shared_key"]
    assert cache.writes == []


@pytest.mark.asyncio
async def test_a_blob_of_no_known_length_decrypts_to_nothing() -> None:
    decryptor = key_check.ReadOnlyKeyDecryptor(_wrapping_cache())
    with pytest.raises(key_check.IdentityKeyNotDecryptedError):
        await decryptor.decrypt(b"\x5a" * 40, envelope_aad="device-1")


@pytest.mark.asyncio
async def test_an_identity_without_a_readable_key_is_left_out(
    outside_calls: list[str],
) -> None:
    """As the resolver leaves it out: there is nothing to decrypt."""
    decryptor = key_check.ReadOnlyKeyDecryptor(_wrapping_cache())
    derivation = await key_check.async_resolver_identities(
        [
            SimpleNamespace(identity_key=None, encrypted_identity_key=None),
            SimpleNamespace(identity_key=None, encrypted_identity_key="no hex"),
        ],
        decryptor,
    )
    assert derivation.identities == []
    # Nothing was tried, so nothing is listed as not decrypted.
    assert derivation.not_decrypted == []
    assert outside_calls == []


@pytest.mark.asyncio
async def test_the_resolver_identities_are_derived_without_its_key_path(
    outside_calls: list[str],
) -> None:
    from custom_components.googlefindmy.FMDNCrypto.mcu_utils import flip_bits

    decryptor = key_check.ReadOnlyKeyDecryptor(_wrapping_cache())
    plain = SimpleNamespace(identity_key=EIK_OLD, pair_date=PAIR_OLD)
    sealed = SimpleNamespace(
        identity_key=None,
        encrypted_identity_key=_seal(EIK_NOW, OWNER_KEY, aad=REGISTRY_ID.encode()),
        registry_id=REGISTRY_ID,
        pair_date=PAIR_NOW,
        secrets_creation_date=None,
    )
    hopeless = SimpleNamespace(
        identity_key=None, encrypted_identity_key=_seal(EIK_NOW, b"\x01" * 32)
    )
    mcu = SimpleNamespace(
        identity_key=None,
        encrypted_identity_key=flip_bits(_seal(EIK_OLD, OWNER_KEY), True),
        fast_pair_model_id="003200",
    )

    derivation = await key_check.async_resolver_identities(
        [plain, sealed, hopeless, mcu], decryptor
    )
    identities = derivation.identities

    assert identities[0] is plain
    assert [identity.identity_key for identity in identities] == [
        EIK_OLD,
        EIK_NOW,
        EIK_OLD,
    ]
    assert identities[1].pair_date == PAIR_NOW
    assert derivation.not_decrypted == ["IdentityKeyNotDecryptedError"]
    assert outside_calls == []


class _TokenKeyCache:
    """A token cache that records every key read and written."""

    def __init__(self, entry_id: str | None, data: dict[str, Any]) -> None:
        if entry_id is not None:
            self.entry_id = entry_id
        self.data = dict(data)
        self.reads: list[str] = []
        self.writes: list[str] = []

    async def async_get_cached_value(self, key: str) -> Any:
        self.reads.append(key)
        return self.data.get(key)

    async def async_set_cached_value(self, key: str, value: Any) -> None:
        self.writes.append(key)
        self.data[key] = value

    async def get(self, key: str) -> Any:
        return await self.async_get_cached_value(key)

    async def set(self, key: str, value: Any) -> None:
        await self.async_set_cached_value(key, value)


@pytest.mark.asyncio
async def test_the_fetch_adapter_parses_the_list_and_hands_it_to_nobody(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
    payload = _device_list(_registration()).SerializeToString().hex()

    async def _request(*args: Any, **kwargs: Any) -> str:
        calls.append((args, kwargs))
        return payload

    monkeypatch.setattr(key_check, "async_request_device_list", _request)
    session = object()
    cache = _TokenKeyCache(" entry-1 ", {"username": "user@example.invalid"})
    device_list = await key_check.async_fetch_device_list(session=session, cache=cache)
    # The arguments the poll passes (GoogleFindMyAPI.async_get_basic_device_list).
    assert calls == [
        (
            ("user@example.invalid",),
            {
                "session": session,
                "cache": cache,
                "cache_get": cache.async_get_cached_value,
                "cache_set": cache.async_set_cached_value,
                "namespace": "entry-1",
            },
        )
    ]
    assert find_device(device_list, CANONICAL_ID) is not None


@pytest.mark.asyncio
async def test_the_fetch_adapter_leaves_a_missing_name_and_scope_to_the_transport(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
    payload = _device_list(_registration()).SerializeToString().hex()

    async def _request(*args: Any, **kwargs: Any) -> str:
        calls.append((args, kwargs))
        return payload

    class _NoName(_TokenKeyCache):
        async def async_get_cached_value(self, key: str) -> Any:
            raise RuntimeError("cache closed")

    monkeypatch.setattr(key_check, "async_request_device_list", _request)
    for cache in (_TokenKeyCache(None, {}), _NoName("  ", {})):
        await key_check.async_fetch_device_list(session=None, cache=cache)
    assert [args for args, _kwargs in calls] == [(None,), (None,)]
    assert [kwargs["namespace"] for _args, kwargs in calls] == [None, None]


@pytest.mark.asyncio
async def test_the_fetch_reads_and_writes_the_token_cache_keys_the_poll_does() -> None:
    """Through the real request helper and transport, up to the network.

    Handing the helper the cache accessors without the namespace made it
    prefix every key and the transport prefix it again
    (``entry-1:entry-1:...``): the check missed the poll's token metadata
    and left keys of its own in the token cache.
    """
    from custom_components.googlefindmy.api import (  # noqa: PLC0415
        GoogleFindMyAPI,
    )

    user = "user@example.invalid"
    stored = {
        "username": user,
        f"entry-1:adm_token_{user}": "token",
        f"entry-1:adm_token_issued_at_{user}": 1.0,
        f"entry-1:adm_probe_next_at_{user}": 9.0e18,
    }

    class _Unreachable(Exception):
        pass

    class _Session:
        def post(self, *_args: Any, **_kwargs: Any) -> Any:
            raise _Unreachable

    async def _poll(cache: _TokenKeyCache) -> None:
        await GoogleFindMyAPI(
            cast(Any, cache), session=cast(Any, _Session())
        ).async_get_basic_device_list()

    async def _check(cache: _TokenKeyCache) -> None:
        await key_check.async_fetch_device_list(session=_Session(), cache=cache)

    seen: list[tuple[list[str], list[str]]] = []
    for call in (_poll, _check):
        cache = _TokenKeyCache("entry-1", stored)
        with pytest.raises(Exception):  # noqa: B017, PT011 - the network is cut
            await call(cache)
        seen.append(([key for key in cache.reads if key != "username"], cache.writes))

    poll, check = seen
    assert check == poll
    assert not any(key.startswith("entry-1:entry-1:") for key in check[0] + check[1])


# ---------------------------------------------------------------------------
# Choices the real paths make, pinned one by one
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("needed", "error"),
    [
        (4, "OwnerKeyVersionGapError"),
        (3, "IdentityKeyNotDecryptedError"),
        (None, "IdentityKeyNotDecryptedError"),
    ],
)
async def test_a_key_that_needs_a_newer_owner_key_is_named_a_version_gap(
    needed: int | None, error: str
) -> None:
    decryptor = key_check.ReadOnlyKeyDecryptor(_wrapping_cache(shared=False))
    hopeless = _seal(EIK_NOW, b"\x42" * 32)
    with pytest.raises(key_check.IdentityKeyNotDecryptedError) as raised:
        await decryptor.decrypt(hopeless, needed)
    assert type(raised.value).__name__ == error


@pytest.mark.asyncio
async def test_an_owner_key_without_a_stored_version_names_no_gap() -> None:
    from custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices import (
        get_owner_key,
    )

    cache = _RecordingCache(
        {"username": ACCOUNT, get_owner_key._user_cache_key(ACCOUNT): OWNER_KEY.hex()}
    )
    decryptor = key_check.ReadOnlyKeyDecryptor(cache)
    with pytest.raises(key_check.IdentityKeyNotDecryptedError) as raised:
        await decryptor.decrypt(_seal(EIK_NOW, b"\x42" * 32), 9)
    assert type(raised.value) is key_check.IdentityKeyNotDecryptedError


def test_the_owner_key_is_tried_before_the_shared_key_and_flips_follow() -> None:
    """A 48-byte blob opens under any key: the order decides what comes first.

    The location path tries the owner key, then the shared key, each as
    stored and then inverted; the resolver tries the inverted blob first for
    an MCU tracker.
    """
    from custom_components.googlefindmy.KeyBackup.cloud_key_decryptor import (
        decrypt_eik,
    )

    blob = b"\x5c" * 48
    keys = key_check.unwrap_identity_key(
        blob, [OWNER_KEY, SHARED_KEY], envelope_aad=None
    )
    assert keys == [
        decrypt_eik(OWNER_KEY, blob),
        decrypt_eik(OWNER_KEY, flip_bits(blob, True)),
        decrypt_eik(SHARED_KEY, blob),
        decrypt_eik(SHARED_KEY, flip_bits(blob, True)),
    ]
    flipped_first = key_check.unwrap_identity_key(
        blob, [OWNER_KEY], envelope_aad=None, flipped_first=True
    )
    assert flipped_first == [
        decrypt_eik(OWNER_KEY, flip_bits(blob, True)),
        decrypt_eik(OWNER_KEY, blob),
    ]


@pytest.mark.asyncio
async def test_the_resolver_stand_in_takes_the_first_key_that_opens() -> None:
    from custom_components.googlefindmy.KeyBackup.cloud_key_decryptor import (
        decrypt_eik,
    )

    blob = b"\x5c" * 48
    decryptor = key_check.ReadOnlyKeyDecryptor(_wrapping_cache())
    mcu = SimpleNamespace(
        identity_key=None, encrypted_identity_key=blob, fast_pair_model_id="003200"
    )
    (identity,) = (
        await key_check.async_resolver_identities([mcu], decryptor)
    ).identities
    assert identity.identity_key == decrypt_eik(OWNER_KEY, flip_bits(blob, True))


@pytest.mark.asyncio
async def test_only_identity_keys_of_the_right_length_count_for_the_resolver() -> None:
    report = await _check(
        _coordinator(live=[_row()]),
        resolver=[_identity(EIK_NOW[:16]), _identity(EIK_NOW)],
    )
    assert report["resolver"]["identity_keys"] == [fingerprint(EIK_NOW)]


@pytest.mark.asyncio
async def test_one_shared_key_is_enough_for_a_match() -> None:
    """One key in common is a match, on either side of the comparison."""
    other = bytes(range(150, 182))
    row = _row(key=EIK_NOW) | {"identity_key_candidates": [EIK_NOW, other]}
    report = await _check(
        _coordinator(live=[row]),
        resolver=[_identity(EIK_NOW), _identity(EIK_OLD)],
    )
    live = report["sources"][SOURCE_LIVE]
    # The resolver holds two keys, the source yields one of them.
    assert live["resolver_key_found"] is True
    # The record carries two plaintext keys, its encrypted key opens to one.
    assert live["plaintext_matches_encrypted"] is True


@pytest.mark.asyncio
async def test_a_decryption_that_outlasts_its_step_is_reported_by_class(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    monkeypatch.setattr(key_check, "STEP_TIMEOUT_S", 0.01)

    async def _slow(_blob: bytes, _version: int | None) -> list[bytes]:
        await asyncio.sleep(0.05)
        return [EIK_NOW]

    report = await _check(_coordinator(live=[_row()]), decrypt=_slow)
    assert report["sources"][SOURCE_LIVE]["decrypt_error"] == "TimeoutError"


def test_the_record_is_looked_up_by_the_ids_in_the_coordinator_order() -> None:
    """Canonical id, then its last segment, then the Home Assistant device id."""
    full = {"identity_key": EIK_NOW}
    short = {"identity_key": EIK_OLD}
    registry = {"identity_key": bytes(range(150, 182))}
    for records, expected in (
        ({CANONICAL_ID: full, "device-1": short, REGISTRY_ID: registry}, EIK_NOW),
        ({"device-1": short, REGISTRY_ID: registry}, EIK_OLD),
        ({REGISTRY_ID: registry}, registry["identity_key"]),
    ):
        (cache, _live, _last) = key_check.coordinator_sources(
            _coordinator(cache=records),
            canonical_id=CANONICAL_ID,
            registry_id=REGISTRY_ID,
        )
        assert cache.identity_keys == (expected,)


# ---------------------------------------------------------------------------
# Owner key version gaps: the vault entry the resolver reads (issue #246)
# ---------------------------------------------------------------------------

# The owner key of version 4, wrapped in the vault with the shared key; the
# cache holds version 3 (``_wrapping_cache``). Arbitrary test bytes.
OWNER_KEY_V4 = bytes(range(64, 96))


def _vault_field(*entries: tuple[int, bytes]) -> Any:
    from custom_components.googlefindmy.KeyBackup.vault_web_api import (
        FINDER_HW_DOMAIN,
        VaultEntry,
        to_bundle_field,
    )

    return to_bundle_field(
        VaultEntry(version, 1, FINDER_HW_DOMAIN, wrapped)
        for version, wrapped in entries
    )


def _gap_cache(**extra: Any) -> _RecordingCache:
    """Cached owner key version 3, the vault holds version 4."""
    cache = _wrapping_cache()
    cache.values["owner_key_versions"] = _vault_field(
        (4, _seal(OWNER_KEY_V4, SHARED_KEY))
    )
    cache.values.update(extra)
    return cache


@pytest.mark.asyncio
async def test_a_version_gap_is_closed_by_the_vault_entry_as_the_resolver_closes_it(
    outside_calls: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    """The case the regular path decrypts through the vault (issue #246)."""
    from custom_components.googlefindmy.eid_resolver import DeviceIdentity

    cache = _gap_cache()
    decryptor = key_check.ReadOnlyKeyDecryptor(cache)
    blob = _seal(EIK_NOW, OWNER_KEY_V4, aad=REGISTRY_ID.encode())
    identity = DeviceIdentity(
        registry_id=REGISTRY_ID,
        canonical_id="device-1",
        identity_key=None,
        encrypted_identity_key=blob,
        owner_key_version=4,
    )

    async def _decrypt(blob: bytes, version: int | None) -> list[bytes]:
        return await decryptor.decrypt(blob, version, envelope_aad=REGISTRY_ID)

    with caplog.at_level(logging.DEBUG):
        derivation = await key_check.async_resolver_identities([identity], decryptor)
        report = await _check(
            _coordinator(live=[{**_row(blob=blob), "owner_key_version": 4}]),
            resolver=derivation.identities,
            decrypt=_decrypt,
        )

    assert [item.identity_key for item in derivation.identities] == [EIK_NOW]
    assert derivation.not_decrypted == []
    live = report["sources"][SOURCE_LIVE]
    assert live["decrypts_to"] == [fingerprint(EIK_NOW)]
    assert live["decrypt_error"] is None
    assert report["resolver"]["identity_keys"] == [fingerprint(EIK_NOW)]
    assert cache.writes == []
    assert outside_calls == []
    assert caplog.records == []
    assert cache.reads.count("owner_key_versions") == 1


class _VaultLookupCache:
    """A token cache the regular vault lookup can read and normalize in."""

    def __init__(self, values: dict[str, Any]) -> None:
        self.values = dict(values)
        self.writes: list[str] = []

    async def get(self, name: str) -> Any:
        return self.values.get(name)

    async def set(self, name: str, value: Any) -> None:
        self.writes.append(name)
        self.values[name] = value

    async def async_get_cached_value(self, name: str) -> Any:
        return await self.get(name)

    async def async_set_cached_value(self, name: str, value: Any) -> None:
        await self.set(name, value)


def _pem(key: bytes) -> str:
    import base64

    body = base64.b64encode(key).decode()
    return f"-----BEGIN SHARED KEY-----\n{body}\n-----END SHARED KEY-----\n"


def _b64url(key: bytes) -> str:
    import base64

    return base64.urlsafe_b64encode(key).decode().rstrip("=")


_FOUND = _vault_field((4, _seal(OWNER_KEY_V4, SHARED_KEY)))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("variant", "field_value", "shared", "version", "short"),
    [
        ("found", _FOUND, SHARED_KEY.hex(), 4, False),
        ("wrong length", _FOUND, SHARED_KEY.hex(), 4, True),
        ("version missing", _FOUND, SHARED_KEY.hex(), 5, False),
        ("foreign shape", {"4": "not an entry"}, SHARED_KEY.hex(), 4, False),
        ("field missing", None, SHARED_KEY.hex(), 4, False),
        ("shared key base64url", _FOUND, _b64url(SHARED_KEY), 4, False),
        ("shared key in PEM armour", _FOUND, _pem(SHARED_KEY), 4, False),
    ],
)
async def test_the_vault_stage_matches_the_regular_lookup(
    monkeypatch: pytest.MonkeyPatch,
    variant: str,
    field_value: Any,
    shared: str,
    version: int,
    short: bool,
) -> None:
    """The check picks the owner key ``async_get_vault_owner_key`` picks."""
    from custom_components.googlefindmy.KeyBackup import shared_key_retrieval
    from custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices import (
        get_owner_key,
    )

    if short:
        for module in (key_check, get_owner_key):
            monkeypatch.setattr(
                module, "decrypt_owner_key", lambda _shared, _blob: b"\x01" * 16
            )
    values: dict[str, Any] = {
        "username": ACCOUNT,
        get_owner_key._user_cache_key(ACCOUNT): {"key": OWNER_KEY.hex(), "version": 3},
        shared_key_retrieval._CACHE_KEY_BASE: shared,
    }
    if field_value is not None:
        values["owner_key_versions"] = field_value

    lookup = await get_owner_key.async_get_vault_owner_key(
        cache=_VaultLookupCache(values), version=version
    )
    checked = await key_check.ReadOnlyKeyDecryptor(
        _RecordingCache(values)
    )._vault_owner_key(version)

    assert lookup.key == checked
    found = variant == "found" or variant.startswith("shared key")
    # Positive control: the regular lookup really opened the entry, so the
    # equality above is not two failures agreeing.
    assert (lookup.status == "found") is found
    assert (lookup.key == OWNER_KEY_V4) is found


@pytest.mark.asyncio
async def test_with_a_vault_entry_the_cached_owner_key_no_longer_decides() -> None:
    """As in the resolver, the vault key replaces the cached one."""
    decryptor = key_check.ReadOnlyKeyDecryptor(_gap_cache())
    with pytest.raises(key_check.IdentityKeyNotDecryptedError) as raised:
        await decryptor.decrypt(_seal(EIK_NOW, OWNER_KEY), 4)
    assert type(raised.value) is key_check.IdentityKeyNotDecryptedError
    # Without the gap the cached owner key still opens the same blob.
    assert await decryptor.decrypt(_seal(EIK_NOW, OWNER_KEY), 3) == [EIK_NOW]


@pytest.mark.asyncio
async def test_a_vault_key_is_unwrapped_once_and_memoized_apart(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One unwrap per version; a cached-key result never answers a vault one."""
    import asyncio

    offloaded: list[Any] = []
    real_to_thread = asyncio.to_thread

    async def _counting(func: Any, /, *args: Any, **kwargs: Any) -> Any:
        offloaded.append(func)
        return await real_to_thread(func, *args, **kwargs)

    monkeypatch.setattr(asyncio, "to_thread", _counting)
    decryptor = key_check.ReadOnlyKeyDecryptor(_gap_cache())
    blob = _seal(EIK_NOW, OWNER_KEY_V4)
    with pytest.raises(key_check.IdentityKeyNotDecryptedError):
        await decryptor.decrypt(blob, 3)
    assert await decryptor.decrypt(blob, 4) == [EIK_NOW]
    assert await decryptor.decrypt(blob, 4) == [EIK_NOW]
    assert offloaded.count(key_check.decrypt_owner_key) == 1
    assert offloaded.count(key_check.unwrap_identity_key) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field", [None, OSError("not readable")], ids=["empty", "unreadable"]
)
async def test_a_vault_field_without_entries_is_read_once(field: Any) -> None:
    """No entry is a result too: a second version gap does not read again."""
    cache = _gap_cache(owner_key_versions=field)
    decryptor = key_check.ReadOnlyKeyDecryptor(cache)
    for version in (4, 5):
        with pytest.raises(key_check.OwnerKeyVersionGapError):
            await decryptor.decrypt(_seal(EIK_NOW, OWNER_KEY_V4), version)
    assert cache.reads.count("owner_key_versions") == 1
    assert cache.writes == []


@pytest.mark.asyncio
async def test_the_vault_field_is_read_once_for_several_versions() -> None:
    """A second version needed from the vault reuses the entries read before."""
    owner_key_v5 = bytes(range(96, 128))
    cache = _gap_cache(
        owner_key_versions=_vault_field(
            (4, _seal(OWNER_KEY_V4, SHARED_KEY)),
            (5, _seal(owner_key_v5, SHARED_KEY)),
        )
    )
    decryptor = key_check.ReadOnlyKeyDecryptor(cache)
    assert await decryptor.decrypt(_seal(EIK_NOW, OWNER_KEY_V4), 4) == [EIK_NOW]
    assert await decryptor.decrypt(_seal(EIK_NOW, owner_key_v5), 5) == [EIK_NOW]
    assert cache.reads.count("owner_key_versions") == 1
    assert cache.writes == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("variant", "extra"),
    [
        ("no entry for the version", {}),
        (
            "entry does not open",
            {"owner_key_versions": _vault_field((4, b"\x00" * 60))},
        ),
        ("no shared key", {"shared_key": None}),
    ],
)
async def test_a_gap_the_vault_does_not_close_stays_a_version_gap(
    monkeypatch: pytest.MonkeyPatch, variant: str, extra: dict[str, Any]
) -> None:
    import asyncio

    offloaded: list[Any] = []
    real_to_thread = asyncio.to_thread

    async def _counting(func: Any, /, *args: Any, **kwargs: Any) -> Any:
        offloaded.append(func)
        return await real_to_thread(func, *args, **kwargs)

    monkeypatch.setattr(asyncio, "to_thread", _counting)
    cache = _gap_cache(**extra)
    if variant == "no entry for the version":
        cache.values["owner_key_versions"] = _vault_field(
            (5, _seal(OWNER_KEY_V4, SHARED_KEY))
        )
    decryptor = key_check.ReadOnlyKeyDecryptor(cache)
    with pytest.raises(key_check.OwnerKeyVersionGapError):
        await decryptor.decrypt(_seal(EIK_NOW, OWNER_KEY_V4), 4)
    assert cache.writes == []
    # Without an entry or a shared key nothing is unwrapped at all.
    unwraps = offloaded.count(key_check.decrypt_owner_key)
    assert unwraps == (1 if variant == "entry does not open" else 0)


@pytest.mark.asyncio
async def test_the_resolver_names_what_it_left_out() -> None:
    """In the order of the identities; one without a blob is not listed."""
    without_owner = key_check.ReadOnlyKeyDecryptor(_wrapping_cache(owner=False))
    gap = key_check.ReadOnlyKeyDecryptor(_wrapping_cache(shared=False))
    hopeless = _seal(EIK_NOW, b"\x42" * 32)
    gap_identity = SimpleNamespace(
        identity_key=None, encrypted_identity_key=hopeless, owner_key_version=4
    )
    no_owner_identity = SimpleNamespace(
        identity_key=None, encrypted_identity_key=hopeless
    )
    no_blob = SimpleNamespace(identity_key=None, encrypted_identity_key=None)

    first = await key_check.async_resolver_identities([gap_identity, no_blob], gap)
    second = await key_check.async_resolver_identities(
        [no_blob, no_owner_identity], without_owner
    )

    assert first == key_check.ResolverDerivation([], ["OwnerKeyVersionGapError"])
    assert second == key_check.ResolverDerivation([], ["OwnerKeyNotCachedError"])


@pytest.mark.asyncio
async def test_an_owner_key_entry_that_cannot_be_read_names_its_error() -> None:
    """The class of the failing read, not ``OwnerKeyNotCachedError``."""
    from custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices import (
        get_owner_key,
    )

    cache = _wrapping_cache(owner=False)
    cache.values[get_owner_key._user_cache_key(ACCOUNT)] = OSError("not readable")
    decryptor = key_check.ReadOnlyKeyDecryptor(cache)
    blob = _seal(EIK_NOW, OWNER_KEY)

    report = await _check(
        _coordinator(live=[_row(blob=blob)]),
        decrypt=decryptor.decrypt,
    )
    assert report["sources"][SOURCE_LIVE]["decrypt_error"] == "OSError"
    assert "not readable" not in json.dumps(report)
    # Raised again from the memo, with a fresh traceback each time.
    for _ in range(2):
        with pytest.raises(OSError) as raised:
            await decryptor.decrypt(blob)
        assert len(list(_traceback_frames(raised.value))) <= 2
    assert cache.writes == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("cached_version", "vault_reads", "opens"),
    [
        (3, 1, True),
        (0, 1, True),
        ("0", 1, True),
        ("3", 1, True),
        (None, 0, False),
        ("v3", 0, False),
    ],
)
async def test_the_cached_version_is_read_as_the_regular_reader_reads_it(
    cached_version: Any, vault_reads: int, opens: bool
) -> None:
    """Zero is a version older than 4; no version leaves the gap unknown."""
    from custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices import (
        get_owner_key,
    )

    cache = _gap_cache()
    cache.values[get_owner_key._user_cache_key(ACCOUNT)] = {
        "key": OWNER_KEY.hex(),
        "version": cached_version,
    }
    decryptor = key_check.ReadOnlyKeyDecryptor(cache)
    blob = _seal(EIK_NOW, OWNER_KEY_V4)

    if opens:
        assert await decryptor.decrypt(blob, 4) == [EIK_NOW]
    else:
        with pytest.raises(key_check.IdentityKeyNotDecryptedError):
            await decryptor.decrypt(blob, 4)
    assert cache.reads.count("owner_key_versions") == vault_reads
    assert cache.writes == []


@pytest.mark.asyncio
async def test_without_a_token_cache_the_owner_key_is_not_cached() -> None:
    """No cache is no cached key, not an ``AttributeError`` in the report."""
    decryptor = key_check.ReadOnlyKeyDecryptor(None)

    with pytest.raises(key_check.OwnerKeyNotCachedError):
        await decryptor.decrypt(_seal(EIK_NOW, OWNER_KEY), 4)


def _traceback_frames(err: BaseException) -> Any:
    tb = err.__traceback__
    while tb is not None:
        yield tb
        tb = tb.tb_next


@pytest.mark.asyncio
async def test_a_later_owner_key_entry_still_counts_after_a_failing_read() -> None:
    """A failing read is reported only when no owner key was read at all."""
    from custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices import (
        get_owner_key,
    )

    cache = _wrapping_cache(owner=False)
    cache.values[get_owner_key._user_cache_key(ACCOUNT)] = OSError("not readable")
    cache.values["owner_key"] = OWNER_KEY.hex()
    decryptor = key_check.ReadOnlyKeyDecryptor(cache)
    assert await decryptor.decrypt(_seal(EIK_NOW, OWNER_KEY)) == [EIK_NOW]
    with pytest.raises(key_check.IdentityKeyNotDecryptedError) as raised:
        await decryptor.decrypt(_seal(EIK_NOW, b"\x42" * 32))
    assert type(raised.value) is key_check.IdentityKeyNotDecryptedError


@pytest.mark.asyncio
async def test_the_first_failing_owner_key_read_is_the_one_reported() -> None:
    """Two unreadable owner key entries: the error of the first one counts."""
    from custom_components.googlefindmy.SpotApi.GetEidInfoForE2eeDevices import (
        get_owner_key,
    )

    first = OSError("first")
    cache = _wrapping_cache(owner=False)
    cache.values[get_owner_key._user_cache_key(ACCOUNT)] = first
    cache.values["owner_key"] = ValueError("second")
    decryptor = key_check.ReadOnlyKeyDecryptor(cache)
    with pytest.raises(OSError) as raised:
        await decryptor.decrypt(_seal(EIK_NOW, OWNER_KEY))
    assert raised.value is first
    assert cache.reads.count("owner_key") == 1


@pytest.mark.asyncio
async def test_a_pem_wrapped_key_is_read() -> None:
    cache = _RecordingCache(
        {"owner_key": _pem(OWNER_KEY), "shared_key": _pem(SHARED_KEY)}
    )
    decryptor = key_check.ReadOnlyKeyDecryptor(cache)
    assert await decryptor.decrypt(_seal(EIK_NOW, OWNER_KEY)) == [EIK_NOW]
    assert await decryptor.decrypt(_seal(EIK_OLD, SHARED_KEY)) == [EIK_OLD]
    assert cache.writes == []


@pytest.mark.asyncio
async def test_a_failing_vault_read_writes_nothing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    cache = _gap_cache(owner_key_versions=OSError("store not readable"))
    decryptor = key_check.ReadOnlyKeyDecryptor(cache)
    with caplog.at_level(logging.DEBUG):
        report = await _check(
            _coordinator(
                live=[
                    {**_row(blob=_seal(EIK_NOW, OWNER_KEY_V4)), "owner_key_version": 4}
                ]
            ),
            decrypt=decryptor.decrypt,
        )
    assert report["sources"][SOURCE_LIVE]["decrypt_error"] == "OwnerKeyVersionGapError"
    assert cache.writes == []
    assert caplog.records == []
