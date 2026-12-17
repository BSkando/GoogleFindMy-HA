# custom_components/googlefindmy/key_check.py
"""Read-only comparison of the key material held for one tracker.

A tracker that is heard over Bluetooth but not matched leaves one question:
is the identity key the integration derives EIDs from the one the tracker
runs on? The key reaches the resolver through several places, and they are
read in a fixed order (``IdentityOperations.get_active_device_identities``):

* ``cache``: the coordinator's per-device record, written by the decrypt
  path, so its plaintext key is the identity key the newest decrypted
  location response named;
* ``live``: the row of the current coordinator data;
* ``last``: the row of the last device list;
* ``fresh``: the device list fetched from Google for this check alone
  (``refresh``), which is handed to nobody and stored nowhere.

:func:`async_check_device_keys` reads each of them separately, decrypts the
encrypted identity key each one carries, and reports whether they agree with
each other and with the keys the resolver uses. For the fresh registration
it also reports whether the ring, recovery and unwanted tracking protection
keys stored with it are the ones the decrypted identity key yields (the
specification derives all three from it), and whether the registration lists
rotated identity keys.

Privacy (root ``AGENTS.md``, section 5): the report holds truth values,
counts, lengths, UTC calendar dates and :func:`fingerprint` values, never a
key, an EID, an address, an identifier or a name. Nothing here logs; a
rotation chain over the limit is not followed, so the chain's own DEBUG
record does not arise from a check either.

Reads only: no record or row is written. Encrypted identity keys
are decrypted by :class:`ReadOnlyKeyDecryptor`, which reads the owner key
and the shared key from the entry's token cache once and sends no request,
writes nothing and logs nothing; the regular retrieval is not used, because
its failure path may clear cached keys, request EID information and take
the poll cycle's refresh claim. The one function that reaches outside,
:func:`async_fetch_device_list`, sends the request a poll sends, with the
same account name, cache accessors and namespace, so it reads and writes the
same token cache keys and may renew the access token as any update does
(``docs/FMDN.md``, section S14, "What it touches").
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import hmac
import math
import re
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Final, NamedTuple

from cryptography.exceptions import InvalidTag

from google.protobuf.message import DecodeError

from .Auth.username_provider import username_string
from .coordinator.helpers.identity import (
    extract_pair_date,
    extract_secrets_creation_date,
)
from .FMDNCrypto.mcu_utils import flip_bits, is_mcu_tracker
from .FMDNCrypto.sha import calculate_truncated_sha256
from .KeyBackup.cloud_key_decryptor import decrypt_eik, decrypt_owner_key
from .KeyBackup.vault_web_api import (
    OWNER_KEY_VERSIONS_FIELD,
    VaultEntry,
    from_bundle_field,
)
from .NovaApi.ExecuteAction.LocateTracker.decrypt_locations import (
    _MAX_ROTATED_EIKS,
    _rotated_key_entries,
    _try_unwrap_aesgcm_envelope,
    rotated_identity_keys,
    with_rotated_identity_keys,
)
from .NovaApi.ListDevices.nbe_list_devices import async_request_device_list
from .ProtoDecoders import Common_pb2, DeviceUpdate_pb2
from .ProtoDecoders.decoder import canonic_id_entries

SOURCE_CACHE: Final = "cache"
SOURCE_LIVE: Final = "live"
SOURCE_LAST: Final = "last"
SOURCE_FRESH: Final = "fresh"

# Outcomes of the fresh fetch besides a registration.
FRESH_NOT_LISTED: Final = "device_not_listed"
FRESH_NO_REGISTRATION: Final = "no_registration"

# Wall-clock limit of each decryption of a source's encrypted identity key.
# The fresh fetch has none: it runs as long as the poll's request would.
STEP_TIMEOUT_S: Final = 30.0

IDENTITY_KEY_LENGTH: Final = 32

# A fingerprint is this many hex characters: 16 bits of a hash. Enough to
# tell the handful of keys of one device apart (two different keys share a
# fingerprint once in 65 536), and no help in finding a 256-bit key.
FINGERPRINT_HEX_CHARS: Final = 4

# The hash is taken over this label and the value, so that a fingerprint is
# no prefix of a value used elsewhere: SHA-256 over the bare identity key is
# the key own location reports are encrypted with.
_FINGERPRINT_LABEL: Final = b"googlefindmy.check_device_keys\x00"

# The keys the specification derives from the identity key, by the byte it
# appends before hashing (Find Hub Network Accessory Specification,
# "Authentication"), and the registration field each is stored in.
_DERIVED_KEYS: Final[tuple[tuple[str, int, str], ...]] = (
    ("recovery_key", 0x01, "recoveryKey"),
    ("ring_key", 0x02, "ringKey"),
    ("unwanted_tracking_key", 0x03, "unwantedTrackingKey"),
)

_UNIX_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)

# Token cache entries the decrypt path reads the two wrapping keys from, in
# the order it reads them (``SpotApi/GetEidInfoForE2eeDevices/get_owner_key.py``
# and ``KeyBackup/shared_key_retrieval.py``); ``{user}`` is the account name.
_OWNER_KEY_ENTRIES: Final = ("owner_key_{user}", "owner_key")
_SHARED_KEY_ENTRIES: Final = ("shared_key", "shared_key_{user}")
_WRAPPING_KEY_LENGTH: Final = 32
# The PEM armour both regular readers strip before decoding
# (``_try_base64_like`` in ``get_owner_key.py`` and
# ``shared_key_retrieval.py``).
_PEM_ARMOUR: Final = re.compile(r"-{5}BEGIN[^-]+-{5}|-{5}END[^-]+-{5}")

DecryptIdentityKey = Callable[[bytes, int | None], Awaitable[Sequence[bytes]]]
FetchDeviceList = Callable[[], Awaitable[Any]]


def fingerprint(value: bytes) -> str:
    """Return the short fingerprint of ``value`` for a report.

    Equal values give equal fingerprints, in every call and every source,
    which is all a comparison needs. See :data:`FINGERPRINT_HEX_CHARS` for
    why so short and :data:`_FINGERPRINT_LABEL` for the label.
    """
    digest = hashlib.sha256(_FINGERPRINT_LABEL + value).hexdigest()
    return digest[:FINGERPRINT_HEX_CHARS]


def utc_date(seconds: object) -> str | None:
    """Return the UTC calendar date of a Unix time, ``None`` if there is none.

    Zero and less count as none: zero is what an unset protobuf field reads
    as, and the dates compared here (pairing, secrets creation, reports)
    never lie before 1970.
    """
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)):
        return None
    if isinstance(seconds, float) and not math.isfinite(seconds):
        return None
    if seconds <= 0:
        return None
    try:
        return (_UNIX_EPOCH + timedelta(seconds=int(seconds))).date().isoformat()
    except (OverflowError, ValueError):
        return None


def _as_bytes(value: object) -> bytes | None:
    """Return a key or blob as bytes; rows carry bytes or hex text."""
    if isinstance(value, (bytes, bytearray)):
        return bytes(value) or None
    if isinstance(value, str) and value:
        try:
            return bytes.fromhex(value)
        except ValueError:
            return None
    return None


def _as_keys(value: object) -> list[bytes]:
    """Return the identity keys in ``value``: one key or a collection of them."""
    if isinstance(value, (bytes, bytearray, str)):
        one = _as_bytes(value)
        return [one] if one is not None else []
    if isinstance(value, Iterable):
        return [key for item in value if (key := _as_bytes(item)) is not None]
    return []


def _unique(keys: Iterable[bytes]) -> tuple[bytes, ...]:
    """Drop repeats, keep the order."""
    return tuple(dict.fromkeys(keys))


def _first(row: Mapping[str, Any], *names: str) -> object:
    """Return the first value of ``row`` under ``names`` that is set.

    An empty value counts as unset, as in the coordinator's lookups
    (``a or b``), so both read the same spelling.
    """
    for name in names:
        value = row.get(name)
        if value:
            return value
    return None


def _plain_int(value: object) -> int | None:
    """Return a positive whole number, also from its text form.

    Zero is ``None``: it is what an unset protobuf field reads as.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value > 0 else None
    if isinstance(value, str) and value.isdigit():
        return int(value) or None
    return None


def _stored_version(value: object) -> int | None:
    """Return the version stored beside a cached owner key.

    Read as ``async_get_owner_key`` reads it: any whole number, zero
    included, or its text form. The resolver compares that number with the
    version a tracker needs, so zero is a version here, not a missing one.
    """
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.isdigit():
        return int(value)
    return None


@dataclass(slots=True)
class SourceKeys:
    """What one source holds for the device. Key bytes stay in here.

    Attributes:
        name: One of the ``SOURCE_*`` constants.
        present: Whether the source has a record of the device at all.
        identity_keys: Plaintext identity keys the record carries.
        encrypted_identity_key: The encrypted identity key of the record.
        owner_key_version: The owner key version stored with it.
        encrypted_account_key: The encrypted Fast Pair account key.
        pair_date: Pairing date, Unix time.
        secrets_creation_date: Creation date of the secrets, Unix time.
        own_report: For the cache: whether the newest report was an own one.
        report_time: For the cache: time of the newest report, Unix time.
        decrypted: What ``encrypted_identity_key`` decrypts to now.
        decrypt_error: Class name of what the decryption raised, if anything.
    """

    name: str
    present: bool = False
    identity_keys: tuple[bytes, ...] = field(default=(), repr=False)
    encrypted_identity_key: bytes | None = field(default=None, repr=False)
    owner_key_version: int | None = None
    encrypted_account_key: bytes | None = field(default=None, repr=False)
    pair_date: int | None = None
    secrets_creation_date: int | None = None
    own_report: bool | None = None
    report_time: float | None = None
    decrypted: tuple[bytes, ...] = field(default=(), repr=False)
    decrypt_error: str | None = None

    @property
    def keys(self) -> tuple[bytes, ...]:
        """Every identity key the source yields: carried or decrypted."""
        return _unique((*self.identity_keys, *self.decrypted))


def read_row(name: str, row: Mapping[str, Any] | None) -> SourceKeys:
    """Read what a coordinator record holds, under the names it may use."""
    if not isinstance(row, Mapping):
        return SourceKeys(name)
    # The names the coordinator itself reads a key by (``coordinator/
    # identity.py``): rows carry the snake_case form or the camelCase form of
    # the payload. A key of another length than an identity key is left out,
    # as the coordinator discards it too.
    plaintext = _as_keys(_first(row, "identity_key", "identityKey", "eik"))
    plaintext += _as_keys(
        _first(row, "identity_key_candidates", "identityKeyCandidates")
    )
    own_report = row.get("is_own_report")
    report_time = row.get("last_seen")
    return SourceKeys(
        name,
        present=True,
        identity_keys=_unique(
            key for key in plaintext if len(key) == IDENTITY_KEY_LENGTH
        ),
        encrypted_identity_key=_as_bytes(
            _first(row, "encrypted_identity_key", "encryptedIdentityKey")
        ),
        owner_key_version=_plain_int(row.get("owner_key_version")),
        encrypted_account_key=_as_bytes(
            _first(row, "encrypted_account_key", "encryptedAccountKey")
        ),
        pair_date=extract_pair_date(row),
        secrets_creation_date=extract_secrets_creation_date(row),
        own_report=own_report if isinstance(own_report, bool) else None,
        report_time=(
            float(report_time)
            if isinstance(report_time, (int, float))
            and not isinstance(report_time, bool)
            else None
        ),
    )


def _time_seconds(raw: object) -> int | None:
    """Read ``raw`` as a ``Time`` message; ``None`` if it is none or unset."""
    blob = _as_bytes(raw)
    if blob is None:
        return None
    message = Common_pb2.Time()
    try:
        message.ParseFromString(blob)
    except DecodeError:
        return None
    return _plain_int(message.seconds)


def read_registration(registration: Any) -> SourceKeys:
    """Read what a ``DeviceRegistration`` fetched for this check holds."""
    secrets = registration.encryptedUserSecrets
    creation = secrets.creationDate.seconds if secrets.HasField("creationDate") else 0
    return SourceKeys(
        SOURCE_FRESH,
        present=True,
        encrypted_identity_key=_as_bytes(secrets.encryptedIdentityKey),
        owner_key_version=_plain_int(secrets.ownerKeyVersion),
        encrypted_account_key=_as_bytes(secrets.encryptedAccountKey),
        pair_date=_plain_int(registration.pairDate),
        secrets_creation_date=_plain_int(creation),
    )


def _derived_keys_report(registration: Any, keys: Sequence[bytes]) -> dict[str, Any]:
    """Compare the stored derived keys with those the identity keys yield.

    ``matches`` is ``None`` where the comparison cannot be made: nothing is
    stored, no identity key was decrypted, or the stored value does not have
    the length of a derived key (it may then be stored in another form).
    """
    report: dict[str, Any] = {}
    for name, suffix, field_name in _DERIVED_KEYS:
        stored = _as_bytes(getattr(registration, field_name, None))
        matches: bool | None = None
        if stored is not None and keys:
            # Several keys only when the encrypted key decrypted in more than
            # one way; a match with any of them counts. All have one length.
            derived = [calculate_truncated_sha256(key, suffix) for key in keys]
            if len(stored) == len(derived[0]):
                matches = any(hmac.compare_digest(stored, item) for item in derived)
        report[name] = {
            "stored_length": len(stored) if stored is not None else 0,
            "matches": matches,
        }
    return report


def chain_followed(registration: Any) -> bool:
    """Whether the location path follows the registration's rotation chain.

    It is not followed at all when more than ``_MAX_ROTATED_EIKS`` entries
    carry an encrypted key (``docs/FMDN.md``, S6.4); entries are counted as
    :func:`rotated_identity_keys` counts them.
    """
    return len(_rotated_key_entries(registration)) <= _MAX_ROTATED_EIKS


def _key_rotation_report(
    registration: Any,
    rotated_keys: Mapping[bytes, bytes | None] | None = None,
    resolver_keys: Sequence[bytes] | None = None,
    *,
    chain_started: bool = True,
    chain_error: str | None = None,
) -> dict[str, Any]:
    """Describe ``keyRotationInformation`` by counts, lengths and dates.

    The field and its form are taken from a reverse-engineered schema, so a
    blob that does not parse is reported as such instead of being guessed
    at. ``rotated_keys`` maps each rotated encrypted key to the identity key
    it decrypted to, in the chain's order (:func:`rotated_identity_keys`,
    oldest first); a key missing from it did not decrypt. Without it the
    entries carry no ``decrypted``, ``chain_position``, ``fingerprint``,
    ``derived_keys`` or ``resolver_key_found``. ``derived_keys`` compares the
    registration's stored derived keys with those of the rotated key alone,
    which tells which of the keys Google holds the tracker was last set up
    with. ``decrypted`` is ``None`` where the chain was not tried: it is not
    followed (over the limit), had no key to start from (``chain_started``
    false: the encrypted identity key did not decrypt) or raised
    (``chain_error``, its class name), and for an entry without an
    encrypted key.
    ``resolver_key_found`` says whether the resolver holds that rotated
    key; ``None`` when the entry did not decrypt or the resolver holds no key
    at all (none loaded, its step failed, or nothing to compare), as for the
    sources: ``None`` is not ``False``.
    """
    blob = _as_bytes(getattr(registration, "keyRotationInformation", None))
    report: dict[str, Any] = {
        "present": blob is not None,
        "length": len(blob) if blob is not None else 0,
        "parsed": None,
        "rotation_needed": None,
        "encrypted_entries": None,
        "chain_limit": None,
        "chain_followed": None,
        "chain_error": chain_error,
        "rotated_keys": [],
    }
    if blob is None:
        return report
    message = DeviceUpdate_pb2.DeviceRegistration.KeyRotationInformation()
    try:
        message.ParseFromString(blob)
    except DecodeError:
        report["parsed"] = False
        return report
    report["parsed"] = True
    report["rotation_needed"] = bool(message.keyRotationNeeded)
    # A chain that was not tried (over the limit, or nothing to start from)
    # must not read as a wrong chain or a damaged entry.
    report["encrypted_entries"] = len(_rotated_key_entries(registration))
    report["chain_limit"] = _MAX_ROTATED_EIKS
    report["chain_followed"] = chain_followed(registration)
    tried = chain_started and chain_error is None and report["chain_followed"]
    positions = {
        encrypted: position
        for position, encrypted in enumerate(rotated_keys or {}, start=1)
    }
    entries: list[dict[str, Any]] = []
    for entry in message.rotatedEIKs:
        item: dict[str, Any] = {
            "encrypted_key_length": len(entry.encryptedEIK),
            "creation_date": utc_date(
                entry.creationDate.seconds if entry.HasField("creationDate") else 0
            ),
            "rotation_request_date": utc_date(
                entry.rotationRequestDate.seconds
                if entry.HasField("rotationRequestDate")
                else 0
            ),
        }
        if rotated_keys is not None:
            key = rotated_keys.get(bytes(entry.encryptedEIK))
            item["decrypted"] = (
                key is not None if tried and entry.encryptedEIK else None
            )
            item["chain_position"] = positions.get(bytes(entry.encryptedEIK))
            item["fingerprint"] = fingerprint(key) if key is not None else None
            item["derived_keys"] = (
                _derived_keys_report(registration, [key]) if key is not None else None
            )
            item["resolver_key_found"] = (
                key in resolver_keys if key is not None and resolver_keys else None
            )
        entries.append(item)
    report["rotated_keys"] = entries
    return report


def _identity_order_report(
    registration: Any,
    keys: Sequence[bytes],
    rotated_keys: Mapping[bytes, bytes | None],
    resolver_keys: Sequence[bytes] | None,
) -> dict[str, Any]:
    """Name the key the location path puts first for this registration.

    The order is the location path's own (:func:`with_rotated_identity_keys`
    over the same candidates and the chain's keys). Once rotated keys joined
    the candidates, the leading key is the identity key of every location
    response of this registration; without them it is that of a response
    without a decryptable report, and a report that opens under another
    candidate names that one instead (``_promote_identity_key``).
    ``resolver_key_found`` is ``None`` when the resolver holds no key at all.
    """
    rotated = [key for key in rotated_keys.values() if key is not None]
    ordered, newest_leads = with_rotated_identity_keys(registration, keys, rotated)
    leading = ordered[0] if ordered else None
    return {
        "leading_key": fingerprint(leading) if leading is not None else None,
        # Without any key there is nothing that leads: null, not false.
        "rotated_key_leads": leading not in keys if leading is not None else None,
        "newest_rotated_key_leads": newest_leads if leading is not None else None,
        "resolver_key_found": (
            leading in resolver_keys if leading is not None and resolver_keys else None
        ),
    }


def registration_report(
    registration: Any,
    keys: Sequence[bytes],
    rotated_keys: Mapping[bytes, bytes | None] | None = None,
    resolver_keys: Sequence[bytes] | None = None,
    chain_error: str | None = None,
) -> dict[str, Any]:
    """Describe a fresh registration beyond what every source holds.

    ``keys`` are the identity keys its encrypted identity key decrypted to;
    ``rotated_keys``, ``resolver_keys`` and ``chain_error`` are described in
    :func:`_key_rotation_report`. With ``rotated_keys`` the report adds
    ``identity_order`` (:func:`_identity_order_report`).
    """
    secrets = registration.encryptedUserSecrets
    report: dict[str, Any] = {
        "is_shared": bool(registration.isShared),
        "encrypted_with_shared_secret": bool(secrets.encryptedWithSharedSecret),
        "previous_key_date": utc_date(_time_seconds(secrets.previousEikDate)),
        "first_secrets_creation_date": utc_date(
            _time_seconds(registration.firstSecretsCreationDate)
        ),
        "derived_keys": _derived_keys_report(registration, keys),
        "key_rotation": _key_rotation_report(
            registration,
            rotated_keys,
            resolver_keys,
            chain_started=bool(keys),
            chain_error=chain_error,
        ),
    }
    if rotated_keys is not None:
        report["identity_order"] = _identity_order_report(
            registration, keys, rotated_keys, resolver_keys
        )
    return report


def find_device(device_list: Any, canonical_id: str) -> Any | None:
    """Return the ``DeviceMetadata`` of ``canonical_id``, if it is listed.

    Compared by the last segment of the id, because a caller may hold it
    with or without its account prefix.
    """
    wanted = canonical_id.rsplit(":", 1)[-1]
    for device in device_list.deviceMetadata:
        # The ids the device list decoder reads, by identifier type (the Fast
        # Pair block for a Fast Pair entry, the phone record for a phone).
        try:
            entries = list(canonic_id_entries(device))
        except Exception:  # noqa: BLE001 - an entry that does not read is not it
            continue
        if any(entry.id and entry.id.rsplit(":", 1)[-1] == wanted for entry in entries):
            return device
    return None


def _blob_report(blob: bytes | None) -> dict[str, Any] | None:
    """Describe an encrypted blob by length and fingerprint."""
    if blob is None:
        return None
    return {"length": len(blob), "fingerprint": fingerprint(blob)}


def _same(values: Sequence[object]) -> bool | None:
    """Whether the sources that hold a value all hold the same one.

    ``None`` with fewer than two holders: there is nothing to compare.
    """
    held = [value for value in values if value is not None]
    if len(held) < 2:  # noqa: PLR2004 - a comparison needs two
        return None
    return all(value == held[0] for value in held)


def _source_report(
    source: SourceKeys, resolver_keys: Sequence[bytes]
) -> dict[str, Any]:
    """Describe one source without a byte of what it holds."""
    if not source.present:
        return {"present": False}
    yielded = source.keys
    report: dict[str, Any] = {
        "present": True,
        "identity_keys": [fingerprint(key) for key in source.identity_keys],
        "encrypted_identity_key": _blob_report(source.encrypted_identity_key),
        "owner_key_version": source.owner_key_version,
        "decrypts_to": [fingerprint(key) for key in source.decrypted],
        "decrypt_error": source.decrypt_error,
        "encrypted_account_key": _blob_report(source.encrypted_account_key),
        "pair_date": utc_date(source.pair_date),
        "secrets_creation_date": utc_date(source.secrets_creation_date),
        # Whether a key the resolver uses is among those this source yields;
        # None when one side has no key to compare.
        "resolver_key_found": (
            any(key in yielded for key in resolver_keys)
            if yielded and resolver_keys
            else None
        ),
        # Whether the plaintext keys the record carries are what its own
        # encrypted key decrypts to: False is a plaintext key left over from
        # an earlier registration.
        "plaintext_matches_encrypted": (
            any(key in source.decrypted for key in source.identity_keys)
            if source.identity_keys and source.decrypted
            else None
        ),
    }
    if source.name == SOURCE_CACHE:
        report["newest_report"] = {
            "own_report": source.own_report,
            "date": utc_date(source.report_time),
        }
    return report


def build_report(
    sources: Sequence[SourceKeys],
    *,
    resolver_keys: Sequence[bytes],
    resolver_pair_date: int | None,
    resolver_secrets_creation_date: int | None,
    refresh: bool,
) -> dict[str, Any]:
    """Assemble the report from what the sources hold. Pure."""
    present = [source for source in sources if source.present]
    key_sets = [set(source.keys) for source in present if source.keys]
    if resolver_keys:
        key_sets.append(set(resolver_keys))
    return {
        "refresh": refresh,
        "resolver": {
            "identity_keys": [fingerprint(key) for key in resolver_keys],
            "pair_date": utc_date(resolver_pair_date),
            "secrets_creation_date": utc_date(resolver_secrets_creation_date),
            "error": None,
            "not_decrypted": [],
        },
        "sources": {
            source.name: _source_report(source, resolver_keys) for source in sources
        },
        "consistent": {
            # One identity key is common to the resolver and every source
            # that yields one.
            "identity_key": (
                bool(set.intersection(*key_sets))
                if len(key_sets) >= 2  # noqa: PLR2004 - a comparison needs two
                else None
            ),
            "encrypted_identity_key": _same(
                [source.encrypted_identity_key for source in present]
            ),
            "encrypted_account_key": _same(
                [source.encrypted_account_key for source in present]
            ),
            "pair_date": _same([source.pair_date for source in present]),
            "secrets_creation_date": _same(
                [source.secrets_creation_date for source in present]
            ),
        },
    }


def _row_of(rows: object, ids: Sequence[str]) -> Mapping[str, Any] | None:
    """Return the first row of a device list whose ``id`` is one of ``ids``."""
    if not isinstance(rows, Iterable) or isinstance(rows, (str, bytes, Mapping)):
        return None
    for row in rows:
        if isinstance(row, Mapping) and row.get("id") in ids:
            return row
    return None


def coordinator_sources(
    coordinator: Any, *, canonical_id: str, registry_id: str | None
) -> list[SourceKeys]:
    """Read the three places the coordinator builds an identity from.

    Each is read on its own, by the ids ``get_active_device_identities``
    looks a device up under: the canonical id, its last segment and the
    Home Assistant device id.
    """
    ids = tuple(
        dict.fromkeys(
            item
            for item in (canonical_id, canonical_id.rsplit(":", 1)[-1], registry_id)
            if item
        )
    )
    cache = getattr(coordinator, "_device_location_data", None)
    cached: Mapping[str, Any] | None = None
    if isinstance(cache, Mapping):
        cached = next(
            (row for key in ids if isinstance(row := cache.get(key), Mapping)), None
        )
    return [
        read_row(SOURCE_CACHE, cached),
        read_row(SOURCE_LIVE, _row_of(getattr(coordinator, "data", None), ids)),
        read_row(
            SOURCE_LAST, _row_of(getattr(coordinator, "_last_device_list", None), ids)
        ),
    ]


async def _decrypt_into(source: SourceKeys, decrypt: DecryptIdentityKey) -> None:
    """Decrypt the source's encrypted identity key and record the outcome.

    Whatever the crypto or network layer raises stays out of the report;
    only its class is kept.
    """
    blob = source.encrypted_identity_key
    if blob is None:
        return
    try:
        async with asyncio.timeout(STEP_TIMEOUT_S):
            keys = await decrypt(blob, source.owner_key_version)
    except Exception as err:  # noqa: BLE001 - the class is the finding
        source.decrypt_error = type(err).__name__
        return
    source.decrypted = _unique(
        bytes(key) for key in keys if len(key) == IDENTITY_KEY_LENGTH
    )


async def async_check_device_keys(  # noqa: PLR0913 - the collaborators of one check
    coordinator: Any,
    *,
    canonical_id: str,
    registry_id: str | None,
    resolver_identities: Sequence[Any],
    decrypt: DecryptIdentityKey,
    fetch_device_list: FetchDeviceList | None = None,
    resolver_error: str | None = None,
    resolver_not_decrypted: Sequence[str] = (),
) -> dict[str, Any]:
    """Compare the key material of one tracker across its sources.

    Reads only. With ``fetch_device_list`` the device list is fetched once
    more and read here; it is handed to nobody and stored nowhere.

    Args:
        coordinator: The coordinator of the device's config entry.
        canonical_id: The device's Google id.
        registry_id: The device's Home Assistant device id.
        resolver_identities: The identities the resolver would use for the
            device, with usable plaintext keys (:func:`async_resolver_identities`).
        decrypt: Turns an encrypted identity key and its owner key version
            into the identity keys it decrypts to.
        fetch_device_list: If given, returns a fresh ``DevicesList``.
        resolver_error: The class name of what deriving the resolver's
            identities raised, if it did; an empty ``resolver_identities``
            then means the step failed, not that the resolver holds no key.
        resolver_not_decrypted: The class names of what each identity left
            out of ``resolver_identities`` raised when its encrypted key was
            decrypted, in the order of the identities.

    Returns:
        The report; see ``docs/FMDN.md``, section S14.
    """
    sources = coordinator_sources(
        coordinator, canonical_id=canonical_id, registry_id=registry_id
    )
    registration: Any | None = None
    fresh_error: str | None = None
    if fetch_device_list is not None:
        fresh = SourceKeys(SOURCE_FRESH)
        # No step limit here: the transport's own handling of an
        # authentication failure (refresh, retry, a retry deadline in the
        # token cache and a wait) takes longer than one, and cutting it short
        # would leave that deadline behind for the next poll. The request
        # runs as long as the poll's would.
        try:
            device_list = await fetch_device_list()
        except Exception as err:  # noqa: BLE001 - the class is the finding
            fresh_error = type(err).__name__
        else:
            device = find_device(device_list, canonical_id)
            if device is None:
                fresh_error = FRESH_NOT_LISTED
            elif not device.information.HasField("deviceRegistration"):
                fresh_error = FRESH_NO_REGISTRATION
            else:
                registration = device.information.deviceRegistration
                fresh = read_registration(registration)
        sources.append(fresh)

    for source in sources:
        await _decrypt_into(source, decrypt)

    resolver_keys = _unique(
        key
        for identity in resolver_identities
        if (key := _as_bytes(getattr(identity, "identity_key", None))) is not None
        and len(key) == IDENTITY_KEY_LENGTH
    )
    # The identities of one device share its dates; the first stands for all.
    first = resolver_identities[0] if resolver_identities else None
    report = build_report(
        sources,
        resolver_keys=resolver_keys,
        resolver_pair_date=_plain_int(getattr(first, "pair_date", None)),
        resolver_secrets_creation_date=_plain_int(
            getattr(first, "secrets_creation_date", None)
        ),
        refresh=fetch_device_list is not None,
    )
    report["resolver"]["error"] = resolver_error
    report["resolver"]["not_decrypted"] = list(resolver_not_decrypted)
    if fetch_device_list is not None:
        report["fresh_error"] = fresh_error
        # The rotated keys are decrypted along their chain from the keys the
        # fresh encrypted identity key decrypted to (docs/FMDN.md, S6.4).
        # The chain is pure computation; it runs in a worker thread.
        rotated_keys: dict[bytes, bytes | None] | None = None
        chain_error: str | None = None
        if registration is not None and not chain_followed(registration):
            # Not followed by the location path either (S6.4).
            rotated_keys = {}
        elif registration is not None:
            try:
                rotated_keys = dict(
                    await asyncio.to_thread(
                        rotated_identity_keys, registration, sources[-1].decrypted
                    )
                )
            except Exception as err:  # noqa: BLE001 - the class is the finding
                rotated_keys = {}
                chain_error = type(err).__name__
        # ``sources[-1]`` is the fresh source, appended last above.
        report["registration"] = (
            registration_report(
                registration,
                sources[-1].decrypted,
                rotated_keys,
                resolver_keys,
                chain_error,
            )
            if registration is not None
            else None
        )
    return report


class OwnerKeyNotCachedError(LookupError):
    """The entry's token cache holds no usable owner key, and nothing opened.

    The check does not fetch one: that is a request, and it writes the cache.
    """


class IdentityKeyNotDecryptedError(ValueError):
    """No wrapping key opened the encrypted identity key in any form tried."""


class OwnerKeyVersionGapError(IdentityKeyNotDecryptedError):
    """Nothing opened, the record needs a newer owner key than is cached,
    and no vault entry for that version opened.

    The regular path then refreshes the owner key; the check does not.
    """


def _key_from_text(value: object) -> bytes | None:
    """Return a 32-byte key stored as hex or base64 text, ``None`` otherwise.

    The forms the owner key and shared key readers accept, PEM armour
    included; a stored value in another form is left alone here, where the
    regular readers would rewrite or clear it.
    """
    if isinstance(value, Mapping):
        value = value.get("key")
    if not isinstance(value, str) or not value.strip():
        return None
    text = "".join(_PEM_ARMOUR.sub("", value).split())
    if text.lower().startswith("0x"):
        text = text[2:]
    try:
        key = bytes.fromhex(text if len(text) % 2 == 0 else f"0{text}")
    except ValueError:
        padded = text + "=" * (-len(text) % 4)
        try:
            key = base64.urlsafe_b64decode(padded)
        except (ValueError, binascii.Error):
            try:
                key = base64.b64decode(padded)
            except (ValueError, binascii.Error):
                return None
    return key if len(key) == _WRAPPING_KEY_LENGTH else None


def unwrap_identity_key(
    blob: bytes,
    wrapping_keys: Sequence[bytes],
    *,
    envelope_aad: str | None,
    flipped_first: bool = False,
) -> list[bytes]:
    """Return every identity key ``blob`` opens to, in the order tried.

    The forms the decrypt path tries: under each wrapping key, the blob as
    stored and with every bit inverted (MCU trackers), each with
    ``decrypt_eik`` and, where that fails authentication, as an AES-GCM
    envelope bound to ``envelope_aad``. ``flipped_first`` tries the inverted
    blob first, as the resolver does for an MCU tracker. Pure and
    synchronous: the caller runs it in a worker thread.
    """
    keys: list[bytes] = []
    flips = (True, False) if flipped_first else (False, True)
    for wrapping_key in wrapping_keys:
        for flip in flips:
            candidate = flip_bits(blob, flip)
            key: bytes | None
            try:
                key = decrypt_eik(wrapping_key, candidate)
            except InvalidTag:
                key = _try_unwrap_aesgcm_envelope(candidate, wrapping_key, envelope_aad)
            except Exception:  # noqa: BLE001 - another form may still open it
                key = None
            if (
                isinstance(key, (bytes, bytearray))
                and len(key) == IDENTITY_KEY_LENGTH
                and bytes(key) not in keys
            ):
                keys.append(bytes(key))
    return keys


@dataclass(frozen=True, slots=True)
class _WrappingKeys:
    """The owner key and the shared key as the token cache holds them."""

    owner: bytes | None = field(repr=False)
    shared: bytes | None = field(repr=False)
    owner_version: int | None = None
    # What reading an owner key entry raised first; reported by its class
    # when no owner key was read.
    owner_error: Exception | None = field(default=None, repr=False, compare=False)


class ReadOnlyKeyDecryptor:
    """Decrypt encrypted identity keys for one check, without side effects.

    The owner key and the shared key are read from the entry's token cache
    once, on first use, through ``get`` alone: no forced refresh, no fetch of
    a missing key, no write, no request for EID information, no refresh
    claim, no owner key version register, no log record. Each distinct
    encrypted key is decrypted once per check, in a worker thread. A key that
    opens under neither wrapping key raises :class:`OwnerKeyNotCachedError`
    (or the class of what reading the owner key entry raised),
    :class:`OwnerKeyVersionGapError` or :class:`IdentityKeyNotDecryptedError`,
    whose class name the report keeps.

    A record that needs a newer owner key than the cache holds is decrypted
    as the resolver decrypts it (``_resolve_owner_key``): the vault entry of
    that version in the bundle field ``owner_key_versions`` is unwrapped
    with the cached shared key and used in place of the cached owner key.
    The field is read once, also through ``get`` alone, and only for such a
    record; the owner key is not refreshed.
    """

    def __init__(self, cache: Any) -> None:
        """Remember the entry's token cache; nothing is read yet."""
        self._cache = cache
        self._wrapping_keys: _WrappingKeys | None = None
        self._vault: tuple[VaultEntry, ...] | None = None
        self._vault_keys: dict[int, bytes | None] = {}
        # Keyed by the blob, its envelope AAD, the flip order and the version
        # of the vault owner key used (``None``: the cached owner key).
        self._results: dict[
            tuple[bytes, str | None, bool, int | None], tuple[bytes, ...]
        ] = {}

    async def _read(
        self, names: Sequence[str], user: str | None
    ) -> tuple[bytes | None, int | None, Exception | None]:
        """Return the first usable key under ``names``, its stored version and
        what reading an entry raised first."""
        first_error: Exception | None = None
        for template in names:
            if "{user}" in template and user is None:
                continue
            try:
                value = await self._cache.get(template.format(user=user))
            except Exception as err:  # noqa: BLE001 - an unreadable entry holds no key
                if first_error is None:
                    first_error = err
                continue
            if (key := _key_from_text(value)) is not None:
                version = value.get("version") if isinstance(value, Mapping) else None
                return key, _stored_version(version), first_error
        return None, None, first_error

    async def _keys(self) -> _WrappingKeys:
        if self._wrapping_keys is None and self._cache is None:
            # No token cache: no key is cached, and there is nothing to read.
            self._wrapping_keys = _WrappingKeys(
                owner=None, shared=None, owner_version=None
            )
        if self._wrapping_keys is None:
            user: str | None = None
            try:
                cached_user = await self._cache.get(username_string)
            except Exception:  # noqa: BLE001 - no account name, legacy names only
                cached_user = None
            if isinstance(cached_user, str) and cached_user:
                user = cached_user
            owner, owner_version, owner_error = await self._read(
                _OWNER_KEY_ENTRIES, user
            )
            shared, _version, _error = await self._read(_SHARED_KEY_ENTRIES, user)
            self._wrapping_keys = _WrappingKeys(
                owner=owner,
                shared=shared,
                owner_version=owner_version,
                owner_error=owner_error,
            )
        return self._wrapping_keys

    async def _vault_entries(self) -> tuple[VaultEntry, ...]:
        """Return the entries of the bundle field, read once; ``()`` if none.

        A failing read and a field in a foreign shape hold no entry, as in
        ``async_get_vault_owner_key``; nothing is logged.
        """
        if self._vault is None:
            try:
                raw = await self._cache.get(OWNER_KEY_VERSIONS_FIELD)
            except Exception:  # noqa: BLE001 - an unreadable field holds no entry
                raw = None
            self._vault = from_bundle_field(raw) or ()
        return self._vault

    async def _vault_owner_key(self, version: int) -> bytes | None:
        """Return the owner key of ``version`` from the vault, unwrapped once."""
        if version not in self._vault_keys:
            self._vault_keys[version] = await self._unwrap_vault_entry(version)
        return self._vault_keys[version]

    async def _unwrap_vault_entry(self, version: int) -> bytes | None:
        """Unwrap the vault entry of ``version`` with the cached shared key.

        The choice of ``async_get_vault_owner_key``: the entry of exactly
        that version, unwrapped in a worker thread, kept only if exactly 32
        bytes; ``None`` without an entry, without a shared key or when the
        entry does not open. The shared key is the one every stage here
        uses, the first usable entry; where the cache holds an unusable
        shared key before a usable one, which this package does not produce
        itself but an imported bundle can carry, as it is stored as it is,
        the regular lookup stops at the unusable one.
        """
        entries = await self._vault_entries()
        entry = next((item for item in entries if item.version == version), None)
        shared = (await self._keys()).shared
        if entry is None or shared is None:
            return None
        wrapped = entry.key
        try:
            key = await asyncio.to_thread(decrypt_owner_key, shared, wrapped)
        except Exception:  # noqa: BLE001 - an entry that does not open holds no key
            return None
        if len(key) != _WRAPPING_KEY_LENGTH:
            return None
        return key

    async def decrypt(
        self,
        blob: bytes,
        owner_key_version: int | None = None,
        *,
        envelope_aad: str | None = None,
        flipped_first: bool = False,
    ) -> list[bytes]:
        """Return the identity keys ``blob`` decrypts to; see the class.

        ``owner_key_version`` is the version the record says it needs. Newer
        than the cached owner key's version, it selects the vault entry of
        that version, which then stands in for the cached owner key; without
        one that opens, a key nothing opens is a version gap
        (:class:`OwnerKeyVersionGapError`).
        """
        wrapping = await self._keys()
        needed = _plain_int(owner_key_version)
        gap_version = (
            needed
            if needed is not None
            and wrapping.owner_version is not None
            and needed > wrapping.owner_version
            else None
        )
        vault_owner = (
            await self._vault_owner_key(gap_version)
            if gap_version is not None
            else None
        )
        owner = wrapping.owner if vault_owner is None else vault_owner
        memo_key = (
            bytes(blob),
            envelope_aad,
            flipped_first,
            None if vault_owner is None else gap_version,
        )
        if memo_key not in self._results:
            wrapping_keys = [key for key in (owner, wrapping.shared) if key is not None]
            self._results[memo_key] = (
                tuple(
                    await asyncio.to_thread(
                        unwrap_identity_key,
                        bytes(blob),
                        wrapping_keys,
                        envelope_aad=envelope_aad,
                        flipped_first=flipped_first,
                    )
                )
                if wrapping_keys
                else ()
            )
        keys = self._results[memo_key]
        if keys:
            return list(keys)
        if owner is None:
            if wrapping.owner_error is not None:
                # The class is the finding; a fresh traceback per raise keeps
                # repeated checks of one entry from chaining them.
                raise wrapping.owner_error.with_traceback(None)
            raise OwnerKeyNotCachedError
        if gap_version is not None and vault_owner is None:
            raise OwnerKeyVersionGapError
        raise IdentityKeyNotDecryptedError


@dataclass(frozen=True, slots=True)
class ResolverIdentity:
    """What the report reads of one identity the resolver would use."""

    identity_key: bytes = field(repr=False)
    pair_date: Any = None
    secrets_creation_date: Any = None


class ResolverDerivation(NamedTuple):
    """The identities the resolver would use, and what was left out."""

    identities: list[Any]
    # The class name of what each identity with an encrypted key that did
    # not decrypt raised, in the order of the identities.
    not_decrypted: list[str]


async def async_resolver_identities(
    identities: Sequence[Any], decryptor: ReadOnlyKeyDecryptor
) -> ResolverDerivation:
    """Return the identities the resolver would build, without its key path.

    An identity that carries a plaintext key is used as it is, as the
    resolver does. For one without, the resolver decrypts its encrypted key
    with its own owner key lookup, which can fetch or refresh the owner key;
    here the read-only decryptor stands in, with the resolver's choices: the
    owner key version the identity needs, the inverted blob first for an MCU
    tracker, the registry id as envelope AAD, and the first key that opens.
    An identity that does not decrypt is left out, as the resolver leaves it
    out, and the class of what it raised is listed in ``not_decrypted``.
    """
    result: list[Any] = []
    not_decrypted: list[str] = []
    for identity in identities:
        if getattr(identity, "identity_key", None) is not None:
            result.append(identity)
            continue
        blob = _as_bytes(getattr(identity, "encrypted_identity_key", None))
        if blob is None:
            continue
        registry_id = getattr(identity, "registry_id", None)
        try:
            keys = await decryptor.decrypt(
                blob,
                getattr(identity, "owner_key_version", None),
                envelope_aad=registry_id if isinstance(registry_id, str) else None,
                flipped_first=is_mcu_tracker(
                    device_type=getattr(identity, "device_type", None),
                    fast_pair_model_id=getattr(identity, "fast_pair_model_id", None),
                ),
            )
        except Exception as err:  # noqa: BLE001 - not decrypted: left out
            not_decrypted.append(type(err).__name__)
            continue
        result.append(
            ResolverIdentity(
                identity_key=keys[0],
                pair_date=getattr(identity, "pair_date", None),
                secrets_creation_date=getattr(identity, "secrets_creation_date", None),
            )
        )
    return ResolverDerivation(result, not_decrypted)


async def async_fetch_device_list(*, session: Any, cache: Any) -> Any:
    """Fetch the device list from Google and return it parsed, unprocessed.

    The same request the poll sends (``GoogleFindMyAPI.async_get_basic_device_list``):
    the account name from the cache, the cache's own accessors and the entry
    as namespace, so the transport reads and writes the token cache keys the
    poll does. Handing it accessors without the namespace would make the
    request helper prefix the keys and the transport prefix them again. The
    response goes to the caller alone: not into the coordinator, its cache
    or the schema-drift comparison.
    """
    try:
        username = await cache.async_get_cached_value(username_string)
    except Exception:  # noqa: BLE001 - the transport resolves it as the poll does
        username = None
    namespace = getattr(cache, "entry_id", None) or getattr(cache, "namespace", None)
    payload = await async_request_device_list(
        username if isinstance(username, str) and username else None,
        session=session,
        cache=cache,
        cache_get=cache.async_get_cached_value,
        cache_set=cache.async_set_cached_value,
        namespace=(
            namespace.strip()
            if isinstance(namespace, str) and namespace.strip()
            else None
        ),
    )
    device_list = DeviceUpdate_pb2.DevicesList()
    device_list.ParseFromString(bytes.fromhex(payload))
    return device_list
