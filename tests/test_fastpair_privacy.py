# tests/test_fastpair_privacy.py
"""A Fast Pair device leaks no key, account or record value to diagnostics or logs.

The diagnostics export shows the device but hides its id, its key and the
account address behind the redaction mark. The DEBUG log of the list, a push
and a locate answer never shows the key, the key creation time or the account
address, and none of the record values the Fast Pair entry carries (model id,
image addresses, creation times), each as text, hex and Base64; times also as
a readable date. Every value is synthetic.

The coordinator stand-in follows ``tests/test_diagnostics_p1_per_device.py``;
test modules do not import each other's fixtures.
"""

from __future__ import annotations

import base64
import json
import logging
import time
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from custom_components.googlefindmy import diagnostics
from custom_components.googlefindmy.Auth.fcm_receiver_ha import FcmReceiverHA
from custom_components.googlefindmy.const import CONF_GOOGLE_EMAIL
from custom_components.googlefindmy.coordinator.main import GoogleFindMyCoordinator
from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker import (
    decrypt_locations,
)
from custom_components.googlefindmy.ProtoDecoders import (
    Common_pb2,
    DeviceUpdate_pb2,
    decoder,
)
from tests.helpers import fastpair_wire
from tests.helpers.config_entries_stub import make_config_entry

_ACCOUNT = "owner@example.invalid"
_FP_ID = fastpair_wire.FAST_PAIR_ID
_KEY = fastpair_wire.FAST_PAIR_KEY
_KEY_CREATED_S = 1_700_000_101
_MODEL_ID = "F0F0E1"
_FIRST_SECRETS_S = 1_700_000_202
_FIELD_40_S = 1_700_000_303
_IMAGES = (
    "https://img.example.invalid/fp-bud-1.png",
    "https://img.example.invalid/fp-case-1.png",
)


def _forms(value: bytes | str | int) -> list[str]:
    """Return the value as text, hex and Base64; a time also as an ISO date."""
    if isinstance(value, int):
        raw = str(value).encode()
        iso = datetime.fromtimestamp(value, tz=UTC).isoformat()
        return [str(value), raw.hex(), base64.b64encode(raw).decode(), iso]
    raw = value.encode() if isinstance(value, str) else value
    return [raw.decode(), raw.hex(), base64.b64encode(raw).decode()]


def _entry_bytes() -> bytes:
    """Return a Fast Pair entry whose record carries every value of the group."""
    device = DeviceUpdate_pb2.DeviceMetadata.FromString(fastpair_wire.fast_pair_entry())
    record = DeviceUpdate_pb2.DeviceMetadata.FastPairInformation()
    record.ParseFromString(bytes(device.fastPairInformation))
    registration = record.information.deviceRegistration
    registration.fastPairModelId = _MODEL_ID
    registration.encryptedUserSecrets.creationDate.seconds = _KEY_CREATED_S
    registration.firstSecretsCreationDate = _time(_FIRST_SECRETS_S)
    registration.registrationField40 = _time(_FIELD_40_S)
    device.fastPairInformation = record.SerializeToString()
    images = device.imageInformation
    images.imageUrl = _IMAGES[0]
    component = DeviceUpdate_pb2.ImageInformation.ComponentImage(imageUrl=_IMAGES[1])
    images.componentImages.append(component.SerializeToString())
    return device.SerializeToString()


def _time(seconds: int) -> bytes:
    return Common_pb2.Time(seconds=seconds).SerializeToString()


def _rows() -> list[dict[str, Any]]:
    listing = DeviceUpdate_pb2.DevicesList.FromString(
        fastpair_wire.devices_list(_entry_bytes())
    )
    rows = decoder.get_devices_with_location(listing)
    assert [row["id"] for row in rows] == [_FP_ID]
    return rows


class _DiagCoordinator(GoogleFindMyCoordinator):
    """The production class without ``__init__``, with what the export reads."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:  # noqa: D107
        self.data = rows
        self._device_location_data = {
            row["id"]: {**row, "last_seen": time.time() - 30.0} for row in rows
        }
        self._present_last_seen = {}
        self._device_names = {row["id"]: row.get("name") or "" for row in rows}
        self._last_poll_mono = None
        self.stats = {}
        self.performance_metrics = {}
        self.recent_errors = []
        self._enabled_poll_device_ids = set()
        self._present_device_ids = {row["id"] for row in rows}
        self._last_device_list = rows


async def _export(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    async def _fake_get_integration(_hass: Any, _domain: str) -> SimpleNamespace:
        return SimpleNamespace(name="Test Integration", version="1.2.3")

    monkeypatch.setattr(diagnostics, "async_get_integration", _fake_get_integration)
    monkeypatch.setattr(
        diagnostics.dr, "async_get", lambda _hass: SimpleNamespace(devices={})
    )
    monkeypatch.setattr(
        diagnostics.er, "async_get", lambda _hass: SimpleNamespace(entities={})
    )
    coordinator = _DiagCoordinator(_rows())
    entry = make_config_entry(
        entry_id="entry-fastpair-privacy",
        data={CONF_GOOGLE_EMAIL: _ACCOUNT},
        options={},
        runtime_data=SimpleNamespace(coordinator=coordinator),
    )
    hass = SimpleNamespace(data={diagnostics.DOMAIN: {}})
    return await diagnostics.async_get_config_entry_diagnostics(hass, entry)


@pytest.mark.asyncio
async def test_diagnostics_export_hides_fast_pair_id_keys_and_account(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = await _export(monkeypatch)
    text = json.dumps(payload, default=str)

    assert len(payload["coordinator"]["devices"]) == 1
    for secret in (_FP_ID, _ACCOUNT):
        assert secret not in text, secret
    for form in _forms(_KEY):
        assert form not in text, form
    assert diagnostics.REDACTED in text


class _AccountCache:
    """A token cache that answers every key with the account address."""

    entry_id = "entry-fastpair-privacy"

    async def async_get_cached_value(self, _key: str) -> str:
        return _ACCOUNT

    async def async_set_cached_value(self, _key: str, _value: Any) -> None:
        return None

    def get(self, _key: str, default: Any = None) -> Any:
        return default


def _update_hex() -> str:
    update = DeviceUpdate_pb2.DeviceUpdate()
    update.deviceMetadata.ParseFromString(_entry_bytes())
    return update.SerializeToString().hex()


async def _list_push_locate(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run the list, a push and a locate answer of the Fast Pair device."""

    async def fake_identity_key(*_args: object, **_kwargs: object) -> list[bytes]:
        return [b"\x41" * 32]

    monkeypatch.setattr(
        decrypt_locations, "async_retrieve_identity_key", fake_identity_key
    )
    cache = _AccountCache()

    listing = decoder.parse_device_list_protobuf(
        fastpair_wire.devices_list(_entry_bytes()).hex()
    )
    decoder.get_devices_with_location(listing)

    receiver = FcmReceiverHA()
    receiver._entry_caches[cache.entry_id] = cache
    monkeypatch.setattr(receiver, "_is_sound_acknowledgement", lambda *_a: False)
    await receiver._decode_background_update_async(cache.entry_id, _update_hex())

    answer = decoder.parse_device_update_protobuf(_update_hex())
    try:
        await decrypt_locations.async_decrypt_location_response_locations(
            answer, cache=cache
        )
    except Exception:  # noqa: BLE001 - only what reaches the log counts here
        logging.getLogger(__name__).debug("locate answer raised")


def _log_text(caplog: pytest.LogCaptureFixture) -> str:
    lines = []
    for record in caplog.records:
        lines.append(record.getMessage())
        if record.exc_text:
            lines.append(record.exc_text)
    return "\n".join(lines)


@pytest.mark.asyncio
async def test_logs_never_show_fast_pair_keys_or_account(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)

    await _list_push_locate(monkeypatch)

    text = _log_text(caplog)
    assert any(r.levelno == logging.DEBUG for r in caplog.records)
    for value in (_KEY, _KEY_CREATED_S, _ACCOUNT):
        for form in _forms(value):
            assert form not in text, form


@pytest.mark.asyncio
async def test_logs_never_show_fast_pair_record_values(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)

    await _list_push_locate(monkeypatch)

    text = _log_text(caplog)
    assert any(r.levelno == logging.DEBUG for r in caplog.records)
    for value in (_MODEL_ID, _KEY_CREATED_S, _FIRST_SECRETS_S, _FIELD_40_S, *_IMAGES):
        for form in _forms(value):
            assert form not in text, form
