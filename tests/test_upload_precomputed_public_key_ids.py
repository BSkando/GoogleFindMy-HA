# tests/test_upload_precomputed_public_key_ids.py
"""The device-list CLI uploads precomputed EIDs for a DIY (MCU) tracker.

``nbe_list_devices._async_cli_main`` hands the parsed device list to
``refresh_custom_trackers`` in the real upload module.  This test drives that
path with the real module: only the token cache, the Nova request, the parser
and ``input`` are replaced, and the two network calls of the upload module are
set with ``raising=False`` so the test fails on a missing upload, not on a
missing attribute.
"""

from __future__ import annotations

import builtins
from typing import Any

import pytest

from custom_components.googlefindmy.NovaApi.ListDevices import nbe_list_devices
from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2
from custom_components.googlefindmy.SpotApi.UploadPrecomputedPublicKeyIds import (
    upload_precomputed_public_key_ids as upload_module,
)

#: Fast Pair model ID that marks a DIY microcontroller tracker.
_MCU_MODEL_ID = "003200"


def _device_list_with_one_diy_tracker() -> DeviceUpdate_pb2.DevicesList:
    device_list = DeviceUpdate_pb2.DevicesList()
    device = device_list.deviceMetadata.add()
    device.userDefinedDeviceName = "DIY tracker"
    device.identifierInformation.canonicIds.canonicId.add().id = "diy-canonic-id"
    registration = device.information.deviceRegistration
    registration.fastPairModelId = _MCU_MODEL_ID
    registration.pairDate = 1_700_000_000
    return device_list


async def test_cli_uploads_for_diy_tracker(monkeypatch: pytest.MonkeyPatch) -> None:
    """One DIY tracker in the list leads to at least one upload request."""

    uploads: list[str] = []

    async def fake_identity_key(*_args: Any, **_kwargs: Any) -> list[bytes]:
        return [bytes(32)]

    async def fake_upload(name: str, *_args: Any, **_kwargs: Any) -> bytes:
        uploads.append(name)
        return b""

    async def fake_device_list(*_args: Any, **_kwargs: Any) -> str:
        return ""

    cache = object()
    monkeypatch.setattr(nbe_list_devices, "get_registered_entry_ids", lambda: ["entry"])
    monkeypatch.setattr(nbe_list_devices, "get_cache_for_entry", lambda _entry: cache)
    monkeypatch.setattr(nbe_list_devices, "async_request_device_list", fake_device_list)
    monkeypatch.setattr(
        nbe_list_devices,
        "parse_device_list_protobuf",
        lambda _hex: _device_list_with_one_diy_tracker(),
    )
    monkeypatch.setattr(builtins, "input", lambda _prompt="": "q")
    monkeypatch.setattr(
        upload_module, "async_retrieve_identity_key", fake_identity_key, raising=False
    )
    monkeypatch.setattr(upload_module, "async_spot_request", fake_upload, raising=False)

    await nbe_list_devices._async_cli_main(entry_id="entry")

    assert "UploadPrecomputedPublicKeyIds" in uploads, uploads
