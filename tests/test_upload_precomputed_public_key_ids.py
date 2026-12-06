# tests/test_upload_precomputed_public_key_ids.py
"""The device-list CLI uploads precomputed EIDs for DIY (MCU) trackers.

``nbe_list_devices._async_cli_main`` hands the parsed device list to
``async_refresh_custom_trackers`` in the real upload module.  The first test
drives that path with the real module: only the token cache, the Nova request,
the parser and ``input`` are replaced, and the two network calls of the upload
module are set with ``raising=False`` so the test fails on a missing upload,
not on a missing attribute.  The others call the upload function directly with
fakes for the key lookup and the Spot request; nothing here reaches Google.
"""

from __future__ import annotations

import asyncio
import builtins
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from homeassistant.exceptions import ConfigEntryAuthFailed

from custom_components.googlefindmy.exceptions import MissingTokenCacheError
from custom_components.googlefindmy.FMDNCrypto.eid_generator import (
    EidVariant,
    generate_eid_variant,
)
from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker.decrypt_locations import (
    OwnerKeyLookupTransientError,
    OwnerKeyVersionUnavailableError,
    SharedKeyMismatchError,
    StaleOwnerKeyError,
)
from custom_components.googlefindmy.NovaApi.ListDevices import nbe_list_devices
from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2
from custom_components.googlefindmy.SpotApi.spot_request import (
    SpotAuthPermanentError,
    SpotGrpcStatusError,
    SpotNetworkError,
    SpotRateLimitError,
)
from custom_components.googlefindmy.SpotApi.UploadPrecomputedPublicKeyIds import (
    upload_precomputed_public_key_ids as upload_module,
)

#: Fast Pair model ID that marks a DIY microcontroller tracker.
_MCU_MODEL_ID = "003200"
_NOW = 1_800_000_000
_PAIR_DATE = _NOW - 10 * 24 * 3600
_EIK = bytes(range(32))
_SCOPE = "UploadPrecomputedPublicKeyIds"


def _add_device(
    device_list: DeviceUpdate_pb2.DevicesList,
    canonic_id: str | None,
    *,
    model_id: str = _MCU_MODEL_ID,
    beacon: bool = False,
) -> None:
    device = device_list.deviceMetadata.add()
    device.userDefinedDeviceName = canonic_id or "no id"
    if canonic_id is not None:
        device.identifierInformation.canonicIds.canonicId.add().id = canonic_id
    registration = device.information.deviceRegistration
    registration.fastPairModelId = model_id
    registration.pairDate = _PAIR_DATE
    if beacon:
        registration.deviceTypeInformation.deviceType = (
            DeviceUpdate_pb2.DEVICE_TYPE_BEACON
        )


def _device_list_with_one_diy_tracker() -> DeviceUpdate_pb2.DevicesList:
    device_list = DeviceUpdate_pb2.DevicesList()
    _add_device(device_list, "diy-canonic-id")
    return device_list


class _Fakes:
    """Key lookup and Spot request doubles that record what they were given."""

    def __init__(
        self,
        keys: Callable[[str | None], Awaitable[list[bytes]]] | None = None,
        upload_error: Callable[[int], BaseException | None] | None = None,
    ) -> None:
        self.cache = object()
        self.key_calls: list[str | None] = []
        self.payloads: list[bytes] = []
        self._keys = keys
        self._upload_error = upload_error

    async def identity_key(
        self, _registration: Any, *, cache: Any, device_id: str | None = None
    ) -> list[bytes]:
        assert cache is self.cache
        self.key_calls.append(device_id)
        if self._keys is not None:
            return await self._keys(device_id)
        return [_EIK]

    async def spot_request(
        self, scope: str, payload: bytes, *, cache: Any, empty_reply_ok: bool = False
    ) -> bytes:
        assert scope == _SCOPE
        assert cache is self.cache
        # Google's reply to this write is an empty message; without the flag
        # async_spot_request would resend it and report a failure.
        assert empty_reply_ok is True
        self.payloads.append(payload)
        if self._upload_error is not None:
            error = self._upload_error(len(self.payloads))
            if error is not None:
                raise error
        return b""

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            upload_module, "async_retrieve_identity_key", self.identity_key
        )
        monkeypatch.setattr(upload_module, "async_spot_request", self.spot_request)
        monkeypatch.setattr(upload_module.time, "time", lambda: float(_NOW))

    def uploaded_ids(self) -> list[list[str]]:
        return [
            [
                entry.canonicId.id
                for entry in upload_module.UploadPrecomputedPublicKeyIdsRequest.FromString(
                    payload
                ).deviceEids
            ]
            for payload in self.payloads
        ]


@pytest.mark.asyncio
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

    assert _SCOPE in uploads, uploads


@pytest.mark.asyncio
async def test_only_diy_trackers_reach_google(monkeypatch: pytest.MonkeyPatch) -> None:
    """Google and vendor trackers never land in the request, even with a key."""

    fakes = _Fakes()
    fakes.install(monkeypatch)
    device_list = DeviceUpdate_pb2.DevicesList()
    _add_device(device_list, "vendor-beacon", model_id="F00D01", beacon=True)
    _add_device(device_list, "no-model", model_id="")
    _add_device(device_list, "diy")

    await upload_module.async_refresh_custom_trackers(device_list, cache=fakes.cache)

    assert fakes.uploaded_ids() == [["diy"]]
    assert fakes.key_calls == ["diy"]


@pytest.mark.asyncio
async def test_a_broken_device_does_not_stop_the_others(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A per-device failure, no candidates, a missing ID: skip, go on."""

    async def keys(device_id: str | None) -> list[bytes]:
        if device_id == "stale":
            raise StaleOwnerKeyError("tracker needs re-pairing")
        if device_id == "gap":
            raise OwnerKeyVersionUnavailableError(
                required_version=2,
                current_version=1,
                bundle_versions=(),
                remedy="login",
            )
        if device_id == "empty":
            return []
        if device_id == "ambiguous":
            return [_EIK, bytes(32)]
        return [_EIK]

    fakes = _Fakes(keys)
    fakes.install(monkeypatch)
    device_list = DeviceUpdate_pb2.DevicesList()
    for canonic_id in ("stale", "gap", "empty", "ambiguous", None, "good"):
        _add_device(device_list, canonic_id)

    await upload_module.async_refresh_custom_trackers(device_list, cache=fakes.cache)

    assert fakes.uploaded_ids() == [["good"]]
    assert fakes.key_calls == ["stale", "gap", "empty", "ambiguous", "good"]


@pytest.mark.asyncio
async def test_no_request_when_every_tracker_is_skipped(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Nothing left to upload: no request and no batch announcement."""

    async def keys(_device_id: str | None) -> list[bytes]:
        raise StaleOwnerKeyError("tracker needs re-pairing")

    fakes = _Fakes(keys)
    fakes.install(monkeypatch)
    device_list = DeviceUpdate_pb2.DevicesList()
    for canonic_id in ("first", "second"):
        _add_device(device_list, canonic_id)

    await upload_module.async_refresh_custom_trackers(device_list, cache=fakes.cache)

    assert fakes.key_calls == ["first", "second"]
    assert fakes.payloads == []
    assert "batch" not in capsys.readouterr().out


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        SharedKeyMismatchError("shared key cannot open the owner key"),
        ConfigEntryAuthFailed("Google session invalid"),
        OwnerKeyLookupTransientError("transport failure"),
        MissingTokenCacheError(),
        ValueError("not known to concern one tracker"),
    ],
    ids=lambda error: type(error).__name__,
)
async def test_any_other_lookup_failure_stops_after_the_first_device(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    error: Exception,
) -> None:
    """A failure not known to concern one tracker: one lookup, no upload."""

    async def keys(_device_id: str | None) -> list[bytes]:
        raise error

    fakes = _Fakes(keys)
    fakes.install(monkeypatch)
    device_list = DeviceUpdate_pb2.DevicesList()
    for canonic_id in ("first", "second", "third"):
        _add_device(device_list, canonic_id)

    await upload_module.async_refresh_custom_trackers(device_list, cache=fakes.cache)

    assert fakes.key_calls == ["first"]
    assert fakes.payloads == []
    assert type(error).__name__ in capsys.readouterr().out


@pytest.mark.asyncio
async def test_the_request_carries_the_static_eid_over_four_days(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Static EID, pair date and ID as given, a 1024-s grid from three hours ago."""

    fakes = _Fakes()
    fakes.install(monkeypatch)
    device_list = DeviceUpdate_pb2.DevicesList()
    _add_device(device_list, "diy")

    await upload_module.async_refresh_custom_trackers(device_list, cache=fakes.cache)

    (payload,) = fakes.payloads
    (entry,) = upload_module.UploadPrecomputedPublicKeyIdsRequest.FromString(
        payload
    ).deviceEids
    assert entry.canonicId.id == "diy"
    assert entry.pairDate == _PAIR_DATE
    infos = list(entry.clientList.publicKeyIdInfo)
    static = generate_eid_variant(_EIK, 0, EidVariant.LEGACY_SECP160R1_X20_BE)[:10]
    assert {info.publicKeyId.truncatedEid for info in infos} == {static}
    stamps = [info.timestamp.seconds for info in infos]
    start = _NOW - 3 * 3600
    assert start - 1024 < stamps[0] <= start
    assert all((stamp - _PAIR_DATE) % 1024 == 0 for stamp in stamps)
    assert all(b - a == 1024 for a, b in zip(stamps, stamps[1:], strict=False))
    assert stamps[-1] > start + 4 * 24 * 3600 - 1024


@pytest.mark.asyncio
async def test_forty_one_trackers_go_out_in_two_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Google rejects more than 40 devices per request."""

    fakes = _Fakes()
    fakes.install(monkeypatch)
    device_list = DeviceUpdate_pb2.DevicesList()
    for index in range(41):
        _add_device(device_list, f"diy-{index}")

    await upload_module.async_refresh_custom_trackers(device_list, cache=fakes.cache)

    assert [len(ids) for ids in fakes.uploaded_ids()] == [40, 1]


@pytest.mark.asyncio
async def test_a_failed_batch_does_not_stop_the_next(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Spot rejects batch 1 of 2; batch 2 is still sent, nothing raised."""

    fakes = _Fakes(
        upload_error=lambda n: SpotGrpcStatusError("rejected") if n == 1 else None
    )
    fakes.install(monkeypatch)
    device_list = DeviceUpdate_pb2.DevicesList()
    for index in range(41):
        _add_device(device_list, f"diy-{index}")

    await upload_module.async_refresh_custom_trackers(device_list, cache=fakes.cache)

    assert len(fakes.payloads) == 2
    assert "batch 1/2" in capsys.readouterr().out


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        SpotAuthPermanentError("session"),
        SpotRateLimitError("quota"),
        SpotNetworkError("transport after retries"),
    ],
    ids=lambda error: type(error).__name__,
)
async def test_a_session_failure_stops_the_remaining_batches(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    error: Exception,
) -> None:
    """Batch 1 of 3 fails for the whole account; batches 2 and 3 stay unsent."""

    fakes = _Fakes(upload_error=lambda n: error if n == 1 else None)
    fakes.install(monkeypatch)
    device_list = DeviceUpdate_pb2.DevicesList()
    for index in range(81):
        _add_device(device_list, f"diy-{index}")

    await upload_module.async_refresh_custom_trackers(device_list, cache=fakes.cache)

    assert len(fakes.payloads) == 1
    assert "batch 1/3" in capsys.readouterr().out


_SECRET = _EIK.hex()
_LEAKS: dict[str, tuple[BaseException, str]] = {
    "tracker-skip": (StaleOwnerKeyError(f"stale {_SECRET}"), "key"),
    "lookup-stop": (ValueError(f"bad key {_SECRET}"), "key"),
    "batch-skip": (SpotGrpcStatusError(f"grpc-message {_SECRET}"), "upload"),
    "batch-stop": (RuntimeError(f"echo {_SECRET}"), "upload"),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("case", sorted(_LEAKS))
async def test_no_key_payload_or_id_reaches_the_output(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], case: str
) -> None:
    """Error texts are foreign; only the exception type is printed, no ID."""

    error, where = _LEAKS[case]

    async def keys(_device_id: str | None) -> list[bytes]:
        raise error

    fakes = _Fakes(
        keys if where == "key" else None,
        upload_error=(lambda _n: error) if where == "upload" else None,
    )
    fakes.install(monkeypatch)
    device_list = DeviceUpdate_pb2.DevicesList()
    _add_device(device_list, "diy-canonic-secret")

    await upload_module.async_refresh_custom_trackers(device_list, cache=fakes.cache)

    out = capsys.readouterr().out
    assert _SECRET not in out
    assert "diy-canonic-secret" not in out
    for payload in fakes.payloads:
        assert payload.hex() not in out
    assert type(error).__name__ in out


def test_the_sync_entry_point_names_the_async_one() -> None:
    """The old name fails loudly instead of uploading nothing in silence."""

    with pytest.raises(RuntimeError, match="async_refresh_custom_trackers"):
        upload_module.refresh_custom_trackers(DeviceUpdate_pb2.DevicesList())


@pytest.mark.asyncio
@pytest.mark.parametrize("where", ["key", "upload"])
async def test_cancellation_is_not_swallowed(
    monkeypatch: pytest.MonkeyPatch, where: str
) -> None:
    """Shutting the CLI down cancels the run instead of being reported away."""

    async def keys(_device_id: str | None) -> list[bytes]:
        raise asyncio.CancelledError

    fakes = _Fakes(
        keys if where == "key" else None,
        upload_error=(lambda _n: asyncio.CancelledError())
        if where == "upload"
        else None,
    )
    fakes.install(monkeypatch)
    device_list = DeviceUpdate_pb2.DevicesList()
    _add_device(device_list, "diy")

    with pytest.raises(asyncio.CancelledError):
        await upload_module.async_refresh_custom_trackers(
            device_list, cache=fakes.cache
        )
