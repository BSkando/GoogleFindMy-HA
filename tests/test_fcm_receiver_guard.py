"""Tests for the shared FCM receiver guard logic."""

# tests/test_fcm_receiver_guard.py
from __future__ import annotations

import asyncio
import base64
import importlib
import sys
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from types import ModuleType, SimpleNamespace
from typing import Any, TypeVar, cast

import pytest

from custom_components.googlefindmy.Auth.fcm_receiver_ha import (
    FcmReceiverHA,
    _call_in_executor,
)
from custom_components.googlefindmy.Auth.token_cache import TokenCache
from custom_components.googlefindmy.const import DOMAIN
from tests.helpers import drain_loop, run_loop_until

_T = TypeVar("_T")


class _StubReceiver:
    """Stub FCM receiver lacking async registration methods."""

    def __init__(self) -> None:
        self.stop_calls = 0

    async def async_stop(self) -> None:
        """Record stop invocations for verification."""

        self.stop_calls += 1


def test_async_acquire_discards_invalid_cached_receiver(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cached receiver without async registration methods is replaced."""

    hass = SimpleNamespace(data={DOMAIN: {}})
    stub = _StubReceiver()
    hass.data[DOMAIN]["fcm_receiver"] = stub

    async def _async_get_integration(*_args: object, **_kwargs: object) -> None:
        return None

    loader_module = ModuleType("homeassistant.loader")
    setattr(loader_module, "async_get_integration", _async_get_integration)
    monkeypatch.setitem(sys.modules, "homeassistant.loader", loader_module)

    module = importlib.import_module("custom_components.googlefindmy")
    monkeypatch.setattr(module, "_RUNTIME_IMPORTS_LOADED", True)
    async_acquire_shared_fcm = cast(
        Callable[[object], Awaitable[FcmReceiverHA]],
        getattr(module, "_async_acquire_shared_fcm"),
    )

    recorded_getters: dict[str, Callable[[], object]] = {}

    def capture_loc(getter: Callable[[], object]) -> None:
        recorded_getters["loc"] = getter

    def capture_api(getter: Callable[[], object]) -> None:
        recorded_getters["api"] = getter

    monkeypatch.setattr(
        module,
        "loc_register_fcm_provider",
        capture_loc,
    )
    monkeypatch.setattr(
        module,
        "api_register_fcm_provider",
        capture_api,
    )

    async def _run() -> FcmReceiverHA:
        return await async_acquire_shared_fcm(hass)

    new_receiver = asyncio.run(_run())

    assert isinstance(new_receiver, FcmReceiverHA)
    receivers = hass.data[DOMAIN].get("fcm_receivers", {})
    assert isinstance(receivers, dict)
    assert new_receiver in receivers.values()
    assert stub.stop_calls == 1
    assert "loc" in recorded_getters
    assert "api" in recorded_getters
    assert recorded_getters["loc"]() is new_receiver
    assert recorded_getters["api"]() is new_receiver
    refcounts = hass.data[DOMAIN].get("fcm_refcounts", {})
    assert refcounts.get("default") == 1


def test_call_in_executor_without_running_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fallback path without a running loop executes synchronously."""

    monkeypatch.setattr(asyncio, "to_thread", None, raising=False)

    def _raise_runtime_error() -> asyncio.AbstractEventLoop:
        raise RuntimeError("no running event loop")

    monkeypatch.setattr(asyncio, "get_running_loop", _raise_runtime_error)

    calls: list[int] = []

    def _work(value: int) -> int:
        calls.append(value)
        return value + 1

    async def _runner() -> int:
        return await _call_in_executor(_work, 41)

    result = asyncio.run(_runner())

    assert result == 42
    assert calls == [41]


def test_multi_entry_buffers_prevent_global_cache_access(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ensure two entries never fall back to global cache helpers."""

    async def _boom(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("Global cache helper must not be used")

    monkeypatch.setattr(
        "custom_components.googlefindmy.Auth.token_cache.async_get_cached_value",
        _boom,
    )
    monkeypatch.setattr(
        "custom_components.googlefindmy.Auth.token_cache.async_set_cached_value",
        _boom,
    )

    receiver = FcmReceiverHA()

    class DummyCache:
        """Simple async cache stub bound to a single entry."""

        def __init__(self, entry_id: str) -> None:
            self.entry_id = entry_id
            self.data: dict[str, object] = {}

        async def get(self, key: str) -> object | None:
            return self.data.get(key)

        async def set(self, key: str, value: object | None) -> None:
            self.data[key] = value

    class DummyEntry:
        def __init__(self, entry_id: str) -> None:
            self.entry_id = entry_id
            self.options: dict[str, object] = {}

    class DummyCoordinator:
        def __init__(self, entry_id: str) -> None:
            self.config_entry = DummyEntry(entry_id)
            self.cache = DummyCache(entry_id)

    start_calls: list[str] = []

    async def fake_start(
        self: FcmReceiverHA, entry_id: str, _cache: DummyCache | None
    ) -> None:
        start_calls.append(entry_id)

    monkeypatch.setattr(FcmReceiverHA, "_start_supervisor_for_entry", fake_start)

    coord_one = DummyCoordinator("entry-1")
    coord_two = DummyCoordinator("entry-2")

    creds_one = {"fcm": {"registration": {"token": "token-entry-1"}}}
    creds_two = {"fcm": {"registration": {"token": "token-entry-2"}}}

    async def _exercise() -> None:
        await receiver.async_initialize()

        receiver._on_credentials_updated_for_entry("entry-1", creds_one)
        receiver._on_credentials_updated_for_entry("entry-2", creds_two)
        await asyncio.sleep(0)

        receiver.register_coordinator(coord_one)
        receiver.register_coordinator(coord_two)

        await asyncio.sleep(0)
        await asyncio.sleep(0)

    asyncio.run(_exercise())

    cache_one = coord_one.cache.data
    cache_two = coord_two.cache.data

    assert cache_one["fcm_credentials"] == creds_one
    assert cache_two["fcm_credentials"] == creds_two
    assert cache_one["fcm_routing_tokens"] == ["token-entry-1"]
    assert cache_two["fcm_routing_tokens"] == ["token-entry-2"]

    assert receiver._pending_creds == {}
    assert receiver._pending_routing_tokens == {}
    assert receiver.get_fcm_token("entry-1") == "token-entry-1"
    assert receiver.get_fcm_token("entry-2") == "token-entry-2"

    assert start_calls.count("entry-1") == 1
    assert start_calls.count("entry-2") == 1


def test_credentials_update_routes_only_own_entry_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tokenless creds update never routes another entry's token.

    Regression (Codex #1150 follow-up, same leak class as the forced-reconnect
    refresh): ``_on_credentials_updated_for_entry`` writes ``self.creds[entry_id]``
    and then routes that entry's token.  A cross-entry lookup (``get_fcm_token``
    had one before it became entry-scoped) would fall back to the first token
    across *all* entries, so a tokenless update for one
    account while another account holds a token would route the foreign token
    under the wrong entry.  The strict entry-scoped read must route nothing.
    """
    receiver = FcmReceiverHA()

    # Another account already holds a token.
    receiver.creds["entry-2"] = {"fcm": {"registration": {"token": "token-entry-2"}}}

    routed: list[tuple[str, set[str]]] = []
    monkeypatch.setattr(
        receiver, "_update_token_routing", lambda tok, ids: routed.append((tok, ids))
    )
    # Isolate the routing decision: swallow (and close) the dispatched coroutines
    # and neutralise the fatal-error clear so no event loop is required.
    monkeypatch.setattr(
        receiver, "_dispatch_to_hass_loop", lambda coro, label=None: coro.close()
    )
    monkeypatch.setattr(
        receiver, "_clear_fatal_error_for_entry", lambda eid, reason=None: None
    )

    # entry-1 receives a tokenless credentials update while entry-2 has a token.
    receiver._on_credentials_updated_for_entry("entry-1", {"fcm": {}})

    # The foreign account's token is never routed under entry-1; in fact nothing
    # is routed, because entry-1 has no token of its own.
    assert ("token-entry-2", {"entry-1"}) not in routed
    assert routed == []

    # A subsequent update *with* an own token routes exactly that token.
    receiver._on_credentials_updated_for_entry(
        "entry-1", {"fcm": {"registration": {"token": "token-entry-1"}}}
    )
    assert routed == [("token-entry-1", {"entry-1"})]


def test_unregister_prunes_token_routing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Removing a coordinator clears its tokens and blocks future fan-out."""

    loop = asyncio.new_event_loop()

    try:
        receiver = FcmReceiverHA()
        # P0 fix: attach hass with loop for thread-safe dispatch
        hass = SimpleNamespace(loop=loop, data={})
        receiver.attach_hass(hass)

        async def fake_start(
            _self: FcmReceiverHA, _entry_id: str, _cache: object | None
        ) -> None:
            return None

        monkeypatch.setattr(FcmReceiverHA, "_start_supervisor_for_entry", fake_start)

        def create_task(
            coro: Coroutine[Any, Any, _T], *, name: str | None = None
        ) -> asyncio.Task[_T]:
            return loop.create_task(coro, name=name)

        monkeypatch.setattr(asyncio, "create_task", create_task)

        class DummyCache:
            def __init__(self, entry_id: str) -> None:
                self.entry_id = entry_id
                self.data: dict[str, object] = {}

            async def get(self, key: str) -> object | None:
                return self.data.get(key)

            async def set(self, key: str, value: object | None) -> None:
                self.data[key] = value

        class DummyEntry:
            def __init__(self, entry_id: str) -> None:
                self.entry_id = entry_id
                self.options: dict[str, object] = {}

        class DummyCoordinator:
            def __init__(self, entry_id: str) -> None:
                self.config_entry = DummyEntry(entry_id)
                self.cache = DummyCache(entry_id)
                self.google_home_filter = None

            def is_ignored(self, _device_id: str) -> bool:
                return False

        loop.run_until_complete(receiver.async_initialize())

        monkeypatch.setattr(
            receiver,
            "_extract_canonic_id_from_response",
            lambda _hex: "device-xyz",
        )

        seen_routes: list[tuple[str, set[str] | None]] = []

        async def capture_process(
            entry_id: str,
            canonic_id: str,
            _hex: str,
            target_entries: set[str] | None,
        ) -> None:
            seen_routes.append(
                (entry_id, set(target_entries) if target_entries else None)
            )

        monkeypatch.setattr(receiver, "_process_background_update", capture_process)

        # Count finished notification handlers instead of sleeping a fixed
        # time: the handler awaits an executor job, which can take longer than
        # any fixed budget on a loaded runner, and the second check below
        # asserts an absence, which is only meaningful once the handler has run.
        handled: list[str] = []
        original_handler = receiver._handle_notification_async

        async def counting_handler(entry_id: str, payload: Mapping[str, Any]) -> None:
            try:
                await original_handler(entry_id, payload)
            finally:
                handled.append(entry_id)

        monkeypatch.setattr(receiver, "_handle_notification_async", counting_handler)

        coord_one = DummyCoordinator("entry-one")
        coord_two = DummyCoordinator("entry-two")

        creds_one = {"fcm": {"registration": {"token": "token-one"}}}
        creds_two = {"fcm": {"registration": {"token": "token-two"}}}

        receiver._on_credentials_updated_for_entry("entry-one", creds_one)
        receiver._on_credentials_updated_for_entry("entry-two", creds_two)

        loop.run_until_complete(asyncio.sleep(0))

        receiver.register_coordinator(coord_one)
        receiver.register_coordinator(coord_two)

        loop.run_until_complete(asyncio.sleep(0))

        payload = base64.b64encode(b"payload").decode()
        envelope = {"data": {"com.google.android.apps.adm.FCM_PAYLOAD": payload}}

        receiver._on_notification("entry-one", envelope, None, None)
        run_loop_until(loop, lambda: len(handled) >= 1, description="first handler run")

        assert seen_routes

        seen_routes.clear()

        receiver.unregister_coordinator(coord_one)

        receiver._on_notification("entry-one", envelope, None, None)
        run_loop_until(
            loop, lambda: len(handled) >= 2, description="second handler run"
        )

        assert seen_routes == []
        assert "token-one" not in receiver._token_to_entries
        assert "entry-one" not in receiver._entry_to_tokens
    finally:
        drain_loop(loop)


def test_receiver_reuses_hass_managed_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The receiver provides Home Assistant's shared session to FcmPushClient."""

    hass = SimpleNamespace()
    receiver = FcmReceiverHA()
    receiver.attach_hass(hass)

    sentinel_session = object()
    recorded: dict[str, object] = {}

    def fake_async_get_clientsession(hass_arg: object) -> object:
        recorded["hass"] = hass_arg
        return sentinel_session

    monkeypatch.setattr(
        "custom_components.googlefindmy.Auth.fcm_receiver_ha.async_get_clientsession",
        fake_async_get_clientsession,
    )

    class DummyPushClient:
        def __init__(
            self,
            _callback: Callable[..., Awaitable[object]],
            _config: object,
            _creds: object,
            _creds_cb: Callable[..., Awaitable[object]],
            *,
            config: object | None = None,
            http_client_session: object | None = None,
        ) -> None:
            recorded["session"] = http_client_session
            recorded["config"] = config
            self.run_state = None
            self.do_listen = False

    monkeypatch.setattr(
        "custom_components.googlefindmy.Auth.fcm_receiver_ha.FcmPushClient",
        DummyPushClient,
    )

    async def _exercise() -> DummyPushClient | None:
        await receiver.async_initialize()
        client = await receiver._ensure_client_for_entry("entry-id", None)
        return cast(DummyPushClient | None, client)

    created = asyncio.run(_exercise())

    assert isinstance(created, DummyPushClient)
    assert recorded["hass"] is hass
    assert recorded["session"] is sentinel_session


def test_register_coordinator_exposes_cache_and_tracks_push_updates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Registering a coordinator wires its cache and counts background updates."""

    receiver = FcmReceiverHA()

    class DummyCache:
        def __init__(self, entry_id: str) -> None:
            self.entry_id = entry_id
            self.data: dict[str, object] = {}

        async def get(self, key: str) -> object | None:
            return self.data.get(key)

        async def set(self, key: str, value: object | None) -> None:
            self.data[key] = value

    class DummyEntry:
        def __init__(self, entry_id: str) -> None:
            self.entry_id = entry_id
            self.options: dict[str, object] = {}

    class DummyCoordinator:
        def __init__(self, entry_id: str) -> None:
            self.config_entry = DummyEntry(entry_id)
            self._cache = DummyCache(entry_id)
            self.performance_metrics: dict[str, int] = {}
            self.updated: list[tuple[str, dict[str, object]]] = []
            self.push_calls: list[tuple[list[str], bool]] = []
            self.google_home_filter = None

        @property
        def cache(self) -> TokenCache:
            return cast(TokenCache, self._cache)

        def update_device_cache(
            self, device_id: str, location_data: dict[str, object]
        ) -> None:
            self.updated.append((device_id, dict(location_data)))
            self.increment_stat("background_updates")

        def increment_stat(self, name: str) -> None:
            self.performance_metrics[name] = self.performance_metrics.get(name, 0) + 1

        def push_updated(
            self, device_ids: list[str], *, reset_baseline: bool = True
        ) -> None:
            self.push_calls.append((list(device_ids), reset_baseline))

        def is_ignored(self, _device_id: str) -> bool:
            return False

    started: list[tuple[str, TokenCache | None]] = []

    async def fake_start(
        self: FcmReceiverHA, entry_id: str, cache: TokenCache | None
    ) -> None:  # pragma: no cover - simple proxy
        started.append((entry_id, cache))

    monkeypatch.setattr(FcmReceiverHA, "_start_supervisor_for_entry", fake_start)

    coord = DummyCoordinator("entry-test")

    async def _exercise() -> None:
        await receiver.async_initialize()
        receiver.register_coordinator(coord)
        await asyncio.sleep(0)
        key = ("entry-test", "device-1")
        receiver._pending[key] = {
            "latitude": 1.0,
            "longitude": 2.0,
            "last_updated": 1234.0,
        }
        receiver._pending_targets[key] = {"entry-test"}
        await receiver._flush(key)
        await asyncio.sleep(0)

    asyncio.run(_exercise())

    assert receiver._entry_caches["entry-test"] is coord.cache
    assert started == [("entry-test", coord.cache)]
    assert coord.performance_metrics["background_updates"] == 1
    assert coord.updated == [
        ("device-1", {"latitude": 1.0, "longitude": 2.0, "last_updated": 1234.0})
    ]
    # No location record was decoded for this key, so the flush must not
    # anchor the tracker: the receiver passes reset_baseline=False explicitly.
    assert coord.push_calls == [(["device-1"], False)]


@pytest.mark.asyncio
async def test_unrouted_push_debug_record_omits_payload_bytes(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A push without a registered callback logs its length, never its bytes.

    `AGENTS.md` section 5: raw API payloads are never logged. The record used
    to carry `hex_prefix=` with 60 bytes of the push; the byte count is the
    diagnostic, the content is the payload.
    """
    import hashlib
    import logging

    receiver = FcmReceiverHA()
    raw = b"".join(hashlib.sha256(f"push-{i}".encode()).digest() for i in range(4))
    hex_string = raw.hex()
    payload = {
        "data": {
            "com.google.android.apps.adm.FCM_PAYLOAD": base64.b64encode(raw).decode(
                "ascii"
            )
        }
    }

    async def _canonic(_hex: str) -> str:
        return "canonic-id-0123456789"

    monkeypatch.setattr(receiver, "_extract_canonic_id_async", _canonic)
    caplog.set_level(logging.DEBUG)

    await receiver._handle_notification_async("entry-1", payload)

    text = caplog.text
    assert hex_string not in text
    assert all(
        hex_string[i : i + 8] not in text for i in range(0, len(hex_string) - 7)
    ), "a window of the push payload reached the log"
    assert any(
        "has no registered callback" in record.getMessage()
        and f"payload_len={len(hex_string)}" in record.getMessage()
        for record in caplog.records
    )


def test_token_routing_debug_record_omits_token(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The routing update names entries and a count, never a token prefix.

    `AGENTS.md` section 5: tokens are never logged. Eight characters of the
    push token used to reach the DEBUG record.
    """
    import logging

    receiver = FcmReceiverHA()
    token = "dq9x3EtH2kY:APA91bF0VzWc8ghUGrOpN1JmQ5aTe4bRxL7sKdZyCvIiHpMuWn"
    caplog.set_level(logging.DEBUG)

    receiver._update_token_routing(token, {"entry-a", "entry-b"})

    messages = [
        r.getMessage() for r in caplog.records if "push routing" in r.getMessage()
    ]
    assert messages, "routing record missing"
    assert "entry-a,entry-b" in messages[0]
    assert all(token[i : i + 8] not in caplog.text for i in range(0, len(token) - 7)), (
        "a window of the push token reached the log"
    )
