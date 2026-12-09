# tests/test_fcm_token_own_entry_only.py
"""An account never takes another account's push token.

``get_fcm_token(entry_id)`` used to fall back to the first token of any entry.
An entry without its own token then skipped its own registration, and every
routing write replaced the other account's push route with this entry. These
tests run the real ``FcmReceiverHA`` with two entries: entry A holds a token,
entry B has none.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Any, cast

import pytest

from custom_components.googlefindmy import api as api_module
from custom_components.googlefindmy.api import GoogleFindMyAPI
from custom_components.googlefindmy.Auth.fcm_receiver_ha import FcmReceiverHA
from custom_components.googlefindmy.Auth.token_cache import TokenCache
from custom_components.googlefindmy.const import SoundDispatchOutcome
from tests.helpers.config_entries_stub import make_config_entry

_ENTRY_A = "entry-a"
_ENTRY_B = "entry-b"
_TOKEN_A = "push-channel-of-entry-a"
_TOKEN_B = "push-channel-of-entry-b"


def _creds(token: str) -> dict[str, Any]:
    return {"fcm": {"registration": {"token": token}}}


def _receiver_with_a_routed() -> FcmReceiverHA:
    """Entry A holds a token and owns its route; entry B has no token."""
    rx = FcmReceiverHA()
    rx.creds[_ENTRY_A] = _creds(_TOKEN_A)
    rx.creds[_ENTRY_B] = None
    rx._update_token_routing(_TOKEN_A, {_ENTRY_A})
    return rx


class _Cache:
    def __init__(self, entry_id: str) -> None:
        self.entry_id = entry_id
        self.data: dict[str, object] = {}

    async def get(self, key: str) -> object | None:
        return self.data.get(key)

    async def set(self, key: str, value: object | None) -> None:
        self.data[key] = value


# ---------------------------------------------------------------------------
# Registration: an entry without a token registers its own channel
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_register_own_channel_instead_of_borrowing_a_foreign_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rx = _receiver_with_a_routed()
    registered: list[str] = []

    async def _register(entry_id: str) -> bool:
        registered.append(entry_id)
        rx.creds[entry_id] = _creds(_TOKEN_B)
        return True

    monkeypatch.setattr(rx, "_register_for_fcm_entry", _register)

    assert await rx._ensure_token_for_entry(_ENTRY_B) == _TOKEN_B
    assert registered == [_ENTRY_B]


@pytest.mark.asyncio
async def test_register_failure_gives_none_not_a_foreign_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rx = _receiver_with_a_routed()
    registered: list[str] = []

    async def _register(entry_id: str) -> bool:
        registered.append(entry_id)
        return False

    monkeypatch.setattr(rx, "_register_for_fcm_entry", _register)

    assert await rx._ensure_token_for_entry(_ENTRY_B) is None
    assert registered == [_ENTRY_B]


# ---------------------------------------------------------------------------
# Routing: the other account keeps its push route
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_listening_without_own_token_keeps_the_route_of_the_other_account(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rx = _receiver_with_a_routed()
    cache_b = _Cache(_ENTRY_B)
    rx._entry_caches[_ENTRY_B] = cast(TokenCache, cache_b)

    async def _client(entry_id: str, cache: TokenCache | None) -> object:
        return object()

    async def _supervisor(entry_id: str, cache: TokenCache | None) -> None:
        return None

    async def _register(entry_id: str) -> bool:
        return False

    monkeypatch.setattr(rx, "_ensure_client_for_entry", _client)
    monkeypatch.setattr(rx, "_start_supervisor_for_entry", _supervisor)
    monkeypatch.setattr(rx, "_register_for_fcm_entry", _register)

    token = await rx._async_ensure_entry_listening(
        _ENTRY_B, cast(TokenCache, cache_b), purpose="locate"
    )

    assert token is None
    assert rx._token_to_entries[_TOKEN_A] == {_ENTRY_A}
    assert _TOKEN_A in rx._entry_to_tokens[_ENTRY_A]
    assert not rx._entry_to_tokens.get(_ENTRY_B)
    assert "fcm_routing_tokens" not in cache_b.data


@pytest.mark.asyncio
async def test_register_coordinator_without_own_token_keeps_the_route_of_the_other_account(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rx = _receiver_with_a_routed()

    class _Coordinator:
        def __init__(self, entry_id: str) -> None:
            self.config_entry = make_config_entry(
                entry_id=entry_id, data={}, options={}
            )
            self._cache = _Cache(entry_id)
            self.performance_metrics: dict[str, int] = {}
            self.google_home_filter = None

        @property
        def cache(self) -> TokenCache:
            return cast(TokenCache, self._cache)

    async def _supervisor(
        self: FcmReceiverHA, entry_id: str, cache: TokenCache | None
    ) -> None:
        return None

    monkeypatch.setattr(FcmReceiverHA, "_start_supervisor_for_entry", _supervisor)
    coordinator = _Coordinator(_ENTRY_B)

    await rx.async_initialize()
    rx.creds[_ENTRY_A] = _creds(_TOKEN_A)
    rx.creds[_ENTRY_B] = None
    rx._update_token_routing(_TOKEN_A, {_ENTRY_A})
    rx.register_coordinator(coordinator)
    for _ in range(5):
        await asyncio.sleep(0)

    assert rx._token_to_entries[_TOKEN_A] == {_ENTRY_A}
    assert not rx._entry_to_tokens.get(_ENTRY_B)
    assert "fcm_routing_tokens" not in coordinator._cache.data


# ---------------------------------------------------------------------------
# Legacy callers without an entry keep their last resort
# ---------------------------------------------------------------------------


def test_legacy_without_entry_prefers_the_default_entry() -> None:
    rx = FcmReceiverHA()
    rx.creds[_ENTRY_A] = _creds(_TOKEN_A)
    rx.creds[_ENTRY_B] = _creds(_TOKEN_B)
    rx._default_entry_id = _ENTRY_B

    assert rx.get_fcm_token() == _TOKEN_B


def test_legacy_without_entry_falls_back_to_the_first_entry_with_a_token(
    caplog: pytest.LogCaptureFixture,
) -> None:
    rx = FcmReceiverHA()
    rx.creds[_ENTRY_B] = None
    rx.creds[_ENTRY_A] = _creds(_TOKEN_A)
    rx._default_entry_id = _ENTRY_B

    with caplog.at_level(
        logging.DEBUG, logger="custom_components.googlefindmy.Auth.fcm_receiver_ha"
    ):
        assert rx.get_fcm_token() == _TOKEN_A

    lines = [r.getMessage() for r in caplog.records if "last resort" in r.getMessage()]
    assert lines == [
        f"No entry given; using the push channel of entry {_ENTRY_A} as a last resort"
    ]
    assert _TOKEN_A not in caplog.text


def test_legacy_without_entry_and_without_any_token_gives_none() -> None:
    rx = FcmReceiverHA()
    rx.creds[_ENTRY_A] = None
    rx.creds[_ENTRY_B] = {"fcm": {}}

    assert rx.get_fcm_token() is None


# ---------------------------------------------------------------------------
# Sound: an account without its own token sends nothing
# ---------------------------------------------------------------------------


@dataclass
class _ApiCache:
    entry_id: str

    async def async_get_cached_value(self, key: str) -> Any:
        return None

    async def async_set_cached_value(self, key: str, value: Any) -> None:
        return None


@pytest.mark.asyncio
async def test_sound_without_own_token_is_not_sent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rx = _receiver_with_a_routed()
    monkeypatch.setattr(api_module, "_FCM_ReceiverGetter", lambda *_a: rx)
    submitted: list[tuple[str, str]] = []

    async def _submit(
        device_id: str, token: str, **_kwargs: Any
    ) -> tuple[str, str | None]:
        submitted.append((device_id, token))
        return "ok", _kwargs.get("request_uuid")

    monkeypatch.setattr(api_module, "async_submit_start_sound_request", _submit)

    api_b = GoogleFindMyAPI(cache=_ApiCache(entry_id=_ENTRY_B))
    assert api_b._get_fcm_token_for_action() is None
    result = await api_b.async_play_sound("tracker-of-b")
    assert result.outcome is SoundDispatchOutcome.NOT_SENT
    assert submitted == []

    # Control: the account with its own token rings over its own channel.
    api_a = GoogleFindMyAPI(cache=_ApiCache(entry_id=_ENTRY_A))
    result = await api_a.async_play_sound("tracker-of-a")
    assert result.outcome is not SoundDispatchOutcome.NOT_SENT
    assert submitted == [("tracker-of-a", _TOKEN_A)]
