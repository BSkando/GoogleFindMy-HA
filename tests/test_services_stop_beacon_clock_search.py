# tests/test_services_stop_beacon_clock_search.py
"""Contract tests for the ``stop_beacon_clock_search`` action.

What a stop does to a search is tested where the search lives:
``tests/test_eid_resolver_clock_anchor.py`` for one started by the action
``recover_beacon_clock``, ``tests/test_clock_auto_search.py`` for an automatic
one. Here: who is asked, in which order, and what the caller is told.
"""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
import voluptuous as vol
from homeassistant.core import ServiceCall, SupportsResponse

from custom_components.googlefindmy import const, services
from custom_components.googlefindmy.clock_auto_search import (
    CANCEL_NOTHING_RUNNING,
    CANCEL_SHORT_SEARCH_RUNNING,
    CANCEL_STOPPED,
)
from tests.helpers.service_doubles import FakeServiceRegistry

_COMPONENT = Path(services.__file__).parent
_LANGUAGES = ["de", "es", "fr", "he", "it", "nl", "pl", "pt", "pt-BR"]


class _Resolver:
    """Resolver double: ``requested`` is whether a requested search runs."""

    def __init__(self, *, requested: bool) -> None:
        self.requested = requested
        self.stops = 0

    def stop_requested_clock_search(self) -> bool:
        self.stops += 1
        return self.requested


class _AutoSearch:
    """Automatic search double with a fixed answer."""

    def __init__(self, answer: str) -> None:
        self.answer = answer
        self.stops = 0

    async def async_stop_full_search(self) -> str:
        self.stops += 1
        return self.answer


async def _registered(
    monkeypatch: pytest.MonkeyPatch, bucket: dict[str, Any] | None
) -> tuple[Any, Any, Any]:
    """Register the actions and return handler, schema and response support."""
    registered: dict[str, tuple[Any, Any, Any]] = {}

    def _register_admin(  # noqa: PLR0913 - the helper's own signature
        _hass: Any,
        _domain: str,
        service: str,
        func: Any,
        schema: Any = None,
        supports_response: Any = SupportsResponse.NONE,
        **_kwargs: Any,
    ) -> None:
        registered[service] = (func, schema, supports_response)

    monkeypatch.setattr(services, "async_register_admin_service", _register_admin)
    hass = SimpleNamespace(
        data={} if bucket is None else {const.DOMAIN: bucket},
        services=FakeServiceRegistry(),
        config_entries=SimpleNamespace(async_entries=lambda _domain=None: []),
        config=SimpleNamespace(components=set()),
    )
    ctx = {
        "domain": const.DOMAIN,
        "resolve_canonical": lambda _hass, device_id: (device_id, device_id),
        "is_active_entry": lambda _entry: True,
        "primary_active_entry": lambda entries: entries[0] if entries else None,
        "opt": lambda _entry, _key, default: default,
        "default_map_view_token_expiration": False,
        "opt_map_view_token_expiration_key": const.OPT_MAP_VIEW_TOKEN_EXPIRATION,
        "redact_url_token": lambda url: url,
        "soft_migrate_entry": lambda *_args: None,
    }
    await services.async_register_services(hass, ctx)
    return registered[services.SERVICE_STOP_BEACON_CLOCK_SEARCH]


async def _stop(monkeypatch: pytest.MonkeyPatch, bucket: dict[str, Any] | None) -> Any:
    handler, schema, _response = await _registered(monkeypatch, bucket)
    return await handler(ServiceCall(data=schema({})))


@pytest.mark.asyncio
async def test_the_action_takes_no_fields_and_may_return_a_response(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The name is part of automations; a response is optional for them."""
    _handler, schema, response = await _registered(monkeypatch, {})
    assert services.SERVICE_STOP_BEACON_CLOCK_SEARCH == "stop_beacon_clock_search"
    assert response is SupportsResponse.OPTIONAL
    assert schema({}) == {}
    with pytest.raises(vol.Invalid):
        schema({"device_id": "device-1"})


@pytest.mark.asyncio
async def test_a_search_started_by_the_action_is_stopped_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One search runs at a time, so the automatic one has nothing to stop."""
    resolver = _Resolver(requested=True)
    auto = _AutoSearch(CANCEL_NOTHING_RUNNING)
    report = await _stop(
        monkeypatch,
        {const.DATA_EID_RESOLVER: resolver, const.DATA_CLOCK_AUTO_SEARCH: auto},
    )
    assert report == {"result": CANCEL_STOPPED}
    assert (resolver.stops, auto.stops) == (1, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer", [CANCEL_STOPPED, CANCEL_NOTHING_RUNNING, CANCEL_SHORT_SEARCH_RUNNING]
)
async def test_otherwise_the_automatic_search_answers(
    monkeypatch: pytest.MonkeyPatch, answer: str
) -> None:
    resolver = _Resolver(requested=False)
    auto = _AutoSearch(answer)
    report = await _stop(
        monkeypatch,
        {const.DATA_EID_RESOLVER: resolver, const.DATA_CLOCK_AUTO_SEARCH: auto},
    )
    assert report == {"result": answer}
    assert (resolver.stops, auto.stops) == (1, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bucket",
    [None, {}, {const.DATA_EID_RESOLVER: _Resolver(requested=False)}],
    ids=["not set up", "resolution off", "no automatic search"],
)
async def test_nothing_to_stop_is_no_error(
    monkeypatch: pytest.MonkeyPatch, bucket: dict[str, Any] | None
) -> None:
    """An automation may call it at any time, also with resolution off."""
    assert await _stop(monkeypatch, bucket) == {"result": CANCEL_NOTHING_RUNNING}


def _texts(name: str) -> dict[str, Any]:
    path = _COMPONENT / name
    return cast("dict[str, Any]", json.loads(path.read_text(encoding="utf-8")))


@pytest.mark.parametrize("language", _LANGUAGES)
def test_the_action_is_translated(language: str) -> None:
    source = _texts("translations/en.json")["services"]["stop_beacon_clock_search"]
    action = _texts(f"translations/{language}.json")["services"][
        "stop_beacon_clock_search"
    ]
    assert set(action) == set(source)
    assert action["name"] != source["name"]
    assert action["description"] != source["description"]


@pytest.mark.parametrize("language", ["en", *_LANGUAGES])
def test_the_search_action_names_the_way_to_stop_it(language: str) -> None:
    """Who starts a search of hours reads there how to end it."""
    texts = _texts(f"translations/{language}.json")["services"]
    description = texts["recover_beacon_clock"]["description"]
    assert "googlefindmy.stop_beacon_clock_search" in description


@pytest.mark.parametrize("name", ["en", *_LANGUAGES, "strings"])
def test_the_error_of_a_search_that_never_began_names_the_stop(name: str) -> None:
    """A stop while the action listens is a cause of its own, not a shutdown."""
    texts = _texts("strings.json" if name == "strings" else f"translations/{name}.json")
    message = texts["exceptions"]["beacon_clock_recovery_cancelled"]["message"]
    assert "googlefindmy.stop_beacon_clock_search" in message
