# tests/test_services_recover_beacon_clock.py
"""Contract tests for the ``recover_beacon_clock`` action."""

from __future__ import annotations

import json
import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
import voluptuous as vol
from homeassistant.core import ServiceCall, SupportsResponse
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError

from custom_components.googlefindmy import const, services
from custom_components.googlefindmy.eid_clock_recovery import (
    RESULT_CANCELLED,
    SEARCH_AHEAD_MAX_DAYS,
    SEARCH_COUNTER_MAX,
    SEARCH_TIME_BUDGET_MAX_S,
    SEARCH_TIME_BUDGET_S,
)
from custom_components.googlefindmy.eid_resolver import (
    CLOCK_RECOVERY_BUSY,
    CLOCK_RECOVERY_MAX_LISTEN_S,
    CLOCK_RECOVERY_NO_EIK,
    CLOCK_RECOVERY_NO_PAIR_DATE,
)
from tests.helpers.config_entries_stub import make_config_entry
from tests.helpers.service_doubles import FakeServiceRegistry

EIK = bytes(range(32))
DEVICE_ID = "device-1"
REPORT = {"result": "match", "targets": 3, "offset_seconds": -265216}


class _Resolver:
    """Resolver double: records what the handler hands over."""

    def __init__(self) -> None:
        self.report: dict[str, Any] = dict(REPORT)
        self.normalize_error: Exception | None = None
        self.normalized: list[Any] | None = None
        self.normalize_calls: list[tuple[list[Any], Any]] = []
        self.recover_calls: list[tuple[list[Any], dict[str, Any]]] = []

    async def _normalize_identities(self, items: list[Any], *, cache: Any) -> list[Any]:
        self.normalize_calls.append((items, cache))
        if self.normalize_error is not None:
            raise self.normalize_error
        if self.normalized is not None:
            return self.normalized
        return [SimpleNamespace(registry_id="reg-1", identity_key=EIK)]

    async def async_recover_beacon_clock(
        self, identities: list[Any], **options: Any
    ) -> dict[str, Any]:
        self.recover_calls.append((identities, options))
        return self.report


class _Harness:
    """Registers the services against doubles and exposes the recovery handler."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.registered: dict[str, tuple[Any, Any, Any]] = {}
        self.resolver = _Resolver()
        self.cache = object()
        self.identities = [
            SimpleNamespace(canonical_id="account:other", identity_key=None),
            SimpleNamespace(canonical_id=f"account:{DEVICE_ID}", identity_key=None),
        ]

        def _register_admin(
            _hass: Any,
            _domain: str,
            service: str,
            func: Any,
            schema: Any = None,
            supports_response: Any = SupportsResponse.NONE,
            **_kwargs: Any,
        ) -> None:
            self.registered[service] = (func, schema, supports_response)

        monkeypatch.setattr(services, "async_register_admin_service", _register_admin)

        self.coordinator = SimpleNamespace(
            get_device_display_name=lambda _id: "x",
            get_active_device_identities=lambda: list(self.identities),
            cache=self.cache,
        )
        entry = make_config_entry(
            entry_id="entry-1",
            runtime_data=SimpleNamespace(coordinator=self.coordinator),
        )
        manager = SimpleNamespace(
            async_entries=lambda _domain=None: [entry],
            async_get_entry=lambda _id: entry,
        )
        self.hass = SimpleNamespace(
            data={
                const.DOMAIN: {
                    "entries": {"entry-1": entry.runtime_data},
                    const.DATA_EID_RESOLVER: self.resolver,
                }
            },
            services=FakeServiceRegistry(),
            config_entries=manager,
            config=SimpleNamespace(components=set()),
        )
        self.ctx = {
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

    async def register(self) -> None:
        await services.async_register_services(self.hass, self.ctx)

    @property
    def handler(self) -> Any:
        return self.registered[services.SERVICE_RECOVER_BEACON_CLOCK][0]

    def call(self, **data: Any) -> ServiceCall:
        schema = self.registered[services.SERVICE_RECOVER_BEACON_CLOCK][1]
        return ServiceCall(data=schema({"device_id": DEVICE_ID, **data}))


@pytest.fixture
def harness(monkeypatch: pytest.MonkeyPatch) -> _Harness:
    return _Harness(monkeypatch)


@pytest.mark.asyncio
async def test_registered_through_the_admin_helper_with_a_required_response(
    harness: _Harness,
) -> None:
    await harness.register()
    _func, _schema, support = harness.registered[services.SERVICE_RECOVER_BEACON_CLOCK]
    assert support is SupportsResponse.ONLY


@pytest.mark.asyncio
async def test_returns_the_resolver_report_for_the_selected_device(
    harness: _Harness,
) -> None:
    """The handler passes the device's normalized identity and returns the report."""
    await harness.register()

    result = await harness.handler(harness.call())

    assert result == REPORT
    # The identity of the selected device, not the first one of the account.
    assert harness.resolver.normalize_calls == [
        ([harness.identities[1]], harness.cache)
    ]
    identities, options = harness.resolver.recover_calls[0]
    assert [identity.identity_key for identity in identities] == [EIK]
    # The defaults: three years ahead, fifteen minutes, every heard advertisement.
    assert options == {
        "listen_seconds": 0,
        "ahead_days": 1095,
        "time_budget_seconds": 900,
        "min_rssi": None,
        "include_matched": False,
        "counter_hint": None,
    }


@pytest.mark.asyncio
async def test_every_candidate_key_of_the_device_is_handed_over(
    harness: _Harness,
) -> None:
    """A device with several identity records: all of them, none of another device."""
    await harness.register()
    second = SimpleNamespace(canonical_id=DEVICE_ID, identity_key=None)
    harness.identities.append(second)
    harness.resolver.normalized = [
        SimpleNamespace(registry_id="reg-1", identity_key=EIK),
        SimpleNamespace(registry_id="reg-1", identity_key=bytes(32)),
    ]

    await harness.handler(harness.call())

    assert harness.resolver.normalize_calls == [
        ([harness.identities[1], second], harness.cache)
    ]
    identities, _options = harness.resolver.recover_calls[0]
    assert identities == harness.resolver.normalized


@pytest.mark.asyncio
async def test_search_options_are_passed_on(harness: _Harness) -> None:
    """Reach, budget, signal floor and cross-check reach the resolver as numbers."""
    await harness.register()

    await harness.handler(
        harness.call(
            ahead_days="3650",
            time_budget_seconds=3600.9,
            min_rssi="-50",
            include_matched=True,
            counter_hint="3000000000",
        )
    )

    _identities, options = harness.resolver.recover_calls[0]
    assert options == {
        "listen_seconds": 0,
        "ahead_days": 3650,
        "time_budget_seconds": 3600,
        "min_rssi": -50,
        "include_matched": True,
        "counter_hint": 3000000000,
    }
    assert all(not isinstance(options[key], str) for key in options)


@pytest.mark.parametrize(
    "data",
    [
        {"ahead_days": -1},
        {"ahead_days": SEARCH_AHEAD_MAX_DAYS + 1},
        {"ahead_days": "far"},
        {"time_budget_seconds": 9},
        {"time_budget_seconds": SEARCH_TIME_BUDGET_MAX_S + 1},
        {"min_rssi": 1},
        {"min_rssi": -128},
        {"include_matched": "perhaps"},
        {"counter_hint": -1},
        {"counter_hint": SEARCH_COUNTER_MAX + 1},
        {"counter_hint": "somewhere"},
    ],
)
@pytest.mark.asyncio
async def test_search_option_ranges_are_enforced(
    harness: _Harness, data: dict[str, Any]
) -> None:
    await harness.register()

    with pytest.raises(vol.Invalid):
        harness.call(**data)


@pytest.mark.asyncio
async def test_the_whole_counter_is_within_the_accepted_reach(
    harness: _Harness,
) -> None:
    """The largest reach the action accepts covers every 32-bit counter."""
    await harness.register()

    call = harness.call(
        ahead_days=SEARCH_AHEAD_MAX_DAYS, time_budget_seconds=SEARCH_TIME_BUDGET_MAX_S
    )

    assert call.data["ahead_days"] * 86400 > 0xFFFFFFFF


@pytest.mark.asyncio
async def test_a_whole_day_is_the_largest_budget_the_action_accepts(
    harness: _Harness,
) -> None:
    """Room for the whole counter on a CPU several times slower than measured."""
    await harness.register()

    call = harness.call(time_budget_seconds=86400)

    assert call.data["time_budget_seconds"] == 86400
    assert SEARCH_TIME_BUDGET_MAX_S == 86400


@pytest.mark.asyncio
async def test_a_counter_hint_may_be_any_counter_of_the_tracker(
    harness: _Harness,
) -> None:
    """Zero and the end of the 32-bit counter are both accepted."""
    await harness.register()

    assert SEARCH_COUNTER_MAX == 0xFFFFFFFF
    assert harness.call(counter_hint=0).data["counter_hint"] == 0
    assert harness.call(counter_hint=0xFFFFFFFF).data["counter_hint"] == 0xFFFFFFFF
    assert "counter_hint" not in harness.call().data


@pytest.mark.asyncio
async def test_needs_no_bluetooth_integration(harness: _Harness) -> None:
    """The search reads what was heard; it opens no connection of its own."""
    await harness.register()
    assert "bluetooth" not in harness.hass.config.components

    assert await harness.handler(harness.call()) == REPORT


@pytest.mark.parametrize("result", ["no_targets", "no_match"])
@pytest.mark.asyncio
async def test_outcomes_without_a_match_are_a_report_not_an_error(
    harness: _Harness, result: str
) -> None:
    """The caller of a live test has to see why nothing was found."""
    await harness.register()
    harness.resolver.report = {"result": result, "targets": 0}

    assert await harness.handler(harness.call()) == {"result": result, "targets": 0}


@pytest.mark.asyncio
async def test_listen_seconds_is_passed_as_whole_seconds(harness: _Harness) -> None:
    await harness.register()

    await harness.handler(harness.call(listen_seconds="120.7"))

    listen_seconds = harness.resolver.recover_calls[0][1]["listen_seconds"]
    assert listen_seconds == 120
    assert isinstance(listen_seconds, int)


@pytest.mark.parametrize("listen_seconds", [-1, CLOCK_RECOVERY_MAX_LISTEN_S + 1])
@pytest.mark.asyncio
async def test_listen_seconds_range_is_enforced(
    harness: _Harness, listen_seconds: int
) -> None:
    await harness.register()

    with pytest.raises(vol.Invalid):
        harness.call(listen_seconds=listen_seconds)


@pytest.mark.asyncio
async def test_unknown_fields_are_rejected(harness: _Harness) -> None:
    await harness.register()

    with pytest.raises(vol.Invalid):
        harness.call(search_eid="00" * 20)


@pytest.mark.asyncio
async def test_busy_resolver_is_a_translated_error(harness: _Harness) -> None:
    await harness.register()
    harness.resolver.report = {"result": CLOCK_RECOVERY_BUSY}

    with pytest.raises(ServiceValidationError) as info:
        await harness.handler(harness.call())

    assert info.value.translation_key == "beacon_clock_recovery_busy"
    assert info.value.translation_domain == const.DOMAIN


@pytest.mark.asyncio
async def test_a_device_without_a_pairing_date_is_a_translated_error(
    harness: _Harness,
) -> None:
    """No search ran, as with a missing key; an automation has to see a failure."""
    await harness.register()
    harness.resolver.report = {"result": CLOCK_RECOVERY_NO_PAIR_DATE}

    with pytest.raises(ServiceValidationError) as info:
        await harness.handler(harness.call())

    assert info.value.translation_key == "beacon_clock_no_pair_date"
    assert info.value.translation_domain == const.DOMAIN


@pytest.mark.asyncio
async def test_a_call_cancelled_before_the_search_is_an_error(
    harness: _Harness,
) -> None:
    """Home Assistant or the resolver stopped before anything was searched."""
    await harness.register()
    harness.resolver.report = {"result": RESULT_CANCELLED}

    with pytest.raises(HomeAssistantError) as info:
        await harness.handler(harness.call())

    assert not isinstance(info.value, ServiceValidationError)
    assert info.value.translation_key == "beacon_clock_recovery_cancelled"
    assert info.value.translation_domain == const.DOMAIN


@pytest.mark.asyncio
async def test_a_search_cancelled_while_running_is_still_a_report(
    harness: _Harness,
) -> None:
    """A search that ran tells how far it got; that stays a report."""
    await harness.register()
    harness.resolver.report = {"result": RESULT_CANCELLED, "targets": 2}

    assert await harness.handler(harness.call()) == {
        "result": RESULT_CANCELLED,
        "targets": 2,
    }


@pytest.mark.asyncio
async def test_missing_identity_key_is_a_translated_error(harness: _Harness) -> None:
    await harness.register()
    harness.resolver.report = {"result": CLOCK_RECOVERY_NO_EIK}

    with pytest.raises(ServiceValidationError) as info:
        await harness.handler(harness.call())

    assert info.value.translation_key == "beacon_keys_unavailable"


@pytest.mark.asyncio
async def test_device_without_an_identity_record_is_a_translated_error(
    harness: _Harness,
) -> None:
    await harness.register()
    harness.identities = [harness.identities[0]]

    with pytest.raises(ServiceValidationError) as info:
        await harness.handler(harness.call())

    assert info.value.translation_key == "beacon_keys_unavailable"
    assert harness.resolver.recover_calls == []


@pytest.mark.asyncio
async def test_identity_that_does_not_normalize_is_a_translated_error(
    harness: _Harness,
) -> None:
    await harness.register()
    harness.resolver.normalized = []

    with pytest.raises(ServiceValidationError) as info:
        await harness.handler(harness.call())

    assert info.value.translation_key == "beacon_keys_unavailable"
    assert harness.resolver.recover_calls == []


@pytest.mark.asyncio
async def test_missing_resolver_is_a_translated_error(harness: _Harness) -> None:
    await harness.register()
    del harness.hass.data[const.DOMAIN][const.DATA_EID_RESOLVER]

    with pytest.raises(ServiceValidationError) as info:
        await harness.handler(harness.call())

    assert info.value.translation_key == "beacon_keys_unavailable"


@pytest.mark.asyncio
async def test_key_path_failure_leaks_nothing(
    harness: _Harness, caplog: pytest.LogCaptureFixture
) -> None:
    """Whatever the key path raises stays out of the error and the log."""
    await harness.register()
    harness.resolver.normalize_error = RuntimeError("secret-detail-0123456789")
    caplog.set_level("DEBUG")

    with pytest.raises(ServiceValidationError) as info:
        await harness.handler(harness.call())

    assert info.value.translation_key == "beacon_keys_unavailable"
    assert info.value.__cause__ is None
    assert "secret-detail" not in str(info.value)
    assert "secret-detail" not in caplog.text
    assert "RuntimeError" in caplog.text
    assert harness.resolver.recover_calls == []


# --- The texts of the action -----------------------------------------------------

_COMPONENT = Path(services.__file__).parent


def _translations(language: str) -> dict[str, Any]:
    path = _COMPONENT / "translations" / f"{language}.json"
    return cast("dict[str, Any]", json.loads(path.read_text(encoding="utf-8")))


def test_the_action_text_names_the_default_budget() -> None:
    """The description states the default load in minutes, as the code has it."""
    text = (_COMPONENT / "services.yaml").read_text(encoding="utf-8")
    block = text[text.index("recover_beacon_clock:") :]
    block = block[: block.index("\n  fields:")]
    minutes = re.search(r"for up to (\d+) minutes", " ".join(block.split()))
    assert minutes is not None
    assert int(minutes.group(1)) * 60 == SEARCH_TIME_BUDGET_S
    english = _translations("en")["services"]["recover_beacon_clock"]
    assert f"up to {int(SEARCH_TIME_BUDGET_S) // 60} minutes" in english["description"]


@pytest.mark.parametrize(
    "language", ["de", "es", "fr", "he", "it", "nl", "pl", "pt", "pt-BR"]
)
def test_the_action_is_translated(language: str) -> None:
    """Every text of the action differs from the English one, key for key."""
    english = _translations("en")
    local = _translations(language)
    action, source = (
        local["services"]["recover_beacon_clock"],
        english["services"]["recover_beacon_clock"],
    )
    assert action["name"] != source["name"]
    assert action["description"] != source["description"]
    assert set(action["fields"]) == set(source["fields"])
    for field, texts in action["fields"].items():
        assert texts["name"] != source["fields"][field]["name"], field
        assert texts["description"] != source["fields"][field]["description"], field
    for key in (
        "beacon_clock_recovery_busy",
        "beacon_clock_no_pair_date",
        "beacon_clock_recovery_cancelled",
    ):
        assert (
            local["exceptions"][key]["message"] != english["exceptions"][key]["message"]
        ), key
