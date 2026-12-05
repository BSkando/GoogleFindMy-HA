# tests/test_poll_account_verdict_across_wakeups.py
"""Account-wide cycle verdicts judged over every tracker, not one wake-up.

A wake-up asks only the trackers that are due, often one. Three verdicts at
the end of a cycle say something about the whole account: "every request was
refused by name", "no request was accepted" and "no location decrypted". When
every tracker was asked in each cycle, the cycle WAS the account. Now each
verdict must cover the trackers that may be asked automatically, using the
latest answer of each one, so a single refused or undecryptable tracker does
not mark its healthy siblings unavailable.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest

from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker.decrypt_locations import (
    OwnReportIdentityMismatchError,
)
from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker.location_request import (
    LocationRequestNotAcceptedError,
)
from custom_components.googlefindmy.NovaApi.nova_request import NovaAuthError
from tests.test_coordinator_automatic_polling import (
    _DEV_OFF,
    _DEV_ON,
    _OPT_ENABLED,
    _DispatchingAPI,
    _drain,
    _make_coordinator,
)

if TYPE_CHECKING:
    from tests.helpers.uptime_clock import UptimeClock

pytest_plugins = ("tests.helpers.uptime_clock",)

_A = _DEV_ON
_B = _DEV_OFF


def _rejected() -> Exception:
    return NovaAuthError(404, "gone")


def _not_accepted() -> Exception:
    return LocationRequestNotAcceptedError(stage="server_error", status=503)


def _located() -> dict[str, Any]:
    return {"latitude": 49.9, "longitude": 10.9, "accuracy": 20.0}


class _Answers:
    """Per-tracker answer of the next request: an exception or a record."""

    def __init__(self, api: _DispatchingAPI) -> None:
        self.next: dict[str, Any] = {}
        self.api = api

    async def __call__(self, dev_id: str, _dev_name: str) -> Any:
        self.api.calls.append(dev_id)
        answer = self.next.get(dev_id, {})
        if isinstance(answer, Exception):
            raise answer
        return dict(answer)


def _coordinator(
    monkeypatch: pytest.MonkeyPatch, clock: UptimeClock
) -> tuple[Any, _Answers, list[Any]]:
    api = _DispatchingAPI()
    coord = _make_coordinator(
        monkeypatch,
        options={_OPT_ENABLED: [_A["id"], _B["id"]]},
        api=api,
        clock=clock,
    )
    # The candidates the tick stores; a wake-up picks the due ones from them.
    coord._poll_candidates = [dict(_A), dict(_B)]
    answers = _Answers(api)
    api.async_get_device_location = answers  # type: ignore[method-assign]
    coord._set_auth_state = lambda **_kwargs: None
    # Statistics persistence plays no part in the verdicts; a located answer
    # would otherwise leave its debounced save running past the test.
    monkeypatch.setattr(coord, "_schedule_stats_persist", lambda: None)
    recorded: list[Exception] = []
    coord.async_set_update_error = recorded.append
    return coord, answers, recorded


async def _cycle(coord: Any, *devices: dict[str, str]) -> None:
    """One wake-up that found only ``devices`` due."""
    await coord._async_start_poll_cycle([dict(d) for d in devices], force=True)
    await _drain(coord)


def _keys(recorded: list[Exception]) -> list[str | None]:
    return [getattr(exc, "translation_key", None) for exc in recorded]


@pytest.mark.asyncio
@pytest.mark.parametrize("refusal", [_rejected, _not_accepted])
async def test_one_refused_due_tracker_leaves_its_siblings_available(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, refusal: Any
) -> None:
    """The Codex case: only one of two trackers is due, and it is refused."""
    coord, answers, recorded = _coordinator(monkeypatch, uptime_clock)
    answers.next[_A["id"]] = refusal()

    await _cycle(coord, _A)

    assert answers.api.calls == [_A["id"]]
    assert recorded == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("first", "second", "key", "placeholders"),
    [
        (_rejected, _rejected, "locate_all_rejected", {"rejected": "2"}),
        (
            _not_accepted,
            _rejected,
            "locate_not_accepted",
            {"not_accepted": "1", "rejected": "1"},
        ),
    ],
    ids=["all_rejected", "not_accepted"],
)
async def test_refusals_of_every_tracker_across_wakeups_surface(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    first: Any,
    second: Any,
    key: str,
    placeholders: dict[str, str],
) -> None:
    """Each tracker refused at its own wake-up: the account verdict holds."""
    coord, answers, recorded = _coordinator(monkeypatch, uptime_clock)
    answers.next = {_A["id"]: first(), _B["id"]: second()}

    await _cycle(coord, _A)
    assert recorded == []
    await _cycle(coord, _B)

    assert _keys(recorded) == [key]
    assert recorded[-1].translation_placeholders == placeholders


@pytest.mark.asyncio
async def test_an_accepted_answer_clears_the_remembered_refusal(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
) -> None:
    """A tracker answers again after its refusal; the sibling's alone is not account-wide."""
    coord, answers, recorded = _coordinator(monkeypatch, uptime_clock)
    answers.next = {_A["id"]: _rejected(), _B["id"]: _rejected()}
    await _cycle(coord, _A)
    answers.next[_A["id"]] = {}
    await _cycle(coord, _A)

    await _cycle(coord, _B)

    assert recorded == []


@pytest.mark.asyncio
async def test_a_refused_tracker_that_is_switched_off_leaves_the_verdict(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
) -> None:
    """Only trackers that may be asked count; a switched-off one is not among them."""
    coord, answers, recorded = _coordinator(monkeypatch, uptime_clock)
    answers.next = {_A["id"]: _rejected(), _B["id"]: _rejected()}
    await _cycle(coord, _A)
    coord.config_entry.options = {
        **coord.config_entry.options,
        _OPT_ENABLED: [_B["id"]],
    }

    await _cycle(coord, _B)

    assert _keys(recorded) == ["locate_all_rejected"]
    assert recorded[-1].translation_placeholders == {"rejected": "1"}


@pytest.mark.asyncio
async def test_a_sibling_decrypted_at_its_own_wakeup_refutes_a_device_local_failure(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
) -> None:
    """A phone asked alone fails its own reports; a tag decrypted earlier."""
    coord, answers, recorded = _coordinator(monkeypatch, uptime_clock)
    answers.next = {
        _B["id"]: _located(),
        _A["id"]: OwnReportIdentityMismatchError("own reports failed"),
    }
    await _cycle(coord, _B)

    await _cycle(coord, _A)

    assert recorded == []
    assert coord._consecutive_decrypt_failures == 0


@pytest.mark.asyncio
async def test_a_device_local_failure_without_any_proof_stays_account_wide(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
) -> None:
    """No tracker ever decrypted: nothing refutes the failure, as before."""
    coord, answers, recorded = _coordinator(monkeypatch, uptime_clock)
    answers.next[_A["id"]] = OwnReportIdentityMismatchError("own reports failed")

    await _cycle(coord, _A)

    assert len(recorded) == 1
    assert isinstance(recorded[0], OwnReportIdentityMismatchError)
    assert coord._consecutive_decrypt_failures == 1


@pytest.mark.asyncio
async def test_a_tracker_switched_back_on_counts_only_after_a_new_answer(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
) -> None:
    """Switching a tracker off drops its booked answer; on again, it starts blank."""
    coord, answers, recorded = _coordinator(monkeypatch, uptime_clock)
    answers.next = {_A["id"]: _rejected(), _B["id"]: _rejected()}
    await _cycle(coord, _A)
    options = dict(coord.config_entry.options)
    coord.config_entry.options = {**options, _OPT_ENABLED: [_B["id"]]}
    await _cycle(coord, _B)
    recorded.clear()
    coord.config_entry.options = options

    await _cycle(coord, _B)

    assert recorded == []


@pytest.mark.asyncio
async def test_a_cycle_that_asked_nobody_repeats_no_verdict(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
) -> None:
    """The verdict surfaces in a cycle that refused a tracker, not in an empty one."""
    coord, answers, recorded = _coordinator(monkeypatch, uptime_clock)
    answers.next = {_A["id"]: _rejected(), _B["id"]: _rejected()}
    await _cycle(coord, _A)
    await _cycle(coord, _B)
    assert _keys(recorded) == ["locate_all_rejected"]
    recorded.clear()
    coord.config_entry.options = {
        **coord.config_entry.options,
        _OPT_ENABLED: [_B["id"]],
    }

    # The only due tracker went off before its turn and is skipped.
    await _cycle(coord, _A)

    assert answers.api.calls == [_A["id"], _B["id"]]
    assert recorded == []
