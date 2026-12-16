# tests/test_sound_pair_rule.py
"""The sound pair rule over the actions a device reports (``sound_pair``).

T = {1, 5} is the phone pair (ring, stop ring), K = {31, 32} the tracker pair
(play, stop). A device offers sound only with a complete pair; the phone pair
wins when both are complete.

``plan_sound_button_misses`` counts the lists in which a device reports no
sound action; the tests fetch it through the module, so a missing function
fails at the assertion and not at the import of this file.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from custom_components.googlefindmy import sound_pair
from custom_components.googlefindmy.api import _sound_actions_by_id
from custom_components.googlefindmy.coordinator.helpers.registry import (
    stale_list_skip_reason,
)
from custom_components.googlefindmy.sound_pair import pair_state, sound_route


@pytest.mark.parametrize(
    ("actions", "expected"),
    [
        pytest.param((1, 5), "complete", id="phone_pair"),
        pytest.param((31, 32), "complete", id="tracker_pair"),
        pytest.param((1, 5, 31, 32), "complete", id="both_pairs"),
        pytest.param((1,), "partial", id="only_action_1"),
        pytest.param((32,), "partial", id="only_action_32"),
        pytest.param((1, 32), "partial", id="mixed_halves"),
        pytest.param((1, 5, 32), "complete", id="phone_pair_with_32"),
        pytest.param((30,), "none", id="no_sound_action"),
        pytest.param((), "unknown", id="empty"),
    ],
)
def test_pair_state(actions: tuple[int, ...], expected: str) -> None:
    assert pair_state(actions) == expected


@pytest.mark.parametrize(
    ("actions", "expected"),
    [
        pytest.param((1, 5), "phone", id="phone_pair"),
        pytest.param((31, 32), "tracker", id="tracker_pair"),
        pytest.param((1, 5, 31, 32), "phone", id="both_pairs"),
        pytest.param((1,), None, id="only_action_1"),
        pytest.param((1, 5, 32), "phone", id="phone_pair_with_32"),
    ],
)
def test_sound_route(actions: tuple[int, ...], expected: str | None) -> None:
    assert sound_route(actions) == expected


def _plan() -> Callable[..., Any]:
    plan = getattr(sound_pair, "plan_sound_button_misses", None)
    assert plan is not None, "sound_pair.plan_sound_button_misses is missing"
    return plan


def test_misses_count_up_and_remove_at_the_threshold() -> None:
    plan = _plan()
    first = plan({}, {"buds": (30,)}, list_counts=True, required=2)
    assert first.misses == {"buds": 1}
    assert first.remove == ()

    second = plan(first.misses, {"buds": (30,)}, list_counts=True, required=2)
    assert second.misses == {"buds": 2}
    assert second.remove == ("buds",)

    third = plan(second.misses, {"buds": (30,)}, list_counts=True, required=2)
    assert third.misses == {"buds": 2}
    assert third.remove == ()


def test_misses_reset_when_a_sound_action_returns() -> None:
    plan = _plan()
    first = plan({}, {"buds": (30,)}, list_counts=True, required=2)
    assert first.misses == {"buds": 1}

    reset = plan(first.misses, {"buds": (30, 31)}, list_counts=True, required=2)
    assert reset.misses == {}
    assert reset.remove == ()


def test_misses_unchanged_without_a_counting_list() -> None:
    plan = _plan()
    result = plan({"buds": 1}, {"buds": (30,)}, list_counts=False, required=2)
    assert result.misses == {"buds": 1}
    assert result.remove == ()


def test_misses_unchanged_for_empty_actions() -> None:
    plan = _plan()
    for empty in ((), None):
        result = plan({"buds": 1}, {"buds": empty}, list_counts=True, required=2)
        assert result.misses == {"buds": 1}
        assert result.remove == ()


@pytest.mark.parametrize(
    ("entry_id", "ids", "dropped", "canonicless", "expected"),
    [
        pytest.param("entry", {"tag"}, 0, 0, None, id="counts"),
        pytest.param(None, {"tag"}, 0, 0, "no_fresh_list", id="no_entry"),
        pytest.param("entry", None, 0, 0, "no_fresh_list", id="no_ids"),
        pytest.param("entry", {"tag"}, 1, 1, "dropped_candidates", id="dropped"),
        pytest.param("entry", {"tag"}, 0, 1, "canonicless_warn", id="canonicless"),
    ],
)
def test_list_that_may_drive_the_sound_buttons(
    entry_id: str | None,
    ids: set[str] | None,
    dropped: int,
    canonicless: int,
    expected: str | None,
) -> None:
    assert stale_list_skip_reason(entry_id, ids, dropped, canonicless) == expected


def test_action_table_skips_rows_without_id_and_values_without_number() -> None:
    rows: list[dict[str, Any]] = [
        {"supported_actions": [1, 5]},
        {"id": "", "supported_actions": [1, 5]},
        {"id": 7, "supported_actions": [1, 5]},
        {"id": "tag", "supported_actions": [31, True, "32", 32]},
        {"id": "silent"},
    ]

    assert _sound_actions_by_id(rows) == {
        "tag": frozenset({31, 32}),
        "silent": frozenset(),
    }
