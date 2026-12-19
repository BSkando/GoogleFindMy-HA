# tests/test_eid_clock_recovery.py
"""Pure parts of the beacon clock recovery: search, buffer, anchor record."""

from __future__ import annotations

import threading
import time

import pytest

from custom_components.googlefindmy import (
    eid_clock_recovery as eid_clock_recovery_module,
)
from custom_components.googlefindmy.eid_clock_recovery import (
    _PAUSE_AFTER_S,
    _PAUSE_MAX_S,
    CENTRE_ANCHOR,
    CENTRE_EXPECTED,
    CENTRE_HINT,
    RESULT_CANCELLED,
    RESULT_MATCH,
    RESULT_NO_MATCH,
    RESULT_NO_TARGETS,
    RESULT_TIME_BUDGET_EXHAUSTED,
    SEARCH_AHEAD_MAX_DAYS,
    ClockAnchor,
    ClockSearchResult,
    HeardEid,
    HeardEidBuffer,
    SearchCentre,
    SearchKey,
    _nearest_first,
    _plan_cells,
    _rest,
    _round_robin,
    anchor_epoch,
    build_search_keys,
    counter_zero_date,
    search_clock_counter,
)
from custom_components.googlefindmy.FMDNCrypto.eid_generator import (
    FHNA_COUNTER_MASK,
    LEGACY_EID_LENGTH,
    MEASURED_COMPONENT_ROWS,
    MODERN_EID_LENGTH,
    ROTATION_PERIOD,
    EidVariant,
    derive_component_key,
    generate_eid_variant,
)

EIK = bytes(range(32))
OTHER_EIK = bytes(range(1, 33))
LEGACY = EidVariant.LEGACY_SECP160R1_X20_BE
KEYS = build_search_keys([EIK])

# The expectation a search starts at, a clock 40 rotation periods behind it,
# one 25 periods ahead of it, and the reach ahead (30 periods).
CENTRE = 100 * ROTATION_PERIOD
BEHIND = 60 * ROTATION_PERIOD
AHEAD = 125 * ROTATION_PERIOD
UPPER = 130 * ROTATION_PERIOD


def _eid(counter: int, variant: EidVariant = LEGACY, eik: bytes = EIK) -> bytes:
    """Return the EID the reference generator derives."""
    return generate_eid_variant(eik, counter, variant)


def _search(targets: set[bytes], **overrides: object) -> ClockSearchResult:
    """Run a search around ``CENTRE`` without the pauses a real one takes."""
    options: dict[str, object] = {
        "centre": CENTRE,
        "upper": UPPER,
        "pause": None,
    }
    options.update(overrides)
    keys = options.pop("keys", KEYS)
    return search_clock_counter(keys, targets, **options)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# _nearest_first
# ---------------------------------------------------------------------------


def _windows(centre: int, lowest: int, highest: int) -> list[int]:
    """Return the search order in rotation windows instead of seconds."""
    return [
        counter // ROTATION_PERIOD
        for counter in _nearest_first(
            centre * ROTATION_PERIOD,
            lowest * ROTATION_PERIOD,
            highest * ROTATION_PERIOD,
        )
    ]


def test_order_alternates_outwards_from_the_centre() -> None:
    """The centre first, then one window ahead, one behind, two ahead, ..."""
    assert _windows(5, 2, 8) == [5, 6, 4, 7, 3, 8, 2]


def test_order_continues_on_the_longer_side() -> None:
    """When one side is used up, the other is walked to its end."""
    assert _windows(2, 0, 7) == [2, 3, 1, 4, 0, 5, 6, 7]
    assert _windows(6, 0, 7) == [6, 7, 5, 4, 3, 2, 1, 0]


def test_order_of_a_single_window() -> None:
    """A range of one window yields that window once."""
    assert _windows(3, 3, 3) == [3]


def test_order_visits_every_window_once() -> None:
    """No window is skipped and none repeated, wherever the centre lies."""
    for centre in (0, 1, 17, 39, 40):
        order = _windows(centre, 0, 40)
        assert sorted(order) == list(range(41))


# ---------------------------------------------------------------------------
# search_clock_counter
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("variant", list(EidVariant))
def test_search_finds_every_variant_the_generator_knows(variant: EidVariant) -> None:
    """The search agrees with ``generate_eid_variant`` for each variant.

    Parametrized over the enum, so a variant added to the generator without
    the search learning it fails here. The reported variant need not be the
    one the target was built with (two derivations may share their bytes),
    but it must reproduce the target at the reported counter.
    """
    target = _eid(BEHIND, variant)

    outcome = _search({target})

    assert outcome.result == RESULT_MATCH
    assert outcome.counter == BEHIND
    assert outcome.variant is not None
    assert _eid(outcome.counter, outcome.variant) == target
    assert outcome.matched_eid == target
    assert outcome.is_reversed is False
    assert outcome.key_index == 0
    assert outcome.component is None
    assert outcome.search_centre == CENTRE
    assert outcome.searched_lowest == BEHIND
    # 30 windows ahead exist, so both sides were walked 30 deep, then the
    # search went on behind alone: centre + 30 + 30 + 10.
    assert outcome.searched_highest == UPPER
    assert outcome.counters_checked == 71


def test_search_finds_a_clock_that_runs_ahead() -> None:
    """A counter above the expectation is found on the way up."""
    outcome = _search({_eid(AHEAD)})

    assert outcome.result == RESULT_MATCH
    assert outcome.counter == AHEAD
    assert outcome.searched_highest == AHEAD
    # Centre, then 24 pairs, then the 25th window ahead.
    assert outcome.searched_lowest == CENTRE - 24 * ROTATION_PERIOD
    assert outcome.counters_checked == 50


def test_search_tries_the_nearest_counter_first() -> None:
    """Two own EIDs among the targets: the one nearer to the centre wins."""
    near = _eid(CENTRE + 3 * ROTATION_PERIOD)
    far = _eid(CENTRE - 20 * ROTATION_PERIOD)

    outcome = _search({near, far})

    assert outcome.matched_eid == near
    assert outcome.counters_checked == 6


def test_search_at_the_expectation_needs_one_counter() -> None:
    """A clock that runs as expected is the first counter tried."""
    outcome = _search({_eid(CENTRE)}, centre=CENTRE + 700)

    assert outcome.result == RESULT_MATCH
    assert outcome.counter == CENTRE
    assert outcome.counters_checked == 1


def test_search_reaches_counter_zero() -> None:
    """A clock that restarted at zero is the last counter tried, and found."""
    outcome = _search({_eid(0)})

    assert outcome.result == RESULT_MATCH
    assert outcome.counter == 0
    assert outcome.searched_lowest == 0
    assert outcome.counters_checked == 131


def test_search_reaches_the_aligned_upper_bound() -> None:
    """An unaligned ``upper`` is cut to its rotation boundary, which is tried."""
    outcome = _search({_eid(UPPER)}, upper=UPPER + 700)

    assert outcome.result == RESULT_MATCH
    assert outcome.counter == UPPER


def test_search_includes_the_window_of_the_lower_bound() -> None:
    """``lower`` names a counter; the window that contains it is searched."""
    target = _eid(BEHIND)

    inside = _search({target}, lower=BEHIND + 500)
    outside = _search({target}, lower=BEHIND + ROTATION_PERIOD)

    assert inside.result == RESULT_MATCH
    assert outside.result == RESULT_NO_MATCH
    assert outside.searched_lowest == BEHIND + ROTATION_PERIOD


def test_search_matches_a_reversed_advertisement() -> None:
    """A target heard with its bytes reversed matches and says so."""
    heard = _eid(BEHIND)[::-1]

    outcome = _search({heard})

    assert outcome.result == RESULT_MATCH
    assert outcome.is_reversed is True
    assert outcome.matched_eid == heard
    assert outcome.as_report()["reversed"] is True


def test_search_picks_the_own_eid_among_foreign_targets() -> None:
    """Targets of other keys cost nothing and never match."""
    own = _eid(BEHIND)
    foreign = {_eid(counter, eik=OTHER_EIK) for counter in range(0, UPPER, 4096)}

    outcome = _search(foreign | {own})

    assert outcome.result == RESULT_MATCH
    assert outcome.matched_eid == own


def test_search_reports_no_match_over_the_whole_range() -> None:
    """Only foreign targets: every counter from zero to ``upper`` is tried."""
    outcome = _search({_eid(BEHIND, eik=OTHER_EIK)})

    assert outcome.result == RESULT_NO_MATCH
    assert outcome.counters_checked == 131
    assert outcome.search_centre == CENTRE
    assert outcome.searched_lowest == 0
    assert outcome.searched_highest == UPPER
    assert outcome.counter is None
    assert outcome.variant is None
    assert outcome.key_index is None
    assert outcome.matched_eid is None


def test_search_ignores_a_counter_past_the_range() -> None:
    """An EID of a counter above ``upper`` is not found."""
    outcome = _search({_eid(UPPER + ROTATION_PERIOD)}, lower=BEHIND)

    assert outcome.result == RESULT_NO_MATCH


def test_search_clamps_the_centre_into_the_range() -> None:
    """A centre outside the range starts at the nearest bound."""
    above = _search({_eid(UPPER)}, centre=UPPER + 50 * ROTATION_PERIOD)
    below = _search({_eid(BEHIND)}, centre=0, lower=BEHIND)

    assert (above.counters_checked, above.search_centre) == (1, UPPER)
    assert (below.counters_checked, below.search_centre) == (1, BEHIND)


@pytest.mark.parametrize(
    ("targets", "expected_variants"),
    [
        ({_eid(BEHIND)}, 4),
        ({_eid(BEHIND, EidVariant.SPEC_P256_X32_BE)}, 3),
        ({_eid(BEHIND), _eid(BEHIND, EidVariant.SPEC_P256_X32_BE)}, 7),
    ],
)
def test_search_tries_only_variants_of_the_lengths_heard(
    targets: set[bytes], expected_variants: int
) -> None:
    """20-byte targets need four derivations, 32-byte targets three."""
    outcome = _search(targets)

    assert outcome.result == RESULT_MATCH
    assert outcome.variants == expected_variants


@pytest.mark.parametrize("targets", [set(), {b"\x01" * 8}, {b"\x01" * 21}])
def test_search_without_usable_targets_does_no_work(targets: set[bytes]) -> None:
    """Nothing of an EID length to compare with: no counter is derived."""
    outcome = _search(targets)

    assert outcome.result == RESULT_NO_TARGETS
    assert outcome.counters_checked == 0
    assert outcome.search_centre is None
    assert outcome.searched_lowest is None
    assert outcome.searched_highest is None


def test_search_with_an_empty_range_does_no_work() -> None:
    """``upper`` below ``lower`` is an empty range, not an error."""
    outcome = _search({_eid(0)}, upper=0, lower=UPPER)

    assert outcome.result == RESULT_NO_MATCH
    assert outcome.counters_checked == 0


def test_search_clamps_the_upper_bound_to_the_counter_width() -> None:
    """The counter is 32 bits wide; a larger ``upper`` ends at its top."""
    top = FHNA_COUNTER_MASK - FHNA_COUNTER_MASK % ROTATION_PERIOD

    outcome = _search(
        {_eid(top)},
        centre=FHNA_COUNTER_MASK + 9_000_000,
        upper=FHNA_COUNTER_MASK + 5_000_000,
        lower=top,
    )

    assert outcome.result == RESULT_MATCH
    assert outcome.counter == top


def test_the_largest_reach_covers_the_whole_counter() -> None:
    """``SEARCH_AHEAD_MAX_DAYS`` past any expectation is past the last counter."""
    assert SEARCH_AHEAD_MAX_DAYS * 86400 > FHNA_COUNTER_MASK
    assert (SEARCH_AHEAD_MAX_DAYS - 1) * 86400 <= FHNA_COUNTER_MASK


def test_search_stops_on_the_stop_flag() -> None:
    """A set flag ends the search before the first counter."""
    stop = threading.Event()
    stop.set()

    outcome = _search({_eid(0)}, stop=stop)

    assert outcome.result == RESULT_CANCELLED
    assert outcome.counters_checked == 0
    assert outcome.matched_eid is None


def test_search_stops_when_the_time_budget_is_spent() -> None:
    """The budget is checked before every counter and reported as such.

    Cut short, the search has covered the counters nearest to the centre on
    both sides, which is the point of the search order.
    """
    ticks = iter(range(0, 10_000, 10))
    centre = 2_000 * ROTATION_PERIOD

    outcome = _search(
        {_eid(0)},
        centre=centre,
        upper=4_000 * ROTATION_PERIOD,
        time_budget=2_565.0,
        now=lambda: float(next(ticks)),
    )

    # Clock readings: start 0, then one before every counter, 10 apart; the
    # reading 2 570 before the 257th counter is past the budget.
    assert outcome.result == RESULT_TIME_BUDGET_EXHAUSTED
    assert outcome.counters_checked == 256
    assert outcome.searched_highest == centre + 128 * ROTATION_PERIOD
    assert outcome.searched_lowest == centre - 127 * ROTATION_PERIOD
    assert outcome.counter is None


def test_search_may_use_its_whole_budget_but_no_more() -> None:
    """A reading exactly at the budget still searches; the next one ends it."""
    ticks = iter(range(10_000))

    outcome = _search(
        {_eid(BEHIND, eik=OTHER_EIK)},
        time_budget=3.0,
        now=lambda: float(next(ticks)),
    )

    assert outcome.result == RESULT_TIME_BUDGET_EXHAUSTED
    assert outcome.counters_checked == 3


def test_a_stop_ends_the_search_before_the_next_counter() -> None:
    """The flag is read before every counter, not every so many counters."""
    stop = threading.Event()
    seen: list[float] = []

    def _now() -> float:
        seen.append(0.0)
        if len(seen) == 4:
            stop.set()
        return 0.0

    outcome = _search(
        {_eid(BEHIND, eik=OTHER_EIK)}, time_budget=1e9, now=_now, stop=stop
    )

    assert outcome.result == RESULT_CANCELLED
    assert outcome.counters_checked == 3


# The derivation the fake machine times; patched in the module under test.
_REAL_PRF = eid_clock_recovery_module.prf_aes_256_ecb


class _Machine:
    """A fake clock on which every key derivation costs a fixed time.

    It records the derivations and rests in order, so a test sees how much
    the search worked and rested and where the rests fell.
    """

    def __init__(self, cost: float) -> None:
        self.time = 0.0
        self.cost = cost
        self.log: list[tuple[str, float]] = []

    def now(self) -> float:
        return self.time

    def derive(self, key: bytes, data: bytes) -> bytes:
        self.time += self.cost
        self.log.append(("work", self.cost))
        return _REAL_PRF(key, data)

    def pause(self, seconds: float, stop: threading.Event | None) -> None:
        self.time += seconds
        self.log.append(("rest", seconds))

    def total(self, kind: str) -> float:
        return sum(length for what, length in self.log if what == kind)


def _measured(
    monkeypatch: pytest.MonkeyPatch,
    cost: float,
    keys: tuple[SearchKey, ...] = KEYS,
    **overrides: object,
) -> tuple[_Machine, ClockSearchResult]:
    """Run a search that finds nothing on a fake machine."""
    machine = _Machine(cost)
    monkeypatch.setattr(
        eid_clock_recovery_module, "prf_aes_256_ecb", machine.derive, raising=True
    )
    options: dict[str, object] = {
        "now": machine.now,
        "time_budget": 1e9,
        "pause": machine.pause,
        "keys": keys,
    }
    options.update(overrides)
    outcome = _search({_eid(BEHIND, eik=OTHER_EIK)}, **options)
    return machine, outcome


@pytest.mark.parametrize("cost", [0.0005, 0.0013, 0.01, 0.4])
def test_search_rests_as_long_as_it_worked(
    monkeypatch: pytest.MonkeyPatch, cost: float
) -> None:
    """The rests add up to the work, for a cheap and an expensive derivation."""
    machine, outcome = _measured(monkeypatch, cost)

    assert outcome.result == RESULT_NO_MATCH
    assert outcome.counters_checked == 131
    work, rest = machine.total("work"), machine.total("rest")
    # The last stretch has no rest after it: at most one stretch is missing.
    stretch = max(_PAUSE_AFTER_S, cost) + cost
    assert work - stretch <= rest <= work
    assert outcome.duration_s == pytest.approx(work + rest, abs=0.1)
    # No rest is shorter than the shortest stretch.
    assert all(
        length >= _PAUSE_AFTER_S for what, length in machine.log if what == "rest"
    )


def test_search_rests_within_a_counter_for_many_key_series(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With several series per counter a rest falls between two of its keys."""
    keys = build_search_keys([EIK], components=MEASURED_COMPONENT_ROWS)
    per_counter = len(keys)
    machine, outcome = _measured(monkeypatch, 0.0009, keys=keys)

    assert outcome.counters_checked == 131
    derivations = 0
    inside = 0
    for what, _length in machine.log:
        if what == "work":
            derivations += 1
        elif derivations % per_counter:
            inside += 1
    assert inside > 0
    assert machine.total("rest") == pytest.approx(machine.total("work"), rel=0.05)


def test_a_rest_is_capped(monkeypatch: pytest.MonkeyPatch) -> None:
    """A stretch longer than the cap rests only for the cap."""
    machine, _outcome = _measured(monkeypatch, 3.0)

    rests = [length for what, length in machine.log if what == "rest"]
    assert rests and set(rests) == {_PAUSE_MAX_S}


def test_the_budget_is_still_read_per_counter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rests count against the budget, and it ends the search between counters."""
    keys = build_search_keys([EIK], components=MEASURED_COMPONENT_ROWS)
    machine, outcome = _measured(monkeypatch, 0.001, keys=keys, time_budget=0.05)

    assert outcome.result == RESULT_TIME_BUDGET_EXHAUSTED
    derivations = sum(1 for what, _length in machine.log if what == "work")
    assert derivations == outcome.counters_checked * len(keys)
    # About half the budget went into work, the rest into rests.
    assert machine.total("work") == pytest.approx(0.025, abs=0.01)


def test_a_search_without_pauses_runs_flat_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``pause=None`` never rests."""
    machine, outcome = _measured(monkeypatch, 0.01, pause=None)

    assert outcome.counters_checked == 131
    assert machine.total("rest") == 0


def test_the_default_rest_sleeps_and_a_stop_ends_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without a stop flag the rest sleeps; with one it ends when it is set."""
    slept: list[float] = []
    monkeypatch.setattr(eid_clock_recovery_module.time, "sleep", slept.append)
    _rest(0.25, None)
    assert slept == [0.25]

    stop = threading.Event()
    stop.set()
    started = time.monotonic()
    _rest(30.0, stop)
    assert time.monotonic() - started < 1.0

    stop = threading.Event()
    timer = threading.Timer(0.05, stop.set)
    timer.start()
    started = time.monotonic()
    _rest(30.0, stop)
    timer.join()
    assert time.monotonic() - started < 5.0


def test_a_stop_during_a_rest_ends_the_search(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The flag set while the search rests ends it before the next counter."""
    stop = threading.Event()
    machine = _Machine(0.01)
    monkeypatch.setattr(
        eid_clock_recovery_module, "prf_aes_256_ecb", machine.derive, raising=True
    )

    def pause(seconds: float, flag: threading.Event | None) -> None:
        assert flag is stop
        stop.set()

    outcome = _search(
        {_eid(BEHIND, eik=OTHER_EIK)},
        now=machine.now,
        time_budget=1e9,
        pause=pause,
        stop=stop,
    )
    # The first rest falls before the second counter, which is finished.
    assert outcome.result == RESULT_CANCELLED
    assert outcome.counters_checked == 2


def test_search_without_keys_is_a_caller_error() -> None:
    """No key to derive from is a programming error, not a miss."""
    with pytest.raises(ValueError, match="at least one key"):
        search_clock_counter((), {_eid(0)}, centre=CENTRE, upper=UPPER)


def test_search_result_shows_no_eid() -> None:
    """Neither the report nor the repr of an outcome carries the matched EID."""
    target = _eid(BEHIND)

    outcome = _search({target})
    shown = f"{outcome.as_report()!r} {outcome!r}"

    assert outcome.matched_eid == target
    assert target.hex() not in shown
    assert repr(target) not in shown
    assert set(outcome.as_report()) == {
        "result",
        "counters_checked",
        "search_centre",
        "searched_lowest",
        "searched_highest",
        "centres",
        "variants",
        "duration_s",
        "variant",
        "reversed",
        "counter",
        "identity_key_index",
        "component",
        "centre_source",
    }


def test_report_of_a_miss_has_no_match_fields() -> None:
    """Without a match the report names no variant and no counter."""
    report = ClockSearchResult(
        result=RESULT_NO_MATCH,
        counters_checked=3,
        duration_s=0.1,
        search_centre=1024,
        searched_lowest=0,
        searched_highest=2048,
        variants=4,
    ).as_report()

    assert report == {
        "result": RESULT_NO_MATCH,
        "counters_checked": 3,
        "search_centre": 1024,
        "searched_lowest": 0,
        "searched_highest": 2048,
        "centres": [],
        "variants": 4,
        "duration_s": 0.1,
    }


# ---------------------------------------------------------------------------
# Several centres: a hint and stored anchors beside the expectation
# ---------------------------------------------------------------------------

# A clock far from the expectation, as one found on a tracker whose counter
# neither restarted nor kept counting: about 2.4e9, rotation-aligned.
FAR = 2_397_000 * ROTATION_PERIOD


def _cell_windows(
    spans: list[tuple[str, int, int, int]],
) -> list[tuple[str, int, int, int]]:
    """Plan cells for spans given in rotation windows; answer in windows."""
    cells = _plan_cells(
        [
            (source, c * ROTATION_PERIOD, lo * ROTATION_PERIOD, hi * ROTATION_PERIOD)
            for source, c, lo, hi in spans
        ]
    )
    return [
        (source, c // ROTATION_PERIOD, lo // ROTATION_PERIOD, hi // ROTATION_PERIOD)
        for source, c, lo, hi in cells
    ]


def test_stretches_apart_stay_apart() -> None:
    """Two centres whose stretches do not meet keep what they asked for."""
    assert _cell_windows([("hint", 50, 45, 55), ("expected", 10, 0, 20)]) == [
        ("hint", 50, 45, 55),
        ("expected", 10, 0, 20),
    ]


def test_overlapping_stretches_are_divided_at_the_middle() -> None:
    """Each centre gets the counters nearest to it; the union stays covered."""
    assert _cell_windows([("hint", 30, 10, 50), ("expected", 20, 0, 40)]) == [
        ("hint", 30, 25, 50),
        ("expected", 20, 0, 24),
    ]
    # Touching stretches count as one: nothing in between is left out.
    assert _cell_windows([("anchor", 30, 21, 40), ("expected", 10, 0, 20)]) == [
        ("anchor", 30, 20, 40),
        ("expected", 10, 0, 19),
    ]


def test_a_stretch_inside_another_does_not_cut_a_hole() -> None:
    """The far side of a small stretch still belongs to the search."""
    cells = _cell_windows([("anchor", 50, 48, 52), ("expected", 20, 0, 100)])
    assert cells == [("anchor", 50, 35, 100), ("expected", 20, 0, 34)]


def test_two_centres_on_one_counter_are_one_cell() -> None:
    """The first named keeps the counter; the stretches are joined."""
    assert _cell_windows([("hint", 20, 15, 25), ("expected", 20, 0, 40)]) == [
        ("hint", 20, 0, 40)
    ]


@pytest.mark.parametrize(
    "spans",
    [
        [("hint", 30, 10, 50), ("expected", 20, 0, 40)],
        [("anchor", 50, 48, 52), ("expected", 20, 0, 100)],
        [
            ("hint", 7, 0, 9),
            ("anchor", 8, 3, 30),
            ("anchor", 90, 80, 95),
            ("expected", 40, 0, 60),
        ],
        [("anchor", 5, 5, 5), ("expected", 5, 5, 5)],
    ],
)
def test_the_walk_tries_every_counter_of_the_stretches_once(
    spans: list[tuple[str, int, int, int]],
) -> None:
    wanted: set[int] = set()
    for _source, _centre, lowest, highest in spans:
        wanted.update(range(lowest, highest + 1))
    cells = _plan_cells(
        [
            (source, c * ROTATION_PERIOD, lo * ROTATION_PERIOD, hi * ROTATION_PERIOD)
            for source, c, lo, hi in spans
        ]
    )
    walked = [counter // ROTATION_PERIOD for _cell, counter in _round_robin(cells)]
    assert len(walked) == len(set(walked))
    assert set(walked) == wanted


def test_the_walks_take_turns_from_their_centres() -> None:
    """One counter per centre and round, in the order the centres were named."""
    cells = _plan_cells(
        [
            ("hint", 50 * ROTATION_PERIOD, 48 * ROTATION_PERIOD, 52 * ROTATION_PERIOD),
            (
                "expected",
                10 * ROTATION_PERIOD,
                9 * ROTATION_PERIOD,
                12 * ROTATION_PERIOD,
            ),
        ]
    )
    walked = [
        (cell, counter // ROTATION_PERIOD) for cell, counter in _round_robin(cells)
    ]
    assert walked == [
        (0, 50),
        (1, 10),
        (0, 51),
        (1, 11),
        (0, 49),
        (1, 9),
        (0, 52),
        (1, 12),
        (0, 48),
    ]


def test_a_hint_finds_a_clock_far_from_the_expectation_at_once() -> None:
    """The case the hint exists for: a counter no reach from the expectation covers."""
    target = _eid(FAR)

    without = _search({target})
    outcome = _search(
        {target}, extra_centres=[SearchCentre(FAR, CENTRE_HINT, 10 * ROTATION_PERIOD)]
    )

    assert without.result == RESULT_NO_MATCH
    assert outcome.result == RESULT_MATCH
    assert outcome.counter == FAR
    assert outcome.counters_checked == 1
    assert outcome.centre_source == CENTRE_HINT
    assert outcome.as_report()["centre_source"] == CENTRE_HINT
    # The expectation stays what the report calls the centre of the search.
    assert outcome.search_centre == CENTRE


def test_a_hint_that_is_some_hours_old_still_leads_there() -> None:
    """The clock moved on since the hint was read: a few windows further."""
    moved = 20 * ROTATION_PERIOD  # not quite six hours
    target = _eid(FAR + moved)

    outcome = _search(
        {target},
        extra_centres=[SearchCentre(FAR + 5, CENTRE_HINT, 100 * ROTATION_PERIOD)],
    )

    assert outcome.result == RESULT_MATCH
    assert outcome.counter == FAR + moved
    # Two centres take turns, and each walks to both sides.
    assert outcome.counters_checked <= 4 * 20 + 2


def test_an_anchor_centre_is_named_as_the_source_of_its_match() -> None:
    target = _eid(FAR - 3 * ROTATION_PERIOD)

    outcome = _search(
        {target},
        extra_centres=[
            SearchCentre(7 * ROTATION_PERIOD, CENTRE_HINT, 2 * ROTATION_PERIOD),
            SearchCentre(FAR, CENTRE_ANCHOR, 10 * ROTATION_PERIOD),
        ],
    )

    assert outcome.result == RESULT_MATCH
    assert outcome.centre_source == CENTRE_ANCHOR


def test_a_miss_reports_how_far_it_got_around_every_centre() -> None:
    """All stretches walked to their ends, none of them twice."""
    outcome = _search(
        {_eid(BEHIND, eik=OTHER_EIK)},
        extra_centres=[SearchCentre(FAR, CENTRE_ANCHOR, 10 * ROTATION_PERIOD)],
    )

    assert outcome.result == RESULT_NO_MATCH
    assert outcome.counters_checked == 131 + 21
    assert outcome.searched_lowest == 0
    assert outcome.searched_highest == FAR + 10 * ROTATION_PERIOD
    assert outcome.as_report()["centres"] == [
        {
            "source": CENTRE_ANCHOR,
            "counter": FAR,
            "searched_lowest": FAR - 10 * ROTATION_PERIOD,
            "searched_highest": FAR + 10 * ROTATION_PERIOD,
        },
        {
            "source": CENTRE_EXPECTED,
            "counter": CENTRE,
            "searched_lowest": 0,
            "searched_highest": UPPER,
        },
    ]


def test_a_search_cut_short_went_equally_far_around_every_centre() -> None:
    """The budget ends the search; no centre was served before another."""
    ticks = iter(range(10_000))

    outcome = _search(
        {_eid(BEHIND, eik=OTHER_EIK)},
        upper=FHNA_COUNTER_MASK,
        extra_centres=[SearchCentre(FAR, CENTRE_HINT, 100_000 * ROTATION_PERIOD)],
        time_budget=20.5,
        now=lambda: float(next(ticks)),
    )

    assert outcome.result == RESULT_TIME_BUDGET_EXHAUSTED
    hint, expected = outcome.centres
    assert (hint.source, expected.source) == (CENTRE_HINT, CENTRE_EXPECTED)
    assert hint.searched_lowest is not None and hint.searched_highest is not None
    assert (
        expected.searched_lowest is not None and expected.searched_highest is not None
    )
    width_hint = hint.searched_highest - hint.searched_lowest
    width_expected = expected.searched_highest - expected.searched_lowest
    assert abs(width_hint - width_expected) <= ROTATION_PERIOD
    assert outcome.counters_checked > 2


def test_a_centre_outside_the_counter_is_brought_inside() -> None:
    """A hint past the end of the 32-bit counter searches at its end."""
    top = FHNA_COUNTER_MASK - FHNA_COUNTER_MASK % ROTATION_PERIOD
    target = _eid(top)

    outcome = _search(
        {target},
        extra_centres=[SearchCentre(2**40, CENTRE_HINT, ROTATION_PERIOD)],
    )

    assert outcome.result == RESULT_MATCH
    assert outcome.counter == top


def test_without_extra_centres_the_expectation_is_the_only_one() -> None:
    outcome = _search({_eid(BEHIND, eik=OTHER_EIK)})

    assert [centre.as_report() for centre in outcome.centres] == [
        {
            "source": CENTRE_EXPECTED,
            "counter": CENTRE,
            "searched_lowest": 0,
            "searched_highest": UPPER,
        }
    ]
    assert outcome.centre_source is None


# ---------------------------------------------------------------------------
# Several keys: candidate identity keys and component series
# ---------------------------------------------------------------------------


def test_search_keys_put_identity_keys_before_their_series() -> None:
    """Every identity key first, then the series of each, by component."""
    keys = build_search_keys([EIK, OTHER_EIK], components=(2, 0))

    assert [(key.index, key.component) for key in keys] == [
        (0, None),
        (1, None),
        (0, 0),
        (0, 2),
        (1, 0),
        (1, 2),
    ]
    assert keys[0].key == EIK
    assert keys[3].key == derive_component_key(EIK, 2)


@pytest.mark.parametrize("eik", [b"", b"\x00" * 16, b"\x00" * 33])
def test_search_keys_reject_a_key_of_the_wrong_length(eik: bytes) -> None:
    """A key that is no identity key is a caller error, not a miss."""
    with pytest.raises(ValueError, match="32 bytes"):
        build_search_keys([eik])


def test_search_key_repr_hides_the_key() -> None:
    """A search key in a traceback or a debug print shows no key bytes."""
    shown = repr(SearchKey(key=EIK, index=0))

    assert EIK.hex() not in shown
    assert repr(EIK) not in shown


def test_search_finds_the_eid_of_a_second_candidate_key() -> None:
    """A device can carry several identity keys; the report names the one."""
    target = _eid(BEHIND, eik=OTHER_EIK)

    outcome = _search({target}, keys=build_search_keys([EIK, OTHER_EIK]))

    assert outcome.result == RESULT_MATCH
    assert outcome.key_index == 1
    assert outcome.component is None
    assert outcome.variants == 8
    assert outcome.as_report()["identity_key_index"] == 1


@pytest.mark.parametrize("component", MEASURED_COMPONENT_ROWS)
def test_search_finds_the_eid_of_a_component_series(component: int) -> None:
    """A series EID is the legacy EID of the series key, as the resolver builds it."""
    target = _eid(BEHIND, eik=derive_component_key(EIK, component))
    keys = build_search_keys([EIK], components=MEASURED_COMPONENT_ROWS)

    outcome = _search({target}, keys=keys)

    assert outcome.result == RESULT_MATCH
    assert outcome.counter == BEHIND
    assert outcome.variant is LEGACY
    assert outcome.component == component
    assert outcome.key_index == 0
    assert outcome.variants == 4 + len(MEASURED_COMPONENT_ROWS)
    assert outcome.as_report()["component"] == component


def test_search_takes_a_series_eid_forward_only() -> None:
    """The resolver registers a series EID forward only, so does the search."""
    reversed_target = _eid(BEHIND, eik=derive_component_key(EIK, 1))[::-1]
    keys = build_search_keys([EIK], components=(1,))

    outcome = _search({reversed_target}, keys=keys)

    assert outcome.result == RESULT_NO_MATCH


def test_search_skips_series_keys_for_long_targets() -> None:
    """A series is only known as a 20-byte EID; 32-byte targets do not need it."""
    keys = build_search_keys([EIK], components=MEASURED_COMPONENT_ROWS)

    outcome = _search({_eid(BEHIND, EidVariant.SPEC_P256_X32_BE)}, keys=keys)

    assert outcome.result == RESULT_MATCH
    assert outcome.variants == 3


# ---------------------------------------------------------------------------
# anchor_epoch
# ---------------------------------------------------------------------------


def test_anchor_epoch_centres_the_clock_in_its_window() -> None:
    """The counter at the sighting is taken as the middle of what it allows.

    An EID of counter ``c`` is on air while the tracker's clock is between
    ``c`` and ``c + 1024`` plus the rotation jitter, so the centre keeps the
    error of the anchor within about half a rotation period either way.
    """
    observed_at = 1_800_000_000.9

    epoch = anchor_epoch(observed_at, BEHIND)

    assert epoch == 1_800_000_000 - BEHIND - ROTATION_PERIOD // 2
    # Read back at the sighting, the anchor lands in the window that matched.
    clock_then = int(observed_at) - epoch
    assert clock_then - clock_then % ROTATION_PERIOD == BEHIND


def test_anchor_epoch_of_a_counter_above_the_unix_time_is_negative() -> None:
    """A clock far ahead started, on paper, before 1970; that is a valid anchor."""
    observed_at = 1_800_000_000.0
    counter = 3_000_000 * ROTATION_PERIOD

    epoch = anchor_epoch(observed_at, counter)

    assert epoch < 0
    clock_then = int(observed_at) - epoch
    assert clock_then - clock_then % ROTATION_PERIOD == counter


@pytest.mark.parametrize(
    ("epoch", "date"),
    [
        (0, "1970-01-01"),
        (1_800_000_000, "2027-01-15"),
        # The last second of a day and the first of the next, in UTC.
        (1_747_353_599, "2025-05-15"),
        (1_747_353_600, "2025-05-16"),
        # A counter above the Unix time gives an epoch before 1970.
        (-1, "1969-12-31"),
        (-(0xFFFFFFFF - 1_800_000_000), "1890-12-09"),
    ],
)
def test_counter_zero_date_is_the_utc_day(epoch: int, date: str) -> None:
    """The date a report shows for the second a clock was zero."""
    assert counter_zero_date(epoch) == date


# ---------------------------------------------------------------------------
# HeardEidBuffer
# ---------------------------------------------------------------------------


def _legacy(index: int) -> bytes:
    return index.to_bytes(LEGACY_EID_LENGTH, "big")


def test_buffer_keeps_the_newest_sighting_of_each_eid() -> None:
    """Sightings arrive out of order; an older one never replaces a newer."""
    buffer = HeardEidBuffer()

    buffer.note(_legacy(1), 100.0)
    buffer.note(_legacy(1), 300.0)
    buffer.note(_legacy(1), 200.0)

    assert buffer.targets(300.0) == {_legacy(1): HeardEid(300.0)}


def test_buffer_keeps_only_eid_lengths() -> None:
    """Only the two lengths the protocol knows are remembered."""
    buffer = HeardEidBuffer()

    for length in (0, 8, 19, 21, 31, 33):
        buffer.note(b"\x07" * length, 10.0)
    buffer.note(b"\x07" * LEGACY_EID_LENGTH, 10.0)
    buffer.note(b"\x07" * MODERN_EID_LENGTH, 10.0)

    assert set(buffer.targets(10.0)) == {
        b"\x07" * LEGACY_EID_LENGTH,
        b"\x07" * MODERN_EID_LENGTH,
    }


def test_buffer_is_bounded_and_evicts_the_oldest_sighting_first() -> None:
    """A full buffer drops what was heard longest ago; a re-heard EID stays."""
    buffer = HeardEidBuffer(max_entries=3)

    buffer.note(_legacy(1), 1.0)
    buffer.note(_legacy(2), 2.0)
    buffer.note(_legacy(3), 3.0)
    buffer.note(_legacy(1), 4.0)  # heard again: now the newest
    buffer.note(_legacy(4), 5.0)

    assert len(buffer) == 3
    assert set(buffer.targets(5.0)) == {_legacy(1), _legacy(3), _legacy(4)}


def test_buffer_drops_entries_by_age_when_read() -> None:
    """An entry older than the limit is no target and is forgotten."""
    buffer = HeardEidBuffer(max_age=60.0)
    buffer.note(_legacy(1), 100.0)
    buffer.note(_legacy(2), 150.0)

    assert set(buffer.targets(160.0)) == {_legacy(1), _legacy(2)}
    assert set(buffer.targets(161.0)) == {_legacy(2)}
    assert len(buffer) == 1


def test_buffer_drops_aged_entries_while_it_is_written() -> None:
    """A buffer that is only written keeps nothing past the age limit for long.

    Age is measured against the newest sighting; the sweep on write runs at
    most once a minute, so an entry may outlive the limit by that much.
    """
    buffer = HeardEidBuffer(max_age=600.0)
    buffer.note(_legacy(1), 1_000.0)
    buffer.note(_legacy(2), 1_500.0)
    assert len(buffer) == 2

    buffer.note(_legacy(3), 1_700.0)

    assert len(buffer) == 2
    assert set(buffer.targets(1_700.0)) == {_legacy(2), _legacy(3)}


def test_buffer_does_not_keep_a_sighting_that_arrives_aged() -> None:
    """A replayed sighting older than the limit is no target to begin with."""
    buffer = HeardEidBuffer(max_age=600.0)
    buffer.note(_legacy(1), 2_000.0)

    buffer.note(_legacy(2), 1_000.0)
    buffer.note(_legacy(1), 1_000.0, rssi=-30)

    assert buffer.targets(2_000.0) == {_legacy(1): HeardEid(2_000.0)}


def test_buffer_keeps_what_a_sighting_at_the_same_second_recorded() -> None:
    """Of two sightings at the same time, the first stays, apart from signal."""
    buffer = HeardEidBuffer()
    buffer.note(_legacy(1), 1_000.0, frame_length=20, device_ids=("a",))
    buffer.note(_legacy(1), 1_000.0, frame_length=32, device_ids=("b",))

    assert buffer.targets(1_000.0) == {_legacy(1): HeardEid(1_000.0, None, 20, ("a",))}


def test_buffer_survives_a_wall_clock_set_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sightings after the clock was set back are not taken for aged ones."""
    monkeypatch.setattr(time, "time", lambda: 100_000.0)
    buffer = HeardEidBuffer(max_age=600.0)
    buffer.note(_legacy(1), 100_000.0)
    # A replayed sighting from before the age limit is still none.
    buffer.note(_legacy(2), 99_000.0)
    assert _legacy(2) not in buffer.targets(100_000.0)

    monkeypatch.setattr(time, "time", lambda: 90_000.0)
    buffer.note(_legacy(3), 90_000.0)

    assert _legacy(3) in buffer.targets(90_000.0)


def test_buffer_starts_over_after_clear() -> None:
    """After ``clear`` the age is measured from the sightings that follow."""
    buffer = HeardEidBuffer(max_age=600.0)
    buffer.note(_legacy(1), 5_000.0)
    buffer.clear()

    buffer.note(_legacy(2), 1_000.0)

    assert set(buffer.targets(1_000.0)) == {_legacy(2)}


def test_buffer_snapshot_is_independent() -> None:
    """A search works on a copy; later sightings do not reach it."""
    buffer = HeardEidBuffer()
    buffer.note(_legacy(1), 1.0)

    snapshot = buffer.targets(1.0)
    buffer.note(_legacy(2), 2.0)

    assert set(snapshot) == {_legacy(1)}


def test_buffer_discard_and_clear() -> None:
    """Single entries and the whole buffer can be forgotten."""
    buffer = HeardEidBuffer()
    buffer.note(_legacy(1), 1.0)
    buffer.note(_legacy(2), 1.0)

    buffer.discard(_legacy(1))
    buffer.discard(_legacy(9))  # unknown: no error
    assert set(buffer.targets(1.0)) == {_legacy(2)}

    buffer.clear()
    assert len(buffer) == 0


def test_buffer_keeps_the_strongest_signal_of_all_sightings() -> None:
    """The signal strength is the strongest heard, whatever the order."""
    buffer = HeardEidBuffer()

    buffer.note(_legacy(1), 100.0, rssi=-80)
    buffer.note(_legacy(1), 200.0, rssi=-40)
    buffer.note(_legacy(1), 300.0, rssi=-70)
    buffer.note(_legacy(1), 150.0, rssi=-30)  # older sighting, stronger signal
    buffer.note(_legacy(1), 400.0)  # a caller that reports no strength

    heard = buffer.targets(400.0)[_legacy(1)]
    assert heard.observed_at == 400.0
    assert heard.rssi == -30


def test_buffer_keeps_a_missing_signal_strength_missing() -> None:
    """Without a reported strength there is none, not a zero."""
    buffer = HeardEidBuffer()

    buffer.note(_legacy(1), 100.0)
    buffer.note(_legacy(1), 200.0)

    assert buffer.targets(200.0)[_legacy(1)].rssi is None


def test_buffer_keeps_frame_length_and_devices_of_the_newest_sighting() -> None:
    """Frame length and attribution describe the newest sighting."""
    buffer = HeardEidBuffer()

    buffer.note(_legacy(1), 100.0, frame_length=22, device_ids=("dev-a",))
    buffer.note(_legacy(1), 300.0, frame_length=23, device_ids=("dev-a", "dev-b"))
    buffer.note(_legacy(1), 200.0, frame_length=21, device_ids=("dev-c",))

    heard = buffer.targets(300.0)[_legacy(1)]
    assert heard.frame_length == 23
    assert heard.device_ids == ("dev-a", "dev-b")


def test_buffer_keeps_a_known_frame_length_over_an_unknown_one() -> None:
    """A newer sighting without a frame length does not erase the known one."""
    buffer = HeardEidBuffer()

    buffer.note(_legacy(1), 100.0, frame_length=22)
    buffer.note(_legacy(1), 200.0)

    assert buffer.targets(200.0)[_legacy(1)].frame_length == 22


def test_an_older_sighting_does_not_refresh_an_entry() -> None:
    """Raising the strongest signal does not make an old entry young."""
    buffer = HeardEidBuffer(max_entries=2)

    buffer.note(_legacy(1), 10.0, rssi=-80)
    buffer.note(_legacy(2), 20.0)
    buffer.note(_legacy(1), 5.0, rssi=-40)  # older: only the strength counts
    buffer.note(_legacy(3), 30.0)

    assert set(buffer.targets(30.0)) == {_legacy(2), _legacy(3)}


def test_heard_eid_carries_no_address() -> None:
    """What is remembered of an advertisement cannot identify its sender."""
    assert set(HeardEid.__slots__) == {
        "observed_at",
        "rssi",
        "frame_length",
        "device_ids",
    }


# ---------------------------------------------------------------------------
# ClockAnchor
# ---------------------------------------------------------------------------


def _anchor(**overrides: object) -> ClockAnchor:
    fields: dict[str, object] = {
        "device_id": "device-1",
        "epoch": 1_799_000_000,
        "pair_date": 1_700_000_000,
        "key_fingerprint": "ab" * 16,
        "variant": LEGACY.value,
        "counter": BEHIND,
        "learned_at": 1_800_000_000,
    }
    fields.update(overrides)
    return ClockAnchor(**fields)  # type: ignore[arg-type]


def test_anchor_round_trips_through_storage() -> None:
    """What is saved is what is loaded, with and without a pairing date."""
    for anchor in (_anchor(), _anchor(pair_date=None)):
        assert ClockAnchor.from_dict(anchor.to_dict()) == anchor


def test_anchor_repr_hides_the_key_fingerprint() -> None:
    """The fingerprint is derived from key material and stays out of reprs."""
    assert "ab" * 16 not in repr(_anchor())


@pytest.mark.parametrize(
    "payload",
    [
        None,
        "anchor",
        [],
        {},
        {**_anchor().to_dict(), "device_id": ""},
        {**_anchor().to_dict(), "device_id": 7},
        {**_anchor().to_dict(), "key_fingerprint": ""},
        {**_anchor().to_dict(), "key_fingerprint": None},
        {**_anchor().to_dict(), "variant": None},
        {**_anchor().to_dict(), "epoch": "1799000000"},
        {**_anchor().to_dict(), "epoch": True},
        {**_anchor().to_dict(), "epoch": 1.5},
        {**_anchor().to_dict(), "counter": None},
        {**_anchor().to_dict(), "counter": -1},
        {**_anchor().to_dict(), "counter": FHNA_COUNTER_MASK + 1},
        {**_anchor().to_dict(), "learned_at": None},
    ],
)
def test_anchor_rejects_an_unusable_record(payload: object) -> None:
    """A stored record that fails a check is dropped, not repaired."""
    assert ClockAnchor.from_dict(payload) is None


def test_anchor_tolerates_an_unusable_pairing_date() -> None:
    """The pairing date is optional; a malformed one loads as absent."""
    loaded = ClockAnchor.from_dict({**_anchor().to_dict(), "pair_date": "yesterday"})

    assert loaded == _anchor(pair_date=None)
