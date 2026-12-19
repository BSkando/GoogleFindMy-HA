# tests/test_eid_build_incremental.py
"""The incremental EID build gives the same table as a full build.

Two layers. The first drives ``_assemble_lookup`` through random changes with
made-up EIDs, so sharing and reordering are frequent and cheap. The second
drives the real resolver and compares it with a second resolver that builds
everything again on every step.
"""

from __future__ import annotations

import copy
import hashlib
import logging
from dataclasses import dataclass, replace

import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    initialize,
    invariant,
    precondition,
    rule,
)

from custom_components.googlefindmy.eid_clock_recovery import ClockAnchor
from custom_components.googlefindmy.eid_resolver import (
    EIDMatch,
    WindowCandidate,
    _anchor_fingerprint,
    _assemble_lookup,
    _Assembly,
    _BuildState,
    _Registration,
)
from custom_components.googlefindmy.FMDNCrypto.eid_generator import (
    ROTATION_PERIOD,
    EidVariant,
)

from .helpers.eid_build import (
    DAY,
    T0,
    BuildBench,
    complete,
    install_clock,
    key,
    lock,
    seconds_to_roll,
    tracker,
)

BUDGET = settings(
    max_examples=50, stateful_step_count=20, deadline=None, derandomize=True
)
RESOLVER_LOGGER = "custom_components.googlefindmy.eid_resolver"


# --- Layer 1: the assembly rule alone -------------------------------------


@dataclass(frozen=True)
class Unit:
    """A made-up work item; units with the same ``secret`` share EIDs."""

    device: str
    entry: str
    secret: int
    first_window: int = 0
    centre: int = 1
    bases: tuple[str, ...] = ("pair_date",)

    @property
    def key(self) -> tuple[str, str, bytes]:
        return (self.device, self.entry, bytes([self.secret]))

    @property
    def signature(self) -> bytes:
        return repr(self).encode()

    def registrations(self) -> tuple[_Registration, ...]:
        found = []
        for shift, basis in enumerate(self.bases):
            for window in range(self.first_window, self.first_window + 3):
                seed = f"{self.secret}|{window}".encode()
                eid = hashlib.sha256(seed).digest()[:20]
                offset = (window - self.first_window - self.centre + shift) * 1024
                for reverse in (False, True):
                    found.append(
                        _Registration(
                            eid_bytes=eid[::-1] if reverse else eid,
                            match=EIDMatch(
                                device_id=self.device,
                                config_entry_id=self.entry,
                                canonical_id=self.device,
                                time_offset=offset,
                                is_reversed=reverse,
                            ),
                            variant=EidVariant.LEGACY_SECP160R1_X20_BE,
                            window=WindowCandidate(window, offset, basis, window),
                            flags_xor_mask=window,
                            key_fingerprint=bytes([self.secret]),
                        )
                    )
        return tuple(found)


def assemble(previous: _BuildState | None, units: list[Unit]) -> _Assembly:
    """Assemble made-up units."""
    return _assemble_lookup(
        previous,
        [(unit.key, unit.signature) for unit in units],
        lambda position: units[position].registrations(),
    )


class AssemblyMachine(RuleBasedStateMachine):
    """Change units at random; every assembly must equal one from scratch."""

    def __init__(self) -> None:
        super().__init__()
        self.units: list[Unit] = []
        self.state: _BuildState | None = None

    @initialize()
    def start(self) -> None:
        self.units = [Unit("d0", "a", 0), Unit("d1", "b", 0), Unit("d2", "a", 1)]

    @rule(
        device=st.sampled_from(["d0", "d1", "d2"]),
        entry=st.sampled_from(["a", "b"]),
        secret=st.integers(0, 2),
        position=st.integers(0, 5),
    )
    def add(self, device: str, entry: str, secret: int, position: int) -> None:
        self.units.insert(position, Unit(device, entry, secret))

    @precondition(lambda self: self.units)
    @rule(data=st.data())
    def remove(self, data: st.DataObject) -> None:
        self.units.pop(data.draw(st.integers(0, len(self.units) - 1)))

    @precondition(lambda self: len(self.units) > 1)
    @rule(data=st.data())
    def reorder(self, data: st.DataObject) -> None:
        self.units = data.draw(st.permutations(self.units))

    @precondition(lambda self: self.units)
    @rule(
        data=st.data(),
        windows=st.integers(0, 2),
        centre=st.integers(0, 2),
        bases=st.sampled_from(
            [("pair_date",), ("secrets_creation_date", "pair_date"), ()]
        ),
    )
    def change(
        self, data: st.DataObject, windows: int, centre: int, bases: tuple[str, ...]
    ) -> None:
        index = data.draw(st.integers(0, len(self.units) - 1))
        unit = self.units[index]
        self.units[index] = replace(
            unit, first_window=unit.first_window + windows, centre=centre, bases=bases
        )

    @invariant()
    def equals_a_full_assembly(self) -> None:
        published = copy.deepcopy(self.state)
        result = assemble(self.state, self.units)
        scratch = assemble(None, self.units)
        assert result.lookup == scratch.lookup
        assert result.metadata == scratch.metadata
        assert self.state == published, "a published table was modified"
        self.state = result.state


AssemblyMachine.TestCase.settings = BUDGET
TestAssembly = AssemblyMachine.TestCase


A, B, C = Unit("d0", "a", 0), Unit("d1", "b", 0), Unit("d2", "a", 1)


@pytest.mark.parametrize(
    ("before", "after", "reason"),
    [
        (None, [A, B, C], "no_state"),
        ([A, B, C], [A, B, C, C], "duplicate_unit"),
        ([A, B, C], [B, A, C], "order_changed"),
        ([A, C], [replace(A, centre=0), replace(C, centre=0)], "all_changed"),
        ([A, B, C], [A, B, replace(C, centre=0)], None),
        ([A, B, C], [A, C], None),
    ],
)
def test_reason_of_a_full_assembly(
    before: list[Unit] | None, after: list[Unit], reason: str | None
) -> None:
    """The debug line names why nothing could be reused."""
    state = None if before is None else assemble(None, before).state
    assert assemble(state, after).full_reason == reason


def test_unchanged_units_are_not_generated_again() -> None:
    """Only the changed unit costs key derivations."""
    state = assemble(None, [A, B, C]).state
    units = [A, B, replace(C, first_window=1)]
    asked: list[int] = []

    def register(position: int) -> tuple[_Registration, ...]:
        asked.append(position)
        return units[position].registrations()

    _assemble_lookup(state, [(u.key, u.signature) for u in units], register)
    assert asked == [2]


def test_nothing_is_reused_after_a_duplicate_key() -> None:
    """One of two units with the same key leaves; its EIDs must leave too."""
    twin = replace(A, first_window=5)
    state = assemble(None, [A, twin, B]).state
    after = [twin, B]
    assert assemble(state, after).lookup == assemble(None, after).lookup
    state = assemble(None, [twin, A, B]).state
    assert assemble(state, after).lookup == assemble(None, after).lookup


# --- Layer 2: the real resolver -------------------------------------------

PLAIN = tracker(
    "plain", 21, pair_date=T0 - 40 * DAY - 300, secrets_creation_date=T0 - 9 * DAY - 70
)
SHARED_A = tracker("shared-a", 22, pair_date=T0 - 50 * DAY - 700)
SHARED_B = tracker("shared-b", 22, pair_date=T0 - 50 * DAY - 700, entry="entry-b")
SECOND_KEY = tracker("plain", 23, pair_date=T0 - 40 * DAY - 300)
STATIC = tracker("static", 24, pair_date=T0 - 60 * DAY - 20, model="003200")
POOL = [PLAIN, SHARED_A, SHARED_B, SECOND_KEY, STATIC]
MOST_UNITS = 4


class ResolverMachine(RuleBasedStateMachine):
    """Two resolvers see the same events; one of them always builds in full."""

    # Both keep their own derivation memo over all examples: cold memos would
    # cost minutes, a shared one would hide a wrong entry.
    memos: dict[str, tuple[object, object]] = {}

    def __init__(self) -> None:
        super().__init__()
        self.patch = pytest.MonkeyPatch()
        self.clock = install_clock(self.patch)
        self.subject = BuildBench(self.clock, [PLAIN, SHARED_A, SHARED_B])
        self.oracle = BuildBench(self.clock)
        self.built_order = list(self.subject.identities)
        for name, bench in (("subject", self.subject), ("oracle", self.oracle)):
            memos = self.memos.setdefault(
                name, (bench.resolver._eid_memo, bench.resolver._flags_mask_memo)
            )
            bench.resolver._eid_memo, bench.resolver._flags_mask_memo = memos  # type: ignore[assignment]

    def teardown(self) -> None:
        self.patch.undo()

    @rule(seconds=st.sampled_from([1, 500, 3 * ROTATION_PERIOD]))
    def wait(self, seconds: int) -> None:
        if self.clock[0] < T0 + 12 * ROTATION_PERIOD:
            self.clock[0] += seconds

    @rule(which=st.sampled_from(POOL))
    def wait_for_a_window_roll(self, which: object) -> None:
        if self.clock[0] < T0 + 12 * ROTATION_PERIOD:
            self.clock[0] += seconds_to_roll(which, self.clock[0])  # type: ignore[arg-type]

    @rule(which=st.sampled_from(POOL), position=st.integers(0, 3))
    def toggle_identity(self, which: object, position: int) -> None:
        present = self.subject.identities
        if which in present:
            present.remove(which)  # type: ignore[arg-type]
        elif len(present) < MOST_UNITS:
            present.insert(position, which)  # type: ignore[arg-type]

    @rule(data=st.data())
    def reorder(self, data: st.DataObject) -> None:
        self.subject.identities = data.draw(st.permutations(self.subject.identities))

    @rule(which=st.sampled_from(POOL), periods=st.integers(0, 2))
    def toggle_lock(self, which: object, periods: int) -> None:
        name = which.registry_id  # type: ignore[attr-defined]
        locks = self.subject.resolver._locks
        if locks.pop(name, None) is not None:
            return
        learned = self.clock[0] - periods * ROTATION_PERIOD
        counter = learned - which.pair_date  # type: ignore[attr-defined]
        locks[name] = lock(
            name,
            created_at=learned,
            rotation_timestamp=counter - counter % ROTATION_PERIOD,
        )

    @rule(which=st.sampled_from(POOL), periods=st.integers(-2, 2))
    def learn_offset(self, which: object, periods: int) -> None:
        offsets = self.subject.resolver._known_offsets
        offsets[(which.registry_id, "pair_date")] = periods * ROTATION_PERIOD  # type: ignore[attr-defined]

    @rule(which=st.sampled_from(POOL))
    def reset_offset(self, which: object) -> None:
        self.subject.resolver.reset_device_offset(which.registry_id)  # type: ignore[attr-defined]

    @rule(
        which=st.sampled_from(POOL),
        basis=st.sampled_from(["pair_date", "secrets_creation_date", "unknown"]),
    )
    def hint_basis(self, which: object, basis: str) -> None:
        self.subject.resolver._known_timebases[which.registry_id] = basis  # type: ignore[attr-defined]

    @rule(which=st.sampled_from(POOL), counter=st.sampled_from([None, 5_000, 900_000]))
    def set_clock_anchor(self, which: object, counter: int | None) -> None:
        anchors = self.subject.resolver._clock_anchors
        name = which.registry_id  # type: ignore[attr-defined]
        if counter is None:
            anchors.pop(name, None)
            return
        anchors[name] = ClockAnchor(
            device_id=name,
            epoch=T0 - counter,
            pair_date=which.pair_date,  # type: ignore[attr-defined]
            key_fingerprint=_anchor_fingerprint(which.identity_key),  # type: ignore[attr-defined]
            variant=EidVariant.LEGACY_SECP160R1_X20_BE.value,
            counter=counter - counter % ROTATION_PERIOD,
            learned_at=T0,
        )

    @invariant()
    def equals_a_full_build(self) -> None:
        source, target = self.subject.resolver, self.oracle.resolver
        table = source._lookup
        for name in (
            "_locks",
            "_known_offsets",
            "_known_timebases",
            "_clock_anchors",
        ):
            setattr(target, name, dict(getattr(source, name)))
        complete(self.subject.refresh())
        # The signature ignores the order of the devices, so a mere reordering
        # is skipped and the table keeps the order of the last build.
        if source._lookup is not table:
            self.built_order = list(self.subject.identities)
        assert len(self.built_order) == len(self.subject.identities)
        self.oracle.identities = self.built_order
        complete(self.oracle.full_build())
        assert self.subject.tables() == self.oracle.tables()


ResolverMachine.TestCase.settings = BUDGET
TestResolver = ResolverMachine.TestCase


def _stages(caplog: pytest.LogCaptureFixture) -> list[str]:
    """Return the build lines since the last call."""
    found = [
        record.getMessage().removeprefix("Refresh stage: ")
        for record in caplog.records
        if " build (" in record.getMessage() or "skipping" in record.getMessage()
    ]
    caplog.clear()
    return found


@pytest.mark.asyncio
async def test_only_the_tracker_whose_window_rolled_is_built(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """No change skips, one roll builds one unit; a second key is its own unit."""
    caplog.set_level(logging.DEBUG, RESOLVER_LOGGER)
    clock = install_clock(monkeypatch)
    later = tracker("plain", 25, pair_date=PLAIN.pair_date - 200)
    bench = BuildBench(clock, [PLAIN, later, SHARED_A, SHARED_B])
    await bench.refresh()
    assert _stages(caplog) == ["full build (reason=no_state, 4 units)"]

    clock[0] += 1
    await bench.refresh()
    (line,) = _stages(caplog)
    assert line.startswith("build signature unchanged")

    clock[0] = T0 + seconds_to_roll(later, T0)
    await bench.refresh()
    (line,) = _stages(caplog)
    assert line.startswith("partial build (1 of 4 units, ")


@pytest.mark.asyncio
async def test_shared_tracker_loses_one_account(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The EIDs of a shared tracker stay, with the other account only."""
    bench = BuildBench(install_clock(monkeypatch), [PLAIN, SHARED_A, SHARED_B])
    await bench.refresh()
    shared = [eid for eid, found in bench.tables()[0].items() if len(found) == 2]
    assert shared
    bench.identities.remove(SHARED_A)
    await bench.refresh()
    assert {
        tuple(match.device_id for match in bench.tables()[0][eid]) for eid in shared
    } == {("shared-b",)}


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["registry_id", "canonical_id", "config_entry_id"])
async def test_changed_identity_field_reaches_the_table(
    monkeypatch: pytest.MonkeyPatch, field: str
) -> None:
    """These fields change no window, but they are part of every match."""
    bench = BuildBench(install_clock(monkeypatch), [PLAIN, SHARED_A])
    await bench.refresh()
    bench.identities[0] = replace(PLAIN, **{field: "renamed"})
    await bench.refresh()
    name = {"registry_id": "device_id"}.get(field, field)
    found = {
        getattr(match, name) for found in bench.tables()[0].values() for match in found
    }
    assert found == {"renamed", getattr(SHARED_A, field)}


@pytest.mark.asyncio
async def test_partial_build_keeps_the_memo_bound_of_all_units(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The derivations of resting trackers stay in the memo."""
    clock = install_clock(monkeypatch)
    for name in ("_EID_MEMO_MAXSIZE", "_EID_MASK_MEMO_MAXSIZE"):
        monkeypatch.setattr(f"{RESOLVER_LOGGER}.{name}", 1)
    bench = BuildBench(clock, [PLAIN, SHARED_A, STATIC])
    await bench.refresh()
    full = bench.resolver._eid_memo.maxsize
    clock[0] += min(seconds_to_roll(i, T0) for i in bench.identities)
    await bench.refresh()
    assert bench.resolver._eid_memo.maxsize == full


@pytest.mark.asyncio
async def test_no_key_material_in_the_representation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The kept state holds identity keys and must not print them."""
    bench = BuildBench(install_clock(monkeypatch), [PLAIN])
    await bench.refresh()
    state = bench.resolver._build_state
    assert state is not None
    secret = repr(key(21))
    assert secret in repr(list(state.fragments))
    assert secret not in repr(state)
