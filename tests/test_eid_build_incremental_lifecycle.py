# tests/test_eid_build_incremental_lifecycle.py
"""Stopping, failing and racing builds leave the kept build state consistent."""

from __future__ import annotations

import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest

import custom_components.googlefindmy.eid_resolver as resolver_module
from custom_components.googlefindmy.eid_resolver import GoogleFindMyEIDResolver
from custom_components.googlefindmy.FMDNCrypto.eid_generator import ROTATION_PERIOD

from .helpers.eid_build import (
    DAY,
    T0,
    BuildBench,
    install_clock,
    seconds_to_roll,
    tracker,
)

FIRST = tracker("first", 31, pair_date=T0 - 40 * DAY - 300)
SECOND = tracker("second", 32, pair_date=T0 - 50 * DAY - 700)


def _state(resolver: GoogleFindMyEIDResolver) -> tuple[Any, ...]:
    return (
        resolver._lookup,
        resolver._lookup_metadata,
        resolver._build_state,
        resolver._last_build_signature,
    )


async def _expect_full_build_result(bench: BuildBench) -> None:
    """The published table is the one a fresh resolver would build."""
    fresh = BuildBench(bench.clock, list(bench.identities))
    for name in ("_known_offsets", "_known_timebases", "_locks"):
        setattr(fresh.resolver, name, dict(getattr(bench.resolver, name)))
    await fresh.refresh()
    assert bench.tables() == fresh.tables()


@pytest.mark.asyncio
async def test_stop_drops_the_state_and_leaves_published_tables_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Whoever still reads the old table sees it unchanged."""
    bench = BuildBench(install_clock(monkeypatch), [FIRST])
    await bench.refresh()
    lookup, metadata = bench.tables()
    size = len(lookup)
    assert size
    bench.resolver.stop()
    assert bench.tables() == ({}, {})
    assert bench.resolver._build_state is None
    assert len(lookup) == len(metadata) == size


@pytest.mark.asyncio
async def test_stop_during_a_partial_build(monkeypatch: pytest.MonkeyPatch) -> None:
    """A build that was running at stop() ends cleanly and publishes nothing."""
    clock = install_clock(monkeypatch)
    bench = BuildBench(clock, [FIRST, SECOND])
    await bench.refresh()
    clock[0] += min(seconds_to_roll(i, T0) for i in bench.identities)

    entered, proceed = threading.Event(), threading.Event()
    paths: list[str | None] = []
    real = resolver_module._assemble_lookup

    def _held(previous: Any, *args: Any) -> Any:
        entered.set()
        assert proceed.wait(30)
        result = real(previous, *args)
        paths.append(result.full_reason)
        return result

    monkeypatch.setattr(resolver_module, "_assemble_lookup", _held)
    loop = asyncio.get_running_loop()
    with ThreadPoolExecutor(1) as pool:
        bench.resolver.hass.async_add_executor_job = lambda func, *args: (
            loop.run_in_executor(pool, func, *args)
        )
        build = asyncio.create_task(bench.refresh())
        assert await asyncio.to_thread(entered.wait, 30)
        bench.resolver.stop()
        proceed.set()
        await build
    assert paths == [None], "the build was not a partial one"
    assert bench.tables() == ({}, {})
    assert bench.resolver._build_state is None


@pytest.mark.asyncio
async def test_failed_partial_build_changes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """After an error the next refresh builds from the last good state."""
    clock = install_clock(monkeypatch)
    bench = BuildBench(clock, [FIRST, SECOND])
    await bench.refresh()
    before = _state(bench.resolver)
    clock[0] += min(seconds_to_roll(i, T0) for i in bench.identities)

    def _fail(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("no EIDs today")

    with monkeypatch.context() as patch:
        patch.setattr(GoogleFindMyEIDResolver, "_generate_eids_from_spec", _fail)
        with pytest.raises(RuntimeError, match="no EIDs today"):
            await bench.refresh()
    assert all(a is b for a, b in zip(_state(bench.resolver), before, strict=True))

    await bench.refresh()
    assert bench.resolver._lookup is not before[0]
    await _expect_full_build_result(bench)


@pytest.mark.parametrize(("learned", "rebuilt"), [(0, False), (ROTATION_PERIOD, True)])
@pytest.mark.asyncio
async def test_offset_learned_during_a_build_reaches_the_next_one(
    monkeypatch: pytest.MonkeyPatch, learned: int, rebuilt: bool
) -> None:
    """A hit while the executor builds is not lost, whatever it read."""
    bench = BuildBench(install_clock(monkeypatch), [FIRST, SECOND])
    offsets = bench.resolver._known_offsets
    offsets[("first", "pair_date")] = 0
    real = resolver_module._assemble_lookup

    def _hit_meanwhile(*args: Any) -> Any:
        offsets[("first", "pair_date")] = learned
        return real(*args)

    with monkeypatch.context() as patch:
        patch.setattr(resolver_module, "_assemble_lookup", _hit_meanwhile)
        await bench.refresh()
    table = bench.resolver._lookup
    await bench.refresh()
    assert (bench.resolver._lookup is not table) is rebuilt
    await _expect_full_build_result(bench)


@pytest.mark.asyncio
async def test_removed_tracker_leaves_the_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unloading an account removes its trackers with the next refresh."""
    bench = BuildBench(install_clock(monkeypatch), [FIRST, SECOND])
    await bench.refresh()
    bench.identities.remove(FIRST)
    await bench.refresh()
    devices = {m.device_id for found in bench.resolver._lookup.values() for m in found}
    assert devices == {"second"}
    assert bench.resolver._build_state is not None
    assert len(bench.resolver._build_state.fragments) == 1
    await _expect_full_build_result(bench)


@pytest.mark.asyncio
async def test_two_refreshes_never_build_at_the_same_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The kept state needs no lock of its own."""
    clock = install_clock(monkeypatch)
    bench = BuildBench(clock, [FIRST, SECOND])
    await bench.refresh()
    clock[0] += min(seconds_to_roll(i, T0) for i in bench.identities)
    running = peak = builds = 0

    async def _slow_executor(func: Any, *args: Any) -> Any:
        nonlocal running, peak, builds
        running += 1
        builds += 1
        peak = max(peak, running)
        await asyncio.sleep(0)
        result = func(*args)
        running -= 1
        return result

    bench.resolver.hass.async_add_executor_job = _slow_executor
    await asyncio.gather(
        bench.resolver.async_refresh(wait=True),
        bench.resolver.async_refresh(wait=True),
    )
    assert builds == 2
    assert peak == 1
    await _expect_full_build_result(bench)
