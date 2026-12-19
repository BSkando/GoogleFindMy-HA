# tests/test_eid_resolver_refresh_drain.py
"""A ``wait=True`` refresh runs one pass; later passes run in one background task.

An entry setup waits for the EID table with ``async_refresh(wait=True)``.
While a pass runs, the rotation timer and new keys request further passes;
before, the waiting setup drained all of them and could wait without bound
(BSkando#262). These tests pin the bounded wait:

* a caller that finds the lock free returns after one pass, and the passes
  requested meanwhile run in a single background task;
* a caller that waits for the lock runs at most its own pass, and the task
  does not run a third one;
* stop() cancels the task, schedules no new one, and a pass still running
  does not refill the table;
* a task that cannot be scheduled, or fails, leaves no request behind;
* a holder without ``wait`` still drains every pass itself.
"""

from __future__ import annotations

import asyncio
import contextlib
import gc
import logging
import warnings
from collections.abc import Callable, Coroutine
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest

from custom_components.googlefindmy import eid_resolver as eid_resolver_module
from custom_components.googlefindmy.eid_resolver import GoogleFindMyEIDResolver
from tests.test_eid_resolver_lifecycle import _build_resolver

_Factory = Callable[..., Any]


async def _until(condition: Callable[[], bool]) -> None:
    """Handshake: yield until ``condition`` holds, at most two seconds."""
    async with asyncio.timeout(2):
        while not condition():
            await asyncio.sleep(0)


class _Probe:
    """Shared state of one probe resolver: log, gate and follow-up requests."""

    def __init__(self, *, follow_ups: int = 0, fail_on: int | None = None) -> None:
        self.log: list[str] = []
        self.release = asyncio.Event()
        self.follow_ups = follow_ups
        self.fail_on = fail_on
        self.passes = 0


def _probe_resolver(probe: _Probe, hass: Any = None) -> GoogleFindMyEIDResolver:
    """Return a real resolver whose ``_refresh_cache`` records and blocks.

    Built by ``_build_resolver`` from ``tests/test_eid_resolver_lifecycle.py``
    (lock, caches and timers as stop() expects them) and switched to a
    subclass without own slots, because ``slots=True`` forbids patching the
    instance. Each pass waits for ``probe.release`` and then requests another
    pass while ``probe.follow_ups`` lasts, as the rotation timer does.
    """

    class _ProbeResolver(GoogleFindMyEIDResolver):
        __slots__ = ()

        async def _refresh_cache(self) -> None:
            probe.passes += 1
            number = probe.passes
            probe.log.append(f"refresh_start:{number}")
            await probe.release.wait()
            # A yield per pass, so a run that never ends still lets the
            # timeout guard of the test fire.
            await asyncio.sleep(0)
            if probe.fail_on == number:
                probe.log.append(f"refresh_failed:{number}")
                raise RuntimeError("refresh failed")
            if number <= probe.follow_ups:
                self._pending_refresh = True
            self._lookup = {b"x": []}
            probe.log.append(f"refresh_end:{number}")

        def _purge_uwt_state(self) -> None:
            return None

    resolver = _build_resolver()
    resolver.__class__ = _ProbeResolver
    resolver._lookup = {}
    resolver._refresh_generation = 0
    if hass is None:
        # No hass: the task falls back to the running loop.
        del resolver.hass
    else:
        resolver.hass = hass
    return resolver


def _hass_with(create: _Factory) -> SimpleNamespace:
    """Return a hass double whose background-task helper is ``create``."""
    return SimpleNamespace(async_create_background_task=create)


def _eager(
    coro: Coroutine[Any, Any, None], name: str | None = None
) -> asyncio.Task[None]:
    """Start a task eagerly, as Home Assistant does (``eager_start=True``)."""
    return asyncio.Task(
        coro, loop=asyncio.get_running_loop(), eager_start=True, name=name
    )


def _lazy(
    coro: Coroutine[Any, Any, None], name: str | None = None
) -> asyncio.Task[None]:
    """Start a task on the next loop iteration."""
    return asyncio.get_running_loop().create_task(coro, name=name)


def _drain_task(resolver: GoogleFindMyEIDResolver) -> asyncio.Task[None] | None:
    """Return the follow-up task; ``__new__``-built doubles may lack the slot."""
    task: asyncio.Task[None] | None = getattr(resolver, "_refresh_drain_task", None)
    return task


def _never_awaited(schedule: Callable[[], None]) -> list[str]:
    """Run ``schedule`` and return the "never awaited" warnings it caused.

    A coroutine that is dropped without ``close()`` warns when it is
    collected; ``gc.collect()`` makes that happen inside the block.
    """
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        schedule()
        gc.collect()
    return [str(w.message) for w in caught if "never awaited" in str(w.message)]


async def _cancel(task: asyncio.Task[Any] | None) -> None:
    """Cancel a task left running by a test and wait for it."""
    if task is None:
        return
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError, RuntimeError):
        async with asyncio.timeout(2):
            await task


@pytest.mark.asyncio
async def test_wait_true_returns_after_one_pass_while_passes_keep_coming() -> None:
    """T2a: every pass requests another; ``wait=True`` still returns after one."""
    probe = _Probe(follow_ups=10**9)
    probe.release.set()
    resolver = _probe_resolver(probe)
    try:
        async with asyncio.timeout(2):
            await resolver.async_refresh(wait=True)
        passes_at_return = probe.passes
    finally:
        await _cancel(_drain_task(resolver))

    assert passes_at_return == 1


@pytest.mark.asyncio
async def test_follow_up_pass_runs_in_the_background() -> None:
    """T2b: the pass requested during the first one runs after the return."""
    probe = _Probe(follow_ups=1)
    probe.release.set()
    resolver = _probe_resolver(probe)

    async with asyncio.timeout(2):
        await resolver.async_refresh(wait=True)
    at_return = list(probe.log)
    task = _drain_task(resolver)
    assert task is not None
    async with asyncio.timeout(2):
        await task

    assert at_return == ["refresh_start:1", "refresh_end:1"]
    assert probe.log[2:] == ["refresh_start:2", "refresh_end:2"]
    assert resolver._pending_refresh is False
    assert not resolver._refresh_lock.locked()


@pytest.mark.asyncio
async def test_stop_cancels_the_drain_task() -> None:
    """T2c: stop() cancels a running task; its pass does not fill the table."""
    probe = _Probe()
    resolver = _probe_resolver(probe, _hass_with(_lazy))
    resolver._pending_refresh = True
    resolver._schedule_refresh_drain()
    task = _drain_task(resolver)
    assert task is not None
    try:
        await _until(lambda: probe.log == ["refresh_start:1"])

        resolver.stop()
        await asyncio.wait([task], timeout=2)
        probe.release.set()
        # Room for a pass that was not cancelled to finish and fill the table.
        for _ in range(3):
            await asyncio.sleep(0)
        # Snapshot before the cleanup below cancels a task that still runs.
        cancelled = task.cancelled()
        lookup = dict(resolver._lookup)
        log = list(probe.log)
    finally:
        await _cancel(task)

    assert cancelled
    assert lookup == {}
    assert _drain_task(resolver) is None
    assert log == ["refresh_start:1"]


@pytest.mark.asyncio
async def test_drain_task_is_single_flight() -> None:
    """T2d: a second schedule while the task runs creates no second task."""
    probe = _Probe()
    created: list[asyncio.Task[None]] = []

    def _create(
        coro: Coroutine[Any, Any, None], name: str | None = None
    ) -> asyncio.Task[None]:
        task = _lazy(coro, name)
        created.append(task)
        return task

    resolver = _probe_resolver(probe, _hass_with(_create))
    resolver._pending_refresh = True
    try:
        resolver._schedule_refresh_drain()
        await _until(lambda: probe.log == ["refresh_start:1"])
        resolver._pending_refresh = True
        resolver._schedule_refresh_drain()
    finally:
        for task in created:
            await _cancel(task)

    assert len(created) == 1


@pytest.mark.asyncio
async def test_drain_failure_leaves_no_pending_request(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """T2e: a failing follow-up pass is logged and drops its request."""
    caplog.set_level(logging.DEBUG, logger=eid_resolver_module.__name__)
    probe = _Probe(follow_ups=1, fail_on=2)
    probe.release.set()
    resolver = _probe_resolver(probe)

    async with asyncio.timeout(2):
        await resolver.async_refresh(wait=True)
    task = _drain_task(resolver)
    assert task is not None
    async with asyncio.timeout(2):
        await task

    assert probe.log[-1] == "refresh_failed:2"
    assert resolver._pending_refresh is False
    assert not resolver._refresh_lock.locked()
    warned = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert [r.getMessage() for r in warned] == [
        "EID refresh follow-up pass failed: RuntimeError"
    ]
    # The DEBUG record carries the log-safe summary, not the raw text.
    debug = [r.getMessage() for r in caplog.records if r.levelno == logging.DEBUG]
    assert "EID refresh drain failed: RuntimeError (14 chars withheld)" in debug
    assert "refresh failed" not in "\n".join(r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "returned",
    [None, MagicMock()],
    ids=["none", "mock"],
)
async def test_unscheduled_drain_clears_the_request(returned: Any) -> None:
    """T2f, T2j: a helper that returns no ``asyncio.Task`` drops the request.

    A ``MagicMock`` would pass a ``done()`` check silently, because its
    ``done()`` is truthy; only an ``asyncio.Task`` counts as scheduled.
    """
    calls: list[str | None] = []

    def _create(coro: Coroutine[Any, Any, None], name: str | None = None) -> Any:
        calls.append(name)
        return returned

    probe = _Probe()
    resolver = _probe_resolver(probe, _hass_with(_create))
    resolver._pending_refresh = True

    never_awaited = _never_awaited(resolver._schedule_refresh_drain)

    assert never_awaited == []
    assert calls == ["googlefindmy_eid_refresh_drain"]
    assert resolver._pending_refresh is False
    assert _drain_task(resolver) is None


@pytest.mark.asyncio
async def test_helper_without_name_parameter_still_schedules() -> None:
    """T2k: a helper that rejects ``name`` is called again without it."""
    calls: list[str] = []

    def _create(coro: Coroutine[Any, Any, None], **kwargs: Any) -> asyncio.Task[None]:
        if kwargs:
            calls.append("with_name")
            raise TypeError("unexpected keyword argument 'name'")
        calls.append("without_name")
        return _lazy(coro)

    probe = _Probe()
    probe.release.set()
    resolver = _probe_resolver(probe, _hass_with(_create))
    resolver._pending_refresh = True
    resolver._schedule_refresh_drain()
    task = _drain_task(resolver)
    assert task is not None
    async with asyncio.timeout(2):
        await task

    assert calls == ["with_name", "without_name"]
    assert probe.log == ["refresh_start:1", "refresh_end:1"]
    assert resolver._pending_refresh is False


@pytest.mark.asyncio
async def test_helper_error_drops_the_request(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """T2l: a helper that raises leaves no request and no task behind."""

    def _create(coro: Coroutine[Any, Any, None], name: str | None = None) -> Any:
        raise RuntimeError("loop closing")

    probe = _Probe()
    resolver = _probe_resolver(probe, _hass_with(_create))
    # First without DEBUG capture: a captured record keeps the exception and
    # with it the coroutine alive, which would hide a missing close().
    caplog.set_level(logging.WARNING, logger=eid_resolver_module.__name__)
    resolver._pending_refresh = True
    never_awaited = _never_awaited(resolver._schedule_refresh_drain)

    assert never_awaited == []
    assert resolver._pending_refresh is False
    assert _drain_task(resolver) is None

    caplog.clear()
    caplog.set_level(logging.DEBUG, logger=eid_resolver_module.__name__)
    resolver._pending_refresh = True
    resolver._schedule_refresh_drain()

    assert resolver._pending_refresh is False
    logged = [(r.levelno, r.getMessage()) for r in caplog.records]
    assert [m for level, m in logged if level == logging.WARNING] == [
        "EID refresh follow-up pass not scheduled: RuntimeError"
    ]
    # One account of the failure: no second line blaming the helper's result.
    assert not [m for _, m in logged if "task helper returned" in m]
    # The DEBUG record carries the log-safe summary, not the raw text.
    assert [m for level, m in logged if level == logging.DEBUG] == [
        "EID refresh follow-up pass not scheduled: RuntimeError (12 chars withheld)"
    ]
    assert not [m for _, m in logged if "loop closing" in m]


@pytest.mark.asyncio
@pytest.mark.parametrize("create", [_eager, _lazy], ids=["eager", "lazy"])
async def test_waiter_runs_at_most_its_own_pass(create: _Factory) -> None:
    """T2g: holder and waiter run two passes; the task runs no third.

    The waiter returns only after the second pass, which starts after its
    request. With an eagerly started task, the task queues for the lock
    behind the waiter and must find the request already handled.
    """
    probe = _Probe()
    resolver = _probe_resolver(probe, _hass_with(create))

    async def _setup(name: str) -> None:
        await resolver.async_refresh(wait=True)
        probe.log.append(f"return:{name}")

    holder = asyncio.ensure_future(_setup("holder"))
    await _until(lambda: probe.log == ["refresh_start:1"])
    waiter = asyncio.ensure_future(_setup("waiter"))
    await _until(lambda: resolver._pending_refresh)
    probe.release.set()
    async with asyncio.timeout(2):
        await asyncio.gather(holder, waiter)
    # Any third pass would run in the follow-up task; awaiting it settles that.
    task = _drain_task(resolver)
    if task is not None:
        async with asyncio.timeout(2):
            await task

    assert probe.passes == 2, probe.log
    assert probe.log.index("return:holder") > probe.log.index("refresh_end:1")
    assert probe.log.index("refresh_start:2") > probe.log.index("refresh_end:1")
    assert probe.log.index("return:waiter") > probe.log.index("refresh_end:2")
    assert resolver._pending_refresh is False


@pytest.mark.asyncio
async def test_wait_false_holder_still_drains_every_pass() -> None:
    """T2h: without ``wait`` the holder runs every requested pass itself."""
    probe = _Probe(follow_ups=2)
    probe.release.set()
    resolver = _probe_resolver(probe)

    async with asyncio.timeout(2):
        await resolver.async_refresh()

    assert probe.passes == 3
    assert _drain_task(resolver) is None
    assert resolver._pending_refresh is False


@pytest.mark.asyncio
async def test_no_drain_after_stop() -> None:
    """T2i: stop() during a ``wait=True`` pass; the pass ends without a task."""
    probe = _Probe()
    resolver = _probe_resolver(probe)

    holder = asyncio.ensure_future(resolver.async_refresh(wait=True))
    await _until(lambda: probe.log == ["refresh_start:1"])
    await resolver.async_refresh()  # lock held: only a request
    assert resolver._pending_refresh is True
    resolver.stop()
    probe.release.set()
    async with asyncio.timeout(2):
        await holder

    assert _drain_task(resolver) is None
    assert resolver._pending_refresh is False


@pytest.mark.asyncio
async def test_refresh_after_stop_does_nothing() -> None:
    """T2n: a stopped resolver runs no pass, with or without ``wait``."""
    probe = _Probe()
    probe.release.set()
    resolver = _probe_resolver(probe)
    resolver.stop()
    # The resolve path raises the request before it schedules the refresh.
    resolver._pending_refresh = True

    async with asyncio.timeout(2):
        await resolver.async_refresh(wait=True)
        await resolver.async_refresh()

    assert probe.log == []
    assert resolver._lookup == {}
    assert resolver._pending_refresh is False


@pytest.mark.asyncio
async def test_stop_during_executor_build_keeps_the_table_empty() -> None:
    """T2m: stop() while the build runs in the executor; no refill afterwards.

    Runs the real ``_refresh_cache``; only the device collection and the
    executor are doubles, and the executor waits for a gate.
    """
    gate = asyncio.Event()
    started = asyncio.Event()

    class _Resolver(GoogleFindMyEIDResolver):
        __slots__ = ()

        async def _collect_device_secrets(self) -> list[Any]:
            return []

        def _purge_uwt_state(self) -> None:
            return None

    async def _executor(func: Callable[..., Any], *args: Any) -> Any:
        started.set()
        await gate.wait()
        return "signature", ({b"x": []}, {b"x": {}}, None, [])

    resolver = _build_resolver()
    resolver.__class__ = _Resolver
    resolver.hass = SimpleNamespace(async_add_executor_job=_executor)
    resolver._lookup = {}
    resolver._lookup_metadata = {}

    holder = asyncio.ensure_future(resolver.async_refresh(wait=True))
    try:
        async with asyncio.timeout(2):
            await started.wait()
        resolver.stop()
        gate.set()
        async with asyncio.timeout(2):
            await holder
    finally:
        gate.set()
        await _cancel(holder)

    assert resolver._lookup == {}
    assert resolver._lookup_metadata == {}


@pytest.mark.asyncio
async def test_waiter_defers_requests_raised_during_its_pass() -> None:
    """T2o: the waiter also runs only one pass and leaves the rest to the task.

    The holder fails, so no task is running when the waiter's pass requests
    another one; the waiter itself must hand it to a new task.
    """
    probe = _Probe(follow_ups=2, fail_on=1)
    resolver = _probe_resolver(probe, _hass_with(_lazy))

    at_return: list[int] = []

    async def _waiter() -> None:
        await resolver.async_refresh(wait=True)
        at_return.append(probe.passes)

    holder = asyncio.ensure_future(resolver.async_refresh(wait=True))
    await _until(lambda: probe.log == ["refresh_start:1"])
    waiter = asyncio.ensure_future(_waiter())
    await _until(lambda: resolver._pending_refresh)
    probe.release.set()
    results = await asyncio.wait_for(
        asyncio.gather(holder, waiter, return_exceptions=True), timeout=2
    )
    task = _drain_task(resolver)
    try:
        assert task is not None
        async with asyncio.timeout(2):
            await task
    finally:
        await _cancel(task)

    assert isinstance(results[0], RuntimeError)
    assert results[1] is None
    assert at_return == [2], probe.log
    assert probe.passes == 3, probe.log
    assert resolver._pending_refresh is False


@pytest.mark.asyncio
async def test_second_waiter_runs_its_pass_when_the_first_one_fails() -> None:
    """T2p: three setups; the first waiter's pass raises.

    The holder's pass started before both requests, so it does not count for
    them. The second waiter must run its own pass instead of returning on the
    holder's success.
    """
    probe = _Probe(fail_on=2)
    resolver = _probe_resolver(probe, _hass_with(_lazy))
    outcome: list[str] = []

    async def _setup(name: str) -> None:
        try:
            await resolver.async_refresh(wait=True)
        except RuntimeError:
            outcome.append(f"raised:{name}")
            return
        outcome.append(f"return:{name}")
        probe.log.append(f"return:{name}")

    holder = asyncio.ensure_future(_setup("H"))
    await _until(lambda: probe.log == ["refresh_start:1"])
    first = asyncio.ensure_future(_setup("W1"))
    await _until(lambda: resolver._pending_refresh)
    second = asyncio.ensure_future(_setup("W2"))
    # W1 and W2 both queue for the lock the holder keeps.
    await _until(lambda: len(resolver._refresh_lock._waiters or ()) == 2)
    probe.release.set()
    async with asyncio.timeout(2):
        await asyncio.gather(holder, first, second)
    task = _drain_task(resolver)
    if task is not None:
        async with asyncio.timeout(2):
            await task

    assert sorted(outcome) == ["raised:W1", "return:H", "return:W2"]
    assert "refresh_end:3" in probe.log, probe.log
    assert probe.log.index("return:W2") > probe.log.index("refresh_end:3")


@pytest.mark.asyncio
async def test_caller_in_the_release_tick_returns_after_a_later_pass() -> None:
    """T2q: a third ``wait=True`` call right after the holder returned.

    In that tick the lock reads free while the woken waiter and the eagerly
    started task still queue for it. The call must not end up behind a task
    that drains without bound; it returns once a pass that started after it
    has finished.
    """
    probe = _Probe(follow_ups=10**9)
    resolver = _probe_resolver(probe, _hass_with(_eager))
    order: list[str] = []

    async def _holder_then_third() -> None:
        await resolver.async_refresh(wait=True)
        order.append("return:H")
        # Same tick: no await between the holder's return and this call.
        started_before = probe.passes
        await resolver.async_refresh(wait=True)
        order.append(f"return:X after {probe.passes - started_before} passes")

    holder = asyncio.ensure_future(_holder_then_third())
    await _until(lambda: probe.log == ["refresh_start:1"])
    waiter = asyncio.ensure_future(resolver.async_refresh(wait=True))
    await _until(lambda: resolver._pending_refresh)
    probe.release.set()
    try:
        async with asyncio.timeout(2):
            await asyncio.gather(holder, waiter)
        finished = list(order)
    finally:
        await _cancel(_drain_task(resolver))
        holder.cancel()
        waiter.cancel()

    assert finished[0] == "return:H"
    assert finished[1].startswith("return:X after "), finished


@pytest.mark.asyncio
async def test_refresh_cache_after_stop_builds_nothing() -> None:
    """T2r: a pass that starts after stop() skips the build entirely."""
    called: list[str] = []

    class _Resolver(GoogleFindMyEIDResolver):
        __slots__ = ()

        async def _collect_device_secrets(self) -> list[Any]:
            called.append("collect")
            return []

    async def _executor(func: Callable[..., Any], *args: Any) -> Any:
        called.append("executor")
        return "signature", ({b"x": []}, {b"x": {}}, None, [])

    resolver = _build_resolver()
    resolver.__class__ = _Resolver
    resolver.hass = SimpleNamespace(async_add_executor_job=_executor)
    resolver.stop()

    await resolver._refresh_cache()

    assert called == []
    assert resolver._lookup == {}


@pytest.mark.asyncio
async def test_waiter_skips_a_pass_the_holder_already_ran() -> None:
    """T2s: a holder without ``wait`` runs the waiter's pass; no third one.

    The holder drains every requested pass itself, so the pass it starts
    after the waiter's request counts for the waiter.
    """
    probe = _Probe()
    resolver = _probe_resolver(probe, _hass_with(_lazy))

    holder = asyncio.ensure_future(resolver.async_refresh())
    await _until(lambda: probe.log == ["refresh_start:1"])
    waiter = asyncio.ensure_future(resolver.async_refresh(wait=True))
    await _until(lambda: resolver._pending_refresh)
    probe.release.set()
    async with asyncio.timeout(2):
        await asyncio.gather(holder, waiter)

    assert probe.log == [
        "refresh_start:1",
        "refresh_end:1",
        "refresh_start:2",
        "refresh_end:2",
    ]
    assert _drain_task(resolver) is None


@pytest.mark.asyncio
async def test_limit_expiring_in_the_release_tick_leaves_no_stranded_request(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """T5a: the wait limit expires in the tick in which the holder releases.

    A holder without ``wait`` runs its last pass and releases the lock; in the
    same loop iteration the waiter's limit fires. The waiter returns through
    the limit branch while nobody holds the lock any more, so it must hand its
    request to the background task itself; otherwise the request stands with
    nobody to run it, and the resolve path reads it as "refresh on its way".

    No sleep and no wall clock: the last pass shifts the loop clock past the
    limit and yields once. In the next iteration the event loop runs the
    callbacks that were ready before the timers that became due in it, so the
    rest of the pass and the release run first and the limit fires right
    after them.
    """
    monkeypatch.setattr(eid_resolver_module, "_REFRESH_WAIT_LIMIT_S", 10.0)
    loop = asyncio.get_running_loop()
    real_time = loop.time
    shift = [0.0]
    monkeypatch.setattr(loop, "time", lambda: real_time() + shift[0])
    caplog.set_level(logging.DEBUG, logger=eid_resolver_module.__name__)
    passes: list[int] = []
    gate = asyncio.Event()

    class _ReleaseTickResolver(GoogleFindMyEIDResolver):
        __slots__ = ()

        async def _refresh_cache(self) -> None:
            passes.append(len(passes) + 1)
            if len(passes) == 1:
                await gate.wait()
            elif len(passes) == 2:
                shift[0] += 11.0
                await asyncio.sleep(0)
            self._lookup = {b"x": []}

        def _purge_uwt_state(self) -> None:
            return None

    resolver = _build_resolver()
    resolver.__class__ = _ReleaseTickResolver
    resolver._lookup = {}
    resolver._refresh_generation = 0
    del resolver.hass
    passes_at_waiter_return: list[int] = []

    async def _waiter() -> None:
        await resolver.async_refresh(wait=True)
        passes_at_waiter_return.append(len(passes))

    holder = asyncio.ensure_future(resolver.async_refresh())
    await _until(lambda: passes == [1])
    waiter = asyncio.ensure_future(_waiter())
    await _until(lambda: resolver._pending_refresh)
    gate.set()
    try:
        async with asyncio.timeout(30):
            await asyncio.gather(holder, waiter)
        limit_hit = "still running at the wait limit" in caplog.text
        drain = _drain_task(resolver)
        if drain is not None:
            async with asyncio.timeout(30):
                await drain
    finally:
        await _cancel(_drain_task(resolver))

    # Positive control: the waiter left through the limit, before any own pass.
    assert limit_hit, caplog.text
    assert passes_at_waiter_return == [2]
    assert drain is not None, "request left with no holder and no task"
    assert passes == [1, 2, 3]
    assert resolver._pending_refresh is False
