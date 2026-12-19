# tests/test_eid_resolver_skip_guard.py
"""Skip-guard gate for the resolver's expensive build phase (AP-B1).

The build phase of ``GoogleFindMyEIDResolver._refresh_cache`` (constructing a
``CacheBuilder``, fanning out work items into windows/variants, and calling
``builder.finalize()``) is pure with respect to a deterministic signature over
the active devices. AP-B1 adds a skip guard that recomputes that signature on
every refresh and bypasses the build phase when it is unchanged, while keeping
the cheap mandatory side effects (lock purging, identity caching,
secret collection) running on every trigger.

These tests pin three contracts:

* **Skip on unchanged input** -- a second ``_refresh_cache`` over an identical
  device set and frozen clock does not call ``builder.finalize`` again, leaves
  ``self._lookup`` content-identical, yet still runs ``_purge_stale_locks``.
* **Work-item sensitivity** -- mutating any signature-relevant work-item field
  (here ``key_bytes``) forces a rebuild (no skip).
* **Rotation-window sensitivity** -- advancing the clock across a 1024 s window
  forces a rebuild. The 900 s and 3600 s phone windows are not in the table:
  ``_heuristic_resolve`` derives them from the clock when an advertisement
  arrives. Their rollovers therefore need no rebuild, and the tests show both
  that the kept table is the one a rebuild would give and that a phone is
  still found.

The byte-exact correctness of the cached EIDs is enforced separately by
``tests/test_eid_resolver_characterization.py``; here we only prove the
skip/rebuild decision logic.
"""

from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace

import pytest

from custom_components.googlefindmy import eid_resolver as resolver_mod
from custom_components.googlefindmy.coordinator import DeviceIdentity
from custom_components.googlefindmy.eid_resolver import (
    GoogleFindMyEIDResolver,
    WindowCandidate,
    WindowSpec,
)
from custom_components.googlefindmy.FMDNCrypto.eid_generator import (
    ROTATION_PERIOD,
    ROTATION_PERIOD_900,
    ROTATION_PERIOD_3600,
    EidVariant,
    HeuristicBasis,
    generate_heuristic_eid,
)

from .helpers.eid_build import (
    DAY,
    T0,
    BuildBench,
    install_clock,
    seconds_to_roll,
    tracker,
)


def test_signature_folds_realized_window_timestamps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The signature replays ``_compute_time_windows`` and folds its content.

    Variant B (correctness by construction): the skipped crypto consumes only
    the realized window/variant specs, so the signature must change iff that
    spec set changes. Here we hold the work item and clock fixed but inject one
    extra realized window via ``_compute_time_windows``; the digest must move,
    proving the windows -- not a ``now_unix // period`` formula -- drive the key.
    """

    resolver = _build_refreshable_resolver()
    monkeypatch.setattr(
        "custom_components.googlefindmy.eid_resolver.ENABLE_ABSOLUTE_UNIX_BASIS",
        True,
    )
    params = resolver._build_rotation_params()
    items = resolver._collect_work_items([_identity()], now_unix=1024)

    baseline = resolver._build_signature(items, now_unix=1024, params=params)

    real_windows = GoogleFindMyEIDResolver._compute_time_windows

    def _extra_window(self: GoogleFindMyEIDResolver, work_item, *, now_unix, params):  # type: ignore[no-untyped-def]
        windows, invalid_hint = real_windows(
            self, work_item, now_unix=now_unix, params=params
        )
        extra = WindowSpec(
            time_basis="synthetic",
            candidate_value=now_unix,
            windows=(
                WindowCandidate(
                    timestamp=now_unix + params.rotation_period,
                    semantic_offset=params.rotation_period,
                    time_basis="synthetic",
                    candidate_value=now_unix,
                ),
            ),
        )
        return [*windows, extra], invalid_hint

    monkeypatch.setattr(GoogleFindMyEIDResolver, "_compute_time_windows", _extra_window)
    with_extra = resolver._build_signature(items, now_unix=1024, params=params)

    assert baseline != with_extra


def _close_coro(coro: object, name: object = None) -> None:
    """Close a coroutine to avoid RuntimeWarning in the test context."""

    if hasattr(coro, "close"):
        coro.close()


async def _run_in_executor(func: object, *args: object) -> object:
    """Synchronous stand-in for ``hass.async_add_executor_job`` (AP-C).

    Runs the offloaded build inline so the skip/rebuild assertions keep
    exercising the same build surface; the dedicated executor-offload suite
    pins the genuine worker-thread behavior.
    """

    return func(*args)  # type: ignore[operator]


def _fake_hass() -> SimpleNamespace:
    """Return a lightweight hass stand-in that closes scheduled coroutines."""

    return SimpleNamespace(
        async_create_task=_close_coro,
        async_create_background_task=_close_coro,
        async_add_executor_job=_run_in_executor,
        data={},
    )


def _build_refreshable_resolver() -> GoogleFindMyEIDResolver:
    """Construct a resolver wired enough to run ``_refresh_cache`` end to end.

    Mirrors the helper in ``tests/test_eid_resolver_memoization.py`` so both
    performance levers exercise the same build-loop surface.
    """

    resolver = GoogleFindMyEIDResolver.__new__(GoogleFindMyEIDResolver)
    resolver.hass = _fake_hass()
    resolver._ensure_cache_defaults()
    resolver._lookup = {}
    resolver._lookup_metadata = {}
    resolver._locks = {}

    async def _async_noop(payload: object = None) -> None:
        return None

    resolver._store = SimpleNamespace(async_load=lambda: None, async_save=_async_noop)
    resolver._unsub_interval = None
    resolver._unsub_alignment = None
    resolver._refresh_lock = asyncio.Lock()
    resolver._pending_refresh = False
    resolver._load_task = None
    return resolver


def _identity(*, identity_key: bytes = b"\xaa" * 32) -> DeviceIdentity:
    """Return a minimal active identity for build-loop coverage."""

    return DeviceIdentity(
        registry_id="registry-id",
        canonical_id="canonical-id",
        identity_key=identity_key,
        encrypted_identity_key=None,
        owner_key_version=None,
        device_type=None,
        config_entry_id="entry-id",
        fast_pair_model_id=None,
    )


def _install_common_patches(
    monkeypatch: pytest.MonkeyPatch,
    *,
    identities: list[DeviceIdentity],
) -> dict[str, int]:
    """Patch collection seams and a finalize counter; return the counter dict."""

    finalize_calls = {"count": 0}
    real_finalize = resolver_mod.CacheBuilder.finalize

    def _counting_finalize(self: resolver_mod.CacheBuilder):  # type: ignore[no-untyped-def]
        finalize_calls["count"] += 1
        return real_finalize(self)

    monkeypatch.setattr(resolver_mod.CacheBuilder, "finalize", _counting_finalize)

    async def _collect(_self: GoogleFindMyEIDResolver) -> list[DeviceIdentity]:
        return list(identities)

    monkeypatch.setattr(GoogleFindMyEIDResolver, "_collect_device_secrets", _collect)
    monkeypatch.setattr(
        GoogleFindMyEIDResolver,
        "_normalize_identities",
        lambda self, identities, cache=None: identities,
    )
    monkeypatch.setattr(
        "custom_components.googlefindmy.eid_resolver.ENABLE_ABSOLUTE_UNIX_BASIS",
        True,
    )
    return finalize_calls


@pytest.mark.asyncio
async def test_second_refresh_skips_build_but_still_purges(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unchanged input set: second refresh skips finalize, still purges locks."""

    resolver = _build_refreshable_resolver()
    finalize_calls = _install_common_patches(monkeypatch, identities=[_identity()])

    purge_calls = {"count": 0}
    real_purge = GoogleFindMyEIDResolver._purge_stale_locks

    def _counting_purge(self: GoogleFindMyEIDResolver, *, now: int) -> None:
        purge_calls["count"] += 1
        real_purge(self, now=now)

    monkeypatch.setattr(GoogleFindMyEIDResolver, "_purge_stale_locks", _counting_purge)
    monkeypatch.setattr(time, "time", lambda: 1024.0)

    # Pass one must do the real build.
    await resolver._refresh_cache()
    assert finalize_calls["count"] == 1
    assert resolver._lookup  # sanity: produced EIDs
    lookup_after_first = dict(resolver._lookup)

    # Pass two over identical input and frozen clock skips the build phase ...
    await resolver._refresh_cache()
    assert finalize_calls["count"] == 1  # no second finalize
    # ... but keeps the lookup content-identical ...
    assert resolver._lookup == lookup_after_first
    # ... and still runs the mandatory side effect on every trigger.
    assert purge_calls["count"] == 2


@pytest.mark.asyncio
async def test_work_item_field_change_forces_rebuild(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Changing a signature-relevant work-item field (key_bytes) forces rebuild."""

    resolver = _build_refreshable_resolver()
    # Two-element holder so the second collect returns a different key.
    state = {"identities": [_identity(identity_key=b"\xaa" * 32)]}
    finalize_calls = {"count": 0}
    real_finalize = resolver_mod.CacheBuilder.finalize

    def _counting_finalize(self: resolver_mod.CacheBuilder):  # type: ignore[no-untyped-def]
        finalize_calls["count"] += 1
        return real_finalize(self)

    monkeypatch.setattr(resolver_mod.CacheBuilder, "finalize", _counting_finalize)

    async def _collect(_self: GoogleFindMyEIDResolver) -> list[DeviceIdentity]:
        return list(state["identities"])

    monkeypatch.setattr(GoogleFindMyEIDResolver, "_collect_device_secrets", _collect)
    monkeypatch.setattr(
        GoogleFindMyEIDResolver,
        "_normalize_identities",
        lambda self, identities, cache=None: identities,
    )
    monkeypatch.setattr(
        "custom_components.googlefindmy.eid_resolver.ENABLE_ABSOLUTE_UNIX_BASIS",
        True,
    )
    monkeypatch.setattr(time, "time", lambda: 1024.0)

    await resolver._refresh_cache()
    assert finalize_calls["count"] == 1

    # Mutate the key material -> different work-item signature -> rebuild.
    state["identities"] = [_identity(identity_key=b"\xbb" * 32)]
    await resolver._refresh_cache()
    assert finalize_calls["count"] == 2


@pytest.mark.asyncio
async def test_anchor_change_forces_rebuild(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Changing the window anchor (pair_date) forces a rebuild.

    ``pair_date`` is not one of the plan's five core work-item fields, but it
    drives the relative-window anchor in ``_compute_relative_windows`` and thus
    the build output. The signature folds it in so the skip stays
    correctness-preserving (no stale lookup table). This pins that extension.
    """

    resolver = _build_refreshable_resolver()
    state = {"identities": [_identity()]}
    finalize_calls = {"count": 0}
    real_finalize = resolver_mod.CacheBuilder.finalize

    def _counting_finalize(self: resolver_mod.CacheBuilder):  # type: ignore[no-untyped-def]
        finalize_calls["count"] += 1
        return real_finalize(self)

    monkeypatch.setattr(resolver_mod.CacheBuilder, "finalize", _counting_finalize)

    async def _collect(_self: GoogleFindMyEIDResolver) -> list[DeviceIdentity]:
        return list(state["identities"])

    monkeypatch.setattr(GoogleFindMyEIDResolver, "_collect_device_secrets", _collect)
    monkeypatch.setattr(
        GoogleFindMyEIDResolver,
        "_normalize_identities",
        lambda self, identities, cache=None: identities,
    )
    monkeypatch.setattr(
        "custom_components.googlefindmy.eid_resolver.ENABLE_ABSOLUTE_UNIX_BASIS",
        True,
    )
    monkeypatch.setattr(time, "time", lambda: 1024.0)

    await resolver._refresh_cache()
    assert finalize_calls["count"] == 1

    # Re-provision with a different pairing anchor -> rebuild required.
    state["identities"] = [
        DeviceIdentity(
            registry_id="registry-id",
            canonical_id="canonical-id",
            identity_key=b"\xaa" * 32,
            encrypted_identity_key=None,
            owner_key_version=None,
            device_type=None,
            config_entry_id="entry-id",
            fast_pair_model_id=None,
            pair_date=999,
        )
    ]
    await resolver._refresh_cache()
    assert finalize_calls["count"] == 2


@pytest.mark.parametrize(
    ("period", "label"),
    [
        (ROTATION_PERIOD, "1024s"),
        (ROTATION_PERIOD_900, "900s"),
        (ROTATION_PERIOD_3600, "3600s"),
    ],
)
@pytest.mark.asyncio
async def test_rotation_window_rollover_leaves_nothing_stale(
    monkeypatch: pytest.MonkeyPatch,
    period: int,
    label: str,
) -> None:
    """No rollover of any of the three periods leaves a tracker unresolvable.

    A 1024 s rollover moves the windows of the table and forces a rebuild. A
    900 s or 3600 s rollover alone does not: the table holds no such window, so
    it must equal a fresh build, and the phone heuristic must find the EID of
    the new window without a rebuild.

    ``ROTATION_PERIOD_3600`` is a multiple of ``ROTATION_PERIOD_900``, so a
    3600 s rollover always comes with a 900 s rollover; neither may coincide
    with a 1024 s one here, or the rebuild would hide what is tested.
    """

    identity = _identity()
    resolver = _build_refreshable_resolver()
    finalize_calls = _install_common_patches(monkeypatch, identities=[identity])

    def _flips(base: int, checked: int) -> bool:
        return base // checked != (base + 1) // checked

    base = next(
        candidate
        for candidate in range(1_000_000, 1_000_000 + 8 * ROTATION_PERIOD_3600)
        if _flips(candidate, period)
        and (period == ROTATION_PERIOD or not _flips(candidate, ROTATION_PERIOD))
    )

    monkeypatch.setattr(time, "time", lambda: float(base))
    await resolver._refresh_cache()
    assert finalize_calls["count"] == 1

    monkeypatch.setattr(time, "time", lambda: float(base + 1))
    await resolver._refresh_cache()
    if period == ROTATION_PERIOD:
        assert finalize_calls["count"] == 2, f"{label} rollover kept a stale table"
        return
    assert finalize_calls["count"] == 1, f"{label} rollover rebuilt for nothing"

    fresh = _build_refreshable_resolver()
    await fresh._refresh_cache()
    assert resolver._lookup == fresh._lookup
    assert resolver._lookup_metadata == fresh._lookup_metadata

    assert identity.identity_key is not None
    (phone, *_) = generate_heuristic_eid(
        identity.identity_key,
        base + 1,
        rotation_period=period,
        basis=HeuristicBasis.ABSOLUTE,
        variant=EidVariant.LEGACY_SECP160R1_X20_BE,
        drift_offsets=(0,),
    )
    assert phone.eid_bytes not in resolver._lookup
    match = resolver._heuristic_resolve([phone.eid_bytes], now_unix=base + 1)
    assert match is not None
    assert match.device_id == identity.registry_id


def _lock_identity() -> DeviceIdentity:
    """Return an identity that resolves through the lock-tracking window path."""

    return DeviceIdentity(
        registry_id="registry-id",
        canonical_id="canonical-id",
        identity_key=b"\xaa" * 32,
        encrypted_identity_key=None,
        owner_key_version=None,
        device_type=None,
        config_entry_id="entry-id",
        fast_pair_model_id=None,
    )


def _install_lock(resolver: GoogleFindMyEIDResolver, *, created_at: int) -> None:
    """Register a non-legacy lock so ``_compute_lock_windows`` produces windows.

    ``rotation_timestamp=0`` is a valid (non-``None``) counter, so the lock is
    kept rather than discarded as legacy; ``created_at`` is phase-offset from the
    rotation period so the lock-tracking index ``(now - created_at) // period``
    rolls at a different ``now`` than the absolute ``now // period`` counter.
    """

    resolver._locks["registry-id"] = resolver_mod.EIDGenerationLock(
        device_id="registry-id",
        canonical_id="canonical-id",
        variant=resolver_mod.EidVariant.LEGACY_SECP160R1_X20_BE.value,
        advertisement_reversed=False,
        eid_length=20,
        rotation_timestamp=0,
        frame_type=None,
        time_basis="lock_tracking",
        created_at=created_at,
    )
    # Keep the lock confirmed at both clock points so ``_purge_stale_locks`` does
    # not drop it between the two refreshes.
    resolver._last_lock_confirmation["registry-id"] = created_at


@pytest.mark.asyncio
async def test_phase_offset_lock_window_drift_forces_rebuild(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Regression: a phase-offset lock must rebuild when a drift window appears.

    Repro of the AP-B1 skip-guard correctness defect. With ``created_at=500`` and
    period 1024, the lock-tracking window set is ``{0, 1024, 2048}`` at
    ``now=1100`` but ``{0, 1024, 2048, 3072}`` at ``now=1524`` -- a genuine extra
    drift window. Both clocks share ``now // 1024 == 1``, so the old
    absolute-counter signature was identical and wrongly skipped the rebuild,
    serving a stale lookup missing the 3072 window. The Variant B signature folds
    the realized lock windows, so the spec change forces a rebuild here.
    """

    resolver = _build_refreshable_resolver()
    _install_lock(resolver, created_at=500)
    finalize_calls = _install_common_patches(monkeypatch, identities=[_lock_identity()])
    # Re-arm the confirmation timestamp on every purge so the lock survives.
    monkeypatch.setattr(
        GoogleFindMyEIDResolver,
        "_purge_stale_locks",
        lambda self, *, now: None,
    )

    monkeypatch.setattr(time, "time", lambda: 1100.0)
    await resolver._refresh_cache()
    assert finalize_calls["count"] == 1

    monkeypatch.setattr(time, "time", lambda: 1524.0)
    await resolver._refresh_cache()
    assert finalize_calls["count"] == 2, (
        "phase-offset lock drift window did not force a rebuild"
    )


@pytest.mark.asyncio
async def test_phase_offset_relative_window_drift_forces_rebuild(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Regression: a phase-offset pairing anchor must rebuild on window drift.

    Repro of the AP-B1 skip-guard correctness defect on the relative path. With
    ``pair_date=500`` the relative window set grows from ``...6144`` at
    ``now=1100`` to ``...7168`` at ``now=1524``. Both clocks share
    ``now // 1024 == 1``, so the old absolute-counter signature was identical and
    wrongly skipped the rebuild. The Variant B signature folds the realized
    relative windows, so the extra window forces a rebuild.
    """

    resolver = _build_refreshable_resolver()
    identity = DeviceIdentity(
        registry_id="registry-id",
        canonical_id="canonical-id",
        identity_key=b"\xaa" * 32,
        encrypted_identity_key=None,
        owner_key_version=None,
        device_type=None,
        config_entry_id="entry-id",
        fast_pair_model_id=None,
        pair_date=500,
    )
    finalize_calls = _install_common_patches(monkeypatch, identities=[identity])

    monkeypatch.setattr(time, "time", lambda: 1100.0)
    await resolver._refresh_cache()
    assert finalize_calls["count"] == 1

    monkeypatch.setattr(time, "time", lambda: 1524.0)
    await resolver._refresh_cache()
    assert finalize_calls["count"] == 2, (
        "phase-offset relative drift window did not force a rebuild"
    )


@pytest.mark.asyncio
async def test_mutation_old_absolute_counter_signature_misses_drift(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mutation guard: the pre-fix absolute-counter signature would not rebuild.

    Pins that the new regression tests above genuinely catch the defect rather
    than passing trivially. We rebuild the *old* signature logic (the per-period
    ``now // period`` counters plus the static work-item fields, with no realized
    windows) and assert it is byte-identical across ``now=1100`` and
    ``now=1524`` for the phase-offset lock case -- i.e. the old guard would have
    skipped the rebuild and served the stale lookup.
    """

    resolver = _build_refreshable_resolver()
    monkeypatch.setattr(
        "custom_components.googlefindmy.eid_resolver.ENABLE_ABSOLUTE_UNIX_BASIS",
        True,
    )
    _install_lock(resolver, created_at=500)

    def _legacy_signature(work_items: list, *, now_unix: int) -> str:
        import hashlib

        hasher = hashlib.blake2b(digest_size=32)
        for period in sorted(
            (ROTATION_PERIOD, ROTATION_PERIOD_900, ROTATION_PERIOD_3600)
        ):
            hasher.update(b"P")
            hasher.update(f"{period}:{now_unix // period}".encode())
        for item in sorted(
            (i.registry_id, i.key_bytes.hex(), str(i.rotation_ts)) for i in work_items
        ):
            hasher.update(b"W")
            for field_value in item:
                hasher.update(field_value.encode())
                hasher.update(b"\x00")
        return hasher.hexdigest()

    items_1100 = resolver._collect_work_items([_lock_identity()], now_unix=1100)
    items_1524 = resolver._collect_work_items([_lock_identity()], now_unix=1524)

    legacy_1100 = _legacy_signature(items_1100, now_unix=1100)
    legacy_1524 = _legacy_signature(items_1524, now_unix=1524)
    # The old logic could not tell the two clocks apart: it would have skipped.
    assert legacy_1100 == legacy_1524

    params = resolver._build_rotation_params()
    fixed_1100 = resolver._build_signature(items_1100, now_unix=1100, params=params)
    fixed_1524 = resolver._build_signature(items_1524, now_unix=1524, params=params)
    # The Variant B signature does tell them apart: it rebuilds.
    assert fixed_1100 != fixed_1524


# An unlocked tracker whose two anchors differ by a whole number of periods,
# so both bases roll in the same second.
_UNLOCKED = tracker(
    "unlocked",
    11,
    pair_date=T0 - 40 * DAY - 300,
    secrets_creation_date=T0 - 40 * DAY - 300 + 5 * ROTATION_PERIOD,
)


@pytest.mark.asyncio
async def test_unlocked_signature_stable_between_window_rolls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The signature moves with the windows, not with every second."""
    bench = BuildBench(install_clock(monkeypatch), [_UNLOCKED])
    resolver = bench.resolver
    params = resolver._build_rotation_params()

    def signature(now: int) -> str:
        items = resolver._collect_work_items([_UNLOCKED], now_unix=now)
        return resolver._build_signature(items, now_unix=now, params=params)

    roll = seconds_to_roll(_UNLOCKED, T0)
    before = {signature(T0 + second) for second in range(roll)}
    assert before == {signature(T0)}
    assert signature(T0 + roll) not in before


@pytest.mark.asyncio
async def test_relative_time_offset_is_period_multiple(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Offsets count whole rotation periods from the current window."""
    bench = BuildBench(install_clock(monkeypatch), [_UNLOCKED])
    await bench.refresh()
    lookup, metadata = bench.tables()
    offsets = {match.time_offset for matches in lookup.values() for match in matches}
    assert 0 in offsets
    assert len(offsets) > 1
    assert {offset % ROTATION_PERIOD for offset in offsets} == {0}
    assert all(
        lookup[eid][0].time_offset == metadata[eid]["time_offset"] for eid in lookup
    )


@pytest.mark.asyncio
async def test_refresh_one_second_later_skips_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refresh inside the same window keeps the published table."""
    clock = install_clock(monkeypatch)
    bench = BuildBench(clock, [_UNLOCKED])
    await bench.refresh()
    table, _ = bench.tables()
    clock[0] += 1
    await bench.refresh()
    assert bench.tables()[0] is table


@pytest.mark.parametrize("basis", ["pair_date", "secrets_creation_date"])
@pytest.mark.parametrize("periods", [-1, 0, 2])
@pytest.mark.asyncio
async def test_learned_offset_recentres_the_window_that_was_heard(
    monkeypatch: pytest.MonkeyPatch, basis: str, periods: int
) -> None:
    """The offset learned from a hit makes the heard window the current one."""
    clock = install_clock(monkeypatch, T0 + 5)
    bench = BuildBench(clock, [_UNLOCKED])
    resolver = bench.resolver
    params = resolver._build_rotation_params()
    anchor = getattr(_UNLOCKED, basis)
    counter = clock[0] - anchor
    heard = counter - counter % ROTATION_PERIOD + periods * ROTATION_PERIOD

    def windows() -> dict[int, int]:
        (item,) = resolver._collect_work_items([_UNLOCKED], now_unix=clock[0])
        specs, _ = resolver._compute_time_windows(
            item, now_unix=clock[0], params=params
        )
        return {
            window.timestamp: window.semantic_offset
            for spec in specs
            if spec.time_basis == basis
            for window in spec.windows
        }

    learned = windows()[heard]
    assert learned == periods * ROTATION_PERIOD
    resolver._known_offsets[("unlocked", basis)] = learned
    assert windows()[heard] == 0
