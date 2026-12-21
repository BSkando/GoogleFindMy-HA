# tests/helpers/eid_build.py
"""Real resolver with a fixed clock and fixed identities, for EID cache builds.

``__init__`` of the resolver schedules timers and storage; these builds need
neither, so the resolver is made with ``__new__`` like in the other tests.
"""

from __future__ import annotations

import asyncio
import hashlib
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

import custom_components.googlefindmy.eid_resolver as resolver_module
from custom_components.googlefindmy.coordinator import DeviceIdentity
from custom_components.googlefindmy.eid_resolver import (
    EIDGenerationLock,
    GoogleFindMyEIDResolver,
)
from custom_components.googlefindmy.FMDNCrypto.eid_generator import (
    ROTATION_PERIOD,
    EidVariant,
)

#: Start of the simulated clock.
T0 = 1_797_310_000
DAY = 86_400


def drop_task(coro: Any, *_args: Any, **_kwargs: Any) -> None:
    """Stand in for ``hass.async_create_task``; nothing runs later."""
    coro.close()


def complete(coro: Any) -> Any:
    """Run a coroutine that never waits, without an event loop.

    With ``run_inline`` a refresh has nothing to wait for. A state machine of
    Hypothesis is synchronous and must not bring a loop of its own.
    """
    try:
        coro.send(None)
    except StopIteration as done:
        return done.value
    coro.close()
    raise AssertionError("the coroutine waited for something")


async def run_inline(func: Any, *args: Any) -> Any:
    """Stand in for ``hass.async_add_executor_job``."""
    return func(*args)


def key(number: int) -> bytes:
    """Return a fixed 32-byte identity key."""
    return hashlib.sha256(b"eid-build-%d" % number).digest()


def tracker(
    name: str,
    number: int,
    *,
    pair_date: int,
    secrets_creation_date: int | None = None,
    entry: str = "entry-a",
    model: str | None = None,
    components: int | None = None,
) -> DeviceIdentity:
    """Return the identity of one tracker."""
    return DeviceIdentity(
        registry_id=name,
        canonical_id=f"canonical-{name}",
        identity_key=key(number),
        encrypted_identity_key=None,
        owner_key_version=None,
        device_type=None,
        config_entry_id=entry,
        fast_pair_model_id=model,
        pair_date=pair_date,
        secrets_creation_date=secrets_creation_date,
        trackable_components=components,
    )


def lock(
    name: str, *, created_at: int, rotation_timestamp: int, basis: str = "pair_date"
) -> EIDGenerationLock:
    """Return the lock of a tracker that was heard at ``created_at``."""
    return EIDGenerationLock(
        device_id=name,
        canonical_id=f"canonical-{name}",
        variant=EidVariant.LEGACY_SECP160R1_X20_BE.value,
        advertisement_reversed=False,
        eid_length=20,
        rotation_timestamp=rotation_timestamp,
        time_basis=basis,
        created_at=created_at,
    )


@dataclass
class BuildBench:
    """One resolver, the identities it sees and the shared clock."""

    clock: list[int]
    identities: list[DeviceIdentity] = field(default_factory=list)
    resolver: GoogleFindMyEIDResolver = field(init=False)

    def __post_init__(self) -> None:
        resolver = GoogleFindMyEIDResolver.__new__(GoogleFindMyEIDResolver)
        resolver.hass = SimpleNamespace(
            async_create_task=drop_task,
            async_add_executor_job=run_inline,
            data={},
        )

        async def _noop(_payload: object = None) -> None:
            return None

        resolver._store = SimpleNamespace(async_load=_noop, async_save=_noop)
        resolver._lookup = {}
        resolver._lookup_metadata = {}
        resolver._unsub_interval = None
        resolver._unsub_alignment = None
        resolver._refresh_lock = asyncio.Lock()
        resolver._pending_refresh = False
        resolver._load_task = None
        resolver._ensure_cache_defaults()
        self.resolver = resolver

    async def refresh(self) -> None:
        """Run one refresh at the current time of the clock."""
        _IDENTITIES[id(self.resolver)] = self.identities
        await self.resolver._refresh_cache()

    async def full_build(self) -> None:
        """Run one refresh that cannot reuse anything but the memos."""
        self.resolver._last_build_signature = None
        if hasattr(self.resolver, "_build_state"):
            self.resolver._build_state = None
        await self.refresh()

    def tables(self) -> tuple[dict[bytes, Any], dict[bytes, dict[str, Any]]]:
        """Return the published lookup and metadata."""
        return self.resolver._lookup, self.resolver._lookup_metadata


_IDENTITIES: dict[int, list[DeviceIdentity]] = {}


def install_clock(monkeypatch: pytest.MonkeyPatch, start: int = T0) -> list[int]:
    """Freeze the wall clock of the resolver; set ``clock[0]`` to move it."""
    clock = [start]

    async def _collect(self: GoogleFindMyEIDResolver) -> list[DeviceIdentity]:
        return list(_IDENTITIES[id(self)])

    monkeypatch.setattr(resolver_module.time, "time", lambda: float(clock[0]))
    monkeypatch.setattr(
        resolver_module.dt_util,
        "now",
        lambda *_: datetime.fromtimestamp(clock[0], UTC),
    )
    monkeypatch.setattr(GoogleFindMyEIDResolver, "_collect_device_secrets", _collect)
    return clock


def seconds_to_roll(identity: DeviceIdentity, now: int) -> int:
    """Return the seconds until the ``pair_date`` window of a tracker rolls."""
    assert identity.pair_date is not None
    return ROTATION_PERIOD - (now - identity.pair_date) % ROTATION_PERIOD
