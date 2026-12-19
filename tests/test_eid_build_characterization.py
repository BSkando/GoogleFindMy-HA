# tests/test_eid_build_characterization.py
"""Golden digests of the EID lookup table over more than one rotation period.

Two digests per point in time keep a wanted change apart from a break:

* ``full`` covers every field of the table. It may change when the meaning of
  ``time_offset`` changes, and then only with a reason.
* ``projection`` leaves out ``time_offset`` and ``timestamp_basis`` (which basis
  wins depends on the offset). It must not change: the same EIDs, the same
  devices in the same order, the same variant, mask and fingerprint.

To get the literals again, print what ``_measure`` returns. A new ``projection``
value is right only if the trackers or points of the test changed, and then the
code before the change under test has to give the same value.
"""

from __future__ import annotations

import hashlib
from typing import Any

import pytest

import custom_components.googlefindmy.eid_resolver as resolver_module
from custom_components.googlefindmy.FMDNCrypto.eid_generator import ROTATION_PERIOD

from .helpers.eid_build import (
    DAY,
    T0,
    BuildBench,
    install_clock,
    lock,
    seconds_to_roll,
    tracker,
)

FAR = tracker(
    "far", 1, pair_date=T0 - 400 * DAY - 111, secrets_creation_date=T0 - 365 * DAY - 7
)
NEAR = tracker(
    "near", 2, pair_date=T0 - 30 * DAY - 500, secrets_creation_date=T0 - 30 * DAY - 90
)
SHARED_A = tracker("shared-a", 3, pair_date=T0 - 50 * DAY - 300)
SHARED_B = tracker("shared-b", 3, pair_date=T0 - 50 * DAY - 300, entry="entry-b")
LOCKED = tracker("locked", 4, pair_date=T0 - 60 * DAY - 800)
STATIC = tracker("static", 5, pair_date=T0 - 70 * DAY - 640, model="003200")
SAME = tracker(
    "same", 6, pair_date=T0 - 80 * DAY - 50, secrets_creation_date=T0 - 80 * DAY - 50
)
BUDS = tracker("buds", 7, pair_date=T0 - 90 * DAY - 400, components=3)
FLEET = [FAR, NEAR, SHARED_A, SHARED_B, LOCKED, STATIC, SAME, BUDS]


def _points() -> list[int]:
    """Return the points in time: around every roll and across one period."""
    points = {0, 1, ROTATION_PERIOD // 2, ROTATION_PERIOD + 1}
    for identity in FLEET:
        roll = seconds_to_roll(identity, T0)
        points |= {roll - 1, roll}
    return sorted(points)


def _digest(value: object) -> str:
    return hashlib.sha256(repr(value).encode()).hexdigest()[:16]


def digests(lookup: dict[bytes, Any], metadata: dict[bytes, dict[str, Any]]) -> Any:
    """Return the ``(full, projection)`` digests of a table."""
    full = []
    projection = []
    for eid in sorted(lookup):
        fields = dict(
            metadata[eid], timestamp_bases=sorted(metadata[eid]["timestamp_bases"])
        )
        full.append((eid, lookup[eid], sorted(fields.items())))
        del fields["time_offset"], fields["timestamp_basis"]
        matches = [
            (m.device_id, m.config_entry_id, m.canonical_id, m.is_reversed, m.component)
            for m in lookup[eid]
        ]
        projection.append((eid, matches, sorted(fields.items())))
    return _digest(full), _digest(projection)


GOLDEN: dict[str, dict[int, tuple[str, str]]] = {
    "relative": {
        0: ("67f0bd92dc663d7e", "edfb462631d38431"),
        1: ("67f0bd92dc663d7e", "edfb462631d38431"),
        127: ("78a408ad9613b746", "b3ab7ca75e22ceb8"),
        128: ("462da79dc6fa73db", "4e206dcc64b10671"),
        267: ("462da79dc6fa73db", "4e206dcc64b10671"),
        268: ("1c27b2163b90f6c9", "30ac31e23a6e1c18"),
        512: ("1c27b2163b90f6c9", "30ac31e23a6e1c18"),
        735: ("ca92515f40593f9a", "ac6ae41bf3013129"),
        736: ("c1b7ee040e942250", "2efb600ffba1c81b"),
        879: ("c1b7ee040e942250", "2efb600ffba1c81b"),
        880: ("0a1838f95a7d8812", "f17b3144d0b1ed61"),
        912: ("0a1838f95a7d8812", "f17b3144d0b1ed61"),
        913: ("201fbbc318880737", "67fc1dd5e41d988a"),
        973: ("0df2f3c6dce9a931", "eca9c765823cf515"),
        974: ("d686032ecf788d9e", "2c7335db566d7ed4"),
        979: ("d686032ecf788d9e", "2c7335db566d7ed4"),
        980: ("16360743aa6eb245", "94d816d2a419e07b"),
        1025: ("16360743aa6eb245", "94d816d2a419e07b"),
    },
    "unix": {
        0: ("8dee831212d2caf7", "1440ce65b6498a3f"),
        1: ("8dee831212d2caf7", "1440ce65b6498a3f"),
        127: ("74552fd090958253", "832fa21b6a4e2de6"),
        128: ("74552fd090958253", "832fa21b6a4e2de6"),
        267: ("74552fd090958253", "832fa21b6a4e2de6"),
        268: ("74552fd090958253", "832fa21b6a4e2de6"),
        512: ("c859eea2ce0e109f", "c7820e23c073a206"),
        735: ("c859eea2ce0e109f", "c7820e23c073a206"),
        736: ("c859eea2ce0e109f", "c7820e23c073a206"),
        879: ("c859eea2ce0e109f", "c7820e23c073a206"),
        880: ("c859eea2ce0e109f", "c7820e23c073a206"),
        912: ("c859eea2ce0e109f", "c7820e23c073a206"),
        913: ("14e6252b5d8051ab", "0d9a4f1368b760a0"),
        973: ("14e6252b5d8051ab", "0d9a4f1368b760a0"),
        974: ("14e6252b5d8051ab", "0d9a4f1368b760a0"),
        979: ("14e6252b5d8051ab", "0d9a4f1368b760a0"),
        980: ("db2d8e6af25596c2", "235680b341e2fb18"),
        1025: ("db2d8e6af25596c2", "235680b341e2fb18"),
    },
}


_MEASURED: dict[bool, dict[int, tuple[str, str]]] = {}


async def _measure(
    monkeypatch: pytest.MonkeyPatch, *, unix: bool
) -> dict[int, tuple[str, str]]:
    """Return the digests at every point; one run serves both tests."""
    if unix in _MEASURED:
        return _MEASURED[unix]
    monkeypatch.setattr(resolver_module, "ENABLE_ABSOLUTE_UNIX_BASIS", unix)
    clock = install_clock(monkeypatch)
    # The absolute basis adds many windows; three trackers show its effect.
    bench = BuildBench(clock, [FAR, SHARED_A, SHARED_B] if unix else list(FLEET))
    learned = T0 - 2 * ROTATION_PERIOD - 77
    assert LOCKED.pair_date is not None
    counter = learned - LOCKED.pair_date
    bench.resolver._locks["locked"] = lock(
        "locked",
        created_at=learned,
        rotation_timestamp=counter - counter % ROTATION_PERIOD,
    )
    bench.resolver._known_offsets[("locked", "pair_date")] = ROTATION_PERIOD
    found = {}
    for point in _points():
        clock[0] = T0 + point
        await bench.full_build()
        found[point] = digests(*bench.tables())
    _MEASURED[unix] = found
    return found


@pytest.mark.parametrize("bases", ["relative", "unix"])
@pytest.mark.asyncio
async def test_full(monkeypatch: pytest.MonkeyPatch, bases: str) -> None:
    """Every field of the table is as recorded."""
    found = await _measure(monkeypatch, unix=bases == "unix")
    assert {p: d[0] for p, d in found.items()} == {
        p: d[0] for p, d in GOLDEN[bases].items()
    }


@pytest.mark.parametrize("bases", ["relative", "unix"])
@pytest.mark.asyncio
async def test_projection(monkeypatch: pytest.MonkeyPatch, bases: str) -> None:
    """EIDs, devices, order and key material are as recorded."""
    found = await _measure(monkeypatch, unix=bases == "unix")
    assert {p: d[1] for p, d in found.items()} == {
        p: d[1] for p, d in GOLDEN[bases].items()
    }


def test_nothing_changes_between_two_window_rolls() -> None:
    """One second without a roll leaves the whole table as it is."""
    assert GOLDEN["relative"][0] == GOLDEN["relative"][1]
    assert GOLDEN["unix"][0] == GOLDEN["unix"][1]
