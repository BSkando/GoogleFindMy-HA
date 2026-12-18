# tests/test_eid_build_characterization.py
"""Golden digests of the EID lookup table over more than one rotation period.

Two digests per point in time keep a wanted change apart from a break:

* ``full`` covers every field of the table. It may change when the meaning of
  ``time_offset`` changes, and then only with a reason.
* ``projection`` leaves out ``time_offset`` and ``timestamp_basis`` (which basis
  wins depends on the offset). It must not change: the same EIDs, the same
  devices in the same order, the same variant, mask and fingerprint.

To get the literals again, empty ``GOLDEN`` and copy the dictionary from the
assertion message. ``projection`` values stay as they are.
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
        0: ("cd48d14c4da1e8af", "edfb462631d38431"),
        1: ("f90abc6d6a2fde4b", "edfb462631d38431"),
        127: ("7e5f8b1e35063496", "b3ab7ca75e22ceb8"),
        128: ("a87b9410aafdfbac", "4e206dcc64b10671"),
        267: ("827bb4c7ae83de6c", "4e206dcc64b10671"),
        268: ("05eda30399f637bb", "30ac31e23a6e1c18"),
        512: ("957fcb2cb7ee2d57", "30ac31e23a6e1c18"),
        735: ("f196c42babc01eca", "ac6ae41bf3013129"),
        736: ("7ba45d17a0be537b", "2efb600ffba1c81b"),
        879: ("0e3b7d76ef2ab894", "2efb600ffba1c81b"),
        880: ("ef967fa930af9a87", "f17b3144d0b1ed61"),
        912: ("462e7f1781cfb3d5", "f17b3144d0b1ed61"),
        913: ("78adc2c41d5836a1", "67fc1dd5e41d988a"),
        973: ("ba7f0bb269abe4a7", "eca9c765823cf515"),
        974: ("aa4e3b385764c465", "2c7335db566d7ed4"),
        979: ("f1f181621cd9a5d8", "2c7335db566d7ed4"),
        980: ("d57624a7b04e7a75", "94d816d2a419e07b"),
        1025: ("5c11c17ec59f842b", "94d816d2a419e07b"),
    },
    "unix": {
        0: ("ced59ef3a85579b3", "590ee0d433e18343"),
        1: ("e56d99afe9722d16", "590ee0d433e18343"),
        127: ("abe78d7b4c2bf72c", "9fa926c062ce8694"),
        128: ("560b22cebf95f4bc", "f575aad3c85cc4e5"),
        267: ("2ce0f097524ed261", "f575aad3c85cc4e5"),
        268: ("1326577d0b8f924c", "b62ed9c888392c9f"),
        512: ("c61ab8be48560a48", "3a2fc9dfe21d962b"),
        735: ("aa1e0393cc202ea4", "aab79e444f8a8843"),
        736: ("1c2971c32208f4da", "27e115021c02eb40"),
        879: ("1006f7329c8640e4", "27e115021c02eb40"),
        880: ("c3e5d46f85ddf865", "90836cd1667f8bd8"),
        912: ("c04ac92eee30e938", "90836cd1667f8bd8"),
        913: ("2b057ab9ed1ee4b7", "49a57d9c9fa07aa8"),
        973: ("12dd65d72dc2da0e", "257fe82efe1f7c09"),
        974: ("53ad02e8b0d75421", "fae326e985ad200e"),
        979: ("e7ad8f62ade15d8e", "fae326e985ad200e"),
        980: ("da6295e7ee3c5d55", "6e26e5bb5501bb24"),
        1025: ("9212f19ca76228a4", "6e26e5bb5501bb24"),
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
    bench = BuildBench(clock, list(FLEET))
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
async def test_full(monkeypatch: pytest.MonkeyPatch, bases: str) -> None:
    """Every field of the table is as recorded."""
    found = await _measure(monkeypatch, unix=bases == "unix")
    assert {p: d[0] for p, d in found.items()} == {
        p: d[0] for p, d in GOLDEN[bases].items()
    }


@pytest.mark.parametrize("bases", ["relative", "unix"])
async def test_projection(monkeypatch: pytest.MonkeyPatch, bases: str) -> None:
    """EIDs, devices, order and key material are as recorded."""
    found = await _measure(monkeypatch, unix=bases == "unix")
    assert {p: d[1] for p, d in found.items()} == {
        p: d[1] for p, d in GOLDEN[bases].items()
    }


def test_the_two_digests_answer_different_questions() -> None:
    """One second without a roll moves the offsets, not the projection."""
    at_0, at_1 = GOLDEN["relative"][0], GOLDEN["relative"][1]
    assert at_0[1] == at_1[1]
    assert at_0[0] != at_1[0]
