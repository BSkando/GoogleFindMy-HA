# tests/test_fixed_base.py
"""The SECP160R1 fixed-base table against python-ecdsa."""

from __future__ import annotations

import pytest
from ecdsa import SECP160r1, ellipticcurve
from hypothesis import example, given, settings
from hypothesis import strategies as st

from custom_components.googlefindmy.FMDNCrypto import eid_generator, fixed_base
from custom_components.googlefindmy.FMDNCrypto.curve_profile import SECP160R1

_ORDER = int(SECP160r1.order)
_BITS = _ORDER.bit_length()
_EDGES = sorted(
    {1, 2, _ORDER - 1, _ORDER - 2}
    | {1 << i for i in range(_BITS)}
    | {(1 << i) - 1 for i in range(1, _BITS)}
)


def _reference_x(scalar: int) -> bytes:
    return int((scalar * SECP160r1.generator).x()).to_bytes(20, "big")


@settings(max_examples=300, deadline=None)
@given(st.integers(min_value=1, max_value=_ORDER - 1))
@example(1 << 160)
def test_point_x_matches_ecdsa(scalar: int) -> None:
    assert SECP160R1.point_x(scalar) == _reference_x(scalar)


def test_edge_scalars_match_ecdsa() -> None:
    assert [SECP160R1.point_x(k) for k in _EDGES] == [_reference_x(k) for k in _EDGES]


def test_every_table_point_is_the_named_multiple() -> None:
    table = fixed_base.secp160r1_table()
    for index, row in enumerate(table.rows):
        base = (1 << (index * fixed_base.WINDOW_BITS)) * SECP160r1.generator
        point = base
        for x, y in row:
            assert (x, y) == (int(point.x()), int(point.y()))
            point = point + base


def test_table_size_and_reuse() -> None:
    table = fixed_base.secp160r1_table()
    assert table is fixed_base.secp160r1_table()
    # 20 full 8-bit windows and the one bit the 161-bit order has left. The
    # count bounds the memory; a byte figure would depend on the interpreter.
    assert [len(row) for row in table.rows] == [255] * 20 + [1]
    assert {type(c) for row in table.rows for pt in row for c in pt} == {int}


@pytest.mark.parametrize("scalar", [1, 77, _ORDER - 1])
def test_point_x_does_not_use_the_library_multiplication(
    scalar: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    expected = _reference_x(scalar)
    fixed_base.secp160r1_table()

    def _fail(*_args: object) -> None:
        raise AssertionError("generator multiplied by python-ecdsa")

    monkeypatch.setattr(type(SECP160r1.generator), "__rmul__", _fail)
    monkeypatch.setattr(type(SECP160r1.generator), "__mul__", _fail)
    assert SECP160R1.point_x(scalar) == expected
    assert eid_generator._serialize_legacy_x(scalar) == expected


def test_ecdh_does_not_use_the_affine_multiplication(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    peer_scalar, scalar = 12345, 67890
    peer_x = _reference_x(peer_scalar)
    expected = _reference_x(peer_scalar * scalar)

    def _fail(*_args: object) -> None:
        raise AssertionError("peer point multiplied in affine coordinates")

    monkeypatch.setattr(ellipticcurve.Point, "__rmul__", _fail)
    monkeypatch.setattr(ellipticcurve.Point, "__mul__", _fail)
    assert SECP160R1.ecdh_x(scalar, peer_x) == expected
