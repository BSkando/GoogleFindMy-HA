# custom_components/googlefindmy/FMDNCrypto/fixed_base.py
"""Fixed-base multiplication ``k * G`` on SECP160R1 with a precomputed table.

Every rotating EID on SECP160R1 is the x-coordinate of ``r * G`` with the same
generator ``G`` ("EID computation" in the Find Hub Network Accessory
Specification). The table holds ``d * 2**(w * i) * G`` for every digit ``d``
of every ``w``-bit window ``i``, so one multiplication is at most one mixed
addition per window, no doubling, and one modular inversion at the end.

The addition formula needs no special case. Windows are added from the lowest
up: before window ``i`` the running sum is ``a * G`` with ``0 < a < 2**(w*i)``,
and the table point is ``D * G`` with ``D >= 2**(w*i)`` and ``a + D <= k < n``.
So ``D - a`` and ``D + a`` lie strictly between ``0`` and ``n``; the two points
are never equal and never opposite.

Not constant-time, like the ``ecdsa`` multiplication it replaces.
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from typing import Final

from ._ecdsa_shim import load_curve

# Eight bits make 5101 points, about 800 KB on 64-bit CPython. Six bits would
# take a third of that, but the counter search ran 4 to 20 % faster with eight
# on x86-64.
WINDOW_BITS: Final = 8

type _Affine = tuple[int, int]


def _double(point: _Affine, p: int, a: int) -> _Affine:
    """Return ``2 * point`` in affine coordinates."""
    x, y = point
    slope: int = (3 * x * x + a) * pow(2 * y, -1, p) % p
    x_sum: int = (slope * slope - 2 * x) % p
    y_sum: int = (slope * (x - x_sum) - y) % p
    return x_sum, y_sum


def _add_to_each(points: list[_Affine], addend: _Affine, p: int) -> list[_Affine]:
    """Return ``point + addend`` for every point, sharing one modular inversion.

    Montgomery's trick: invert the product of all denominators once and peel
    the single inverses off it from the last point to the first. No point may
    equal ``addend`` or its opposite, or the product is zero.
    """
    x_add, y_add = addend
    products: list[int] = []
    product = 1
    for x, _y in points:
        products.append(product)
        product = product * (x - x_add) % p
    inverse: int = pow(product, -1, p)
    sums: list[_Affine] = []
    for (x, y), product_before in zip(
        reversed(points), reversed(products), strict=True
    ):
        slope: int = (y - y_add) * inverse * product_before % p
        inverse = inverse * (x - x_add) % p
        x_sum: int = (slope * slope - x_add - x) % p
        y_sum: int = (slope * (x_add - x_sum) - y_add) % p
        sums.append((x_sum, y_sum))
    sums.reverse()
    return sums


@dataclass(frozen=True, slots=True)
class FixedBaseTable:
    """Multiples of one generator: ``rows[i][d - 1]`` is ``d * 2**(w * i) * G``."""

    p: int
    rows: tuple[tuple[_Affine, ...], ...]

    def point_x(self, scalar: int) -> int:
        """Return the x-coordinate of ``scalar * G``.

        The caller guarantees ``0 < scalar < n``; it is not checked here
        (``FmdnCurve.point_x`` does).
        """
        p = self.p
        mask = (1 << WINDOW_BITS) - 1
        # Jacobian running sum; ``z == 0`` until the first non-zero digit.
        x = y = z = 0
        for row in self.rows:
            digit = scalar & mask
            scalar >>= WINDOW_BITS
            if not digit:
                continue
            x_add, y_add = row[digit - 1]
            if not z:
                x, y, z = x_add, y_add, 1
                continue
            zz = z * z % p
            h = (x_add * zz - x) % p
            r = (y_add * zz * z - y) % p
            hh = h * h % p
            hhh = h * hh % p
            v = x * hh % p
            x = (r * r - hhh - 2 * v) % p
            y = (r * (v - x) - y * hhh) % p
            z = z * h % p
        z_inv: int = pow(z, -1, p)
        x_affine: int = x * z_inv * z_inv % p
        return x_affine


def build_table(generator: _Affine, p: int, a: int, order: int) -> FixedBaseTable:
    """Return the table of ``generator`` for scalars below ``order``."""
    order_bits = order.bit_length()
    rows: list[tuple[_Affine, ...]] = []
    power = generator  # 2**bit * G
    for shift in range(0, order_bits, WINDOW_BITS):
        row = [power]
        # Each further bit doubles the row: the new power, then the new power
        # plus everything below it. The top window has only the bits left.
        for _ in range(1, min(WINDOW_BITS, order_bits - shift)):
            power = _double(power, p, a)
            row += [power, *_add_to_each(row, power, p)]
        rows.append(tuple(row))
        power = _double(power, p, a)
    return FixedBaseTable(p, tuple(rows))


@lru_cache(maxsize=1)
def secp160r1_table() -> FixedBaseTable:
    """Return the SECP160R1 table, built once per process on first use.

    Building takes about 20 ms on a desktop CPU and longer on a single-board
    computer, so the first call belongs in a worker thread. Two threads that
    race here build two equal tables, and one is dropped.
    """
    params = load_curve()
    p: int = int(params.curve.p())
    a: int = int(params.curve.a())
    order: int = int(params.order)
    generator: _Affine = (int(params.generator.x()), int(params.generator.y()))
    return build_table(generator, p, a, order)
