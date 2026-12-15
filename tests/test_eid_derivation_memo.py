# tests/test_eid_derivation_memo.py
"""Caller-owned derivation memo: one PRF per key and window, same bytes (#262)."""

from __future__ import annotations

from collections.abc import Callable, Iterator

import pytest

from custom_components.googlefindmy.FMDNCrypto import eid_generator
from custom_components.googlefindmy.FMDNCrypto.eid_generator import (
    LEGACY_EID_LENGTH,
    ROTATION_PERIOD,
    VARIANT_DERIVATIONS,
    DerivationMemo,
    EidVariant,
    build_table10_prf_input,
    compute_flags_xor_mask,
    generate_eid_variant,
    prf_aes_256_ecb,
)

_EIKS = (bytes(range(32)), bytes(range(32, 64)))
_COUNTERS = (4_000 * ROTATION_PERIOD, 4_001 * ROTATION_PERIOD)
_MASK_PARAMS = sorted(
    {
        (curve.coord_len, curve.order, derivation)
        for curve, derivation in VARIANT_DERIVATIONS.values()
    },
    key=repr,
)


class _Counter:
    """Count calls of module functions and forward them to the original."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *names: str) -> None:
        self.calls: dict[str, int] = dict.fromkeys(names, 0)
        for name in names:
            monkeypatch.setattr(eid_generator, name, self._wrap(name))

    def _wrap(self, name: str) -> Callable[..., bytes]:
        original: Callable[..., bytes] = getattr(eid_generator, name)

        def _counted(*args: object, **kwargs: object) -> bytes:
            self.calls[name] += 1
            return original(*args, **kwargs)

        return _counted


def _pairs() -> Iterator[tuple[bytes, int]]:
    for eik in _EIKS:
        for counter in _COUNTERS:
            yield eik, counter


def test_one_memo_derives_seven_variants_from_one_prf(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T3a: one PRF per key and window, one point per curve and derivation."""
    expected = {
        (eik, counter, variant): generate_eid_variant(eik, counter, variant)
        for eik, counter in _pairs()
        for variant in EidVariant
    }
    expected_masks = {
        (eik, counter, params): compute_flags_xor_mask(
            eik,
            counter,
            curve_byte_len=params[0],
            curve_order=params[1],
            derivation=params[2],
        )
        for eik, counter in _pairs()
        for params in _MASK_PARAMS
    }
    counter = _Counter(
        monkeypatch, "prf_aes_256_ecb", "_serialize_p256_x", "_serialize_legacy_x"
    )
    memo = DerivationMemo()

    for (eik, time_counter, variant), eid in expected.items():
        assert generate_eid_variant(eik, time_counter, variant, memo=memo) == eid

    pairs = len(_EIKS) * len(_COUNTERS)
    assert counter.calls == {
        "prf_aes_256_ecb": pairs,
        "_serialize_p256_x": 3 * pairs,
        "_serialize_legacy_x": pairs,
    }

    for (eik, time_counter, params), mask in expected_masks.items():
        assert (
            compute_flags_xor_mask(
                eik,
                time_counter,
                curve_byte_len=params[0],
                curve_order=params[1],
                derivation=params[2],
                memo=memo,
            )
            == mask
        )
    assert counter.calls["prf_aes_256_ecb"] == pairs


def test_truncated_variants_share_the_derivation_of_their_full_variant() -> None:
    """The memo stores one x-coordinate for a truncated and its full variant."""
    full_variants = eid_generator._FULL_X_VARIANT
    assert full_variants, "the memo path needs the truncated variants"
    for truncated, full in full_variants.items():
        assert VARIANT_DERIVATIONS[truncated] == VARIANT_DERIVATIONS[full]
        assert full not in full_variants
        eid = generate_eid_variant(
            _EIKS[0], _COUNTERS[0], truncated, memo=DerivationMemo()
        )
        assert len(eid) == LEGACY_EID_LENGTH


def test_memo_clear_drops_every_entry() -> None:
    """clear() empties both tables; the owner calls it when a build ends."""
    memo = DerivationMemo()
    for variant in EidVariant:
        generate_eid_variant(_EIKS[0], _COUNTERS[0], variant, memo=memo)
    assert memo.prf
    assert memo.x_coord

    memo.clear()

    assert memo.prf == {}
    assert memo.x_coord == {}


def test_public_generate_eid_variant_is_unchanged_without_memo(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T3d: without a memo every variant computes its own PRF, same bytes."""
    eik, time_counter = _EIKS[0], _COUNTERS[0]
    r_dash = prf_aes_256_ecb(eik, build_table10_prf_input(time_counter))
    expected = {
        variant: eid_generator._serialize_variant(r_dash, variant)
        for variant in EidVariant
    }
    counter = _Counter(monkeypatch, "prf_aes_256_ecb")

    for variant, eid in expected.items():
        assert generate_eid_variant(eik, time_counter, variant) == eid

    assert counter.calls["prf_aes_256_ecb"] == len(EidVariant)
