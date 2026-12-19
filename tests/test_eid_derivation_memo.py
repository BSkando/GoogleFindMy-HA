# tests/test_eid_derivation_memo.py
"""Caller-owned derivation memo: one PRF per key and window, same bytes (#262)."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any

import pytest

from custom_components.googlefindmy import eid_resolver as resolver_mod
from custom_components.googlefindmy.coordinator import DeviceIdentity
from custom_components.googlefindmy.eid_resolver import (
    CacheBuilder,
    GoogleFindMyEIDResolver,
)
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
        monkeypatch,
        "prf_aes_256_ecb",
        "_memo_aes_encrypt",
        "_serialize_p256_x",
        "_serialize_legacy_x",
    )
    memo = DerivationMemo()

    for (eik, time_counter, variant), eid in expected.items():
        assert generate_eid_variant(eik, time_counter, variant, memo=memo) == eid

    pairs = len(_EIKS) * len(_COUNTERS)
    assert counter.calls == {
        "prf_aes_256_ecb": 0,
        "_memo_aes_encrypt": pairs,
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
    assert counter.calls["_memo_aes_encrypt"] == pairs
    assert counter.calls["prf_aes_256_ecb"] == 0
    assert len(memo.encryptor) == len(_EIKS)
    assert len(memo.prf_input) == len(_COUNTERS)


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
    """clear() empties every table; the owner calls it when a build ends."""
    memo = DerivationMemo()
    for variant in EidVariant:
        generate_eid_variant(_EIKS[0], _COUNTERS[0], variant, memo=memo)
    assert memo.prf
    assert memo.x_coord
    assert memo.prf_input
    assert memo.encryptor

    memo.clear()

    assert memo.prf == {}
    assert memo.x_coord == {}
    assert memo.prf_input == {}
    assert memo.encryptor == {}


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


_NOW = 1_780_000_000


def _resolver_and_items() -> tuple[GoogleFindMyEIDResolver, list[Any], Any]:
    """A resolver with fresh caches and two unlocked single-component devices."""
    resolver = GoogleFindMyEIDResolver.__new__(GoogleFindMyEIDResolver)
    resolver._ensure_cache_defaults()
    identities = [
        DeviceIdentity(
            registry_id=f"reg-{index}",
            canonical_id=f"can-{index}",
            identity_key=key,
            config_entry_id="entry",
            pair_date=_NOW - 150_528 - index * ROTATION_PERIOD,
            trackable_components=None,
        )
        for index, key in enumerate(_EIKS)
    ]
    items = resolver._collect_work_items(identities, now_unix=_NOW)
    return resolver, items, resolver._build_rotation_params()


class _MemoRecorder:
    """Replace the resolver's DerivationMemo by a factory that keeps each one."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.memos: list[DerivationMemo] = []
        monkeypatch.setattr(resolver_mod, "DerivationMemo", self._create)

    def _create(self) -> DerivationMemo:
        memo = DerivationMemo()
        self.memos.append(memo)
        return memo


def _assert_resolver_holds_no_memo(resolver: GoogleFindMyEIDResolver) -> None:
    held: list[object] = list(getattr(resolver, "__dict__", {}).values())
    for cls in type(resolver).__mro__:
        for name in getattr(cls, "__slots__", ()):
            if hasattr(resolver, name):
                held.append(getattr(resolver, name))
    assert held
    assert not any(isinstance(value, DerivationMemo) for value in held)


def test_build_memo_is_cleared_and_not_retained(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T3c: the build clears its memo on return and on an exception."""
    recorder = _MemoRecorder(monkeypatch)
    real_register = CacheBuilder.register_eid
    filled: list[int] = []

    def _register(self: CacheBuilder, *args: Any, **kwargs: Any) -> None:
        filled.append(len(recorder.memos[-1].prf))
        real_register(self, *args, **kwargs)

    monkeypatch.setattr(CacheBuilder, "register_eid", _register)
    resolver, items, params = _resolver_and_items()

    lookup, _metadata, _state = resolver._build_lookup_sync(items, _NOW, params)

    assert lookup
    assert len(recorder.memos) == 1
    assert max(filled) > 0, "the build did not use its memo"
    assert recorder.memos[0].prf == {}
    assert recorder.memos[0].x_coord == {}
    _assert_resolver_holds_no_memo(resolver)

    def _raise(self: CacheBuilder, *args: Any, **kwargs: Any) -> None:
        assert recorder.memos[-1].prf, "pass two filled the memo first"
        raise RuntimeError("register failed")

    monkeypatch.setattr(CacheBuilder, "register_eid", _raise)
    failing, items, params = _resolver_and_items()

    with pytest.raises(RuntimeError, match="register failed"):
        failing._build_lookup_sync(items, _NOW, params)

    assert len(recorder.memos) == 2
    assert recorder.memos[1].prf == {}
    assert recorder.memos[1].x_coord == {}
    _assert_resolver_holds_no_memo(failing)


def test_build_with_memo_equals_build_without_memo(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T3e (Fable F-9): lookup and metadata, masks included, do not change."""
    resolver, items, params = _resolver_and_items()
    lookup, metadata, _state = resolver._build_lookup_sync(items, _NOW, params)

    passed: list[object] = []
    real_variant = GoogleFindMyEIDResolver._generate_variant
    real_mask = GoogleFindMyEIDResolver._compute_flags_xor_mask

    def _variant(self: GoogleFindMyEIDResolver, *args: Any, **kwargs: Any) -> bytes:
        passed.append(kwargs.pop("memo", None))
        return real_variant(self, *args, **kwargs)

    def _mask(self: GoogleFindMyEIDResolver, *args: Any, **kwargs: Any) -> int:
        passed.append(kwargs.pop("memo", None))
        return real_mask(self, *args, **kwargs)

    monkeypatch.setattr(GoogleFindMyEIDResolver, "_generate_variant", _variant)
    monkeypatch.setattr(GoogleFindMyEIDResolver, "_compute_flags_xor_mask", _mask)
    reference, items, params = _resolver_and_items()
    ref_lookup, ref_metadata, _state = reference._build_lookup_sync(items, _NOW, params)

    assert passed
    assert all(isinstance(memo, DerivationMemo) for memo in passed)
    assert lookup == ref_lookup
    assert metadata == ref_metadata
    assert any(meta.get("flags_xor_mask") is not None for meta in metadata.values())


def test_memo_path_rejects_a_key_of_the_wrong_length() -> None:
    """The memo path checks the key length like ``prf_aes_256_ecb``.

    AES would accept a 16-byte key; the flags mask does not check it itself.
    """
    memo = DerivationMemo()
    with pytest.raises(ValueError, match="Ephemeral Identity Key"):
        compute_flags_xor_mask(b"\x01" * 16, _COUNTERS[0], memo=memo)
    with pytest.raises(ValueError, match="Ephemeral Identity Key"):
        prf_aes_256_ecb(b"\x01" * 16, build_table10_prf_input(_COUNTERS[0]))
    assert memo.encryptor == {}


def test_memo_path_rejects_an_input_of_the_wrong_length() -> None:
    """An input that is not one Table 10 block pair is refused, not padded."""
    memo = DerivationMemo()
    with pytest.raises(ValueError, match="PRF input"):
        eid_generator._memo_aes_encrypt(memo, _EIKS[0], b"\x00" * 16)
    with pytest.raises(ValueError, match="PRF input"):
        prf_aes_256_ecb(_EIKS[0], b"\x00" * 16)
