# tests/test_eid_build_prf_count.py
"""One Table 10 PRF per key and window in one lookup build (#262).

Imports no name added with the build memo, so the test also collects on the
code before it and fails there with the per-variant count. A PRF evaluation is
a call of ``prf_aes_256_ecb`` or, where it exists, of the memo path's
``_memo_aes_encrypt``.
"""

from __future__ import annotations

from typing import Any

import pytest

from custom_components.googlefindmy.coordinator import DeviceIdentity
from custom_components.googlefindmy.eid_resolver import GoogleFindMyEIDResolver
from custom_components.googlefindmy.FMDNCrypto import eid_generator

EIK = bytes(range(32))
NOW = 1_780_000_000
PAIR_DATE = NOW - 150_528


def _resolver_and_items() -> tuple[GoogleFindMyEIDResolver, list[Any], Any]:
    resolver = GoogleFindMyEIDResolver.__new__(GoogleFindMyEIDResolver)
    resolver._ensure_cache_defaults()  # fresh per-resolver caches
    identity = DeviceIdentity(
        registry_id="reg-1",
        canonical_id="can-1",
        identity_key=EIK,
        config_entry_id="entry",
        pair_date=PAIR_DATE,
        trackable_components=None,
    )
    items = resolver._collect_work_items([identity], now_unix=NOW)
    return resolver, items, resolver._build_rotation_params()


def test_build_calls_the_prf_once_per_key_and_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T3b: the build computes r' once per (key, window), not per variant and mask."""
    resolver = GoogleFindMyEIDResolver.__new__(GoogleFindMyEIDResolver)
    resolver._ensure_cache_defaults()  # fresh per-resolver caches
    identity = DeviceIdentity(
        registry_id="reg-1",
        canonical_id="can-1",
        identity_key=EIK,
        config_entry_id="entry",
        pair_date=PAIR_DATE,
        trackable_components=None,
    )
    items = resolver._collect_work_items([identity], now_unix=NOW)
    params = resolver._build_rotation_params()
    assert len(items) == 1
    assert items[0].lock is None
    assert items[0].component_keys == ()
    windows, _invalid = resolver._compute_time_windows(
        items[0], now_unix=NOW, params=params
    )
    planned = {
        (spec.key_bytes, spec.window.timestamp)
        for window in windows
        for spec in resolver._compute_variants(items[0], window)
    }
    assert planned

    calls: list[tuple[bytes, bytes]] = []
    real_prf = eid_generator.prf_aes_256_ecb

    def _counting_prf(eik: bytes, prf_input: bytes) -> bytes:
        calls.append((eik, prf_input))
        return real_prf(eik, prf_input)

    monkeypatch.setattr(eid_generator, "prf_aes_256_ecb", _counting_prf)
    real_memo_encrypt = getattr(eid_generator, "_memo_aes_encrypt", None)
    if real_memo_encrypt is not None:

        def _counting_memo_encrypt(memo: Any, eik: bytes, prf_input: bytes) -> bytes:
            calls.append((eik, prf_input))
            result: bytes = real_memo_encrypt(memo, eik, prf_input)
            return result

        monkeypatch.setattr(eid_generator, "_memo_aes_encrypt", _counting_memo_encrypt)

    lookup, _metadata, _state = resolver._build_lookup_sync(items, NOW, params)

    assert lookup
    assert len(set(calls)) == len(planned)
    assert len(calls) == len(planned), (
        f"{len(calls)} PRF calls for {len(planned)} key/window pairs "
        f"({len(calls) / len(planned):g} per pair)"
    )


def test_build_sets_up_one_aes_context_per_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T3e: one AES-256-ECB context per key in a build, not one per window."""
    resolver, items, params = _resolver_and_items()
    real_cipher_class = eid_generator.get_cipher_class
    keys: list[bytes] = []

    def _counting_cipher_class() -> Any:
        cipher_class = real_cipher_class()

        def _cipher(algorithm: Any, mode: Any) -> Any:
            keys.append(bytes(algorithm.key))
            return cipher_class(algorithm, mode)

        return _cipher

    monkeypatch.setattr(eid_generator, "get_cipher_class", _counting_cipher_class)

    lookup, _metadata, _state = resolver._build_lookup_sync(items, NOW, params)

    assert lookup
    assert keys == [EIK], f"{len(keys)} AES contexts for one key"


def test_build_creates_the_prf_input_once_per_counter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T3f: the Table 10 input depends on the counter only; one per window."""
    resolver, items, params = _resolver_and_items()
    windows, _invalid = resolver._compute_time_windows(
        items[0], now_unix=NOW, params=params
    )
    counters = {
        spec.window.timestamp
        for window in windows
        for spec in resolver._compute_variants(items[0], window)
    }
    real_input = eid_generator.build_table10_prf_input
    calls: list[int] = []

    def _counting_input(time_counter_u32: int, **kwargs: Any) -> bytes:
        calls.append(time_counter_u32)
        return real_input(time_counter_u32, **kwargs)

    monkeypatch.setattr(eid_generator, "build_table10_prf_input", _counting_input)

    lookup, _metadata, _state = resolver._build_lookup_sync(items, NOW, params)

    assert lookup
    assert sorted(calls) == sorted(counters), (
        f"{len(calls)} inputs built for {len(counters)} counters"
    )
