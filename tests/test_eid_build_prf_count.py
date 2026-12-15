# tests/test_eid_build_prf_count.py
"""One Table 10 PRF per key and window in one lookup build (#262).

Imports no name added with the build memo, so the test also collects on the
code before it and fails there with the per-variant count.
"""

from __future__ import annotations

import pytest

from custom_components.googlefindmy.coordinator import DeviceIdentity
from custom_components.googlefindmy.eid_resolver import GoogleFindMyEIDResolver
from custom_components.googlefindmy.FMDNCrypto import eid_generator

EIK = bytes(range(32))
NOW = 1_780_000_000
PAIR_DATE = NOW - 150_528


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

    lookup, _metadata, _ids = resolver._build_lookup_sync(items, NOW, params)

    assert lookup
    assert len(set(calls)) == len(planned)
    assert len(calls) == len(planned), (
        f"{len(calls)} PRF calls for {len(planned)} key/window pairs "
        f"({len(calls) / len(planned):g} per pair)"
    )
