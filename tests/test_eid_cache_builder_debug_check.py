# tests/test_eid_cache_builder_debug_check.py
"""Cost and strength of the debug check in ``CacheBuilder.register_eid``.

The check used to compare the full key sets on every registration, which made
a cache build quadratic in the number of EIDs whenever Python runs without
``-O`` (Home Assistant does). See BSkando#262.
"""

from __future__ import annotations

from typing import Any

import pytest

from custom_components.googlefindmy.eid_resolver import (
    CacheBuilder,
    EIDMatch,
    WindowCandidate,
)
from custom_components.googlefindmy.FMDNCrypto.eid_generator import EidVariant

_REGISTRATIONS = 2000


def _require_assertions() -> None:
    """Fail instead of passing vacuously when assertions are disabled."""

    if not __debug__:
        pytest.fail("needs assertions enabled (no -O)")


class _KeyCountingDict(dict[bytes, Any]):
    """Dict that counts how often its full key set is read."""

    def __init__(self) -> None:
        super().__init__()
        self.keys_calls = 0

    def keys(self):  # type: ignore[override]
        self.keys_calls += 1
        return super().keys()


def _match() -> EIDMatch:
    return EIDMatch(
        device_id="dev",
        config_entry_id="entry",
        canonical_id="can",
        time_offset=0,
        is_reversed=False,
    )


def _window() -> WindowCandidate:
    return WindowCandidate(
        timestamp=1024,
        semantic_offset=0,
        time_basis="pair_date",
        candidate_value=1,
    )


def _register(builder: CacheBuilder, eid: bytes) -> None:
    builder.register_eid(
        eid,
        match=_match(),
        variant=EidVariant.LEGACY_SECP160R1_X20_BE,
        window=_window(),
        advertisement_reversed=False,
    )


def test_register_eid_debug_check_reads_no_key_set() -> None:
    """Registering N EIDs must not read the full key sets N times."""

    _require_assertions()
    lookup = _KeyCountingDict()
    metadata = _KeyCountingDict()
    builder = CacheBuilder(lookup=lookup, metadata=metadata)

    for index in range(_REGISTRATIONS):
        _register(builder, index.to_bytes(20, "big"))

    assert len(builder.lookup) == _REGISTRATIONS
    assert set(builder.lookup) == set(builder.metadata)
    assert lookup.keys_calls + metadata.keys_calls == 0


def test_register_eid_debug_check_rejects_metadata_without_lookup() -> None:
    """A metadata entry without a lookup entry for the touched key must fail."""

    _require_assertions()
    builder = CacheBuilder()
    eid = b"\x01" * 20
    builder.metadata[eid] = {"variant": EidVariant.LEGACY_SECP160R1_X20_BE.value}

    with pytest.raises(AssertionError, match="metadata key without lookup entry"):
        _register(builder, eid)
