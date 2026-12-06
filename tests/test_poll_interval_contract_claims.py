# tests/test_poll_interval_contract_claims.py
"""The poll interval range named in the contracts matches ``const.py``.

The integration contract, the README and the poll cycle comments once said
"between 60 and 3600" while the code allowed 300 s to a day per tracker. This
guard reads the files as text (whitespace normalized, so a statement wrapped
over two lines still counts) and checks that no old range statement is left
and that the lower bound, the upper bound and the default from ``const.py``
stand next to the word that names them. A bare ``300`` would prove nothing,
because the device list interval is 300 s as well.
"""

from __future__ import annotations

import re
from pathlib import Path

from custom_components.googlefindmy.const import (
    DEFAULT_LOCATION_POLL_INTERVAL,
    TRACKER_POLL_INTERVAL_MAX_S,
    TRACKER_POLL_INTERVAL_MIN_S,
)

_ROOT = Path(__file__).resolve().parents[1]
_CONTRACT = _ROOT / "custom_components" / "googlefindmy" / "AGENTS.md"
_SCHEDULE_CONTRACT = (
    _ROOT
    / "custom_components"
    / "googlefindmy"
    / "agents"
    / "poll_schedule"
    / "AGENTS.md"
)
_README = _ROOT / "README.md"
_POLLING = _ROOT / "custom_components" / "googlefindmy" / "coordinator" / "polling.py"

_OLD_RANGE = re.compile(r"between 60 s? ?and 3600|up to 3600")


def _text(path: Path) -> str:
    return re.sub(r"\s+", " ", path.read_text(encoding="utf-8"))


def _near(text: str, term: str, value: str, width: int = 80) -> bool:
    """Return whether ``value`` follows ``term`` within ``width`` characters."""
    pattern = re.escape(term) + r".{0," + str(width) + r"}?" + re.escape(value)
    return re.search(pattern, text) is not None


def test_no_old_range_statement_is_left() -> None:
    for path in (_CONTRACT, _SCHEDULE_CONTRACT, _README, _POLLING):
        found = _OLD_RANGE.findall(_text(path))
        assert not found, f"{path.name} still states the old range: {found}"


def test_contract_names_bounds_and_default_from_const() -> None:
    text = _text(_CONTRACT) + " " + _text(_SCHEDULE_CONTRACT)
    assert _near(
        text, "TRACKER_POLL_INTERVAL_MIN_S", f"({TRACKER_POLL_INTERVAL_MIN_S} s)"
    )
    assert _near(
        text, "TRACKER_POLL_INTERVAL_MAX_S", f"({TRACKER_POLL_INTERVAL_MAX_S} s)"
    )
    assert _near(
        text, "DEFAULT_LOCATION_POLL_INTERVAL", f"({DEFAULT_LOCATION_POLL_INTERVAL} s)"
    )
    assert _near(text, "Never lower", f"({TRACKER_POLL_INTERVAL_MIN_S} s)")


def test_readme_names_bounds_and_default_from_const() -> None:
    text = _text(_README)
    low = TRACKER_POLL_INTERVAL_MIN_S // 60
    high = TRACKER_POLL_INTERVAL_MAX_S // 60
    default = DEFAULT_LOCATION_POLL_INTERVAL // 60
    assert _near(text, "The lowest value is", f"{low} minutes")
    assert _near(text, "the form takes it in minutes", f"({low} to {high})")
    assert _near(text, "`location_poll_interval` (default", f"{default} minutes")
    assert f"| `location_poll_interval` | {DEFAULT_LOCATION_POLL_INTERVAL} |" in text


def test_poll_cycle_comments_name_the_per_tracker_range() -> None:
    text = _text(_POLLING)
    assert f"{TRACKER_POLL_INTERVAL_MIN_S} s to {TRACKER_POLL_INTERVAL_MAX_S} s" in text


def test_old_range_pattern_matches_a_wrapped_statement() -> None:
    """Negative path: the normalization makes a wrapped claim visible."""
    wrapped = "configurable between 60\nand 3600s."
    assert _OLD_RANGE.search(re.sub(r"\s+", " ", wrapped))
