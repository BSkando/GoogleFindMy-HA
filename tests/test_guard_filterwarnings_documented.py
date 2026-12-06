# tests/test_guard_filterwarnings_documented.py
"""Every pytest warning filter is quoted in AGENTS.md.

The root ``AGENTS.md`` explains why each entry of ``filterwarnings`` in
``pyproject.toml`` exists and when it may go.  That list had fallen behind
(one entry described, three configured), so this guard reads the
configuration and requires each entry verbatim in the contract.
"""

from __future__ import annotations

import tomllib
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]


def _configured_filters() -> list[str]:
    """Return the ``filterwarnings`` entries exactly as pytest receives them."""

    config = tomllib.loads((_REPO / "pyproject.toml").read_text(encoding="utf-8"))
    entries = config["tool"]["pytest"]["ini_options"]["filterwarnings"]
    return [str(entry) for entry in entries]


def test_the_configuration_has_filters() -> None:
    """Keep the guard below from passing on an empty list."""

    assert _configured_filters()


def test_every_filter_is_quoted_verbatim_in_agents_md() -> None:
    """Each configured filter appears character for character in AGENTS.md."""

    contract = (_REPO / "AGENTS.md").read_text(encoding="utf-8")
    missing = [entry for entry in _configured_filters() if entry not in contract]

    assert not missing, (
        "filterwarnings entries not quoted in AGENTS.md (Linting reminders): "
        + " | ".join(missing)
    )
