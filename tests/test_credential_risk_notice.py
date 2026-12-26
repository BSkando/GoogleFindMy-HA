# tests/test_credential_risk_notice.py
"""Every dialog that takes credentials ends with the translated risk notice."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest

_ROOT = Path(__file__).resolve().parents[1] / "custom_components" / "googlefindmy"
# Dialogs that take over a bundle without a field for it. Dialogs with a
# ``*secrets_json`` field are found by that field, so a new one is covered.
_STEPS_WITHOUT_FIELD = (
    "found_local_bundle",
    "discovery_confirm",
    "discovery_overwrite",
)
_ENGLISH_NOTICE = (
    "whole Google account",
    "unencrypted",
    "keep backup encryption on",
    "separate Google account",
)
_ENGLISH_REMOVAL = "This does not end the token at Google"
_NAMES = ("Google", "Find Hub", "Home Assistant")
_MIN_CHARS = 150
_ENGLISH_FILES = ("strings.json", "en.json")


def _load_all() -> dict[str, dict[str, Any]]:
    files = [_ROOT / "strings.json", *sorted((_ROOT / "translations").glob("*.json"))]
    return {path.name: json.loads(path.read_text(encoding="utf-8")) for path in files}


def _dialogs(data: dict[str, Any]) -> dict[str, str]:
    """Return the description of every dialog that takes credentials."""
    return {
        f"{area}.{step}": body.get("description", "")
        for area in ("config", "options")
        for step, body in data[area]["step"].items()
        if step in _STEPS_WITHOUT_FIELD
        or any(field.endswith("secrets_json") for field in body.get("data", {}))
    }


def _removal(data: dict[str, Any]) -> str:
    text: str = data["options"]["step"]["settings"]["data_description"][
        "delete_caches_on_remove"
    ]
    return text


def notice_findings(files: dict[str, dict[str, Any]]) -> list[str]:
    """Return one ``KIND file`` line per defect of the notice or the removal text."""
    findings: list[str] = []
    seen: dict[tuple[str, str], str] = {}
    for name, data in files.items():
        notices = {text.rsplit("\n\n", 1)[-1] for text in _dialogs(data).values()}
        notice = max(notices, key=len)
        removal = _removal(data)
        if len(notices) != 1:
            findings.append(f"DIFFERENT {name}")
        if len(notice) < _MIN_CHARS or any(part not in notice for part in _NAMES):
            findings.append(f"INCOMPLETE {name}")
        if "Google" not in removal:
            findings.append(f"REMOVAL {name}")
        if name in _ENGLISH_FILES:
            if any(part not in notice for part in _ENGLISH_NOTICE):
                findings.append(f"ENGLISH NOTICE {name}")
            if _ENGLISH_REMOVAL not in removal:
                findings.append(f"ENGLISH REMOVAL {name}")
            continue
        if (
            any(part in notice for part in _ENGLISH_NOTICE)
            or _ENGLISH_REMOVAL in removal
        ):
            findings.append(f"UNTRANSLATED {name}")
        # pt and pt-BR may share a text, two different languages may not.
        language = name.removesuffix(".json").split("-")[0]
        for kind, text in (("notice", notice), ("removal", removal)):
            if seen.setdefault((kind, text), language) != language:
                findings.append(f"COPIED {name}")
    return findings


def test_every_dialog_carries_the_translated_notice() -> None:
    files = _load_all()
    assert len(_dialogs(files["strings.json"])) >= 6
    assert notice_findings(files) == []


def test_predicate_reports_each_defect() -> None:
    good = _load_all()

    def _broken(name: str, area: str, step: str, text: str) -> list[str]:
        files = copy.deepcopy(good)
        files[name][area]["step"][step]["description"] = text
        return notice_findings(files)

    for dialog in _dialogs(good["de.json"]):
        area, step = dialog.split(".")
        assert _broken("de.json", area, step, "Text") == ["DIFFERENT de.json"]

    english = copy.deepcopy(good)
    english["de.json"] = english["en.json"]
    assert notice_findings(english) == ["UNTRANSLATED de.json"]

    copied = copy.deepcopy(good)
    copied["fr.json"] = copied["de.json"]
    assert notice_findings(copied) == ["COPIED fr.json", "COPIED fr.json"]


@pytest.mark.parametrize(
    ("name", "text", "expected"),
    [
        ("fr.json", "Texte", ["REMOVAL fr.json"]),
        ("en.json", "Revokes the token at Google.", ["ENGLISH REMOVAL en.json"]),
    ],
)
def test_predicate_reports_a_wrong_removal_text(
    name: str, text: str, expected: list[str]
) -> None:
    files = _load_all()
    help_texts = files[name]["options"]["step"]["settings"]["data_description"]
    help_texts["delete_caches_on_remove"] = text
    assert notice_findings(files) == expected
