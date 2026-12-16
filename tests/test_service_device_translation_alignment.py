# tests/test_service_device_translation_alignment.py
"""Ensure the service device translation key is present across locales."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from custom_components.googlefindmy import const
from custom_components.googlefindmy.const import SERVICE_DEVICE_TRANSLATION_KEY

# Home Assistant resolves subentry texts by ``subentry_type``: the frontend
# labels each subentry with ``config_subentries.<subentry_type>.entry_type``
# (``ha-config-sub-entry-row.ts``). The integration registers no subentry
# flows, so ``entry_type`` is the only text users see.
# Group keys such as ``core_tracking`` are data, not types.
# Derived from ``const.py`` so that a new type without translations fails here.
SUBENTRY_TYPES: frozenset[str] = frozenset(
    value for name, value in vars(const).items() if name.startswith("SUBENTRY_TYPE_")
)


def _load_json(path: Path) -> Any:
    """Load JSON content from ``path`` using UTF-8 encoding."""

    return json.loads(path.read_text(encoding="utf-8"))


def test_service_device_translation_key_present() -> None:
    """Each locale must define the service device translation key."""

    base_dir = Path("custom_components/googlefindmy")
    translation_files = [
        base_dir / "strings.json",
        *sorted((base_dir / "translations").glob("*.json")),
    ]

    assert translation_files, "No translation files discovered"

    for path in translation_files:
        data = _load_json(path)
        assert isinstance(data, dict), f"{path} did not decode to a mapping"
        device_section = data.get("device")
        assert isinstance(device_section, dict), (
            f"{path} is missing the 'device' translation section"
        )
        entry = device_section.get(SERVICE_DEVICE_TRANSLATION_KEY)
        assert (
            isinstance(entry, dict)
            and isinstance(entry.get("name"), str)
            and entry["name"].strip()
        ), (
            f"{path} missing translated name for device key "
            f"{SERVICE_DEVICE_TRANSLATION_KEY!r}"
        )


def test_subentry_translations_use_entry_type() -> None:
    """Each locale names subentries by ``entry_type`` and carries no ``title``.

    hassfest removed ``config_subentries.<key>.title`` (``flow_title=REMOVED``
    in ``script/hassfest/translations.py``) and warns while it is present;
    Home Assistant labels subentries by ``entry_type``, looked up under the
    subentry *type*; so every key must be a subentry type and every type must
    have a key.
    """

    base_dir = Path("custom_components/googlefindmy")
    translation_files = [
        base_dir / "strings.json",
        *sorted((base_dir / "translations").glob("*.json")),
    ]

    assert translation_files, "No translation files discovered"

    source_keys = set(_load_json(base_dir / "strings.json")["config_subentries"])
    assert source_keys == SUBENTRY_TYPES, (
        "strings.json config_subentries keys must be exactly the subentry types; "
        f"extra: {sorted(source_keys - SUBENTRY_TYPES)}, "
        f"missing: {sorted(SUBENTRY_TYPES - source_keys)}"
    )
    expected_keys = SUBENTRY_TYPES

    for path in translation_files:
        data = _load_json(path)
        assert isinstance(data, dict), f"{path} did not decode to a mapping"
        subentries = data.get("config_subentries")
        assert isinstance(subentries, dict), (
            f"{path} missing 'config_subentries' translations"
        )
        for key in sorted(expected_keys):
            entry = subentries.get(key)
            assert (
                isinstance(entry, dict)
                and isinstance(entry.get("entry_type"), str)
                and entry["entry_type"].strip()
            ), f"{path} missing subentry entry_type for key {key!r}"
        stray = sorted(set(subentries) - SUBENTRY_TYPES)
        assert not stray, (
            f"{path} keys subentry translations by something other than a "
            f"subentry type: {stray}"
        )
        for key, entry in subentries.items():
            assert not (isinstance(entry, dict) and "title" in entry), (
                f"{path} still defines the removed subentry title for key {key!r}"
            )
