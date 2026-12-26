# tests/test_translation_new_keys_localized.py
"""New translation keys must be translated, not copied from English.

``script/sync_translations.py`` fills a missing key in every language file with
the English value. That keeps the files in sync, but a user of another language
then sees English. This gate lists the keys added by a feature and requires,
for each of them: a non-empty value, the same value in ``strings.json`` and
``en.json``, and in every other language file a non-empty value that differs
from the English one. A language may keep the English word only with an entry
and a reason in ``ALLOWED_IDENTICAL``.

Each finding is one line: ``MISSING <file> <key>``, ``ENGLISH <file> <key>`` or
``MISMATCH en/strings <key>``. Keys whose English text changed (``CHANGED_KEYS``)
are held to the same predicate, and texts that quote numbers of the code
(``TOLERANCE_KEYS``) must carry each of them in every file:
``TOLERANCE <file> <key>``.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from custom_components.googlefindmy.const import (
    LOCATION_REQUEST_TIMEOUT_S,
    POLL_DEVICE_OUTER_TIMEOUT_S,
    TRACKER_POLL_INTERVAL_MIN_S,
)

_ROOT = Path(__file__).resolve().parents[1] / "custom_components" / "googlefindmy"

NEW_KEYS: tuple[str, ...] = (
    "exceptions.map_links_not_saved.message",
    "entity.button.renew_map_links.name",
    "options.step.settings.data.map_view_token_expiration",
    "options.step.settings.data_description.map_view_token_expiration",
    "options.step.settings.data_description.map_view_enabled",
    "entity.switch.automatic_location_polling.name",
    "issues.owner_key_version_login_required.title",
    "issues.owner_key_version_login_required.description",
    "issues.owner_key_version_not_in_vault.title",
    "issues.owner_key_version_not_in_vault.description",
    "issues.owner_key_version_key_mismatch.title",
    "issues.owner_key_version_key_mismatch.description",
    "entity.sensor.encryption_key_status.state.owner_key_version_unavailable",
    "issues.automatic_polling_default_off.title",
    "issues.automatic_polling_default_off.fix_flow.step.confirm.title",
    "issues.automatic_polling_default_off.fix_flow.step.confirm.description",
    "issues.automatic_polling_default_off.fix_flow.step.confirm.submit",
    "config.flow_title",
    "config.progress.automatic_polling_notice_title",
    "config.progress.automatic_polling_notice_phone",
    "config.progress.automatic_polling_notice_tracker",
    "exceptions.stop_sound_unknown_outcome.message",
    "services.stop_sound.fields.request_uuid.description",
    "entity.event.ring.name",
    "entity.event.ring.state_attributes.event_type.state.ring_start_confirmed",
    "entity.event.ring.state_attributes.event_type.state.stop_reached_tracker",
    "options.step.settings.data.outlier_hold_enabled",
    "options.step.settings.data_description.outlier_hold_enabled",
    "options.step.settings.data.zone_snap_enabled",
    "options.step.settings.data_description.zone_snap_enabled",
    "options.step.settings.data.local_eid_resolution_enabled",
    "options.step.settings.data_description.local_eid_resolution_enabled",
    "exceptions.local_eid_resolution_disabled.message",
    "entity.device_tracker.device.state_attributes.measured_latitude.name",
    "entity.device_tracker.device.state_attributes.measured_longitude.name",
    "entity.device_tracker.last_location.state_attributes.measured_latitude.name",
    "entity.device_tracker.last_location.state_attributes.measured_longitude.name",
    "entity.sensor.outlier_hold.name",
    "entity.sensor.outlier_hold.state.none",
    "entity.sensor.outlier_hold.state.held",
    "entity.sensor.outlier_hold.state.unconfirmed",
    "entity.number.location_poll_interval.name",
    "entity.number.location_poll_interval.state_attributes.next_automatic_poll.name",
    "entity.number.location_poll_interval.state_attributes.last_automatic_interval_s.name",
    "config.step.device_selection.data_description.location_poll_interval",
    "options.step.settings.data_description.location_poll_interval",
    "services.stop_beacon_clock_search.name",
    "services.stop_beacon_clock_search.description",
    "device.fmdn_device_beacon.name",
    "device.fmdn_device_headphones.name",
    "device.fmdn_device_keys.name",
    "device.fmdn_device_watch.name",
    "device.fmdn_device_wallet.name",
    "device.fmdn_device_bag.name",
    "device.fmdn_device_laptop.name",
    "device.fmdn_device_car.name",
    "device.fmdn_device_remote_control.name",
    "device.fmdn_device_badge.name",
    "device.fmdn_device_bike.name",
    "device.fmdn_device_camera.name",
    "device.fmdn_device_cat.name",
    "device.fmdn_device_charger.name",
    "device.fmdn_device_clothing.name",
    "device.fmdn_device_dog.name",
    "device.fmdn_device_notebook.name",
    "device.fmdn_device_passport.name",
    "device.fmdn_device_phone.name",
    "device.fmdn_device_speaker.name",
    "device.fmdn_device_tablet.name",
    "device.fmdn_device_toy.name",
    "device.fmdn_device_umbrella.name",
    "device.fmdn_device_stylus.name",
    "device.fmdn_device_earbuds.name",
    "device.fmdn_device_generic.name",
    "issues.orphaned_token_files.title",
    "issues.orphaned_token_files.fix_flow.step.confirm.title",
    "issues.orphaned_token_files.fix_flow.step.confirm.description",
    "issues.orphaned_token_files.fix_flow.step.confirm.submit",
    "issues.orphaned_token_files.fix_flow.abort.files_not_deleted",
    "issues.orphaned_token_files.fix_flow.abort.nothing_to_delete",
    "issues.orphaned_token_files.fix_flow.abort.storage_not_readable",
)

# Keys whose English text changed with a feature. The same predicate applies:
# a language that kept or copied the new English text is reported, so an
# English copy of a changed text is caught like one of a new text.
CHANGED_KEYS: tuple[str, ...] = (
    "config.step.device_selection.data.location_poll_interval",
    "options.step.settings.data.location_poll_interval",
    "config.step.device_selection.description",
    "options.step.settings.description",
    "services.recover_beacon_clock.description",
    "options.step.settings.data_description.delete_caches_on_remove",
)

# Texts that quote numbers of the code; each language must carry each number.
TOLERANCE_KEYS: tuple[str, ...] = (
    "config.step.device_selection.data_description.location_poll_interval",
    "options.step.settings.data_description.location_poll_interval",
)
TOLERANCE_NUMBERS: tuple[str, ...] = (
    str(POLL_DEVICE_OUTER_TIMEOUT_S),
    str(LOCATION_REQUEST_TIMEOUT_S),
    str(TRACKER_POLL_INTERVAL_MIN_S // 60),
)

# The discovery card title is the account address alone; there is no word to
# translate.
_PLACEHOLDER_ONLY = "placeholder only, no translatable text"
# A device-type name that the language uses as it is.
_LOANWORD = "the English word is the usual name of the device in this language"

# (language file name, key) -> reason why the English value is correct there.
ALLOWED_IDENTICAL: Mapping[tuple[str, str], str] = {
    ("de.json", "config.flow_title"): _PLACEHOLDER_ONLY,
    ("es.json", "config.flow_title"): _PLACEHOLDER_ONLY,
    ("fr.json", "config.flow_title"): _PLACEHOLDER_ONLY,
    ("he.json", "config.flow_title"): _PLACEHOLDER_ONLY,
    ("it.json", "config.flow_title"): _PLACEHOLDER_ONLY,
    ("nl.json", "config.flow_title"): _PLACEHOLDER_ONLY,
    ("pl.json", "config.flow_title"): _PLACEHOLDER_ONLY,
    ("pt-BR.json", "config.flow_title"): _PLACEHOLDER_ONLY,
    ("pt.json", "config.flow_title"): _PLACEHOLDER_ONLY,
    ("de.json", "device.fmdn_device_beacon.name"): _LOANWORD,
    ("de.json", "device.fmdn_device_laptop.name"): _LOANWORD,
    ("de.json", "device.fmdn_device_tablet.name"): _LOANWORD,
    ("fr.json", "device.fmdn_device_badge.name"): _LOANWORD,
    ("it.json", "device.fmdn_device_tablet.name"): _LOANWORD,
    ("nl.json", "device.fmdn_device_beacon.name"): _LOANWORD,
    ("nl.json", "device.fmdn_device_camera.name"): _LOANWORD,
    ("nl.json", "device.fmdn_device_laptop.name"): _LOANWORD,
    ("nl.json", "device.fmdn_device_stylus.name"): _LOANWORD,
    ("nl.json", "device.fmdn_device_tablet.name"): _LOANWORD,
    ("pl.json", "device.fmdn_device_laptop.name"): _LOANWORD,
    ("pl.json", "device.fmdn_device_tablet.name"): _LOANWORD,
    ("pt-BR.json", "device.fmdn_device_tablet.name"): _LOANWORD,
    ("pt.json", "device.fmdn_device_tablet.name"): _LOANWORD,
}

_MISSING = object()


def _lookup(tree: Any, key: str) -> Any:
    node = tree
    for part in key.split("."):
        if not isinstance(node, Mapping) or part not in node:
            return _MISSING
        node = node[part]
    return node


def _empty(value: Any) -> bool:
    return value is _MISSING or not isinstance(value, str) or not value.strip()


def localization_findings(
    strings: Mapping[str, Any],
    english: Mapping[str, Any],
    others: Mapping[str, Mapping[str, Any]],
    keys: tuple[str, ...],
    allowed: Mapping[tuple[str, str], str],
) -> list[str]:
    """Return one line per finding; an empty list means every key is localized."""
    findings: list[str] = []
    for key in keys:
        en_value = _lookup(english, key)
        strings_value = _lookup(strings, key)
        if _empty(en_value) or _empty(strings_value):
            findings.append(f"MISSING en/strings {key}")
            continue
        if en_value != strings_value:
            findings.append(f"MISMATCH en/strings {key}")
        for name in sorted(others):
            value = _lookup(others[name], key)
            if _empty(value):
                findings.append(f"MISSING {name} {key}")
            elif value == en_value and (name, key) not in allowed:
                findings.append(f"ENGLISH {name} {key}")
    return findings


def tolerance_findings(
    files: Mapping[str, Mapping[str, Any]],
    keys: tuple[str, ...],
    numbers: tuple[str, ...],
) -> list[str]:
    """Return one line per file and key whose text lacks one of ``numbers``.

    A number counts only on its own, so ``5`` is not found inside ``65``.
    """
    findings: list[str] = []
    for key in keys:
        for name in sorted(files):
            value = _lookup(files[name], key)
            if _empty(value) or any(
                re.search(rf"(?<!\d){re.escape(number)}(?!\d)", value) is None
                for number in numbers
            ):
                findings.append(f"TOLERANCE {name} {key}")
    return findings


def _load(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _language_files() -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    translations = _ROOT / "translations"
    others = {
        path.name: _load(path)
        for path in sorted(translations.glob("*.json"))
        if path.name != "en.json"
    }
    return _load(_ROOT / "strings.json"), _load(translations / "en.json"), others


def test_new_keys_are_localized() -> None:
    """Every key in NEW_KEYS and CHANGED_KEYS is translated in every language file."""
    strings, english, others = _language_files()
    findings = localization_findings(
        strings, english, others, NEW_KEYS + CHANGED_KEYS, ALLOWED_IDENTICAL
    )
    assert not findings, "\n".join(findings)


def test_tolerance_numbers_in_all_languages() -> None:
    """The poll interval texts quote 65 s, 30 s and 5 minutes in every file."""
    strings, english, others = _language_files()
    files = {"strings.json": strings, "en.json": english, **others}
    assert TOLERANCE_NUMBERS == ("65", "30", "5")
    findings = tolerance_findings(files, TOLERANCE_KEYS, TOLERANCE_NUMBERS)
    assert not findings, "\n".join(findings)


def test_tolerance_predicate_reports_a_missing_number() -> None:
    """Negative path: a text without one of the numbers names file and key."""
    key = "options.step.settings.data_description.location_poll_interval"

    def tree(text: str) -> dict[str, Any]:
        return {
            "options": {
                "step": {
                    "settings": {"data_description": {"location_poll_interval": text}}
                }
            }
        }

    files = {
        "de.json": tree("bis zu sechzig s, rund 30 s, ab 5 min"),
        "it.json": tree("fino a 65 s, circa 30 s, da 5 min"),
        "pl.json": tree("do 65 s, około 30 s"),
        "nl.json": {},
    }

    assert tolerance_findings(files, (key,), ("65", "30", "5")) == [
        f"TOLERANCE de.json {key}",
        f"TOLERANCE nl.json {key}",
        f"TOLERANCE pl.json {key}",
    ]


def test_predicate_reports_each_kind_of_finding() -> None:
    """Negative path: the predicate names exactly the defective files and keys."""
    key = "entity.switch.demo.name"
    missing_key = "entity.switch.absent.name"
    unequal_key = "entity.switch.unequal.name"

    def tree(**names: str) -> dict[str, Any]:
        return {"entity": {"switch": {k: {"name": v} for k, v in names.items()}}}

    english = tree(demo="Demo", unequal="Unequal")
    strings = tree(demo="Demo", unequal="Different")
    others = {
        "de.json": tree(demo="Vorführung", unequal="Ungleich"),
        "it.json": tree(demo="Demo", unequal="Disuguale"),
        "nl.json": tree(demo="   ", unequal="Ongelijk"),
        "pl.json": tree(unequal="Nierówny"),
    }

    findings = localization_findings(
        strings, english, others, (key, missing_key, unequal_key), {}
    )

    assert findings == [
        f"ENGLISH it.json {key}",
        f"MISSING nl.json {key}",
        f"MISSING pl.json {key}",
        f"MISSING en/strings {missing_key}",
        f"MISMATCH en/strings {unequal_key}",
    ]
    assert localization_findings(
        strings, english, others, (key,), {("it.json", key): "brand name"}
    ) == [f"MISSING nl.json {key}", f"MISSING pl.json {key}"]
