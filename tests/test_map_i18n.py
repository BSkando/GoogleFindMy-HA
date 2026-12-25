# tests/test_map_i18n.py
"""Unit tests for the map-view localization catalog (``map_i18n``).

Covers the pure catalog invariants and resolution helpers without the HTTP
stack: completeness (same key set and non-empty values across every locale),
three-stage language resolution with English fallback, region normalization,
the minimal plural helper, and RTL detection.
"""

from __future__ import annotations

import re

import pytest

from custom_components.googlefindmy import map_i18n
from custom_components.googlefindmy.map_i18n import (
    MAP_LABELS,
    SHARE_LABELS,
    format_showing,
    is_rtl,
    resolve_locale,
    resolve_map_labels,
    resolve_share_labels,
)

_EXPECTED_LOCALES = {"de", "en", "es", "fr", "he", "it", "nl", "pl", "pt-BR", "pt"}


def test_all_ten_locales_present() -> None:
    """The catalog ships exactly the ten locales the repo maintains."""
    assert set(MAP_LABELS) == _EXPECTED_LOCALES


def test_every_locale_has_the_english_key_set_and_nonempty_values() -> None:
    """Completeness guard: no locale may drop a key or carry an empty value.

    This is the core of the "all languages covered" requirement: every locale
    must expose the exact ``en`` key set (no missing, no extra key) AND every
    value must be a non-empty string. The non-empty check closes the blind spot
    a pure key-set comparison would leave (an empty ``""`` label would pass a
    key-only guard but render a blank UI string).
    """
    english_keys = set(MAP_LABELS["en"])
    assert english_keys, "English reference catalog must not be empty"

    for locale, labels in MAP_LABELS.items():
        assert set(labels) == english_keys, (
            f"locale {locale!r} key set differs from en: "
            f"missing={english_keys - set(labels)}, extra={set(labels) - english_keys}"
        )
        for key, value in labels.items():
            assert isinstance(value, str) and value.strip() != "", (
                f"locale {locale!r} key {key!r} must be a non-empty string, got {value!r}"
            )


def test_no_catalog_value_contains_a_single_quote() -> None:
    """Copy tooltips are injected into single-quoted HTML attributes.

    The client JS builds ``title='...'``/``aria-label='...'`` attributes by
    concatenating catalog values into single-quoted attributes (mirroring the
    pre-existing English literals). A value containing ``'`` would break the
    attribute, so the catalog must stay single-quote free.
    """
    for locale, labels in MAP_LABELS.items():
        for key, value in labels.items():
            assert "'" not in value, (
                f"locale {locale!r} key {key!r} contains a single quote"
            )


def test_resolve_none_and_unknown_fall_back_to_english() -> None:
    """A missing or unknown language yields the English label set."""
    english = MAP_LABELS["en"]
    assert resolve_map_labels(None) == english
    assert resolve_map_labels("") == english
    assert resolve_map_labels("   ") == english
    assert resolve_map_labels("xx") == english
    assert resolve_map_labels("zz-ZZ") == english


def test_resolve_exact_code_is_case_insensitive() -> None:
    """Exact codes resolve regardless of case, including region-qualified ones."""
    assert resolve_map_labels("de")["source"] == MAP_LABELS["de"]["source"]
    assert resolve_map_labels("DE")["source"] == MAP_LABELS["de"]["source"]
    assert resolve_map_labels("pt-BR")["end_time"] == MAP_LABELS["pt-BR"]["end_time"]
    assert resolve_map_labels("pt-br")["end_time"] == MAP_LABELS["pt-BR"]["end_time"]


def test_pt_br_is_preferred_over_base_pt() -> None:
    """The exact ``pt-BR`` code wins over the base ``pt`` (distinct values)."""
    assert MAP_LABELS["pt-BR"]["end_time"] != MAP_LABELS["pt"]["end_time"]
    assert resolve_map_labels("pt-BR")["end_time"] == MAP_LABELS["pt-BR"]["end_time"]


def test_region_qualified_code_falls_back_to_base_language() -> None:
    """A region-qualified code with no exact match uses the base language."""
    # de-DE has no exact entry -> base 'de'.
    assert resolve_map_labels("de-DE")["source"] == MAP_LABELS["de"]["source"]
    # pt-PT has no exact entry -> base 'pt' (not pt-BR).
    assert resolve_map_labels("pt-PT")["end_time"] == MAP_LABELS["pt"]["end_time"]


def test_resolve_returns_a_defensive_copy() -> None:
    """Mutating the resolved dict must not corrupt the shared catalog."""
    labels = resolve_map_labels("de")
    labels["source"] = "TAMPERED"
    assert MAP_LABELS["de"]["source"] != "TAMPERED"


def test_format_showing_singular_vs_plural() -> None:
    """``format_showing`` selects singular only for exactly one point."""
    english = resolve_map_labels("en")
    assert format_showing(english, 1) == "Showing 1 point"
    assert format_showing(english, 0) == "Showing 0 points"
    assert format_showing(english, 2) == "Showing 2 points"
    assert format_showing(english, 42) == "Showing 42 points"


def test_format_showing_localizes_and_substitutes_count() -> None:
    """The plural helper works per locale and substitutes ``{n}``."""
    german = resolve_map_labels("de")
    assert format_showing(german, 1) == "1 Punkt angezeigt"
    assert format_showing(german, 3) == "3 Punkte angezeigt"
    # No literal placeholder must survive.
    assert "{n}" not in format_showing(german, 5)


def test_is_rtl_detection() -> None:
    """Only Hebrew (and its region variants) is right-to-left."""
    assert is_rtl("he") is True
    assert is_rtl("he-IL") is True
    assert is_rtl("HE") is True
    assert is_rtl("en") is False
    assert is_rtl("de") is False
    assert is_rtl(None) is False
    assert is_rtl("") is False


def test_rtl_languages_constant_is_a_frozenset() -> None:
    """RTL set is an immutable frozenset containing Hebrew."""
    assert isinstance(map_i18n.RTL_LANGUAGES, frozenset)
    assert "he" in map_i18n.RTL_LANGUAGES


def test_filters_summary_key_present_and_localized() -> None:
    """The collapsible-filters summary label exists and is localized.

    The generic completeness guard already forces the key into every locale
    (all must mirror ``en``); this pins the concrete reference values so a
    silent English-only or empty translation cannot slip through.
    """
    for locale in _EXPECTED_LOCALES:
        assert "filters_summary" in MAP_LABELS[locale], (
            f"locale {locale!r} is missing 'filters_summary'"
        )
    assert MAP_LABELS["en"]["filters_summary"] == "Filters"
    assert MAP_LABELS["de"]["filters_summary"] == "Filter"


def test_filters_summary_resolves_via_language_lookup() -> None:
    """The new key flows through the standard three-stage resolver."""
    assert resolve_map_labels("de")["filters_summary"] == "Filter"
    assert resolve_map_labels("de-DE")["filters_summary"] == "Filter"
    assert resolve_map_labels("xx")["filters_summary"] == "Filters"


def test_no_catalog_value_contains_html_metacharacters() -> None:
    """No value may carry markup characters.

    Catalog values reach the browser through two paths: interpolated into HTML
    text nodes (map panel, asset-failure page) and serialized into the client
    JSON. Escaping happens at the interpolation site, so this guard is about the
    catalog staying plain text: a stray ``<`` or ``&`` in a translation would
    either show up escaped to the user or, in a future unescaped call site,
    become markup.
    """
    for locale, labels in MAP_LABELS.items():
        for key, value in labels.items():
            for character in ("<", ">", "&", '"'):
                assert character not in value, (
                    f"locale {locale!r} key {key!r} contains {character!r}; "
                    "keep catalog values plain text"
                )


def test_assets_unavailable_keys_present_and_really_translated() -> None:
    """The asset-failure page has its own localized title and message.

    The completeness guard only forces the *keys* into every locale: a verbatim
    copy of the English text would satisfy it and ship an English error page to
    a German user. This pins that every non-English locale carries its own
    wording.
    """
    english = MAP_LABELS["en"]
    assert english["assets_unavailable_title"] == "Map unavailable"
    assert english["assets_unavailable_body"] == (
        "The map assets shipped with this integration could not be read. "
        "Reinstall the integration and reload Home Assistant."
    )

    for locale in _EXPECTED_LOCALES - {"en"}:
        labels = MAP_LABELS[locale]
        for key in ("assets_unavailable_title", "assets_unavailable_body"):
            assert labels[key] != english[key], (
                f"locale {locale!r} still carries the English {key!r}"
            )

    assert MAP_LABELS["de"]["assets_unavailable_title"] == "Karte nicht verfügbar"


def test_assets_unavailable_resolves_via_language_lookup() -> None:
    """The failure-page keys flow through the standard three-stage resolver."""
    assert (
        resolve_map_labels("de")["assets_unavailable_title"] == "Karte nicht verfügbar"
    )
    assert (
        resolve_map_labels("de-DE")["assets_unavailable_title"]
        == "Karte nicht verfügbar"
    )
    assert (
        resolve_map_labels("pt-BR")["assets_unavailable_body"]
        == MAP_LABELS["pt-BR"]["assets_unavailable_body"]
    )
    assert resolve_map_labels("xx")["assets_unavailable_title"] == "Map unavailable"


# ------------------------------- Share dialog -------------------------------

# The names of the dashboard card and its action in Home Assistant 2026.12.
_CARD_AND_ACTION = {
    "en": ("Shortcut", "Navigate"),
    "de": ("Verkn\u00fcpfung", "Navigieren"),
    "es": ("Acceso directo", "Navegar"),
    "fr": ("Raccourci", "Naviguer"),
    "he": (
        "\u05e7\u05d9\u05e6\u05d5\u05e8 \u05d3\u05e8\u05da",
        "\u05e0\u05d5\u05d5\u05d8",
    ),
    "it": ("Combinazione rapida", "Vai a"),  # codespell:ignore vai
    "nl": ("Snelkoppeling", "Navigeer"),
    "pl": ("Skr\u00f3t", "Przejd\u017a"),
    "pt-BR": ("Atalho", "Navegar"),
    "pt": ("Atalho", "Navegar"),
}


def test_the_share_labels_are_complete_plain_text_in_every_locale() -> None:
    assert set(SHARE_LABELS) == _EXPECTED_LOCALES
    english = SHARE_LABELS["en"]
    for locale, labels in SHARE_LABELS.items():
        assert list(labels) == list(english), locale
        for key, value in labels.items():
            assert value.strip(), (locale, key)
            assert not set(value) & set("'<>&\""), (locale, key)
            placeholders = re.findall(r"\{\w+\}", value)
            assert placeholders == re.findall(r"\{\w+\}", english[key]), (locale, key)


@pytest.mark.parametrize("locale", sorted(_EXPECTED_LOCALES - {"en"}))
def test_the_share_labels_are_translated(locale: str) -> None:
    same = {k for k, v in SHARE_LABELS[locale].items() if v == SHARE_LABELS["en"][k]}
    assert same <= {"name"}


@pytest.mark.parametrize("locale", sorted(_EXPECTED_LOCALES))
def test_the_dashboard_hint_names_the_card_as_home_assistant_does(locale: str) -> None:
    hint = SHARE_LABELS[locale]["dashboard_hint"]
    assert all(name in hint for name in _CARD_AND_ACTION[locale])


@pytest.mark.parametrize("locale", sorted(_EXPECTED_LOCALES))
def test_the_hint_for_a_public_link_names_the_shared_history(locale: str) -> None:
    assert "7" in SHARE_LABELS[locale]["public_hint"]


def test_the_share_labels_resolve_like_those_of_the_map() -> None:
    assert [resolve_locale(x) for x in ("PT-br", "pt-PT", "de-AT", "xx", None)] == [
        "pt-BR",
        "pt",
        "de",
        "en",
        "en",
    ]
    labels = resolve_share_labels("de-DE")
    assert labels["share"] == "Teilen"
    assert labels["unknown_device"] == MAP_LABELS["de"]["unknown_device"]
    labels["share"] = "TAMPERED"
    assert resolve_share_labels("de")["share"] == "Teilen"
