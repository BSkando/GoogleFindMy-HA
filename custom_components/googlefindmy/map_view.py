# custom_components/googlefindmy/map_view.py
"""Map view for Google Find My Device locations."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import secrets
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from html import escape
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlencode

from aiohttp import hdrs, web
from homeassistant.auth.models import User
from homeassistant.auth.permissions.const import POLICY_READ
from homeassistant.components.http import KEY_AUTHENTICATED, KEY_HASS_USER
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er
from homeassistant.util import dt as dt_util

from . import map_access
from .const import DOMAIN
from .ha_typing import HomeAssistantView
from .location_row_markers import POSITION_SEEN_KEY
from .map_i18n import format_showing, is_rtl, resolve_map_labels
from .vendor.openlocationcode import encode as _encode_plus_code

_LOGGER = logging.getLogger(__name__)

_COORDINATOR_CLASS: type[Any] | None = None


def _resolve_coordinator_class() -> type[Any]:
    """Import the coordinator lazily to avoid pulling in HTTP at import time."""

    global _COORDINATOR_CLASS
    if _COORDINATOR_CLASS is None:
        from .coordinator import GoogleFindMyCoordinator as _GoogleFindMyCoordinator

        _COORDINATOR_CLASS = _GoogleFindMyCoordinator
    return _COORDINATOR_CLASS


def _resolve_language(hass: Any) -> str | None:
    """Best-effort read of the Home Assistant UI language.

    Returns the configured ``hass.config.language`` when present, otherwise
    ``None`` so the label resolver falls back to English. Read defensively via
    ``getattr`` so a degraded or stubbed ``hass`` (no ``config``) never crashes
    the map render; a missing language is a fail-safe English page, not an error.
    """

    config = getattr(hass, "config", None)
    language = getattr(config, "language", None)
    return language if isinstance(language, str) else None


# Inline SVG "content copy" icon (no icon-font dependency). Braceless, so it is
# safe to interpolate into the map HTML f-string via a single placeholder.
_MAP_COPY_ICON_SVG = (
    '<svg viewBox="0 0 24 24" width="14" height="14" aria-hidden="true">'
    '<path fill="currentColor" d="M16 1H4a2 2 0 0 0-2 2v12h2V3h12V1zm3 4H8a2 2 '
    "0 0 0-2 2v14a2 2 0 0 0 2 2h11a2 2 0 0 0 2-2V7a2 2 0 0 0-2-2zm0 16H8V7h11v14z"
    '"/></svg>'
)

# Clipboard copy helper injected once into the map <script>. Defined as a plain
# (non-f) string so its literal JS braces need no doubling; it is interpolated
# into the f-string via a single ``{_MAP_COPY_HELPER_JS}`` placeholder.
#
# Secure-context aware: navigator.clipboard is undefined on plain-LAN
# http://<ip>:8123 (window.isSecureContext === false); fall back to a hidden
# textarea + execCommand so copy still works outside HTTPS / Nabu Casa.
_MAP_COPY_HELPER_JS = """
        function gfmyFlashCopied(iconEl) {
            if (!iconEl) { return; }
            iconEl.classList.add('gfmy-copied');
            setTimeout(function() { iconEl.classList.remove('gfmy-copied'); }, 1000);
        }
        function gfmyFallbackCopy(value) {
            var ta = document.createElement('textarea');
            ta.value = value;            // property assignment, never innerHTML
            ta.setAttribute('readonly', '');
            ta.style.position = 'absolute';
            ta.style.left = '-9999px';
            document.body.appendChild(ta);
            ta.select();
            try { document.execCommand('copy'); } catch (e) { /* no-op */ }
            document.body.removeChild(ta);
        }
        function gfmyCopyToClipboard(value, iconEl) {
            if (navigator.clipboard && navigator.clipboard.writeText) {
                navigator.clipboard.writeText(value).then(
                    function() { gfmyFlashCopied(iconEl); },
                    function() { gfmyFallbackCopy(value); gfmyFlashCopied(iconEl); }
                );
                return;
            }
            gfmyFallbackCopy(value);
            gfmyFlashCopied(iconEl);
        }
"""

# Script of the page while the map panel shows it in a sandboxed frame. The frame
# has no address and no sign-in of its own, so it asks the panel by message
# (``frontend/googlefindmy-map-panel.js``) for what the stand-alone page does with
# its URL and share token. The nonce is new for every page; the panel receives it
# in a response header, so both sides can tell the page the server built from
# anything else that might run in the frame.
_MAP_EMBED_BRIDGE_JS = """
        var GFMY_NONCE = '__GFMY_NONCE__';
        function gfmyAskPanel(type, params) {
            // The page cannot name the origin of the window it is shown in. The
            // message holds nothing but the filters or a tile, and the nonce.
            window.parent.postMessage(
                { type: 'gfmy-map:' + type, nonce: GFMY_NONCE, params: params }, '*');
        }
        window.addEventListener('message', function (event) {
            var data = event.data;
            if (event.source !== window.parent || !data || data.nonce !== GFMY_NONCE) {
                return;
            }
            if (data.type === 'gfmy-map:tile-token') {
                gfmyUseTileToken(data.token);
            } else if (data.type === 'gfmy-map:osm-tile') {
                gfmyShowOsmTile(data.tile, data.image);
            } else if (data.type === 'gfmy-map:copy-public-link') {
                gfmyOfferLink(data.url, document.getElementById('gfmy-copy-public'));
            }
        });
        function gfmyOfferLink(link, button) {
            var field = document.getElementById('gfmy-link');
            field.hidden = false;
            field.value = typeof link === 'string' ? link : GFMY_LABELS.link_unavailable;
            // The field stays: where the browser refuses the clipboard, the
            // link can still be copied by hand.
            if (typeof link === 'string') { gfmyCopyToClipboard(link, button); }
        }
"""

# A link in the page opens a tab: inside the frame it would replace the map.
_MAP_EMBED_HEAD = """
    <base target="_blank">
    <style>
        .controls { max-height: calc(100vh - 60px); overflow-y: auto; }
        .gfmy-links { border-top: 1px solid #eee; margin-top: 5px; }
        .gfmy-links p { font-size: 12px; color: #666; margin: 4px 0 10px; }
        .gfmy-links button.gfmy-copied { background: #28a745; }
        #gfmy-link { width: 100%; padding: 5px; }
    </style>"""

_MAP_EMBED_LINKS_JS = """
        document.getElementById('gfmy-copy-dashboard').onclick = function () {
            gfmyOfferLink(__GFMY_PANEL_PATH__, this);
        };
        var gfmyPublicButton = document.getElementById('gfmy-copy-public');
        if (gfmyPublicButton) {
            gfmyPublicButton.onclick = function () { gfmyAskPanel('copy-public-link'); };
        }"""


# The page can run before its new frame has a size, and Leaflet would then fit the
# view to a map of 0x0 pixels. The observer reports the first real size.
_MAP_EMBED_DRAW_JS = """new ResizeObserver(function (_entries, observer) {
            var size = map.getContainer();
            if (!size.clientWidth || !size.clientHeight) { return; }
            observer.disconnect();
            map.invalidateSize();
            drawMap();
        }).observe(map.getContainer());"""


def _embed_links_html(labels: Mapping[str, str], embed: _Embed) -> str:
    """Return the buttons that copy the panel link and, for admins, the share link."""

    def button(name: str) -> str:
        return (
            f'<button id="gfmy-copy-{name}">{escape(labels[f"copy_{name}_link"])}'
            f"</button>\n            <p>{escape(labels[f'{name}_link_hint'])}</p>"
        )

    buttons = [button("dashboard")]
    if embed.offer_public_link:
        buttons.append(button("public"))
    return f"""
        <details class="gfmy-links">
            <summary>{escape(labels["links_summary"])}</summary>
            {"".join(buttons)}
            <input id="gfmy-link" readonly hidden onfocus="this.select()">
        </details>"""


# Tile layer of the map, in two variants. Defined as plain (non-f) strings so
# their literal JS braces and the Leaflet placeholders ``{z}``/``{x}``/``{y}``/
# ``{token}`` need no doubling; ``_tile_layer_js`` fills the ``__GFMY_*__``
# placeholders and the result is interpolated into the f-string template via a
# single ``{tile_layer_js}`` placeholder.
#
# Fallback (any Core without ``map_tiles``): tiles come straight from
# OpenStreetMap as before. The URL is the one hostname the OSMF tile usage
# policy names; ``referrerPolicy: 'origin'`` identifies the requests without
# leaking the page path (and its token).
_MAP_TILE_LAYER_OSM_JS = """L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png', {
            attribution: '__GFMY_ATTRIBUTION__',
            referrerPolicy: 'origin'
        }).addTo(map);"""

# The same tiles inside the panel. OpenStreetMap answers a request without a
# referrer with an "access blocked" image, and a sandboxed frame never sends one,
# whatever the policy says. So the panel fetches each tile and hands the image over.
_MAP_TILE_LAYER_OSM_EMBED_JS = """var gfmyAwaitedTiles = {};
        new (L.GridLayer.extend({
            createTile: function (coords, done) {
                var img = document.createElement('img');
                var key = [coords.z, coords.x, coords.y].join('/');
                img.alt = '';
                img.onload = function () {
                    URL.revokeObjectURL(img.src);
                    done(null, img);
                };
                (gfmyAwaitedTiles[key] = gfmyAwaitedTiles[key] || []).push(
                    { img: img, done: done });
                gfmyAskPanel('osm-tile', { tile: key });
                return img;
            }
        }))({ attribution: '__GFMY_ATTRIBUTION__', maxZoom: 18 }).addTo(map);
        function gfmyShowOsmTile(key, image) {
            var awaited = gfmyAwaitedTiles[key] || [];
            delete gfmyAwaitedTiles[key];
            awaited.forEach(function (tile) {
                if (image instanceof Blob) {
                    tile.img.src = URL.createObjectURL(image);
                } else {
                    tile.done(new Error('no tile'), tile.img);
                }
            });
        }"""

# Proxy (Core >= 2026.9 with ``map_tiles``): tiles are fetched from this
# instance, which forwards them to OpenStreetMap with an application
# User-Agent, a contact address and a cache. The URL is root-relative, so it
# works behind a reverse proxy and through Nabu Casa. ``referrerPolicy:
# 'no-referrer'`` is stricter than the ``'origin'`` of the direct layer: the
# requests go to this instance, which needs no identifying referrer (the OSMF
# policy is satisfied by Core's own User-Agent), so nothing is sent at all.
# Core already serves the page with ``Referrer-Policy: no-referrer``
# (``homeassistant.components.http.headers``); the explicit policy keeps the
# property independent of that header. Without it, a browser default of
# ``strict-origin-when-cross-origin`` would send the full page URL, share token
# included, once per tile into any access log.
# Leaflet substitutes ``{token}`` from the layer options on every request,
# which is what makes a refreshed token take effect without rebuilding the
# layer.
_MAP_TILE_LAYER_PROXY_JS = """var gfmyTileLayer = L.tileLayer('__GFMY_TILE_URL__', {
            attribution: '__GFMY_ATTRIBUTION__',
            maxNativeZoom: __GFMY_MAX_NATIVE_ZOOM__,
            referrerPolicy: 'no-referrer',
            token: __GFMY_TILE_TOKEN__
        }).addTo(map);
        var GFMY_TILE_TOKEN_REFRESH_THROTTLE_MS = 30000;
        var gfmyLastTileTokenRefresh = 0;
        // An <img> exposes no status, so a 403 from a rotated token is only
        // visible as tileerror; throttled like the frontend (30 s); an
        // unchanged token means the failure was not the token, so no redraw.
        gfmyTileLayer.on('tileerror', function () {
            var now = Date.now();
            if (now - gfmyLastTileTokenRefresh < GFMY_TILE_TOKEN_REFRESH_THROTTLE_MS) {
                return;
            }
            gfmyLastTileTokenRefresh = now;
__GFMY_REFRESH__        });"""


# How the page gets a new tile token: the stand-alone page with its share token
# from this integration, the embedded one from the panel, which asks Core for it.
_MAP_TILE_REFRESH_JS = """            var shareToken = new URL(window.location).searchParams.get('token');
            if (!shareToken) {
                return;
            }
            // The share token travels in a header, not in the URL, so it does
            // not end up in the request line of an access log. The referrer
            // policy sends at most the origin (never the page URL with its
            // token), whatever Core's page header says; the origin of a
            // same-origin JSON call to this instance reveals nothing.
            fetch('__GFMY_REFRESH_PATH__', {
                cache: 'no-store',
                referrerPolicy: 'origin',
                headers: { '__GFMY_TOKEN_HEADER__': shareToken }
            })
                .then(function (response) {
                    if (!response.ok) {
                        return null;
                    }
                    return response.json();
                })
                .then(function (body) {
                    if (body && typeof body.token === 'string' && body.token !== gfmyTileLayer.options.token) {
                        gfmyTileLayer.options.token = body.token;
                        gfmyTileLayer.redraw();
                    }
                })
                .catch(function () {});
"""
_MAP_TILE_REFRESH_EMBED_JS = "            gfmyAskPanel('tile-token');\n"
_MAP_TILE_USE_TOKEN_EMBED_JS = """
        function gfmyUseTileToken(token) {
            if (typeof token === 'string' && token !== gfmyTileLayer.options.token) {
                gfmyTileLayer.options.token = token;
                gfmyTileLayer.redraw();
            }
        }"""


def _tile_layer_js(token: str | None, *, embedded: bool = False) -> str:
    """Return the tile layer script for the page: proxy with a token, else OSM."""
    if token is None:
        script = _MAP_TILE_LAYER_OSM_EMBED_JS if embedded else _MAP_TILE_LAYER_OSM_JS
        return script.replace("__GFMY_ATTRIBUTION__", _OSM_ATTRIBUTION)
    script = _MAP_TILE_LAYER_PROXY_JS.replace(
        "__GFMY_REFRESH__",
        _MAP_TILE_REFRESH_EMBED_JS if embedded else _MAP_TILE_REFRESH_JS,
    )
    if embedded:
        script += _MAP_TILE_USE_TOKEN_EMBED_JS
    return (
        script.replace("__GFMY_TILE_URL__", _MAP_TILES_RASTER_URL)
        .replace("__GFMY_ATTRIBUTION__", _OSM_ATTRIBUTION)
        .replace("__GFMY_MAX_NATIVE_ZOOM__", str(_MAP_TILES_RASTER_MAX_NATIVE_ZOOM))
        .replace("__GFMY_TILE_TOKEN__", json.dumps(token))
        .replace("__GFMY_REFRESH_PATH__", _MAP_TILES_TOKEN_REFRESH_PATH)
        .replace("__GFMY_TOKEN_HEADER__", _MAP_TILES_TOKEN_HEADER)
    )


def _plus_code_for(lat: float, lon: float) -> str | None:
    """Return the full 10-digit Plus Code for a coordinate, or None if invalid.

    Offline, deterministic, no API key. Guards non-finite (NaN/inf) inputs so a
    corrupted fix yields no code rather than a bogus one. The 10-digit code is an
    11-character string including the ``+`` separator (e.g. ``8FVC9G8F+6X``).
    """
    try:
        if not math.isfinite(lat) or not math.isfinite(lon):
            return None
        return _encode_plus_code(float(lat), float(lon), 10)
    except (ValueError, TypeError):
        return None


def _build_location_entry(
    *,
    lat: float,
    lon: float,
    accuracy: float,
    accuracy_estimated: bool,
    timestamp: str,
    last_seen: float,
    is_own_report: Any,
    semantic_location: Any,
) -> dict[str, Any]:
    """Build one map location payload dict, incl. the derived Plus Code.

    Extracted as a pure module function so the server-side ``plus_code`` wiring
    is unit-testable without the HTTP stack. All pre-existing fields are passed
    through unchanged; ``plus_code`` is the only added key.
    """
    return {
        "lat": lat,
        "lon": lon,
        "accuracy": accuracy,
        "accuracy_estimated": accuracy_estimated,
        "timestamp": timestamp,
        "last_seen": last_seen,
        "is_own_report": is_own_report,
        "semantic_location": semantic_location,
        "plus_code": _plus_code_for(lat, lon),
    }


_SAFE_ACCURACY: Any = None


def _resolve_safe_accuracy() -> Any:
    """Import the canonical GPS accuracy normalizer lazily.

    ``safe_accuracy`` lives under the coordinator package, which map_view
    deliberately avoids importing at module load time (see
    ``_resolve_coordinator_class``). Resolving and caching it on first use
    preserves the same import-time guarantees while letting the map reuse the
    integration-wide accuracy policy instead of duplicating it.

    We import it as a direct attribute of ``.coordinator`` (re-exported there),
    exactly like ``_resolve_coordinator_class`` resolves the coordinator class.
    Reaching into the nested ``.coordinator.helpers.geo`` submodule instead would
    require the coordinator to be a real package, which breaks lightweight test
    loaders that install it as a plain ``ModuleType`` stub. Tests can also patch
    the cached ``_SAFE_ACCURACY`` directly or expose ``safe_accuracy`` on the stub.
    """

    global _SAFE_ACCURACY
    if _SAFE_ACCURACY is None:
        from .coordinator import safe_accuracy as _safe_accuracy

        _SAFE_ACCURACY = _safe_accuracy
    return _SAFE_ACCURACY


_IS_VALID_ACCURACY: Any = None


def _resolve_is_valid_accuracy() -> Any:
    """Import the canonical accuracy validity predicate lazily.

    ``is_valid_accuracy`` is the single source of truth for "does this raw
    gps_accuracy represent a real measurement, or would safe_accuracy fall back
    to the conservative radius?". Resolving it here (re-exported on
    ``.coordinator``, exactly like ``_resolve_safe_accuracy``) lets the map flag
    estimated points without duplicating the validity policy in Python or JS.
    """

    global _IS_VALID_ACCURACY
    if _IS_VALID_ACCURACY is None:
        try:
            from .coordinator import is_valid_accuracy as _is_valid_accuracy
        except ImportError:
            # Partial coordinator stubs (and any future re-export gaps) may not
            # expose ``is_valid_accuracy``. Fall back to a predicate that mirrors
            # the canonical geo.py policy so the map keeps rendering instead of
            # crashing the history view. Kept in sync with
            # coordinator.helpers.geo.is_valid_accuracy.
            _is_valid_accuracy = _fallback_is_valid_accuracy

        _IS_VALID_ACCURACY = _is_valid_accuracy
    return _IS_VALID_ACCURACY


# Minimum accuracy treated as a real measurement (1 millimeter). Mirrors
# coordinator.helpers.geo.MIN_VALID_ACCURACY; below this is the 0.0 error code.
_MIN_VALID_ACCURACY = 0.001


def _fallback_is_valid_accuracy(value: float | None) -> bool:
    """Mirror ``coordinator.helpers.geo.is_valid_accuracy`` without importing it.

    Used only when the canonical re-export cannot be resolved (see
    ``_resolve_is_valid_accuracy``). A value is valid when it is not None, casts
    to a finite float, and is at least ``_MIN_VALID_ACCURACY`` (0.001m).
    """

    if value is None:
        return False
    try:
        v = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(v) and v >= _MIN_VALID_ACCURACY


_RECORDED_ACCURACY_PAIR: Any = None


def _resolve_recorded_accuracy_pair() -> Any:
    """Import the canonical recorded-accuracy reader lazily.

    ``recorded_accuracy_pair`` is the single authoritative reader for the
    ``(raw_accuracy, estimated_flag)`` pair of a recorded state. Reading the
    value and its provenance flag from the same source is what stops a stale
    or fallback radius from being paired with the wrong provenance. Resolving
    it here (re-exported on ``.coordinator``, exactly like
    ``_resolve_is_valid_accuracy``) keeps the map in lockstep with the producer
    instead of re-deriving the precedence in the view.
    """

    global _RECORDED_ACCURACY_PAIR
    if _RECORDED_ACCURACY_PAIR is None:
        try:
            from .coordinator import recorded_accuracy_pair as _pair
        except ImportError:
            # Partial coordinator stubs may not expose the reader yet. Fall
            # back to a copy of the canonical precedence so the history view
            # keeps rendering. Kept in sync with
            # coordinator.helpers.geo.recorded_accuracy_pair.
            _pair = _fallback_recorded_accuracy_pair

        _RECORDED_ACCURACY_PAIR = _pair
    return _RECORDED_ACCURACY_PAIR


def _fallback_recorded_accuracy_pair(
    attributes: Any,
) -> tuple[Any, bool | None]:
    """Mirror ``coordinator.helpers.geo.recorded_accuracy_pair`` without import.

    Used only when the canonical re-export cannot be resolved (see
    ``_resolve_recorded_accuracy_pair``). Prefers the stable producer
    ``accuracy_m`` over the volatile core ``gps_accuracy`` and returns the
    producer ``accuracy_estimated`` flag, or ``None`` for legacy rows.
    """

    raw = attributes.get("accuracy_m")
    if raw is None:
        raw = attributes.get("gps_accuracy")
    flag = attributes.get("accuracy_estimated")
    return raw, (bool(flag) if flag is not None else None)


_PARSE_LAST_SEEN_TIMESTAMP: Any = None


def _resolve_parse_last_seen_timestamp() -> Any:
    """Import the canonical last_seen timestamp parser lazily.

    ``parse_last_seen_timestamp`` is the single source of truth for turning a
    recorded ``last_seen``/``last_seen_utc`` attribute (numeric epoch or ISO 8601
    string) back into epoch seconds. Resolving it here (re-exported on
    ``.coordinator``, exactly like ``_resolve_safe_accuracy``) keeps the map
    history timestamps in lockstep with the device_tracker restore path instead
    of re-deriving the parsing in the view. The stub coordinator module exposes
    it as a direct attribute (see the test loader), mirroring ``safe_accuracy``,
    so no in-view fallback copy is needed.
    """

    global _PARSE_LAST_SEEN_TIMESTAMP
    if _PARSE_LAST_SEEN_TIMESTAMP is None:
        from .coordinator import parse_last_seen_timestamp as _parse

        _PARSE_LAST_SEEN_TIMESTAMP = _parse
    return _PARSE_LAST_SEEN_TIMESTAMP


# ------------------------------- HTML Helpers -------------------------------


_LEAFLET_DIR = Path(__file__).parent / "vendor" / "leaflet"

# Every asset the rendered page embeds. Both are read in one executor hop, so a
# map request never pays two round trips and never reads a second file later on
# (`leaflet.js` used to be read only once the CSS was already cached). Keep in
# sync with `ASSETS` in `script/vendor_leaflet.py`, which vendors these files
# and whose list the CI gate checks.
_LEAFLET_ASSETS: tuple[str, ...] = ("leaflet.css", "leaflet.js")

# Process-wide because the files are read-only build artifacts of the release:
# they cannot change while Home Assistant runs, and a second config entry would
# otherwise re-read the same 160 KiB.
_LEAFLET_CACHE: dict[str, str] = {}


def _read_leaflet_assets() -> dict[str, str]:
    """Read the vendored Leaflet assets from disk.

    Blocking disk I/O: call this in an executor only, never in the event loop.
    """

    return {
        name: (_LEAFLET_DIR / name).read_text(encoding="utf-8")
        for name in _LEAFLET_ASSETS
    }


async def _async_prime_leaflet_cache(hass: HomeAssistant) -> None:
    """Fill the Leaflet cache off the event loop.

    The map page embeds Leaflet instead of pulling it from a CDN. A CDN copy
    executes third-party JavaScript on the Home Assistant origin, and the tags
    carried no `integrity` attribute, so a compromise there would have been
    unnoticeable.

    Embedding rather than serving the files is deliberate: a share link opens
    without signing in, and the panel shows the page in a frame without an
    origin, so a self-contained page works the same in both. The map draws with
    `L.circleMarker` and uses no layers control, so the image assets Leaflet's
    CSS references are never requested and nothing else has to be served.

    What embedding does NOT license is reading the files where the read lands:
    the first map request per process filled the cache from inside the request
    handler, which runs in the event loop, and Home Assistant reported it as
    `Detected blocking call to read_text` (`homeassistant/util/loop.py`). The
    read therefore happens here, in the executor, before rendering starts.
    """

    if all(name in _LEAFLET_CACHE for name in _LEAFLET_ASSETS):
        return

    # `hass` is a stand-in in several unit tests; fall back to the running loop's
    # default executor so the assets still leave the event loop there. Note the
    # limit of that safety net: the history read above dereferences
    # `self.hass.async_add_executor_job` unconditionally, so a stand-in without
    # the method only reaches this branch when no entity id resolved. The
    # `getattr` probe follows `config_flow._async_import_api`, the fallback
    # deliberately does not: that one runs the blocking import inline, which is
    # the very shape this function exists to avoid.
    executor = getattr(hass, "async_add_executor_job", None)
    if callable(executor):
        assets = await executor(_read_leaflet_assets)
    else:  # pragma: no cover - stand-in without an executor AND no history read
        loop = asyncio.get_running_loop()
        assets = await loop.run_in_executor(None, _read_leaflet_assets)

    _LEAFLET_CACHE.update(assets)


def _leaflet_asset(name: str) -> str:
    """Return an asset that `_async_prime_leaflet_cache` has already read.

    Deliberately no read-through fallback. Reading here on a cache miss is
    exactly the blocking call this indirection exists to prevent, and it would
    hide the defect instead of removing it: the miss only happens once per
    process, so the warning would come back rarely enough to look fixed.
    """

    try:
        return _LEAFLET_CACHE[name]
    except KeyError:
        raise RuntimeError(
            f"Leaflet asset {name!r} is not cached; "
            "await _async_prime_leaflet_cache(hass) before rendering the map"
        ) from None


# Home Assistant Core >= 2026.9 ships the system component ``map_tiles``, which
# proxies OpenStreetMap tiles with an application User-Agent and a server-side
# cache. It publishes no Python API; the only runtime coupling is the key under
# which it stores its short-lived query tokens in ``hass.data``. That key
# mirrors ``homeassistant.components.map_tiles.const.DATA_ACCESS_TOKENS``
# (a ``HassKey``, which is a ``str`` at runtime) and is pinned by the contract
# test in ``tests/test_map_view_tiles.py``.
_MAP_TILES_DATA_KEY = "map_tiles"
_MAP_TILES_RASTER_URL = "/api/map_tiles/raster/{z}/{x}/{y}.png?token={token}"
# The Core raster proxy answers 404 above this zoom level.
_MAP_TILES_RASTER_MAX_NATIVE_ZOOM = 19
# The credit the OSMF attribution guidelines ask for, with the copyright link;
# shared by the proxy and the fallback layer. Core maps used the same wording up
# to 2026.10 and show only the link in 2026.12; the fuller credit stays here.
_OSM_ATTRIBUTION = (
    '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>'
    " contributors"
)
# Share-token guarded endpoint that hands the current Core token to a page that
# outlived the token rotation (see GoogleFindMyMapTilesTokenView).
_MAP_TILES_TOKEN_REFRESH_PATH = "/api/googlefindmy/map_tiles_token"
# Request header carrying the map share token to the refresh endpoint. A header
# rather than a query parameter keeps the credential out of the request line
# that HTTP servers and reverse proxies log; not ``Authorization``, because the
# Home Assistant auth middleware would try to read that as a Home Assistant
# token.
_MAP_TILES_TOKEN_HEADER = "X-GoogleFindMy-Map-Token"

# The map URL carries its access token in the query string, so every response of
# this view is as sensitive as the link itself. `no-store` keeps it out of shared
# browser and proxy caches, `noindex, nofollow` keeps it out of search engines on
# instances that are reachable from the internet. Both are pure response headers:
# no migration, no effect on links already handed out.
NO_STORE_HEADERS = {
    "Cache-Control": "no-store",
    "X-Robots-Tag": "noindex, nofollow",
}


def _html_response(
    title: str, body: str, status: int = 200, language: str | None = None
) -> web.Response:
    """Return a minimal HTML response (no secrets, no stacktraces).

    ``language`` carries the resolved Home Assistant UI language for pages whose
    text comes from ``map_i18n``. It lands in ``<html lang=...>`` and adds
    ``dir="rtl"`` for right-to-left locales, so a Hebrew message is announced and
    laid out in Hebrew instead of being only half translated. Localized callers
    always pass a language (``"en"`` for the English fallback, mirroring
    ``_generate_map_html``); callers that pass plain English literals omit it and
    keep the previous markup byte for byte.

    ``title`` and ``body`` are escaped. Every caller passes either a literal or a
    catalog value today, so this changes no current output; it keeps a future
    caller from turning a message into markup.

    Like ``_generate_map_html``, ``lang`` carries the raw requested language
    rather than the locale the catalog resolved to (pinned by
    ``tests/test_map_view_i18n.py``: ``lang="xx"`` on an English fallback page).
    Two different rules inside one module would be worse than this one.
    """
    html_attrs = f' lang="{escape(language)}"' if language else ""
    if language and is_rtl(language):
        html_attrs += ' dir="rtl"'
    safe_title = escape(title)
    safe_body = escape(body)
    return web.Response(
        text=f"""<!DOCTYPE html>
<html{html_attrs}>
<head><meta charset=\"utf-8\"><title>{safe_title}</title></head>
<body>
  <h1>{safe_title}</h1>
  <p>{safe_body}</p>
</body>
</html>""",
        content_type="text/html",
        status=status,
        headers=NO_STORE_HEADERS,
    )


# --------------------------- Token / Entry helpers ---------------------------


def _denied_response() -> web.Response:
    """Return the one refusal of the map page and of the redirect.

    Missing, wrong, expired and revoked token, Map View switched off, and no
    usable installation secret all look the same, so a refusal confirms nothing
    about the token.
    """

    return _html_response("Unauthorized", "Invalid authentication token.", status=401)


def _not_found_response(hass: HomeAssistant) -> web.Response:
    """Return the one refusal a signed-in user gets.

    Unknown entry, unknown device, Map View switched off and a missing read
    permission look the same, so a user cannot find out which devices exist.
    """

    language = _resolve_language(hass)
    labels = resolve_map_labels(language)
    return _html_response(
        labels["not_found_title"],
        labels["not_found_body"],
        status=404,
        language=language or "en",
    )


def _signed_in_user(request: web.Request) -> User | None:
    """Return the user who sent the request with a Home Assistant sign-in.

    Only the ``Authorization`` header counts. Home Assistant also accepts a
    signature in the URL (``authSig``), which would turn a copied address into a
    link that works without signing in; that is what share tokens are for, and
    those can be revoked.
    """

    if (
        hdrs.AUTHORIZATION not in request.headers
        # Next to a signature the header may be anything: Home Assistant falls
        # back to the signature if the header does not authenticate.
        or "authSig" in request.query
        or not request.get(KEY_AUTHENTICATED)
    ):
        return None
    user: User | None = request.get(KEY_HASS_USER)
    return user


def find_map_entry(hass: HomeAssistant, entry_id: str) -> ConfigEntry | None:
    """Return the entry of this integration with that id if its map is on."""

    for entry in hass.config_entries.async_entries(DOMAIN):
        if entry.entry_id == entry_id:
            return entry if _is_map_view_enabled_for_entry(entry) else None
    return None


@dataclass(frozen=True, slots=True)
class _Embed:
    """What the page needs to know when the map panel shows it."""

    nonce: str
    panel_path: str
    offer_public_link: bool


def _is_map_view_enabled_for_entry(entry: ConfigEntry | None) -> bool:
    """Return whether Map View is enabled for the resolved config entry.

    Shared by every view that resolves an entry, since
    views stay registered process-wide (no unregister_view API) even after
    an entry turns the feature off.

    ``None`` (an entity without a config entry yet) reads as an entry without
    the option and returns ``DEFAULT_MAP_VIEW_ENABLED``.
    """
    return map_access.is_map_view_enabled(
        getattr(entry, "options", None), getattr(entry, "data", None)
    )


def _map_tiles_access_token(hass: Any) -> str | None:
    """Return the newest Core ``map_tiles`` access token, or ``None`` to fall back.

    Core (>= 2026.9) keeps a short deque of hex tokens under
    ``hass.data[_MAP_TILES_DATA_KEY]`` (mirrors
    ``homeassistant.components.map_tiles.const.DATA_ACCESS_TOKENS``) and rotates
    them every 30 minutes; the last element is the current one.

    Fail-open rule: anything that is not a non-empty sequence of ASCII
    alphanumeric strings (no ``data``, missing key, empty deque, a bare string,
    a non-string element, a token with unexpected characters) yields ``None``
    and the map keeps loading tiles directly from OpenStreetMap as before. The
    alphanumeric check is also what keeps the token safe to embed in the page.
    The token is never logged.
    """
    data = getattr(hass, "data", None)
    if not isinstance(data, Mapping):
        return None
    tokens = data.get(_MAP_TILES_DATA_KEY)
    if isinstance(tokens, (str, bytes)) or not isinstance(tokens, Sequence):
        return None
    if not tokens:
        return None
    token = tokens[-1]
    if not isinstance(token, str) or not token:
        return None
    if not token.isascii() or not token.isalnum():
        return None
    return token


def find_tracker(
    hass: HomeAssistant, entry: ConfigEntry, device_id: str
) -> tuple[str | None, er.RegistryEntry | None]:
    """Return the tracker entity of a device: its id and its registry entry."""

    registry = er.async_get(hass)
    entity_id: str | None = None
    entity_entry: er.RegistryEntry | None = None
    # Try standard unique_id formats
    possible_unique_ids = [
        f"{entry.entry_id}:{device_id}",
        f"{DOMAIN}_{entry.entry_id}_{device_id}",
        f"{DOMAIN}_{device_id}",
    ]

    for uid in possible_unique_ids:
        ent = registry.async_get_entity_id("device_tracker", DOMAIN, uid)
        if not ent:
            continue

        registry_entry = getattr(registry, "async_get", lambda _eid: None)(ent)
        if registry_entry and registry_entry.config_entry_id != entry.entry_id:
            continue

        entity_id = ent
        entity_entry = registry_entry
        break

    # Fallback search by matching unique_id suffix if exact match fails
    if not entity_id:
        registry_entities = getattr(registry, "entities", None)
        if registry_entities:
            for entity in registry_entities.values():
                # Trackers only, and not the second one of a device: its suffix
                # is the same for all, so it would name a device to somebody
                # who does not know the id.
                if (
                    entity.platform == DOMAIN
                    and entity.config_entry_id == entry.entry_id
                    and entity.entity_id.startswith("device_tracker.")
                    and not entity.unique_id.endswith(":last_location")
                ):
                    if entity.unique_id.endswith(
                        f":{device_id}"
                    ) or entity.unique_id.endswith(f"_{device_id}"):
                        entity_id = entity.entity_id
                        entity_entry = entity
                        break

    if not entity_entry and entity_id:
        entity_entry = getattr(registry, "async_get", lambda _eid: None)(entity_id)

    return entity_id, entity_entry


# ------------------------------- Map View -----------------------------------

# History shown without a filter. For a share link it is also the limit: whoever
# holds one sees where the device was lately, not everything on record.
_HISTORY_WINDOW = timedelta(days=7)
# Tells the panel the nonce of the page (see _MAP_EMBED_BRIDGE_JS).
_MAP_NONCE_HEADER = "X-GoogleFindMy-Map-Nonce"


class GoogleFindMyMapView(HomeAssistantView):
    """Serve the map of a device to signed-in users and to holders of a share link.

    ``requires_auth`` stays off because a share link has to open without signing
    in. A request that names an ``entry`` and carries a Home Assistant sign-in is
    answered by the read permission of that user for the tracker entity; every
    other request needs a valid share token.
    """

    url = "/api/googlefindmy/map/{device_id}"
    name = "api:googlefindmy:map"
    requires_auth = False

    def __init__(self, hass: HomeAssistant) -> None:
        """Bind the Home Assistant instance to the view."""
        super().__init__()
        self.hass = hass

    async def get(self, request: web.Request, device_id: str) -> web.Response:
        """Generate and serve a map for the device with history and filtering."""
        # 1. Security check
        user = _signed_in_user(request) if "entry" in request.query else None
        if user is not None:
            entry = find_map_entry(self.hass, request.query["entry"])
            if entry is None:
                _LOGGER.debug("No map for this entry; device_id=%r", device_id)
                return _not_found_response(self.hass)
        else:
            entry = map_access.resolve_entry_by_token(
                self.hass, request.query.get("token", "")
            )
            if entry is None:
                _LOGGER.debug("Map token mismatch for device_id=%r", device_id)
                return _denied_response()

            # Defense in depth (see _is_map_view_enabled_for_entry). Reuse the
            # exact invalid-token response so a disabled-but-valid token can't be
            # confirmed valid by a different refusal.
            if not _is_map_view_enabled_for_entry(entry):
                _LOGGER.debug(
                    "Map view disabled for entry=%s; refusing device_id=%r",
                    entry.entry_id,
                    device_id,
                )
                return _denied_response()

        entity_id, entity_entry = find_tracker(self.hass, entry, device_id)
        if user is not None and (
            entity_id is None
            or not user.permissions.check_entity(entity_id, POLICY_READ)
        ):
            _LOGGER.debug("No readable tracker for device_id=%r", device_id)
            return _not_found_response(self.hass)

        # 2. Resolve Device Name (Best effort from Coordinator)
        # We lazily resolve the coordinator to get the friendly name
        coordinator_cls = _resolve_coordinator_class()
        runtime = getattr(entry, "runtime_data", None)
        device_name: str | None = None

        # Try to find device in the entry's coordinator data
        if runtime:
            coordinator = (
                runtime
                if isinstance(runtime, coordinator_cls)
                else getattr(runtime, "coordinator", None)
            )
            if coordinator:
                data = getattr(coordinator, "data", []) or []
                for dev in data:
                    if dev.get("id") == device_id:
                        raw_name = dev.get("name")
                        if raw_name and raw_name.strip():
                            device_name = raw_name.strip()
                        break

        # 3. Name from the registry
        if entity_entry:
            # Registry stubs used in tests may omit device links; guard the lookup.
            device_id_attr = getattr(entity_entry, "device_id", None)
            device_entry = None
            if device_id_attr:
                device_entry = dr.async_get(self.hass).async_get(device_id_attr)

            registry_name = None
            if device_entry:
                registry_name = device_entry.name_by_user or device_entry.name

            if registry_name and registry_name.strip() and not device_name:
                device_name = registry_name.strip()

        if not device_name:
            # Name fallback order: coordinator data -> device registry metadata -> placeholder.
            device_name = resolve_map_labels(_resolve_language(self.hass))[
                "unknown_device"
            ]

        # 4. Parse Filters (Time & Accuracy)
        end_time = dt_util.utcnow()
        oldest_shared = start_time = end_time - _HISTORY_WINDOW

        try:
            if s_param := request.query.get("start"):
                start_time = datetime.fromisoformat(s_param.replace("Z", "+00:00"))
            if e_param := request.query.get("end"):
                end_time = datetime.fromisoformat(e_param.replace("Z", "+00:00"))
            if start_time.tzinfo is None:
                start_time = start_time.replace(tzinfo=dt_util.UTC)
            if end_time.tzinfo is None:
                end_time = end_time.replace(tzinfo=dt_util.UTC)
            # At the ends of the calendar the local time shown in the filters
            # does not exist.
            dt_util.as_local(start_time)
            dt_util.as_local(end_time)
        except (ValueError, OverflowError):
            # Use the defaults for both
            end_time = dt_util.utcnow()
            start_time = end_time - _HISTORY_WINDOW

        if user is None:
            start_time = max(start_time, oldest_shared)

        try:
            accuracy_filter = int(request.query.get("accuracy", 0))
        except (ValueError, TypeError):
            accuracy_filter = 0

        # 5. Fetch History from Recorder
        locations: list[dict[str, Any]] = []
        seen_timestamps: set[float] = set()
        safe_accuracy = _resolve_safe_accuracy()
        is_valid_accuracy = _resolve_is_valid_accuracy()
        recorded_accuracy_pair = _resolve_recorded_accuracy_pair()
        parse_last_seen_timestamp = _resolve_parse_last_seen_timestamp()
        if entity_id:
            try:
                from homeassistant.components.recorder import get_instance
            except ImportError:
                get_instance = None
            from homeassistant.components.recorder.history import get_significant_states

            # get_instance() raises (KeyError/RuntimeError) when the recorder
            # integration is not set up -- a valid, if rare, configuration. The
            # except ImportError above only covers a missing module, not a
            # disabled instance, so guard the lookup and fall back to the HASS
            # executor. A missing recorder then yields an empty history (the
            # get_significant_states call fails inside the try below and is
            # logged), i.e. a map without the track instead of an HTTP 500.
            try:
                recorder = get_instance(self.hass) if get_instance else None
            except Exception:  # recorder integration disabled/not ready
                recorder = None
            async_add_executor_job = getattr(
                recorder, "async_add_executor_job", self.hass.async_add_executor_job
            )
            try:
                # Run heavy DB query in recorder executor to avoid regression warnings
                history = await async_add_executor_job(
                    get_significant_states, self.hass, start_time, end_time, [entity_id]
                )

                if entity_id in history:
                    for state in history[entity_id]:
                        try:
                            # Stale/blank recorded states withhold the plain
                            # latitude/longitude keys; the last known fix lives in
                            # the recorder-only last_latitude/last_longitude keys.
                            # Fall back to those so the history still plots the
                            # point (a TypeError from a fully missing pair is
                            # caught below and skips the sample).
                            lat = float(
                                state.attributes.get(
                                    "latitude", state.attributes.get("last_latitude")
                                )
                            )
                            lon = float(
                                state.attributes.get(
                                    "longitude", state.attributes.get("last_longitude")
                                )
                            )
                            # float() accepts "nan"/"inf" without raising, so a
                            # corrupted recorder attribute would slip through here
                            # and later poison the map center (center_lat/center_lon
                            # are interpolated raw into the Leaflet setView call and
                            # a bare ``nan`` token is a JS ReferenceError that kills
                            # the whole script). Drop non-finite fixes at the source,
                            # mirroring the live-point guard in ``_plus_code_for``.
                            if not (math.isfinite(lat) and math.isfinite(lon)):
                                continue
                            # Read the accuracy value AND its estimated-provenance
                            # flag from the same authoritative source. ``accuracy_m``
                            # is the stable producer attribute; it survives Home
                            # Assistant clearing the volatile core ``gps_accuracy``
                            # on stale states, where the entity drops lat/lon but
                            # the recorder still keeps accuracy_m/accuracy_estimated.
                            # Reading the value from gps_accuracy while reading the
                            # flag separately let a stale fallback row be drawn as a
                            # real circle (Codex review, PR #1124).
                            raw_accuracy, flag = recorded_accuracy_pair(
                                state.attributes
                            )
                            # Normalize accuracy through the integration's
                            # canonical policy: 0.0m (the Android error code),
                            # negative, NaN, Inf and missing values are corrupted
                            # data and map to a conservative fallback radius (see
                            # coordinator.helpers.geo.safe_accuracy). This keeps
                            # the map consistent with the live entity and stops
                            # unknown-quality points from masquerading as 0.0m.
                            acc = safe_accuracy(raw_accuracy)

                            # Apply the "Min Accuracy" filter from the UI slider.
                            # accuracy_filter <= 0 disables the filter (default),
                            # so every point is kept. Otherwise drop points whose
                            # accuracy radius is larger (worse) than the requested
                            # threshold. Because acc is normalized above, invalid
                            # or missing accuracies fall back to the conservative
                            # radius and are dropped under any tighter slider.
                            if accuracy_filter > 0 and acc > accuracy_filter:
                                continue

                            # Determine timestamp (prefer the recorded report
                            # time over the recorder write time for precision).
                            # Parse ``last_seen`` first, then ``last_seen_utc`` as
                            # the same fallback, through the canonical parser --
                            # mirroring the device_tracker restore path, which
                            # accepts recorder-only rows carrying only
                            # ``last_seen_utc``. Without the second key those
                            # restored/legacy rows would plot at ``last_updated``
                            # (the recorder write/restart time), making a stale
                            # fix appear fresh and sort/dedupe incorrectly.
                            ts = state.last_updated.timestamp()
                            parsed_ts = parse_last_seen_timestamp(
                                state.attributes.get("last_seen")
                            )
                            if parsed_ts is None:
                                parsed_ts = parse_last_seen_timestamp(
                                    state.attributes.get("last_seen_utc")
                                )
                            if parsed_ts is not None:
                                ts = parsed_ts

                            # For a share link the age of the position counts,
                            # which a newer report without one leaves behind
                            # (``position_seen``). The recorder dates the state it
                            # adds at the start of the range to that start, so
                            # without a report time its age is unknown.
                            if user is None:
                                position_ts = parse_last_seen_timestamp(
                                    state.attributes.get(POSITION_SEEN_KEY)
                                )
                                if position_ts is None:
                                    position_ts = ts
                                if min(ts, position_ts) < oldest_shared.timestamp() or (
                                    parsed_ts is None
                                    and state.last_updated <= start_time
                                ):
                                    continue

                            if ts in seen_timestamps:
                                continue

                            seen_timestamps.add(ts)
                            # Whether ``accuracy`` is the conservative fallback
                            # radius (raw gps_accuracy was missing/0.0/NaN/Inf/
                            # negative) rather than a real measurement. The client
                            # draws accuracy circles only for real measurements.
                            #
                            # Prefer the producer flag persisted by the cache
                            # sanitizer: once the raw value was replaced with the
                            # 200m fallback it is indistinguishable from a real
                            # 200m fix, so only the producer knows it was
                            # estimated. ``flag`` is None for legacy recorder rows
                            # predating the producer attribute; for those we fall
                            # back to the validity predicate on the same raw value
                            # the pair returned (accuracy_m, else gps_accuracy).
                            estimated = (
                                flag
                                if flag is not None
                                else not is_valid_accuracy(raw_accuracy)
                            )
                            locations.append(
                                _build_location_entry(
                                    lat=lat,
                                    lon=lon,
                                    accuracy=acc,
                                    accuracy_estimated=estimated,
                                    timestamp=datetime.fromtimestamp(
                                        ts, tz=dt_util.UTC
                                    ).isoformat(),
                                    last_seen=ts,
                                    is_own_report=state.attributes.get("is_own_report"),
                                    semantic_location=state.attributes.get(
                                        "semantic_name"
                                    ),
                                )
                            )
                        except (ValueError, TypeError, KeyError):
                            continue  # Skip invalid states
            except Exception as err:  # pragma: no cover - log only
                _LOGGER.warning("Failed to fetch history for map: %s", err)

        locations.sort(key=lambda location: location.get("last_seen", 0))

        # 6. Render
        # The page embeds the vendored Leaflet assets, so they have to be on
        # hand before the HTML is built. Reading them here keeps the disk I/O in
        # the executor and out of the event loop; after the first map request of
        # the process this is a dict lookup and returns without a hop.
        try:
            await _async_prime_leaflet_cache(self.hass)
        except (OSError, UnicodeDecodeError) as err:
            # A half-written update or a stripped install can leave the vendor
            # directory incomplete. Say so with a page instead of a traceback.
            # `UnicodeDecodeError` is a `ValueError`, not an `OSError`: a file
            # that exists but carries corrupted bytes fails on decoding, and
            # catching only `OSError` would let that case through as a 500 with
            # a traceback.
            _LOGGER.error("Failed to read the vendored Leaflet assets: %s", err)
            # Resolved through the map catalog, not written out in English: this
            # page appears when the install is already broken, which is the worst
            # moment to hand a non-English user a language they may not read.
            language = _resolve_language(self.hass)
            labels = resolve_map_labels(language)
            return _html_response(
                labels["assets_unavailable_title"],
                labels["assets_unavailable_body"],
                status=500,
                # ``or "en"``: a degraded hass without ``config`` yields an
                # English page, and that page should say so. Same rule as
                # ``_generate_map_html``.
                language=language or "en",
            )

        headers = dict(NO_STORE_HEADERS)
        embed: _Embed | None = None
        if user is not None and request.query.get("embed") == "1":
            embed = _Embed(
                nonce=secrets.token_hex(16),
                panel_path=map_access.panel_path(entry.entry_id, device_id),
                offer_public_link=user.is_admin
                and map_access.current_map_token(self.hass, entry) is not None,
            )
            headers[_MAP_NONCE_HEADER] = embed.nonce

        html = self._generate_map_html(
            device_name,
            locations,
            device_id,
            start_time,
            end_time,
            accuracy_filter,
            embed=embed,
        )
        return web.Response(
            text=html, content_type="text/html", charset="utf-8", headers=headers
        )

    def _generate_map_html(
        self,
        device_name: str,
        locations: list[dict[str, Any]],
        device_id: str,
        start_time: datetime,
        end_time: datetime,
        accuracy_filter: int,
        *,
        embed: _Embed | None = None,
    ) -> str:
        """Generate rich HTML map with Leaflet, history markers, and filter controls.

        ``embed`` turns on what only the panel can use: the message bridge
        instead of the page address, and the buttons that copy a link.
        """

        # Calculate center
        center_lat = 0.0
        center_lon = 0.0
        if locations:
            center_lat = sum(location["lat"] for location in locations) / len(locations)
            center_lon = sum(location["lon"] for location in locations) / len(locations)

        # Serialize data for JS
        def _sanitize(value: Any) -> Any:
            return escape(value) if isinstance(value, str) else value

        safe_locations = [
            {key: _sanitize(value) for key, value in location.items()}
            for location in locations
        ]

        locations_json = json.dumps(safe_locations)

        start_local = dt_util.as_local(start_time).strftime("%Y-%m-%dT%H:%M")
        end_local = dt_util.as_local(end_time).strftime("%Y-%m-%dT%H:%M")

        # Localize the self-rendered map. HA frontend translations do not reach
        # this hand-built HTML page, so labels are resolved server-side from the
        # UI language (English fallback). Client-JS labels are serialized once as
        # a JSON object and read by key in the browser; server-side panel labels
        # are interpolated as escaped f-string values (plan A2/A3).
        language = _resolve_language(self.hass)
        labels = resolve_map_labels(language)
        labels_json = json.dumps(labels)
        tile_layer_js = _tile_layer_js(
            _map_tiles_access_token(self.hass), embedded=embed is not None
        )
        head_extra = links_html = bridge_js = links_js = ""
        page_url_js = "window.location"
        navigate_js = "window.location = url;"
        draw_js = "drawMap();"
        if embed is not None:
            head_extra = _MAP_EMBED_HEAD
            draw_js = _MAP_EMBED_DRAW_JS
            links_html = _embed_links_html(labels, embed)
            bridge_js = _MAP_EMBED_BRIDGE_JS.replace("__GFMY_NONCE__", embed.nonce)
            links_js = _MAP_EMBED_LINKS_JS.replace(
                "__GFMY_PANEL_PATH__", json.dumps(embed.panel_path)
            )
            # The address of the frame says nothing; the URL only collects the
            # filters here.
            page_url_js = "'https://map.invalid/'"
            navigate_js = (
                "gfmyAskPanel('navigate', Object.fromEntries(url.searchParams));"
            )
        html_attrs = f'lang="{escape(language or "en")}"'
        if is_rtl(language):
            html_attrs += ' dir="rtl"'

        return f"""<!DOCTYPE html>
<html {html_attrs}>
<head>
    <title>{escape(device_name)} - {escape(labels["location_history"])}</title>
    <meta charset="utf-8" />{head_extra}
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <style>{_leaflet_asset("leaflet.css")}</style>
    <style>
        body {{ margin: 0; padding: 0; font-family: system-ui, -apple-system, sans-serif; }}
        #map {{ height: 100vh; width: 100%; }}
        .controls {{
            position: absolute; top: 10px; right: 10px; z-index: 1000;
            background: rgba(255, 255, 255, 0.95); padding: 15px;
            border-radius: 8px; box-shadow: 0 2px 10px rgba(0,0,0,0.2);
            max-width: 300px; backdrop-filter: blur(5px);
        }}
        /* Scoped border-box for the full-width form controls only: the inputs
           and button carry width:100% plus their own padding+border, so under
           content-box they overflow the panel's 15px right padding (padding+
           border added ON TOP of width:100%), collapsing the right gap to ~3px
           while the left stayed at 15px. Targeting exactly these elements (not a
           `.controls *` descendant reset) leaves the summary on its intended
           content-box geometry, whose 12px padding + 20px min-height deliberately
           sums to a 44px WCAG tap target. */
        .controls input, .controls button {{ box-sizing: border-box; }}
        .controls h3 {{ margin: 0 0 10px; font-size: 16px; line-height: 1.2; }}
        .control-group {{ margin-bottom: 10px; }}
        label {{ display: block; font-size: 12px; font-weight: bold; color: #333; margin-bottom: 4px; }}
        input[type="datetime-local"], input[type="range"] {{ width: 100%; padding: 5px; border: 1px solid #ddd; border-radius: 4px; }}
        button {{
            background: #007bff; color: white; border: none; padding: 8px 15px;
            border-radius: 4px; cursor: pointer; width: 100%; font-weight: bold;
        }}
        button:hover {{ background: #0056b3; }}
        .stats {{ font-size: 12px; color: #666; text-align: center; margin-top: 10px; border-top: 1px solid #eee; padding-top: 5px; }}
        .gfmy-copy {{ cursor: pointer; color: #007bff; display: inline-flex; vertical-align: middle; margin-left: 3px; }}
        .gfmy-copy:hover {{ color: #0056b3; }}
        .gfmy-copy.gfmy-copied {{ color: #28a745; }}
        .controls details {{ margin: 0; }}
        .controls details > summary {{
            cursor: pointer; font-size: 14px; font-weight: bold; color: #333;
            padding: 12px 0; min-height: 20px; user-select: none;
        }}
        .controls details > summary:hover {{ color: #0056b3; }}
        .controls details[open] > summary {{ margin-bottom: 6px; }}
        .controls details > summary:focus-visible {{ outline: 2px solid #007bff; outline-offset: 2px; }}
    </style>
</head>
<body>
    <div class="controls">
        <h3>{escape(device_name)}</h3>
        <details open>
            <summary>{escape(labels["filters_summary"])}</summary>
            <div class="control-group">
                <label>{escape(labels["start_time"])}</label>
                <input type="datetime-local" id="start" value="{start_local}">
            </div>
            <div class="control-group">
                <label>{escape(labels["end_time"])}</label>
                <input type="datetime-local" id="end" value="{end_local}">
            </div>
            <div class="control-group">
                <label>{escape(labels["min_accuracy"])}: <span id="acc-val">{accuracy_filter}</span></label>
                <input type="range" id="accuracy" min="0" max="500" step="10" value="{accuracy_filter}" oninput="document.getElementById('acc-val').innerText = this.value">
            </div>
            <button onclick="applyFilters()">{escape(labels["apply_filters"])}</button>
        </details>
        <div class="stats">
            {escape(format_showing(labels, len(locations)))}
        </div>{links_html}
    </div>
    <div id="map"></div>

    <script>{_leaflet_asset("leaflet.js")}</script>
    <script>
        var map = L.map('map').setView([{center_lat}, {center_lon}], 13);
        {bridge_js}{tile_layer_js}

        var locations = {locations_json};
        var markers = L.layerGroup().addTo(map);
        var GFMY_COPY_ICON = '{_MAP_COPY_ICON_SVG}';
        // Localized labels, serialized once server-side; read by key in the
        // browser. json.dumps emits a valid JS object literal; the surrounding
        // f-string treats this as a single replacement field, so the object's
        // braces are inserted as data and never parsed as f-string syntax.
        var GFMY_LABELS = {labels_json};
        // Display-only precision for popup coordinates; copy keeps full precision.
        var GFMY_COORD_DISPLAY_DECIMALS = 5;
{_MAP_COPY_HELPER_JS}

        // Accuracy-circle / marker-fade constants (two separate concerns):
        // FOCUS_FILL_OPACITY: fill of the single focus disc. Deliberately below
        // the Leaflet default (L.Path.prototype.options.fillOpacity == 0.2) so a
        // ~200m radius does not hide the map underneath. Editorial value, not
        // sourceable (the user wants it fainter than the default on purpose).
        var FOCUS_FILL_OPACITY = 0.12;
        // FADE_SPAN: marker-DOT recency fade, mirrors Home Assistant's
        // gradualOpacity (hui-map-card.ts == 0.8): newest dot 1.0, oldest
        // 1 - FADE_SPAN == 0.2. Rank-based (index) like ha-map.ts, not time.
        var FADE_SPAN = 0.8;
        // Exactly one filled focus disc may exist at a time (one-FILL invariant),
        // coupled to Leaflet's one-popup-open invariant.
        var focusCircle = null;

        function toLocalInputValue(date) {{
            var year = date.getFullYear();
            var month = String(date.getMonth() + 1).padStart(2, '0');
            var day = String(date.getDate()).padStart(2, '0');
            var hours = String(date.getHours()).padStart(2, '0');
            var minutes = String(date.getMinutes()).padStart(2, '0');
            return year + '-' + month + '-' + day + 'T' + hours + ':' + minutes;
        }}

        // LAYER 3: the single filled focus disc (one-FILL invariant). Draws a
        // metric accuracy disc only for real measurements; estimated
        // (fallback-radius) points get no misleading precision circle.
        function setFocus(loc, latlng) {{
            if (focusCircle) {{ map.removeLayer(focusCircle); focusCircle = null; }}
            if (!loc.accuracy_estimated) {{
                focusCircle = L.circle(latlng, {{
                    radius: loc.accuracy,
                    color: loc.is_own_report ? '#28a745' : '#007bff',
                    weight: 2,
                    fillOpacity: FOCUS_FILL_OPACITY,
                    opacity: 1.0,
                    interactive: false
                }}).addTo(map);
            }}
        }}

        function drawMap() {{
            markers.clearLayers();
            if (focusCircle) {{ map.removeLayer(focusCircle); focusCircle = null; }}
            var bounds = L.latLngBounds();
            var n = locations.length;
            var autoFocusMarker = null;

            locations.forEach(function(loc, idx) {{
                var color = loc.is_own_report ? '#28a745' : '#007bff';
                // LAYER 1: marker-dot recency fade (HA model, rank-based).
                // Newest (idx == n-1) full 1.0, oldest (idx 0) floor 1 - FADE_SPAN.
                var markerFill = n <= 1 ? 1.0 : (1 - FADE_SPAN) + (idx / (n - 1)) * FADE_SPAN;

                // LAYER 2: ambient accuracy ring (stroke-only) per real point.
                // Stroke opacity rank-faded with floor 0 so old rings dissolve
                // into "fog" instead of covering the map; fills never stack
                // (stroke overlaps only at line crossings, not over areas).
                if (!loc.accuracy_estimated) {{
                    var ringOpacity = n <= 1 ? 1.0 : idx / (n - 1);
                    markers.addLayer(L.circle([loc.lat, loc.lon], {{
                        radius: loc.accuracy,
                        color: color,
                        weight: 1,
                        fill: false,
                        opacity: ringOpacity,
                        interactive: false
                    }}));
                }}

                var marker = L.circleMarker([loc.lat, loc.lon], {{
                    radius: 6,
                    color: '#fff',
                    weight: 1,
                    fillColor: color,
                    fillOpacity: markerFill
                }});

                var date = new Date(loc.timestamp).toLocaleString();
                var source = loc.is_own_report ? GFMY_LABELS.own_device : GFMY_LABELS.crowdsourced;

                // Google-Maps-ready decimal degrees: dot decimal separator (JS
                // default) and "lat, lon" order with a comma+space separator.
                var coordStr = loc.lat + ", " + loc.lon;
                // Display-only: round to N decimals, then strip padding zeros so a
                // shorter source value stays short. Copy path keeps coordStr raw.
                var coordDisplay = Number(Number(loc.lat).toFixed(GFMY_COORD_DISPLAY_DECIMALS)) + ", " + Number(Number(loc.lon).toFixed(GFMY_COORD_DISPLAY_DECIMALS));
                var popupHtml =
                    "<b>" + GFMY_LABELS.time + "</b> " + date + "<br>" +
                    "<b>" + GFMY_LABELS.accuracy + "</b> " + loc.accuracy.toFixed(1) + "m<br>" +
                    "<b>" + GFMY_LABELS.source + "</b> " + source + "<br>";
                if (loc.semantic_location) {{
                    popupHtml += "<b>" + GFMY_LABELS.location + "</b> " + loc.semantic_location + "<br>";
                }}
                if (loc.plus_code) {{
                    popupHtml += "<b>Plus Code:</b> " + loc.plus_code +
                        " <span class='gfmy-copy gfmy-copy-plus' role='button' tabindex='0'" +
                        " title='" + GFMY_LABELS.copy_to_clipboard + "'" +
                        " aria-label='" + GFMY_LABELS.copy_plus_code + "'>" +
                        GFMY_COPY_ICON + "</span><br>";
                }}
                popupHtml += "<b>" + GFMY_LABELS.coordinates + "</b> " + coordDisplay +
                    " <span class='gfmy-copy gfmy-copy-coords' role='button' tabindex='0'" +
                    " title='" + GFMY_LABELS.copy_to_clipboard + "'" +
                    " aria-label='" + GFMY_LABELS.copy_coordinates + "'>" +
                    GFMY_COPY_ICON + "</span>";

                // autoPan: false keeps the auto-opened popup from panning the map
                // away from fitBounds (see plan risk: openPopup autoPan jump).
                marker.bindPopup(popupHtml, {{autoPan: false}});

                // LAYER 3 lifecycle: the single focus disc follows the popup.
                // Copy icons are wired here (popupopen): the handlers read the
                // raw value from the ``loc`` closure, never from the rendered
                // DOM, so no value is round-tripped through markup (OWASP H1).
                marker.on('popupopen', function(e) {{
                    setFocus(loc, [loc.lat, loc.lon]);
                    var popupEl = e.popup.getElement();
                    if (!popupEl) {{ return; }}
                    var pcBtn = popupEl.querySelector('.gfmy-copy-plus');
                    if (pcBtn && loc.plus_code) {{
                        pcBtn.onclick = function(ev) {{
                            ev.stopPropagation();
                            ev.preventDefault();
                            gfmyCopyToClipboard(loc.plus_code, pcBtn);
                        }};
                    }}
                    var coBtn = popupEl.querySelector('.gfmy-copy-coords');
                    if (coBtn) {{
                        coBtn.onclick = function(ev) {{
                            ev.stopPropagation();
                            ev.preventDefault();
                            gfmyCopyToClipboard(loc.lat + ", " + loc.lon, coBtn);
                        }};
                    }}
                }});
                marker.on('popupclose', function() {{
                    if (focusCircle) {{ map.removeLayer(focusCircle); focusCircle = null; }}
                }});

                markers.addLayer(marker);
                bounds.extend([loc.lat, loc.lon]);
                // Focus every real-accuracy point; because locations are sorted
                // oldest->newest, the last assignment wins and selects the newest
                // non-estimated point even when the newest point overall is an
                // estimated fallback.
                if (!loc.accuracy_estimated) {{ autoFocusMarker = marker; }}
            }});

            if (locations.length > 0) {{
                map.fitBounds(bounds, {{padding: [50, 50]}});
            }}
            // Auto-focus the newest real-accuracy point (last non-estimated wins,
            // oldest->newest sort), as if it were clicked.
            if (autoFocusMarker) {{ autoFocusMarker.openPopup(); }}
        }}

        function setDateParam(url, id) {{
            // Project a datetime-local field's state totally onto the URL.
            // A valid value is written as an ISO instant. An empty or invalid
            // value (the field was cleared) DELETES any stale parameter, so the
            // filter actually resets to the server default on reload instead of
            // re-applying the previous bound. new Date('') is an Invalid Date
            // whose .toISOString() throws a RangeError, hence the guard: without
            // the delete branch a cleared field would leave the old query
            // parameter in place and appear impossible to clear.
            var parsed = new Date(document.getElementById(id).value);
            if (isNaN(parsed.getTime())) {{
                url.searchParams.delete(id);
            }} else {{
                url.searchParams.set(id, parsed.toISOString());
            }}
        }}

        function applyFilters() {{
            var url = new URL({page_url_js});
            setDateParam(url, 'start');
            setDateParam(url, 'end');
            url.searchParams.set('accuracy', document.getElementById('accuracy').value);
            {navigate_js}
        }}

        {draw_js}{links_js}
    </script>
</body>
</html>"""


# ------------------------------ Redirect View -------------------------------

# Same-origin target of the redirect view, derived from the map view's route so
# the two cannot drift apart. The device id is appended percent-encoded as one
# path segment; the dot segments ``.`` and ``..`` are rejected before that,
# because a browser resolves them even when encoded, so the redirect stays on
# the map path of the current origin.
_MAP_PATH_PREFIX = GoogleFindMyMapView.url.removesuffix("{device_id}")
_DOT_SEGMENTS = frozenset({".", ".."})


class GoogleFindMyMapRedirectView(HomeAssistantView):
    """View to redirect to appropriate map URL based on request origin."""

    url = "/api/googlefindmy/redirect_map/{device_id}"
    name = "api:googlefindmy:redirect_map"
    requires_auth = False

    def __init__(self, hass: HomeAssistant) -> None:
        """Bind the Home Assistant instance to the redirect view."""
        super().__init__()
        self.hass = hass

    async def get(self, request: web.Request, device_id: str) -> web.Response:
        """Redirect to the map path using a **relative** Location header.

        Why relative?
        - Browser resolves against the current origin (proxy/cloud friendly).
        - Avoids computing or persisting absolute base URLs.
        - RFC 9110 allows a URI reference in Location (relative is valid).
        """
        # aiohttp decodes the path parameter, so ``%2F``, ``%3F`` or ``%2E%2E``
        # arrive here as ``/``, ``?`` and ``..``.
        if device_id in _DOT_SEGMENTS:
            return _html_response("Bad Request", "Invalid device id.", status=400)

        # Same check as the map page, so the redirect refuses what the page
        # would refuse and confirms no token the page would not confirm.
        entry = map_access.resolve_entry_by_token(
            self.hass, request.query.get("token", "")
        )
        if entry is None or not _is_map_view_enabled_for_entry(entry):
            _LOGGER.debug("Map redirect refused for device_id=%r", device_id)
            return _denied_response()

        # Preserve all query parameters (incl. start/end/accuracy/token) in the redirect.
        # Build a relative URL so the browser keeps the current origin automatically.
        # The device id is percent-encoded as a single path segment: an id
        # containing ``?``, ``#``, ``%`` or ``/`` must not change the target.
        # String concatenation keeps the constant prefix visible to static
        # analysis (CodeQL ``py/url-redirection`` does not model f-strings).
        query_dict = dict(request.query.items())
        redirect_url = (
            _MAP_PATH_PREFIX + quote(device_id, safe="") + "?" + urlencode(query_dict)
        )
        _LOGGER.debug("Relative redirect prepared for device_id=%r", device_id)

        raise web.HTTPFound(location=redirect_url, headers=NO_STORE_HEADERS)


# ------------------------- Map Tiles Token View ------------------------------


class GoogleFindMyMapTilesTokenView(HomeAssistantView):
    """Hand the current Core ``map_tiles`` token to a page that outlived its own.

    Core rotates the token every 30 minutes and keeps two, so a page that has
    been open for longer (a shared family link left open in a phone browser)
    starts getting 403 for its tiles. The page then asks here, once per 30 s at
    most, and swaps the token into its tile layer without a reload, keeping
    zoom, position and popups.

    Trust boundary: the caller proves possession of a valid map share token
    (the same check as the map page itself), sent in the
    ``X-GoogleFindMy-Map-Token`` request header so that it does not appear in
    the request line of access logs; in return it gets a Core token
    that grants nothing but tile fetches through this instance's proxy, which
    the map page already exposes in its HTML. Auth is checked before the proxy
    is looked for, so an unauthenticated caller cannot probe whether the proxy
    exists. 401 is returned, not raised, exactly like the map view, so the
    HTTP ban middleware does not count it. Nothing is logged.
    """

    url = "/api/googlefindmy/map_tiles_token"
    name = "api:googlefindmy:map_tiles_token"
    requires_auth = False

    def __init__(self, hass: HomeAssistant) -> None:
        """Bind the Home Assistant instance to the token view."""
        super().__init__()
        self.hass = hass

    async def get(self, request: web.Request) -> web.Response:
        """Return ``{"token": ...}`` for a valid share token, 401 or 404 otherwise."""
        entry = map_access.resolve_entry_by_token(
            self.hass, request.headers.get(_MAP_TILES_TOKEN_HEADER, "")
        )
        if entry is None or not _is_map_view_enabled_for_entry(entry):
            # Same rule as the main map view: 401, not a distinguishable 404.
            return web.Response(status=401, headers=NO_STORE_HEADERS)
        token = _map_tiles_access_token(self.hass)
        if token is None:
            return web.Response(status=404, headers=NO_STORE_HEADERS)
        return web.json_response({"token": token}, headers=NO_STORE_HEADERS)
