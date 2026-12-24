// Home Assistant panel that shows the device map to signed-in users.
//
// The panel fetches the map page with the user's own sign-in and shows it in a
// sandboxed frame. The frame has an opaque origin: it can reach neither the
// Home Assistant session nor its storage. What it needs from outside it asks
// for by message, and the panel answers only the frame it created, only while
// that frame still shows the page it was given, and only the requests
// below.

const URL_PATH = "googlefindmy-map"; // MAP_PANEL_URL_PATH in const.py
const NONCE_HEADER = "X-GoogleFindMy-Map-Nonce";
const SANDBOX = "allow-scripts allow-popups allow-popups-to-escape-sandbox";
const INSTANT = /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,3})?Z$/;
const OSM_TILE = /^\d{1,2}\/\d{1,7}\/\d{1,7}$/; // zoom/x/y
const FILTERS = { start: INSTANT, end: INSTANT, accuracy: /^\d{1,4}$/ };

// Return the filters as a plain object, or null if anything else is among them.
export function checkFilters(entries) {
  const filters = {};
  for (const [key, value] of entries) {
    if (!Object.hasOwn(FILTERS, key) || !FILTERS[key].test(String(value))) {
      return null;
    }
    filters[key] = String(value);
  }
  return filters;
}

// Return the request a message carries, or null if it is not to be answered.
export function checkMessage(event, frameWindow, nonce) {
  const data = event.data;
  if (!nonce || !frameWindow || event.source !== frameWindow) return null;
  if (!data || typeof data !== "object" || data.nonce !== nonce) return null;
  switch (data.type) {
    case "gfmy-map:tile-token":
    case "gfmy-map:copy-public-link":
      return { type: data.type };
    case "gfmy-map:navigate": {
      if (!data.params || typeof data.params !== "object") return null;
      const filters = checkFilters(Object.entries(data.params));
      return filters && { type: data.type, filters };
    }
    case "gfmy-map:osm-tile": {
      const tile = data.params && data.params.tile;
      if (typeof tile !== "string" || !OSM_TILE.test(tile)) return null;
      return { type: data.type, tile };
    }
    default:
      return null;
  }
}

function decodeSegment(segment) {
  try {
    return decodeURIComponent(segment || "");
  } catch (_err) {
    return "";
  }
}

// Return what the address asks for, or null if it belongs to another panel.
// The address is read directly: the `route` of the frontend is only the signal
// that it changed. Filters that do not fit are dropped, not passed on.
export function parseLocation({ pathname, search }) {
  const [, panel, entry, device] = pathname.split("/");
  if (panel !== URL_PATH) return null;
  const filters = {};
  for (const pair of new URLSearchParams(search)) {
    Object.assign(filters, checkFilters([pair]));
  }
  return {
    // An incomplete address gets the "not found" page of the server.
    entryId: decodeSegment(entry) || "-",
    deviceId: decodeSegment(device) || "-",
    filters,
  };
}

export function pageUrl({ entryId, deviceId, filters }) {
  const query = new URLSearchParams({ entry: entryId, embed: "1", ...filters });
  return `/api/googlefindmy/map/${encodeURIComponent(deviceId)}?${query}`;
}

const TEMPLATE = `
  <style>
    :host {
      display: flex; flex-direction: column; box-sizing: border-box;
      height: calc(100vh - var(--safe-area-inset-top, 0px) - var(--safe-area-inset-bottom, 0px));
      height: calc(100dvh - var(--safe-area-inset-top, 0px) - var(--safe-area-inset-bottom, 0px));
      background: var(--primary-background-color, #fafafa);
      color: var(--primary-text-color, #212121);
    }
    header {
      display: flex; justify-content: space-between; flex: none;
      background: var(--app-header-background-color, #03a9f4);
      color: var(--app-header-text-color, #fff);
    }
    button {
      min-width: 48px; height: 48px; border: 0; background: none;
      color: inherit; font-size: 24px; cursor: pointer;
    }
    main { flex: 1; min-height: 0; display: flex; }
    iframe { flex: 1; border: 0; background: #fff; }
    p { margin: auto; padding: 16px; text-align: center; }
  </style>
  <header>
    <button id="back">\u2190</button>
    <button id="reload">\u21bb</button>
  </header>
  <main></main>`;

const Base = globalThis.HTMLElement ?? class {};

export class GoogleFindMyMapPanel extends Base {
  _nonce = null;
  _run = 0;
  _shown = null;
  _onMessage = (event) => this._answer(event);

  // Home Assistant sets these properties on every state change; `_update` does
  // nothing unless the address asks for another page.
  set hass(hass) {
    this._hass = hass;
    this._update();
  }

  set route(_route) {
    this._update();
  }

  connectedCallback() {
    if (!this.shadowRoot) {
      const root = this.attachShadow({ mode: "open" });
      root.innerHTML = TEMPLATE;
      root.getElementById("back").addEventListener("click", () => this._back());
      root.getElementById("reload").addEventListener("click", () => {
        this._shown = null;
        this._update();
      });
    }
    window.addEventListener("message", this._onMessage);
    this._update();
  }

  disconnectedCallback() {
    window.removeEventListener("message", this._onMessage);
    this._shown = null;
    this._replaceContent();
  }

  _back() {
    if (history.length > 1) {
      history.back();
      return;
    }
    history.replaceState(null, "", "/");
    window.dispatchEvent(
      new CustomEvent("location-changed", { detail: { replace: true } })
    );
  }

  _update() {
    if (!this._hass || !this.isConnected) return;
    const target = parseLocation(window.location);
    if (!target) return;
    this._label("back", "ui.common.back", "Back");
    this._label("reload", "ui.common.refresh", "Refresh");
    const url = pageUrl(target);
    if (url === this._shown) return;
    this._shown = url;
    this._target = target;
    this._load(url);
  }

  _label(id, key, fallback) {
    const text = (this._hass.localize && this._hass.localize(key)) || fallback;
    const button = this.shadowRoot.getElementById(id);
    if (button.title !== text) {
      button.title = text;
      button.setAttribute("aria-label", text);
    }
  }

  // Replace what is shown. An answer still on its way belongs to the old page.
  _replaceContent(...nodes) {
    this._run += 1;
    this._nonce = null;
    this._frame = null;
    this.shadowRoot.querySelector("main").replaceChildren(...nodes);
  }

  async _load(url) {
    this._replaceContent();
    const run = this._run;
    let html;
    let nonce;
    try {
      // The sign-in of the user is what opens the page; there is no token.
      const response = await this._hass.fetchWithAuth(url, { cache: "no-store" });
      const type = response.headers.get("Content-Type") || "";
      if (!type.startsWith("text/html")) {
        throw new Error(`HTTP ${response.status}`);
      }
      html = await response.text();
      nonce = response.headers.get(NONCE_HEADER);
    } catch (err) {
      if (run === this._run) {
        const message = document.createElement("p");
        message.textContent = `\u26a0 ${(err && err.message) || ""}`;
        this._replaceContent(message);
      }
      return;
    }
    if (run === this._run) this._show(html, nonce);
  }

  _show(html, nonce) {
    const frame = document.createElement("iframe");
    frame.setAttribute("sandbox", SANDBOX);
    frame.setAttribute("allow", "clipboard-write");
    frame.srcdoc = html;
    let loads = 0;
    frame.addEventListener("load", () => {
      // The first load is the page itself. Any further one means that the frame
      // went somewhere else, which must not be answered.
      loads += 1;
      if (loads > 1 && frame === this._frame) this._nonce = null;
    });
    this._replaceContent(frame);
    this._frame = frame;
    this._nonce = nonce;
  }

  async _answer(event) {
    const nonce = this._nonce;
    const frameWindow = this._frame && this._frame.contentWindow;
    const request = checkMessage(event, frameWindow, nonce);
    if (!request) return;
    if (request.type === "gfmy-map:navigate") {
      const query = new URLSearchParams(request.filters).toString();
      history.replaceState(
        history.state,
        "",
        window.location.pathname + (query && `?${query}`)
      );
      this._shown = null;
      this._update();
      return;
    }
    let answer;
    if (request.type === "gfmy-map:osm-tile") {
      answer = { tile: request.tile, image: await this._osmTile(request.tile) };
    } else if (request.type === "gfmy-map:tile-token") {
      answer = { token: await this._tileToken() };
    } else {
      answer = { url: await this._publicLink() };
    }
    if (nonce === this._nonce) {
      // The origin of a sandboxed frame is opaque and cannot be named. The window
      // is the frame made above, and its nonce ends with the page it was given.
      // nosemgrep: javascript.browser.security.wildcard-postmessage-configuration.wildcard-postmessage-configuration
      frameWindow.postMessage({ type: request.type, nonce, ...answer }, "*");
    }
  }

  // For a Home Assistant without a tile proxy. OpenStreetMap wants to know the
  // origin, which the sandboxed frame cannot send.
  async _osmTile(tile) {
    try {
      const response = await fetch(`https://tile.openstreetmap.org/${tile}.png`, {
        referrerPolicy: "origin",
      });
      return response.ok ? await response.blob() : null;
    } catch (_err) {
      return null;
    }
  }

  async _tileToken() {
    try {
      const result = await this._hass.callWS({ type: "map_tiles/access_token" });
      return result.token;
    } catch (_err) {
      return null;
    }
  }

  async _publicLink() {
    try {
      const { path, url } = await this._hass.callWS({
        type: "googlefindmy/map/public_link",
        entry_id: this._target.entryId,
        device_id: this._target.deviceId,
      });
      return url || window.location.origin + path;
    } catch (_err) {
      return null;
    }
  }
}

if (globalThis.customElements && !customElements.get("googlefindmy-map-panel")) {
  customElements.define("googlefindmy-map-panel", GoogleFindMyMapPanel);
}
