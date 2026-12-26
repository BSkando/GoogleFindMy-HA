// Home Assistant panel that shows the device map to signed-in users.
//
// The panel fetches the map page with the user's own sign-in and shows it in a
// sandboxed frame. The frame has an opaque origin: it can reach neither the
// Home Assistant session nor its storage. What it needs from outside it asks
// for by message, and the panel answers only the frame it created, only while
// that frame still shows the page it was given, and only the requests
// below. Links are not among them: the share dialog belongs to the panel, and the
// page in the frame never learns the address of a public link.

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
      display: flex; flex: none;
      background: var(--app-header-background-color, #03a9f4);
      color: var(--app-header-text-color, #fff);
    }
    header button {
      min-width: 48px; height: 48px; border: 0; background: none;
      color: inherit; font-size: 24px; cursor: pointer;
    }
    #share { margin-inline-start: auto; padding: 0 16px; font: inherit; }
    main { flex: 1; min-height: 0; display: flex; }
    iframe { flex: 1; border: 0; background: #fff; }
    main p { margin: auto; padding: 16px; text-align: center; }
    dialog {
      box-sizing: border-box; width: min(560px, calc(100vw - 32px));
      max-height: calc(100dvh - 64px); padding: 0; border: 0; border-radius: 12px;
      background: var(--card-background-color, #fff);
      color: var(--primary-text-color, #212121); line-height: 1.4;
    }
    dialog[open] { display: flex; flex-direction: column; }
    dialog::backdrop { background: rgba(0, 0, 0, 0.5); }
    dialog .top { display: flex; align-items: center; flex: none; padding: 8px 8px 0 16px; }
    dialog[dir="rtl"] .top { padding: 8px 16px 0 8px; }
    dialog h2 { flex: 1; margin: 0; font-size: 20px; font-weight: 500; overflow-wrap: anywhere; outline: none; }
    dialog h3 { margin: 20px 0 4px; font-size: 14px; font-weight: 500; overflow-wrap: anywhere; }
    dialog .body { flex: 1; min-height: 0; overflow-y: auto; padding: 0 16px 16px; }
    dialog p { margin: 4px 0; }
    dialog .hint { font-size: 13px; color: var(--secondary-text-color, #727272); }
    dialog .error { color: var(--error-color, #b71c1c); }
    dialog .row {
      display: flex; flex-wrap: wrap; align-items: center; gap: 0 8px; padding: 4px 0;
      border-bottom: 1px solid var(--divider-color, #e0e0e0);
    }
    dialog .text { flex: 1 1 180px; min-width: 0; overflow-wrap: anywhere; }
    dialog .question { flex: 1 1 100%; }
    dialog .question + button { margin-inline-start: auto; }
    dialog[dir="rtl"] [dir="auto"] { text-align: right; }
    dialog button, dialog input, dialog select {
      box-sizing: border-box; min-width: 44px; min-height: 44px; font: inherit;
    }
    dialog button {
      padding: 0 10px; border: 0; border-radius: 8px; background: none;
      color: var(--primary-color, #0277bd); font-weight: 500; cursor: pointer;
    }
    dialog button.danger { color: var(--error-color, #b71c1c); }
    dialog input, dialog select {
      width: 100%; padding: 0 10px; border-radius: 8px;
      border: 1px solid var(--secondary-text-color, #727272);
      background: transparent; color: inherit;
    }
    dialog option { color: #212121; background: #fff; }
    dialog label { display: block; margin: 8px 0; }
    dialog button:focus-visible, header button:focus-visible {
      outline: 2px solid currentColor; outline-offset: -2px;
    }
    @media (max-width: 600px) {
      dialog {
        width: 100vw; max-width: none; height: 100dvh; max-height: none;
        border-radius: 0;
        padding: var(--safe-area-inset-top, 0px) 0 var(--safe-area-inset-bottom, 0px);
      }
    }
  </style>
  <header>
    <button id="back">\u2190</button>
    <button id="reload">\u21bb</button>
    <button id="share" hidden></button>
  </header>
  <main></main>
  <dialog aria-labelledby="share-title"></dialog>`;

const LINK_DAYS = [1, 7, 30]; // LINK_DAYS in map_websocket.py
const DEFAULT_DAYS = 7;
const NAME_MAX_LENGTH = 64; // NAME_MAX_LENGTH in map_links.py
const SEARCH_FROM = 10;

// Return the time left as text such as "in 5 days".
export function timeLeft(seconds, language) {
  const [unit, size] =
    seconds >= 86400 ? ["day", 86400] : seconds >= 3600 ? ["hour", 3600] : ["minute", 60];
  return new Intl.RelativeTimeFormat(language).format(
    Math.max(1, Math.round(seconds / size)),
    unit
  );
}

// Return the name without the halves of characters that were cut in two (the server
// would drop the connection over them), or "" if nothing in it can be seen.
export function usableName(name) {
  const whole = name.replace(/\p{Cs}/gu, "").trim();
  return /[^\p{Cc}\p{Cf}\p{Cs}\p{Z}]/u.test(whole) ? whole : "";
}

// The dialog behind the share button: the link for a dashboard, and for
// administrators the public links. Names of devices, accounts and links were
// typed by somebody; they get into the page as text only, never as HTML.
export class ShareDialog {
  constructor(dialog, info, call) {
    this._dialog = dialog;
    this._info = info;
    this._call = call;
    this._list = null;
    this._view = "device";
    this._closed = false;
    dialog.dir = info.rtl ? "rtl" : "ltr";
    dialog.lang = info.language;
  }

  open() {
    this._render("title");
    this._dialog.showModal();
    this._focus("title");
    if (this._info.can_manage) this._refresh();
  }

  // Answers that are still on their way must not draw into the next dialog.
  close() {
    this._closed = true;
    clearTimeout(this._copiedTimer);
    if (this._dialog.open) this._dialog.close();
    this._dialog.replaceChildren();
  }

  _text(key, values = {}) {
    // One pass, so that a name containing "{n}" stays as it is.
    return this._info.labels[key].replace(/\{(\w+)\}/g, (_match, name) => values[name]);
  }

  _node(tag, props = {}, ...children) {
    const node = document.createElement(tag);
    for (const [name, value] of Object.entries(props)) {
      if (name === "key") this._keys.set(value, node);
      else if (name === "click") node.addEventListener("click", value);
      else if (name.includes("-") || name === "role") node.setAttribute(name, value);
      else node[name] = value;
    }
    node.append(...children);
    return node;
  }

  _button(key, label, click, props = {}) {
    return this._node("button", { type: "button", key, click, textContent: label, ...props });
  }

  _focus(key) {
    (this._keys.get(key) || this._keys.get("title")).focus();
  }

  // Draw everything anew and put the focus on `focus`. Without it the focus and the
  // text cursor stay where they are, or go to `instead` if that control is gone.
  _render(focus, instead = "title") {
    const active = this._dialog.getRootNode().activeElement;
    const { selectionStart: from, selectionEnd: to } = (!focus && active) || {};
    let key = focus;
    for (const [name, node] of this._keys || []) {
      if (!key && node === active) key = name;
    }
    const scrolled = this._body ? this._body.scrollTop : 0;
    this._keys = new Map();
    const all = this._view === "all";
    const top = this._node("div", { className: "top" });
    if (all) {
      top.append(
        this._button("back", this._info.rtl ? "\u2192" : "\u2190", () => this._go("device"), {
          title: this._text("back"),
          "aria-label": this._text("back"),
        })
      );
    }
    top.append(
      this._node("h2", {
        id: "share-title",
        key: "title",
        tabIndex: -1,
        dir: "auto",
        textContent: all ? this._allTitle() : this._deviceName(this._info),
      }),
      this._button("close", "\u2715", () => this.close(), {
        title: this._text("close"),
        "aria-label": this._text("close"),
      })
    );
    this._body = this._node("div", { className: "body" });
    this._body.append(...(all ? this._allLinks() : this._thisDevice()));
    if (this._error) {
      this._body.prepend(
        this._node("p", { className: "error", role: "alert", textContent: this._text(this._error) })
      );
    }
    this._dialog.replaceChildren(top, this._body);
    this._body.scrollTop = scrolled;
    if (!key) return;
    this._focus(this._keys.has(key) ? key : instead);
    if (typeof from === "number" && this._keys.has(key)) {
      this._keys.get(key).setSelectionRange(from, to);
    }
  }

  _go(view) {
    this._view = view;
    this._asked = this._manual = this._error = null;
    this._body = null;
    this._render("title");
  }

  // ---- Content ----

  _deviceName({ device_name: name }) {
    return name || this._text("unknown_device");
  }

  _allTitle() {
    return this._text("all_links", { n: this._list.links.length });
  }

  _hint(text, className = "hint") {
    return this._node("p", { className, textContent: text });
  }

  _thisDevice() {
    const nodes = [
      this._node("h3", { textContent: this._text("signed_in") }),
      this._row(this._text("dashboard_link"), [this._text("dashboard_hint")], [
        this._copyButton("dashboard", this._info.dashboard_path),
      ], "dashboard"),
    ];
    if (!this._info.can_manage) return nodes;
    nodes.push(this._node("h3", { textContent: this._text("public_links") }));
    const list = this._list;
    if (!list) return nodes;
    const entryId = this._info.entry_id;
    const links = list.links.filter(
      (link) => link.entry_id === entryId && link.device_id === this._info.device_id
    );
    const older = list.older.some((account) => account.entry_id === entryId);
    if (!list.available) {
      nodes.push(this._hint(this._text("unavailable"), "error"));
    } else if (!links.length && !older) {
      nodes.push(this._hint(this._text("no_links")));
    }
    nodes.push(...links.map((link) => this._linkRow(link)));
    if (list.available) nodes.push(this._createForm());
    if (older) {
      nodes.push(
        this._row(this._text("older_here"), [], [
          this._button("show-older", this._text("show"), () => this._go("all")),
        ])
      );
    }
    if (list.links.length || list.older.length) {
      nodes.push(
        this._button("all", `${this._allTitle()} ${this._info.rtl ? "\u2039" : "\u203a"}`, () =>
          this._go("all")
        )
      );
    }
    return nodes;
  }

  _allLinks() {
    const { links, older, available } = this._list;
    const nodes = [];
    if (!available) nodes.push(this._hint(this._text("unavailable"), "error"));
    const accounts = new Set([...links, ...older].map((item) => item.entry_id));
    const groups = new Map();
    for (const link of links) {
      const group = JSON.stringify([link.entry_id, link.device_id]);
      if (!groups.has(group)) groups.set(group, []);
      groups.get(group).push(link);
    }
    const found = [];
    const blocks = [...groups.values()].map((group) => {
      const title =
        this._deviceName(group[0]) +
        (accounts.size > 1 && group[0].account ? ` (${group[0].account})` : "");
      const rows = group.map((link) => {
        const row = this._linkRow(link);
        found.push([row, `${title} ${link.name}`.toLowerCase()]);
        return row;
      });
      const block = this._node(
        "section",
        {},
        this._node("h3", { dir: "auto", textContent: title }),
        ...rows
      );
      return [block, rows];
    });
    const search = () => {
      const wanted = (this._search || "").trim().toLowerCase();
      for (const [row, text] of found) row.hidden = !text.includes(wanted);
      for (const [block, rows] of blocks) block.hidden = rows.every((row) => row.hidden);
    };
    if (links.length >= SEARCH_FROM) {
      const field = this._node("input", {
        type: "search",
        key: "search",
        value: this._search || "",
        placeholder: this._text("search"),
        "aria-label": this._text("search"),
      });
      field.addEventListener("input", () => {
        this._search = field.value;
        search();
      });
      nodes.push(field);
    } else {
      this._search = "";
    }
    search();
    nodes.push(...blocks.map(([block]) => block));
    for (const { entry_id: id, account, expires } of older) {
      nodes.push(
        this._row(
          this._text("older", { account }),
          [this._text(expires ? "older_expiring" : "older_static")],
          this._revokeButtons(`older:${id}`, "revoke", "revoke_question", {
            type: "googlefindmy/map/links/revoke_older",
            entry_id: id,
          })
        )
      );
    }
    if (links.length || older.length) {
      nodes.push(
        this._row("", [], this._revokeButtons("all-links", "revoke_all", "revoke_all_question", {
          type: "googlefindmy/map/links/revoke_all",
        }))
      );
    } else if (available) {
      nodes.push(this._hint(this._text("no_links")));
    }
    return nodes;
  }

  _row(title, hints, actions, key) {
    const text = this._node("div", { className: "text" });
    if (title) text.append(this._node("div", { dir: "auto", textContent: title }));
    text.append(...hints.map((hint) => this._hint(hint)));
    const row = this._node("div", { className: "row" }, text, ...actions);
    if (key && this._manual && this._manual.key === key) {
      const field = this._node("input", {
        key: "manual",
        readOnly: true,
        dir: "ltr",
        value: this._manual.url,
        "aria-label": this._text("copy_by_hand"),
      });
      field.addEventListener("focus", () => field.select());
      row.append(this._hint(this._text("copy_by_hand")), field);
    }
    return row;
  }

  _linkRow(link) {
    const id = link.link_id;
    const command = { type: "googlefindmy/map/links/revoke", link_id: id };
    if (link.revoked) {
      return this._row(link.name, [this._text("revoked_unsaved")], [
        this._button(`retry:${id}`, this._text("retry"), () => this._change(command)),
      ]);
    }
    const { language } = this._info;
    const created = new Intl.DateTimeFormat(language, { dateStyle: "medium" });
    const hints = [
      link.expires_at === null
        ? this._text("until_revoked")
        : this._text("expires", {
            when: timeLeft(link.expires_at - this._list.now, language),
          }),
      this._text("created", { date: created.format(new Date(link.created_at * 1000)) }),
    ];
    const copy = link.path
      ? [this._copyButton(id, (this._list.base_url || window.location.origin) + link.path)]
      : [];
    return this._row(
      link.name,
      hints,
      [...copy, ...this._revokeButtons(id, "revoke", "revoke_question", command)],
      id
    );
  }

  // The question takes the place of the button. "Cancel" comes last, where the
  // button was, so a double tap does not revoke.
  _revokeButtons(key, label, question, command) {
    if (this._asked !== key) {
      return [
        this._button(`revoke:${key}`, this._text(label), () => {
          this._asked = key;
          this._render(`cancel:${key}`);
        }, { className: "danger" }),
      ];
    }
    return [
      this._node("p", {
        className: "question",
        role: "alert",
        textContent: this._text(question, { n: this._list.links.length }),
      }),
      this._button(`confirm:${key}`, this._text(label), () => this._change(command), {
        className: "danger",
      }),
      this._button(`cancel:${key}`, this._text("cancel"), () => {
        this._asked = null;
        this._render(`revoke:${key}`);
      }),
    ];
  }

  _createForm() {
    if (!this._draft) {
      return this._button("new", `+ ${this._text("new_link")}`, () => {
        this._draft = {
          name: usableName(this._deviceName(this._info).slice(0, NAME_MAX_LENGTH)),
          days: DEFAULT_DAYS,
        };
        this._render("name");
      });
    }
    const draft = this._draft;
    const name = this._node("input", {
      key: "name",
      required: true,
      maxLength: NAME_MAX_LENGTH,
      dir: "auto",
      autocomplete: "off",
      value: draft.name,
    });
    name.addEventListener("input", () => { draft.name = name.value; });
    const inDays = new Intl.NumberFormat(this._info.language, {
      style: "unit",
      unit: "day",
      unitDisplay: "long",
    });
    const options = [...LINK_DAYS, null].map((days) =>
      this._node("option", {
        value: String(days),
        selected: days === draft.days,
        textContent: days ? inDays.format(days) : this._text("until_revoked"),
      })
    );
    const days = this._node("select", { key: "days" }, ...options);
    days.addEventListener("change", () => {
      draft.days = days.value === "null" ? null : Number(days.value);
    });
    const form = this._node(
      "form",
      {},
      this._node("label", {}, this._text("name"), name),
      this._node("label", {}, this._text("valid"), days),
      this._hint(this._text("public_hint")),
      this._node("button", { type: "submit", key: "create", textContent: this._text("create") }),
      this._button("cancel-new", this._text("cancel"), () => {
        this._draft = null;
        this._render("new");
      })
    );
    form.addEventListener("submit", (event) => {
      event.preventDefault();
      draft.name = name.value = usableName(name.value);
      // The browser says that the empty field has to be filled in.
      if (!form.reportValidity()) return;
      const entryId = this._info.entry_id;
      this._change({
        type: "googlefindmy/map/links/create",
        entry_id: entryId,
        device_id: this._info.device_id,
        ...draft,
      });
    });
    return form;
  }

  // ---- Server ----

  async _refresh(instead) {
    let list = null;
    try {
      list = await this._call({ type: "googlefindmy/map/links/list" });
    } catch (_err) {
      // A change before it may well have worked; its own error says more.
      this._error = this._error || "list_failed";
    }
    if (this._closed) return;
    if (list) this._list = list;
    this._render(null, instead);
  }

  // Send a change, then show what the server has now, also after an error.
  async _change(command) {
    if (this._busy) return;
    this._busy = true;
    this._error = null;
    let instead = "title";
    try {
      const { link_id: created } = await this._call(command);
      this._asked = null;
      if (created) {
        this._draft = null;
        instead = `copy:${created}`;
      }
    } catch (err) {
      this._error =
        { not_saved: "not_created", unavailable: "unavailable" }[err && err.code] || "failed";
      this._asked = null;
    }
    await this._refresh(instead);
    this._busy = false;
  }

  // ---- Copying ----

  _copyButton(key, url) {
    const label = this._copied === key ? "copied" : "copy";
    return this._button(`copy:${key}`, this._text(label), () => this._copy(key, url), {
      "aria-live": "polite",
    });
  }

  async _copy(key, url) {
    let copied = false;
    try {
      await navigator.clipboard.writeText(url);
      copied = true;
    } catch (_err) {
      // Refused, or not there at all: without HTTPS a browser has no clipboard.
      if (!this._closed) copied = this._copyFromField(url);
    }
    if (this._closed) return;
    this._copied = copied ? key : null;
    this._manual = copied ? null : { key, url };
    this._render(copied ? `copy:${key}` : "manual");
    clearTimeout(this._copiedTimer);
    this._copiedTimer = setTimeout(() => {
      this._copied = null;
      const button = this._keys.get(`copy:${key}`);
      if (button) button.textContent = this._text("copy");
    }, 2000);
  }

  // The field has to be inside the dialog: everything outside is inert.
  _copyFromField(url) {
    const field = this._node("textarea", { value: url, readOnly: true });
    this._body.append(field);
    field.select();
    let copied = false;
    try {
      copied = document.execCommand("copy");
    } catch (_err) {
      // The address is shown for copying by hand.
    }
    field.remove();
    return copied;
  }
}

const Base = globalThis.HTMLElement ?? class {};

export class GoogleFindMyMapPanel extends Base {
  _nonce = null;
  _run = 0;
  _shown = null;
  _device = null;
  _share = null;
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
      const share = root.getElementById("share");
      share.addEventListener("click", () => this._openShare());
      // Also after Escape, which closes the dialog without asking.
      root.querySelector("dialog").addEventListener("close", () => {
        if (!this._share) return;
        this._share.close();
        this._share = null;
        share.focus();
      });
    }
    window.addEventListener("message", this._onMessage);
    this._update();
  }

  // Close the dialog and drop what is known about the device before.
  _resetShare(device) {
    this._device = device;
    if (this._share) this._share.close();
    this._share = this._info = null;
    this.shadowRoot.getElementById("share").hidden = true;
  }

  // The button appears once the server confirms that the user may see the device.
  async _loadShare({ entryId, deviceId }) {
    const device = JSON.stringify([entryId, deviceId]);
    if (device === this._device && this._info) return;
    this._resetShare(device);
    let info;
    try {
      info = await this._hass.callWS({
        type: "googlefindmy/map/share_info",
        entry_id: entryId,
        device_id: deviceId,
        language: this._hass.language,
      });
    } catch (_err) {
      return;
    }
    if (device !== this._device) return;
    this._info = info;
    const button = this.shadowRoot.getElementById("share");
    button.textContent = info.labels.share;
    button.hidden = false;
  }

  _openShare() {
    if (this._share) this._share.close();
    const dialog = this.shadowRoot.querySelector("dialog");
    this._share = new ShareDialog(dialog, this._info, (command) => this._hass.callWS(command));
    this._share.open();
  }

  disconnectedCallback() {
    window.removeEventListener("message", this._onMessage);
    this._shown = null;
    this._resetShare(null);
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
    this._loadShare(target);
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
    } else {
      answer = { token: await this._tileToken() };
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
}

if (globalThis.customElements && !customElements.get("googlefindmy-map-panel")) {
  customElements.define("googlefindmy-map-panel", GoogleFindMyMapPanel);
}
