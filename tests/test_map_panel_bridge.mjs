// Behaviour of the map panel, run by tests/test_map_panel_js.py with node.
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { beforeEach, test } from "node:test";

class FakeElement {
  constructor(tag) {
    this.tag = tag;
    this.listeners = {};
    this.attributes = {};
    this.children = [];
    this.contentWindow = { sent: [], postMessage: (...m) => this.contentWindow.sent.push(m) };
  }
  addEventListener(type, listener) { this.listeners[type] = listener; }
  setAttribute(name, value) { this.attributes[name] = value; }
  replaceChildren(...nodes) { this.children = nodes; }
}

globalThis.HTMLElement = class {
  isConnected = false;
  attachShadow() {
    const parts = { main: new FakeElement("main"), back: new FakeElement("button"), reload: new FakeElement("button") };
    this.shadowRoot = { getElementById: (id) => parts[id], querySelector: (name) => parts[name] };
    return this.shadowRoot;
  }
};
globalThis.document = { createElement: (tag) => new FakeElement(tag) };
globalThis.window = globalThis;
globalThis.CustomEvent = class { constructor(type, init) { Object.assign(this, { type }, init); } };

// Imported from its text: older node versions take a ".js" file without a
// package.json for CommonJS.
const source = await readFile(
  new URL("../custom_components/googlefindmy/frontend/googlefindmy-map-panel.js", import.meta.url),
  "utf-8"
);
const { GoogleFindMyMapPanel, checkFilters, checkMessage, pageUrl, parseLocation } =
  await import(`data:text/javascript,${encodeURIComponent(source)}`);

const NONCE = "ab".repeat(16);
const settle = () => new Promise((resolve) => setTimeout(resolve, 5));
let asked, answers, sent, listeners;

function go(address) {
  const url = new URL(address, "https://ha.example");
  globalThis.location = { pathname: url.pathname, search: url.search, origin: url.origin };
}

function reply(body = "<p>map</p>", { status = 200, type = "text/html; charset=utf-8", nonce = NONCE } = {}) {
  const headers = new Headers({ "Content-Type": type });
  if (nonce) headers.set("X-GoogleFindMy-Map-Nonce", nonce);
  return { status, headers, text: async () => body };
}

function makeHass(fetchPage = async () => reply()) {
  return {
    fetchWithAuth: (url, init) => { asked.push([url, init]); return fetchPage(url); },
    callWS: async (message) => { sent.push(message); return answers[message.type](); },
    localize: (key) => (key === "ui.common.back" ? "Zurück" : ""),
  };
}

function connect(hass = makeHass()) {
  const panel = new GoogleFindMyMapPanel();
  panel.hass = hass;
  panel.isConnected = true;
  panel.connectedCallback();
  return panel;
}

const content = (panel) => panel.shadowRoot.querySelector("main").children;

async function opened(hass) {
  const panel = connect(hass);
  await settle();
  const [frame] = content(panel);
  frame.listeners.load();
  return { panel, frame };
}

async function say(frame, data, source = frame.contentWindow) {
  listeners.message({ source, data: { nonce: NONCE, ...data } });
  await settle();
  return frame.contentWindow.sent;
}

beforeEach(() => {
  asked = []; sent = []; listeners = {};
  answers = {
    "map_tiles/access_token": () => ({ token: "tile" }),
    "googlefindmy/map/public_link": () => ({ path: "/api/x?token=t", url: null }),
  };
  globalThis.addEventListener = (type, listener) => { listeners[type] = listener; };
  globalThis.removeEventListener = (type) => { delete listeners[type]; };
  globalThis.history = {
    length: 2, state: { a: 1 }, went: 0,
    back() { this.went += 1; },
    replaceState(state, _title, url) { this.replaced = [state, url]; go(url); },
  };
  go("/googlefindmy-map/entry-1/device-a");
});

test("filters are taken only whole and only in the known form", () => {
  const good = { start: "2026-12-01T08:00:00.000Z", accuracy: "50" };
  assert.deepEqual(checkFilters(Object.entries(good)), good);
  for (const bad of [{ token: "x" }, { start: "yesterday" }, { accuracy: "1&x=1" }, { constructor: "1" }]) {
    assert.equal(checkFilters(Object.entries({ ...good, ...bad })), null);
  }
});

test("a message needs the frame, the nonce and a known request", () => {
  const frame = {};
  const message = (data, source = frame) => ({ source, data });
  const good = { type: "gfmy-map:tile-token", nonce: NONCE };
  assert.deepEqual(checkMessage(message(good), frame, NONCE), { type: good.type });
  assert.equal(checkMessage(message(good, {}), frame, NONCE), null);
  assert.equal(checkMessage(message({ ...good, nonce: "x" }), frame, NONCE), null);
  assert.equal(checkMessage(message({ type: good.type }), frame, undefined), null);
  assert.equal(checkMessage(message({ ...good, nonce: null }), frame, null), null);
  assert.equal(checkMessage({ source: undefined, data: good }, undefined, NONCE), null);
  assert.equal(checkMessage(message({ ...good, type: "gfmy-map:other" }), frame, NONCE), null);
  assert.equal(checkMessage(message("text"), frame, NONCE), null);
  const navigate = { type: "gfmy-map:navigate", nonce: NONCE };
  assert.equal(checkMessage(message(navigate), frame, NONCE), null);
  assert.equal(checkMessage(message({ ...navigate, params: { entry: "x" } }), frame, NONCE), null);
});

test("the address decides what is asked for, and nothing can be slipped in", () => {
  const url = (address) => {
    const { pathname, search } = new URL(address, "https://ha.example");
    const target = parseLocation({ pathname, search });
    return target && pageUrl(target);
  };
  assert.equal(url("/googlefindmy-map/e/d"), "/api/googlefindmy/map/d?entry=e&embed=1");
  assert.equal(
    url("/googlefindmy-map/e&token=x/a%2Fb%3F?accuracy=20&token=x&start=bad"),
    "/api/googlefindmy/map/a%2Fb%3F?entry=e%26token%3Dx&embed=1&accuracy=20"
  );
  assert.equal(url("/googlefindmy-map"), "/api/googlefindmy/map/-?entry=-&embed=1");
  assert.equal(url("/googlefindmy-map/%E0/d"), "/api/googlefindmy/map/d?entry=-&embed=1");
  assert.equal(url("/lovelace/e/d"), null);
});

test("the page is fetched once with the sign-in and shown in a sandbox", async () => {
  const { panel, frame } = await opened();
  panel.hass = makeHass();
  panel.route = { path: "/entry-1/device-a" };
  await settle();
  assert.equal(asked.length, 1);
  assert.deepEqual(asked[0][1], { cache: "no-store" });
  assert.equal(frame.srcdoc, "<p>map</p>");
  assert.equal(frame.attributes.sandbox, "allow-scripts allow-popups allow-popups-to-escape-sandbox");
  const back = panel.shadowRoot.getElementById("back");
  assert.equal(back.title, "Zurück");
  assert.equal(panel.shadowRoot.getElementById("reload").attributes["aria-label"], "Refresh");
});

test("another address loads another page, an address outside loads nothing", async () => {
  const { panel } = await opened();
  go("/lovelace/0");
  panel.route = {};
  go("/googlefindmy-map/entry-1/device-b");
  panel.route = {};
  await settle();
  assert.equal(asked.length, 2);
  assert.match(asked[1][0], /device-b/);
});

test("a late answer does not replace the page asked for after it", async () => {
  let first;
  const hass = makeHass((url) =>
    url.includes("device-a") ? new Promise((resolve) => { first = resolve; }) : Promise.resolve(reply("<p>b</p>")));
  const panel = connect(hass);
  go("/googlefindmy-map/entry-1/device-b");
  panel.route = {};
  await settle();
  first(reply("<p>a</p>"));
  await settle();
  assert.equal(content(panel)[0].srcdoc, "<p>b</p>");
});

test("the refusal page of the server is shown, but never answered", async () => {
  const { frame } = await opened(makeHass(async () => reply("<p>gone</p>", { status: 404, nonce: null })));
  assert.equal(frame.srcdoc, "<p>gone</p>");
  assert.deepEqual(await say(frame, { type: "gfmy-map:tile-token", nonce: undefined }), []);
  assert.deepEqual(await say(frame, { type: "gfmy-map:tile-token", nonce: null }), []);
});

test("a failure shows a message, and the button tries again", async () => {
  let fail = true;
  const hass = makeHass(async () => {
    if (fail) return reply("404: Not Found", { status: 404, type: "text/plain" });
    return reply();
  });
  const panel = connect(hass);
  await settle();
  assert.match(content(panel)[0].textContent, /HTTP 404/);
  panel.hass = hass;
  await settle();
  assert.equal(asked.length, 1);
  fail = false;
  panel.shadowRoot.getElementById("reload").listeners.click();
  await settle();
  assert.equal(content(panel)[0].tag, "iframe");
});

test("the frame gets a fresh tile token, or none", async () => {
  const { frame } = await opened();
  const type = "gfmy-map:tile-token";
  assert.deepEqual(await say(frame, { type }), [[{ type, nonce: NONCE, token: "tile" }, "*"]]);
  answers["map_tiles/access_token"] = () => { throw new Error("unknown command"); };
  assert.equal((await say(frame, { type }))[1][0].token, null);
});

test("the panel fetches a tile for the frame and names its origin", async () => {
  const { frame } = await opened();
  const type = "gfmy-map:osm-tile";
  const image = new Blob(["png"]);
  const fetched = [];
  let ok = true;
  globalThis.fetch = async (...request) => { fetched.push(request); return { ok, blob: async () => image }; };
  assert.deepEqual(await say(frame, { type, params: { tile: "13/4400/2700" } }),
    [[{ type, nonce: NONCE, tile: "13/4400/2700", image }, "*"]]);
  assert.deepEqual(fetched, [["https://tile.openstreetmap.org/13/4400/2700.png", { referrerPolicy: "origin" }]]);
  ok = false;
  assert.equal((await say(frame, { type, params: { tile: "1/0/0" } }))[1][0].image, null);
  globalThis.fetch = async () => { throw new Error("offline"); };
  assert.equal((await say(frame, { type, params: { tile: "1/0/0" } }))[2][0].image, null);
  globalThis.fetch = async () => assert.fail("asked for something that is no tile");
  for (const params of [undefined, {}, { tile: 1 }, { tile: "1/0" }, { tile: "1/0/0?x" }, { tile: "../1/0/0" }, { tile: ["1/0/0"] }]) {
    assert.equal((await say(frame, { type, params })).length, 3);
  }
});

test("the share link comes from the server, completed if it has no address", async () => {
  const { frame } = await opened();
  const type = "gfmy-map:copy-public-link";
  assert.equal((await say(frame, { type }))[0][0].url, "https://ha.example/api/x?token=t");
  assert.deepEqual(sent, [{ type: "googlefindmy/map/public_link", entry_id: "entry-1", device_id: "device-a" }]);
  answers["googlefindmy/map/public_link"] = () => ({ path: "/p", url: "https://out.example/p" });
  assert.equal((await say(frame, { type }))[1][0].url, "https://out.example/p");
  answers["googlefindmy/map/public_link"] = () => { throw new Error("unauthorized"); };
  assert.equal((await say(frame, { type }))[2][0].url, null);
});

test("filters go into the address and load the page again", async () => {
  const { frame } = await opened();
  await say(frame, { type: "gfmy-map:navigate", params: { accuracy: "30" } });
  assert.deepEqual(history.replaced, [{ a: 1 }, "/googlefindmy-map/entry-1/device-a?accuracy=30"]);
  assert.match(asked[1][0], /&accuracy=30$/);
  const { frame: again } = await opened();
  await say(again, { type: "gfmy-map:navigate", params: {} });
  assert.equal(history.replaced[1], "/googlefindmy-map/entry-1/device-a");
});

test("the first load is the page itself, the second ends the trust", async () => {
  const { frame } = await opened();
  const type = "gfmy-map:tile-token";
  assert.equal((await say(frame, { type })).length, 1);
  frame.listeners.load();
  assert.equal((await say(frame, { type })).length, 1);
});

test("an answer is dropped if the frame went elsewhere meanwhile", async () => {
  const { frame } = await opened();
  let give;
  answers["googlefindmy/map/public_link"] = () => new Promise((resolve) => { give = resolve; });
  await say(frame, { type: "gfmy-map:copy-public-link" });
  frame.listeners.load();
  give({ path: "/p", url: null });
  await settle();
  assert.deepEqual(frame.contentWindow.sent, []);
});

test("a closed panel answers nothing and loads again when it comes back", async () => {
  const { panel } = await opened();
  panel.isConnected = false;
  panel.disconnectedCallback();
  assert.equal(listeners.message, undefined);
  assert.deepEqual(content(panel), []);
  panel.isConnected = true;
  panel.connectedCallback();
  await settle();
  assert.equal(asked.length, 2);
});

test("back goes back, or to the start page if there is nothing before", async () => {
  const { panel } = await opened();
  const { click } = panel.shadowRoot.getElementById("back").listeners;
  click();
  assert.equal(history.went, 1);
  history.length = 1;
  let event;
  globalThis.dispatchEvent = (e) => { event = e; };
  click();
  assert.equal(history.replaced[1], "/");
  assert.equal(event.type, "location-changed");
});
