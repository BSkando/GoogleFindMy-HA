// The share dialog of the map panel, run by tests/test_map_panel_js.py with node.
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { beforeEach, test } from "node:test";

// The parts of the DOM the dialog uses. `innerHTML` is missing on purpose: only the
// template of the panel may use it, and that goes to the shadow root.
let focused;
class FakeElement {
  constructor(tag) {
    this.tag = tag; this.listeners = {}; this.attributes = {}; this.childNodes = [];
    this.hidden = false; this.open = false; this.scrollTop = 0;
  }
  set innerHTML(_html) { assert.fail("HTML was built from text"); }
  addEventListener(type, listener) { this.listeners[type] = listener; }
  setAttribute(name, value) { this.attributes[name] = value; }
  append(...nodes) { this.childNodes.push(...nodes); for (const n of nodes) if (n.tag) n.parent = this; }
  prepend(...nodes) { this.childNodes.unshift(...nodes); }
  replaceChildren(...nodes) { this.childNodes = []; this.append(...nodes); }
  remove() { this.parent.childNodes = this.parent.childNodes.filter((n) => n !== this); }
  focus() { focused = this; this.listeners.focus?.(); }
  select() { this.selected = true; }
  setSelectionRange(from, to) { this.selectionStart = from; this.selectionEnd = to; }
  reportValidity() { return this.all.every((n) => !n.required || n.value !== ""); }
  getRootNode() { return { activeElement: focused }; }
  showModal() { this.open = true; }
  close() { this.open = false; this.listeners.close?.(); }
  get all() { return this.childNodes.flatMap((n) => (n.tag ? [n, ...n.all] : [])); }
  get text() {
    if (this.hidden) return "";
    return [this.textContent ?? "", ...this.childNodes.map((n) => (n.tag ? n.text : n))].filter(Boolean).join("|");
  }
}

globalThis.HTMLElement = class {
  isConnected = false;
  attachShadow() {
    const parts = {};
    for (const id of ["main", "dialog", "back", "reload", "share"]) parts[id] = new FakeElement(id);
    parts.share.hidden = true;
    this.shadowRoot = { getElementById: (id) => parts[id], querySelector: (name) => parts[name] };
    return this.shadowRoot;
  }
};
globalThis.window = globalThis;
globalThis.addEventListener = globalThis.removeEventListener = () => {};

const source = await readFile(
  new URL("../custom_components/googlefindmy/frontend/googlefindmy-map-panel.js", import.meta.url), "utf-8");
const { GoogleFindMyMapPanel, timeLeft, usableName } =
  await import(`data:text/javascript,${encodeURIComponent(source)}`);

// Every label is its own key, followed by what the dialog fills in.
const labels = new Proxy({}, {
  get: (_target, key) =>
    ({ all_links: "all_links {n}", older: "older {account}", expires: "expires {when}", created: "created {date}",
       revoke_all_question: "revoke_all_question {n}" })[key] ?? key,
});
const NOW = 1_800_000_000;
const settle = () => new Promise((resolve) => setTimeout(resolve, 5));
let info, list, sent, answers, copied, clipboard, fieldCopy;

const link = (id, changes = {}) => ({
  link_id: id, entry_id: "entry-1", account: "Account 1", device_id: "device-a", device_name: "Keys", name: `Link ${id}`,
  created_at: NOW - 86400, expires_at: NOW + 5 * 86400, path: `/map?token=${id}`, revoked: false, ...changes,
});

beforeEach(() => {
  focused = null; sent = []; copied = []; fieldCopy = false;
  info = { labels, language: "en", rtl: false, entry_id: "entry-1", device_id: "device-a", device_name: "Keys",
    dashboard_path: "/googlefindmy-map/entry-1/device-a", can_manage: true };
  list = { available: true, now: NOW, base_url: "https://out.example", links: [], older: [] };
  answers = {
    "googlefindmy/map/share_info": () => info,
    "googlefindmy/map/links/list": () => structuredClone(list),
    "googlefindmy/map/links/create": () => { list.links.push(link("new")); return { link_id: "new" }; },
    "googlefindmy/map/links/revoke": ({ link_id: id }) => {
      list.links = list.links.filter((x) => x.link_id !== id);
      return { saved: true };
    },
    "googlefindmy/map/links/revoke_older": () => { list.older = []; return { saved: true }; },
    "googlefindmy/map/links/revoke_all": () => { list.links = []; list.older = []; return { saved: true }; },
  };
  clipboard = { writeText: async (text) => { copied.push(text); } };
  Object.defineProperty(globalThis, "navigator", { configurable: true, get: () => ({ clipboard }) });
  globalThis.document = {
    createElement: (tag) => new FakeElement(tag),
    execCommand: () => fieldCopy,
  };
  globalThis.location = { pathname: "/googlefindmy-map/entry-1/device-a", search: "", origin: "https://ha.example" };
});

function connect() {
  const panel = new GoogleFindMyMapPanel();
  panel.hass = {
    language: "en",
    fetchWithAuth: async () => ({ headers: new Headers({ "Content-Type": "text/html" }), text: async () => "" }),
    callWS: async (message) => { sent.push(message); return answers[message.type](message); },
  };
  panel.isConnected = true;
  panel.connectedCallback();
  return panel;
}

async function opened() {
  const panel = connect();
  await settle();
  const share = panel.shadowRoot.getElementById("share");
  const dialog = panel.shadowRoot.querySelector("dialog");
  share.listeners.click();
  await settle();
  sent = [];
  const named = (label) => dialog.all.filter((n) => n.tag === "button" && (n.textContent === label || n.title === label));
  const click = async (label, index = 0) => {
    assert.ok(named(label)[index], `no button "${label}" in ${dialog.text}`);
    named(label)[index].focus();
    named(label)[index].listeners.click();
    await settle();
  };
  const field = (tag) => dialog.all.find((n) => n.tag === tag);
  return { panel, share, dialog, named, click, field };
}

async function submit({ field }) {
  field("form").listeners.submit({ preventDefault() {} });
  await settle();
}

test("the button appears for a user who may see the device", async () => {
  const panel = connect();
  await settle();
  const share = panel.shadowRoot.getElementById("share");
  assert.equal(share.hidden, false);
  assert.equal(share.textContent, "share");
  assert.deepEqual(sent, [{ type: "googlefindmy/map/share_info", entry_id: "entry-1", device_id: "device-a", language: "en" }]);
  // A filter changes the address, not the device.
  globalThis.location.search = "?accuracy=5";
  panel.route = {};
  await settle();
  assert.equal(sent.length, 1);
  answers["googlefindmy/map/share_info"] = () => { throw new Error("not_found"); };
  globalThis.location.pathname = "/googlefindmy-map/entry-1/device-b";
  panel.route = {};
  await settle();
  assert.equal(share.hidden, true);
});

test("without administrator rights there is only the link for a dashboard", async () => {
  info.can_manage = false;
  const { dialog, click } = await opened();
  assert.equal(dialog.open, true);
  assert.equal(dialog.text, "Keys|\u2715|signed_in|dashboard_link|dashboard_hint|copy");
  await click("copy");
  assert.deepEqual(copied, ["/googlefindmy-map/entry-1/device-a"]);
  assert.deepEqual(sent, []);
  assert.match(dialog.text, /\|copied$/);
});

test("the links of this device come first, the others behind a button", async () => {
  list.links = [link("a"), link("b", { device_id: "device-b" }), link("c", { entry_id: "entry-2" }), link("d", { expires_at: null })];
  list.older = [{ entry_id: "entry-1", account: "Account 1", expires: false }];
  const { dialog, click } = await opened();
  assert.match(dialog.text, /public_links\|Link a\|expires in 5 days\|created [^|]*2027\|copy\|revoke\|Link d\|until_revoked\|/);
  assert.doesNotMatch(dialog.text, /Link [bc]|no_links/);
  assert.match(dialog.text, /older_here\|show\|all_links 4 \u203a$/);
  await click("show");
  assert.match(dialog.text, /^\u2190\|all_links 4\|/);
  assert.equal(focused.textContent, "all_links 4");
  await click("back");
  assert.match(dialog.text, /^Keys\|/);
});

test("without any link the dialog says so and offers only to create one", async () => {
  const { dialog } = await opened();
  assert.match(dialog.text, /public_links\|no_links\|\+ new_link$/);
});

test("the full list is grouped by device and names the account if there are several", async () => {
  list.links = [link("a"), link("b", { device_id: "device-b", device_name: null }), link("c")];
  const { dialog, click } = await opened();
  await click("all_links 3 \u203a");
  assert.match(dialog.text, /Keys\|Link a\|.*Link c\|.*unknown_device\|Link b/);
  assert.doesNotMatch(dialog.text, /Account 1/);
  assert.equal(dialog.all.some((n) => n.type === "search"), false);
  list.links.push(link("d", { entry_id: "entry-2", account: "Account 2" }));
  const again = await opened();
  await again.click("all_links 4 \u203a");
  assert.match(again.dialog.text, /Keys \(Account 1\)\|.*Keys \(Account 2\)\|Link d/);
});

test("from ten links on there is a search over link, device and account", async () => {
  list.links = Array.from({ length: 9 }, (_x, n) => link(`n${n}`));
  list.links.push(link("z", { device_id: "device-b", device_name: "Bike", name: "Club" }));
  const { dialog, click, field } = await opened();
  await click("all_links 10 \u203a");
  const search = field("input");
  for (const [wanted, shown] of [["CLUB ", ["Club"]], ["bike", ["Club"]], ["n3", ["Link n3"]], ["none", []]]) {
    search.value = wanted;
    search.listeners.input();
    assert.deepEqual(dialog.text.match(/Link n\d|Club/g) ?? [], shown);
  }
  assert.doesNotMatch(dialog.text, /Bike/);
});

test("names are shown as text", async () => {
  const evil = "<img onerror=alert(1)> {n}";
  info.device_name = evil;
  list.links = [link("a", { name: evil, device_name: evil })];
  list.older = [{ entry_id: "entry-1", account: evil, expires: true }];
  const { dialog, click } = await opened();
  assert.equal(dialog.text.split(evil).length, 3);
  await click("show");
  assert.match(dialog.text, /older <img onerror=alert\(1\)> \{n\}\|older_expiring/);
});

test("a new link is valid for seven days unless something else is chosen", async () => {
  const view = await opened();
  await view.click("+ new_link");
  const name = view.field("input");
  assert.equal(focused, name);
  assert.equal(name.value, "Keys");
  assert.match(view.dialog.text, /1 day\|7 days\|30 days\|until_revoked\|public_hint\|create\|cancel/);
  assert.deepEqual(view.dialog.all.filter((n) => n.selected).map((n) => n.value), ["7"]);
  await submit(view);
  const create = { type: "googlefindmy/map/links/create", entry_id: "entry-1", device_id: "device-a" };
  assert.deepEqual(sent, [{ ...create, name: "Keys", days: 7 }, { type: "googlefindmy/map/links/list" }]);
  // The next step is to copy it.
  assert.equal(focused.textContent, "copy");
  await view.click("copy", 1);
  assert.deepEqual(copied, ["https://out.example/map?token=new"]);

  for (const [value, days] of [["30", 30], ["null", null]]) {
    await view.click("+ new_link");
    view.field("input").value = "Oma";
    view.field("input").listeners.input();
    view.field("select").value = value;
    view.field("select").listeners.change();
    sent = [];
    await submit(view);
    assert.deepEqual(sent[0], { ...create, name: "Oma", days });
  }
  await view.click("+ new_link");
  await view.click("cancel");
  assert.equal(focused.textContent, "+ new_link");
});

test("a link that was not created is reported, and the input is kept", async () => {
  const view = await opened();
  await view.click("+ new_link");
  for (const [code, message] of [["not_saved", "not_created"], ["unavailable", "unavailable"], ["other", "failed"]]) {
    answers["googlefindmy/map/links/create"] = () => { throw Object.assign(new Error("x"), { code }); };
    await submit(view);
    assert.match(view.dialog.text, new RegExp(`\u2715\\|${message}\\|`));
    assert.equal(view.field("input").value, "Keys");
  }
});

test("revoking asks first, in the row, and can be cancelled", async () => {
  list.links = [link("a"), link("b")];
  const { dialog, click, named } = await opened();
  await click("revoke", 1);
  assert.match(dialog.text, /Link b\|[^|]*\|[^|]*\|copy\|revoke_question\|revoke\|cancel/);
  // A second tap in the same place must not revoke.
  assert.equal(focused.textContent, "cancel");
  await click("cancel");
  assert.equal(focused, named("revoke")[1]);
  assert.deepEqual(sent, []);
  await click("revoke", 1);
  await click("revoke", 1);
  assert.deepEqual(sent[0], { type: "googlefindmy/map/links/revoke", link_id: "b" });
  assert.match(dialog.text, /Link a/);
  assert.doesNotMatch(dialog.text, /Link b|revoke_question/);
  assert.equal(focused.textContent, "Keys");
});

test("two taps send one request", async () => {
  list.links = [link("a")];
  const { named, click } = await opened();
  await click("revoke");
  const [confirm] = named("revoke");
  confirm.listeners.click();
  confirm.listeners.click();
  await settle();
  assert.equal(sent.filter((x) => x.type.endsWith("/revoke")).length, 1);
});

test("a revoked link that is still on the disk can only be tried again", async () => {
  list.links = [link("a", { path: null, revoked: true })];
  const { dialog, click } = await opened();
  assert.match(dialog.text, /Link a\|revoked_unsaved\|retry/);
  assert.doesNotMatch(dialog.text, /\|revoke\||expires/);
  await click("retry");
  assert.deepEqual(sent[0], { type: "googlefindmy/map/links/revoke", link_id: "a" });
});

test("older links and all links are revoked from the full list", async () => {
  list.links = [link("a")];
  list.older = [{ entry_id: "entry-1", account: "Account 1", expires: false }];
  const { dialog, click } = await opened();
  await click("show");
  assert.match(dialog.text, /older Account 1\|older_static\|revoke\|revoke_all$/);
  await click("revoke", 1);
  await click("revoke", 1);
  assert.deepEqual(sent[0], { type: "googlefindmy/map/links/revoke_older", entry_id: "entry-1" });
  assert.doesNotMatch(dialog.text, /older/);
  sent = [];
  await click("revoke_all");
  assert.match(dialog.text, /revoke_all_question 1\|revoke_all\|cancel$/);
  await click("revoke_all");
  assert.deepEqual(sent[0], { type: "googlefindmy/map/links/revoke_all" });
  assert.match(dialog.text, /all_links 0\|\u2715\|no_links$/);
});

test("links that could not be read are not reported as none", async () => {
  list.available = false;
  const { dialog } = await opened();
  assert.match(dialog.text, /public_links\|unavailable$/);
  list.links = [link("a", { revoked: true })];
  const { dialog: other, click } = await opened();
  await click("all_links 1 \u203a");
  assert.match(other.text, /unavailable\|/);
});

test("a list that does not arrive is reported", async () => {
  answers["googlefindmy/map/links/list"] = () => { throw new Error("offline"); };
  const { dialog } = await opened();
  assert.match(dialog.text, /\|list_failed\|.*public_links$/);
});

test("a link that was created is not reported as failed if only the list is missing", async () => {
  list.links = [link("a")];
  const view = await opened();
  await view.click("+ new_link");
  const answer = answers["googlefindmy/map/links/list"];
  answers["googlefindmy/map/links/list"] = () => { throw new Error("offline"); };
  await submit(view);
  assert.match(view.dialog.text, /\|list_failed\|/);
  assert.doesNotMatch(view.dialog.text, /\|failed\|/);
  // No form that invites to create it again.
  assert.equal(view.field("form"), undefined);
  assert.equal(focused.textContent, "Keys");
  // A change that failed as well says so.
  answers["googlefindmy/map/links/revoke"] = () => { throw new Error("offline"); };
  await view.click("revoke");
  await view.click("revoke");
  assert.match(view.dialog.text, /\|failed\|/);
  answers["googlefindmy/map/links/list"] = answer;
});

test("a name that shows nothing is not sent", async () => {
  const view = await opened();
  await view.click("+ new_link");
  for (const name of ["   ", "\u200b\u00a0", "\ud83d"]) {
    view.field("input").value = name;
    sent = [];
    await submit(view);
    assert.deepEqual(sent, []);
    assert.equal(view.field("input").value, "");
  }
});

test("a character that is cut in two is left out", async () => {
  // The 64th unit is the first half of the last emoji.
  info.device_name = `${"x".repeat(63)}\u{1f511}`;
  const view = await opened();
  await view.click("+ new_link");
  assert.equal(view.field("input").value, "x".repeat(63));
  view.field("input").value = " a\ud83d \u{1f511} ";
  await submit(view);
  assert.equal(sent[0].name, "a \u{1f511}");
  assert.equal(usableName("\u{1f468}\u200d\u{1f467}"), "\u{1f468}\u200d\u{1f467}");
});

test("an answer that arrives while somebody types leaves the cursor where it is", async () => {
  list.links = [link("a")];
  const view = await opened();
  await view.click("+ new_link");
  let give;
  const answer = answers["googlefindmy/map/links/revoke"];
  answers["googlefindmy/map/links/revoke"] = (message) => new Promise((resolve) => { give = () => resolve(answer(message)); });
  await view.click("revoke");
  await view.click("revoke");
  const before = view.field("input");
  before.focus();
  before.value = "Oma";
  before.listeners.input();
  before.setSelectionRange(1, 2);
  give();
  await settle();
  const after = view.field("input");
  assert.notEqual(after, before);
  assert.equal(focused, after);
  assert.deepEqual([after.value, after.selectionStart, after.selectionEnd], ["Oma", 1, 2]);
  assert.doesNotMatch(view.dialog.text, /Link a/);
});

test("copying falls back to a field, then to copying by hand", async () => {
  list.links = [link("a")];
  list.base_url = null;
  clipboard = undefined; // no HTTPS
  fieldCopy = true;
  const { dialog, click, field } = await opened();
  await click("copy", 1);
  assert.match(dialog.text, /\|copied\|revoke/);
  assert.equal(field("textarea"), undefined);
  fieldCopy = false;
  await click("copied");
  assert.match(dialog.text, /\|copy_by_hand/);
  assert.equal(focused.value, "https://ha.example/map?token=a");
  assert.equal(focused.selected, true);
  document.execCommand = () => { throw new Error("no"); };
  await click("copy");
  assert.equal(focused.value, "/googlefindmy-map/entry-1/device-a");
});

test("the dialog closes with its button and with Escape, and gives the focus back", async () => {
  const { share, dialog, click } = await opened();
  await click("close");
  assert.equal(dialog.open, false);
  assert.equal(focused, share);
  share.listeners.click();
  await settle();
  focused = null;
  dialog.close(); // Escape
  assert.equal(focused, share);
  assert.deepEqual(dialog.childNodes, []);
});

test("another device closes the dialog, and late answers draw nothing", async () => {
  const { panel, share, dialog, click } = await opened();
  let give;
  answers["googlefindmy/map/links/list"] = () => new Promise((resolve) => { give = resolve; });
  let copyDone;
  clipboard = { writeText: () => new Promise((resolve) => { copyDone = resolve; }) };
  await click("copy");
  await click("close");
  share.listeners.click();
  globalThis.location.pathname = "/googlefindmy-map/entry-1/device-b";
  panel.route = {};
  assert.equal(dialog.open, false);
  give(list);
  copyDone();
  await settle();
  assert.deepEqual(dialog.childNodes, []);
  assert.deepEqual(sent.filter((x) => x.type.endsWith("share_info")).map((x) => x.device_id), ["device-b"]);
});

test("a late answer about the device before is dropped", async () => {
  const panel = connect();
  const gives = [];
  answers["googlefindmy/map/share_info"] = () => new Promise((resolve) => gives.push(resolve));
  for (const device of ["b", "c"]) {
    globalThis.location.pathname = `/googlefindmy-map/entry-1/device-${device}`;
    panel.route = {};
  }
  gives[0](info);
  await settle();
  assert.equal(panel.shadowRoot.getElementById("share").hidden, true);
  gives[1](info);
  await settle();
  assert.equal(panel.shadowRoot.getElementById("share").hidden, false);
  panel.isConnected = false;
  panel.disconnectedCallback();
  assert.equal(panel.shadowRoot.getElementById("share").hidden, true);
});

test("Hebrew runs from right to left", async () => {
  Object.assign(info, { rtl: true, language: "he" });
  list.links = [link("a")];
  const { dialog, click } = await opened();
  assert.equal(dialog.dir, "rtl");
  assert.match(dialog.text, /all_links 1 \u2039$/);
  await click("all_links 1 \u2039");
  assert.match(dialog.text, /^\u2192\|/);
});

test("the time left is rounded to days, hours or minutes", () => {
  const cases = [[7 * 86400 - 5, "in 7 days"], [86400, "in 1 day"], [7200, "in 2 hours"], [600, "in 10 minutes"], [3, "in 1 minute"]];
  for (const [seconds, text] of cases) assert.equal(timeLeft(seconds, "en"), text);
});
