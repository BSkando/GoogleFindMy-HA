# googlefindmy_signin/app/login.py
"""One-time Google sign-in for the Google Find My Device integration.

Runs one Chromium without a screen, shows its page on our own web page (Home
Assistant opens that page through ingress) and passes taps and keys back. Once
Google has handed over the account token and the Find Hub key, it writes
secrets.json for the integration and ends.

Nothing here logs a token, a key, an address or anything that is typed.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import os
import pwd
import re
import secrets
import shutil
import signal
import sys
import tempfile
import threading
import time
from base64 import b64decode, b64encode
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit

from aiohttp import ClientSession, ClientTimeout, WSMsgType, web

LOG = logging.getLogger("login")

ACCOUNTS = "https://accounts.google.com"
SIGN_IN_URL = f"{ACCOUNTS}/EmbeddedSetup"
SIGNED_IN_URL = "https://myaccount.google.com"
FIND_HUB_URL = "https://www.google.com/android/find/?login=&device=1&rs=1"
OUTPUT = Path("/share/googlefindmy/secrets.json")
PAGE = Path(__file__).with_name("page.html")
INGRESS_PROXY = "172.30.32.2"  # the Supervisor; it admits signed-in users only
PORT = 8099
DEVTOOLS_PORT = 9333
TIME_LIMIT_S = 15 * 60
ACCOUNT_CHECK_LIMIT_S = 20
VERSIONS_LIMIT_S = 5 * 60
# For one of gpsoauth's requests, which have no limit of their own. Generous: the
# token of step 1 works once, so giving up on a slow answer costs the sign-in.
GPSOAUTH_LIMIT_S = 60
# How long an answer without keys is asked for again, and how often.
NO_KEYS_RETRY_S = 45
NO_KEYS_PAUSE_S = 3
ASK_LIMIT_S = 15  # for one request of ours; meanwhile the page's may be answered
COPY_LIMIT_S = 3  # for the answers still under way when step 3 ends
PICTURE_LIMIT_S = 1.5  # for the first picture after a start of them
PICTURE_TRIES = 10
SILENT_LIMIT_S = 3  # for Google's page to take one input, before the user is told
CLOSE_LIMIT_S = 5  # for the user's page, which may have stopped reading
OUTLINED_BELOW = 1000  # numbers an outline shows; larger ones could be ids
KEY_BYTES = 32
# Languages whose characters the image has no font for; it would take 91 MB more.
WITHOUT_FONT = ("zh", "ja", "ko")
CHROMIUM = shutil.which("chromium") or "chromium"

# The errors Google is known to answer with, the only ones that are logged. A copy
# of the list in the integration's ``Auth/gpsoauth_loader.py``; a test compares them.
# Not under its name there: CodeQL takes what is called "oauth" for a password.
KNOWN_ERRORS = frozenset(
    {
        "BadAuthentication",
        "NotVerified",
        "TermsNotAgreed",
        "CaptchaRequired",
        "Unknown",
        "AccountDeleted",
        "AccountDisabled",
        "ServiceDisabled",
        "ServiceUnavailable",
        "NeedsBrowser",
    }
)

# Names in Google's answers that may be logged; any other could be a value.
KNOWN_NAMES = frozenset(
    {"finder_hw", "chromesync", "hw_protected", "epoch", "key"}
    | {"wrb.fr", "di", "af.httprm", "e", "er"}
)

# A data request of Google's pages, with the names of what it asks for.
VERSIONS_REQUEST = re.compile(r"/batchexecute\?(?:[^#]*&)?rpcids=([\w,%]+)")
ADDRESS = re.compile(r"[\w.!#$%&'*+/=?^`{|}~-]+@[\w-]+(?:\.[\w-]+)+")

# Where the account address shows on Google's pages after the sign-in.
FIND_ADDRESS = """(() => {
  for (const e of document.querySelectorAll('[data-email],#profileIdentifier')) {
    const t = (e.dataset.email || e.textContent || '').trim();
    if (t.includes('@')) return t;
  }
  return null;
})()"""

# Google's own list of the accounts this browser is signed in to, as Chromium
# asks for it. ``null`` until one of Google's account pages is there.
LIST_ACCOUNTS = """(async () => {
  if (location.origin !== %s || document.readyState === 'loading') return null;
  const answer = await fetch('/ListAccounts?gpsia=1&source=ChromiumBrowser&json=standard',
    {method: 'POST', body: ' ', credentials: 'include'});
  return answer.ok ? await answer.text() : '';
})()"""

# The fields a tap may land in, so the viewer opens the right keyboard.
FIND_FIELDS = """(() => [...document.querySelectorAll('input,textarea')].filter(e =>
    !['hidden','checkbox','radio','submit','button'].includes(e.type) && !e.disabled
    && e.getClientRects().length).map(e => {
  const r = e.getBoundingClientRect();
  return [r.x, r.y, r.width, r.height,
          e.inputMode || (e.type === 'tel' || e.type === 'number' ? 'numeric' : 'email')];
}))()"""

# Where a finger draws a screen lock pattern instead of scrolling: a drawing area
# or nine equal dots, three by three. On an unlock page with neither and without
# a field to type in, that is everywhere.
FIND_PAD = """(() => {
  if (!location.pathname.startsWith('/encryption/unlock')) return null;
  const boxes = [...document.querySelectorAll('body *')].map(e => [e, e.getBoundingClientRect()]);
  const pad = boxes.find(([e, r]) => ['canvas', 'svg'].includes(e.tagName.toLowerCase())
    && r.width >= 150 && r.height >= 150);
  if (pad) return [pad[1].x, pad[1].y, pad[1].width, pad[1].height];
  const groups = {};
  for (const [, r] of boxes) {
    if (r.width < 4 || r.width > 130 || Math.abs(r.width - r.height) > 1) continue;
    (groups[Math.round(r.width)] ??= {})[
      Math.round(r.x + r.width / 2) + ',' + Math.round(r.y + r.height / 2)] = r;
  }
  for (const group of Object.values(groups)) {
    const centres = Object.keys(group).map(k => k.split(',').map(Number));
    const [xs, ys] = [0, 1].map(axis => centres.map(c => c[axis])
      .sort((a, b) => a - b).filter((v, i, all) => !i || v - all[i - 1] > 3));
    if (centres.length !== 9 || xs.length !== 3 || ys.length !== 3) continue;
    const gap = (xs[2] - xs[0]) / 4;
    return [xs[0] - gap, ys[0] - gap, xs[2] - xs[0] + 2 * gap, ys[2] - ys[0] + 2 * gap];
  }
  const typed = [...document.querySelectorAll('input,textarea')].some(e =>
    !['hidden', 'checkbox', 'radio', 'submit', 'button'].includes(e.type)
    && e.getClientRects().length);
  return typed ? null : [0, 0, innerWidth, innerHeight];
})()"""

# Google's unlock page hands the key to `window.mm`, which the web view of the
# Android app provides. Only Google's own pages get it, and only from step 2 on:
# the sign-in page of step 1 uses the same calls for the account's other keys.
KEY_RECEIVER = """if (window.top === window && location.origin === %s) {
  window.mm = {
    setVaultSharedKeys: (_, keys) => window.gfmyResult(JSON.stringify({keys})),
    closeView: () => window.gfmyResult(JSON.stringify({closed: true})),
  };
}"""

# Asks Google's Find Hub page for every version of the owner key, the way the page
# itself does. ``null`` until that page is there and signed in: the sign-in pages
# on the way have such data of their own. A number is the status of a refusal.
# Like FETCH_SCRIPT in the integration's KeyBackup/vault_web_api.py, which
# describes the answer.
FETCH_VERSIONS = """(async () => {
  const page = window.WIZ_global_data;
  if (location.origin + location.pathname !== %s) return null;
  if (document.readyState === 'loading') return null;
  if (!page?.FdrFJe || !page.cfb2h || !page.SNlM0e) return null;
  const query = new URLSearchParams({
    rpcids: 'FAvFKc', 'source-path': '/android/find/', 'f.sid': page.FdrFJe,
    bl: page.cfb2h, hl: 'en-GB', _reqid: String(100000 + Math.floor(Math.random() * 900000)), rt: 'c',
  });
  const answer = await fetch(
    location.origin + '/android/find/_/BoqWebFindMyDeviceUi/data/batchexecute?' + query, {
      method: 'POST', credentials: 'include', headers: {'X-Same-Domain': '1'},
      body: new URLSearchParams({
        'f.req': JSON.stringify([[['FAvFKc', '[]', null, 'generic']]]), at: page.SNlM0e,
      }),
    });
  return answer.ok ? await answer.text() : answer.status;
})()"""

# Chromium asks for a passkey or security key in a window of its own, which does
# not exist without a screen: Google's page would wait for ever. Answer like a
# user who closes that window, so the page offers the other ways to confirm.
NO_PASSKEYS = """(() => {
  const ask = CredentialsContainer.prototype;
  for (const name of ['get', 'create']) {
    const original = ask[name];
    ask[name] = function (options) {
      if (!options?.publicKey) return original.apply(this, arguments);
      return new Promise((_, reject) => {
        options.signal?.addEventListener('abort', () => reject(options.signal.reason));
        // Offered in the address field only; nobody waits for that one.
        if (options.mediation === 'conditional') return;
        setTimeout(() => {
          window.gfmyResult?.(JSON.stringify({passkey: true}));
          reject(new DOMException(
            'The operation either timed out or was not allowed.', 'NotAllowedError'));
        }, 700);
      });
    };
  }
})();"""


class LoginFailed(Exception):
    """The sign-in ended without a result, for a reason the page has a text for."""


def unlock_url() -> str:
    """Return the address of Google's "unlock the Find Hub key" page.

    The parameter is the protobuf message EncryptionUnlockRequestExtras with
    operation 1, security domain "finder_hw" and a random session id.
    """
    session = secrets.token_hex(18).encode()
    domain = b"finder_hw"
    message = (
        b"\x08\x01\x12" + bytes([len(domain) + 2]) + b"\x0a" + bytes([len(domain)])
        + domain + b"2" + bytes([len(session)]) + session
    )  # fmt: skip
    return f"{ACCOUNTS}/encryption/unlock/android?kdi={quote(b64encode(message))}"


def newest_key(vault_keys: Any) -> str | None:
    """Return the newest Find Hub key of the unlock page's answer as hex.

    ``None`` when the answer holds no such key; the page may send others first.
    As in the integration's ``KeyBackup/response_parser.py``, an entry that cannot
    be read is passed over and of two equally new ones the last one counts.
    """
    try:
        entries = list(json.loads(vault_keys)["finder_hw"])
    except (KeyError, RecursionError, TypeError, ValueError):
        return None
    newest, latest = None, -1
    for entry in entries:
        try:
            epoch, key = int(entry.get("epoch", 0)), entry["key"]
            values = key if isinstance(key, list) else [
                key[str(i)] for i in range(len(key))
            ]  # fmt: skip
            if epoch >= latest and len(found := bytes(values)) == KEY_BYTES:
                newest, latest = found.hex(), epoch
        except (AttributeError, KeyError, OverflowError, TypeError, ValueError):
            continue
    return newest


def known_name(name: Any) -> str:
    """Return a name of Google's answers for the log, or only what an unknown one is."""
    known = isinstance(name, str) and name in KNOWN_NAMES
    return str(name) if known else outline(name)


def shape(vault_keys: Any) -> str:
    """Describe an answer without a usable key for the log: known names, no values."""
    try:
        domains = json.loads(vault_keys)
        names = {
            known_name(domain): sorted(
                {known_name(field) for entry in entries for field in entry}
            )
            for domain, entries in domains.items()
        }
        return str(names)[:300]
    except (AttributeError, RecursionError, TypeError, ValueError):
        return type(vault_keys).__name__


class OtherAnswer(LookupError):
    """An answer in another form; the text says so without a value and may be logged."""


class NoKeys(OtherAnswer):
    """Google answered without a list of keys; the text outlines the answer."""


# What reading an answer in a form we do not know can raise.
UNUSABLE = (LookupError, RecursionError, TypeError, ValueError)


def without_values(err: Exception) -> str:
    """Describe an error for the log; Python's own texts can quote a value."""
    return str(err) if isinstance(err, OtherAnswer) else type(err).__name__


def outline(value: Any) -> str:
    """Describe an answer without its values: text becomes its length.

    Small numbers stay, because Google's reason for an empty answer is one.
    """
    if isinstance(value, list):
        return "[" + ",".join(outline(item) for item in value[:8]) + "]"
    if isinstance(value, str):
        return f"text{len(value)}"
    if (
        isinstance(value, int)
        and not isinstance(value, bool)
        and abs(value) < OUTLINED_BELOW
    ):
        return str(value)
    return "null" if value is None else type(value).__name__


def merge_versions(
    found: dict[str, dict[str, Any]], more: dict[str, dict[str, Any]]
) -> dict[str, dict[str, Any]]:
    """Add ``more`` to ``found``; the integration's ``select_finder_hw`` decides alike.

    Of each version the highest epoch counts, and of two equal ones the later.
    """
    merged = dict(found)
    for version, key in more.items():
        if version not in merged or key["epoch"] >= merged[version]["epoch"]:
            merged[version] = key
    return merged


def key_versions(answer: str, shared_key: str) -> dict[str, dict[str, Any]]:
    """Return every version of the owner key, still locked with the shared key.

    Trackers can use a newer version than the one Google serves elsewhere. The
    result is the field ``owner_key_versions`` of the integration. A version the
    shared key does not open is left out. An answer without a list of keys
    raises ``NoKeys``, one without our frame ``OtherAnswer``; their texts name what
    is in the answer, never a value. Other errors can quote one.
    """
    from Cryptodome.Cipher import AES  # noqa: PLC0415

    # Lines of JSON between lines that only hold a length.
    chunks = [json.loads(line) for line in answer.splitlines() if line[:2] == "[["]
    items = [item for chunk in chunks for item in chunk if item]
    frame = next((i for i in items if i[:2] == ["wrb.fr", "FAvFKc"]), None)
    if frame is None or len(frame) < 3:  # noqa: PLR2004 - tag, name, payload
        names = [known_name(item[0]) for item in items]
        raise OtherAnswer(f"{len(answer)} {names}"[:80])
    if not isinstance(frame[2], str) or not frame[2]:
        raise NoKeys(outline(frame[2:])[:80])
    inner = json.loads(frame[2])
    try:
        rows = inner[0][5]
    except (LookupError, TypeError):
        rows = None
    if not isinstance(rows, list) or not rows:
        raise NoKeys(outline(inner)[:80])
    found: dict[str, dict[str, Any]] = {}
    for key, version, domain, epoch, *_ in rows:
        if domain != "finder_hw":
            continue
        # The integration refuses the whole field for one that is anything else.
        if type(version) is not int or type(epoch) is not int:
            raise ValueError
        if version < 1:
            continue
        blob = b64decode(key, validate=True)
        cipher = AES.new(bytes.fromhex(shared_key), AES.MODE_GCM, nonce=blob[:12])
        try:
            opened = cipher.decrypt_and_verify(blob[12:-16], blob[-16:])
        except ValueError:
            continue
        if len(opened) == KEY_BYTES:
            row = {
                "version": version, "epoch": epoch, "domain": domain, "key": blob.hex(),
            }  # fmt: skip
            found = merge_versions(found, {str(version): row})
    return found


def signed_in_addresses(answer: Any) -> set[str]:
    """Return the accounts of Google's list that the browser is signed in to.

    As Chromium reads the list: field 3 of a row is the address, and field 14 is
    set for an account that was signed out and is only still offered.
    """
    found: set[str] = set()
    try:
        left = [json.loads(answer)]
    except UNUSABLE:
        return found
    while left:
        row = left.pop()
        if not isinstance(row, list):
            continue
        if row[:1] != ["gaia.l.a"]:
            left.extend(row)
        elif not any(row[14:15]):
            found |= {
                field.strip().casefold()
                for field in row[3:4]
                if isinstance(field, str) and ADDRESS.fullmatch(field.strip())
            }
    return found


def spelling_of(address: str) -> str:
    """Return an address in the one spelling all its others are compared in.

    Google ignores the case, and in its own addresses the dots. Those of a company
    or school are different accounts with and without a dot.
    """
    name, _, domain = address.casefold().partition("@")
    if domain in ("gmail.com", "googlemail.com"):
        return f"{name.replace('.', '')}@gmail.com"
    return f"{name}@{domain}"


async def in_time(work: Callable[..., Any], *args: Any) -> Any:
    """Run a blocking call of gpsoauth; raise ``TimeoutError`` if it takes too long.

    In a thread of its own that nothing waits for: one of ``asyncio.to_thread``
    would keep the app running until Google answers.
    """
    loop = asyncio.get_running_loop()
    answer: asyncio.Future[Any] = loop.create_future()

    def settle(result: Any, err: Exception | None) -> None:
        if answer.done():
            return
        if err is None:
            answer.set_result(result)
        else:
            answer.set_exception(err)

    def run() -> None:
        result, failed = None, None
        try:
            result = work(*args)
        except Exception as err:  # noqa: BLE001 - raised where it is waited for
            failed = err
        # Too late: the app has ended. Python would print the error with its text.
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(settle, result, failed)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    try:
        async with asyncio.timeout(GPSOAUTH_LIMIT_S):
            return await answer
    finally:
        if answer.done() and not answer.cancelled():
            thread.join()  # it has handed its answer over and is about to end


def exchange_token(address: str, token: str, android_id: int) -> tuple[str, str]:
    """Turn the short-lived sign-in token into the lasting account token.

    Also returns the address as Google spells it, which can differ from the one
    the user typed.
    """
    import gpsoauth  # noqa: PLC0415

    answer = gpsoauth.exchange_token(address, token, android_id)
    if not answer.get("Token"):
        reason = error_kind(answer.get("Error")) or "no reason given"
        LOG.info("Google refused the sign-in: %s", reason)
        raise LoginFailed("refused")
    return str(answer["Token"]), str(answer.get("Email", ""))


def error_kind(value: object) -> str:
    """Return the ``Error`` of a gpsoauth answer as something that may be logged.

    A known code in its usual spelling, or only the length of any other text. The
    same as the integration's ``classify_gpsoauth_error``.
    """
    text = str(value).strip() if value is not None else ""
    if not text:
        return ""
    for code in KNOWN_ERRORS:
        if code.lower() == text.lower():
            return code
    return f"UNRECOGNIZED ({len(text)} chars)"


def signed_in_link(address: str, account_token: str, android_id: int) -> str | None:
    """Ask for a link that signs the browser in, as Android does for its browser.

    It saves the user a second sign-in. Without one, Google's page asks again.
    """
    import gpsoauth  # noqa: PLC0415

    try:
        answer = gpsoauth.perform_oauth(
            address,
            account_token,
            android_id,
            service=f"weblogin:continue={quote(SIGNED_IN_URL, safe='')}",
            app="com.google.android.gms",
            client_sig="38918a453d07199354f8b19af05ec6562ced5788",
        )
    except Exception as err:  # noqa: BLE001 - only a shortcut; no text, see above
        LOG.info("No link for the browser: %s", type(err).__name__)
        return None
    link = str(answer.get("Auth", ""))
    if link.startswith(f"{ACCOUNTS}/"):
        return link
    reason = error_kind(answer.get("Error")) or "no reason given"
    LOG.info("No link for the browser: %s", reason)
    return None


def save(result: dict[str, Any], path: Path) -> None:
    """Write the result so that no half-written file is ever visible."""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    handle, name = tempfile.mkstemp(dir=path.parent, prefix=".secrets.", suffix=".tmp")
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as file:
            json.dump(result, file)
        os.replace(name, path)
    except BaseException:
        # It can hold the account token, and nothing else would ever remove it.
        with contextlib.suppress(OSError):
            os.unlink(name)
        raise


class Browser:
    """Chromium, driven through its own control port."""

    def __init__(self, devtools_port: int = DEVTOOLS_PORT) -> None:
        self._port = devtools_port
        self._ids = iter(range(1, 1 << 30))
        self._answers: dict[int, asyncio.Future[dict[str, Any]]] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._results: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.viewer: web.WebSocketResponse | None = None
        self.size = (420, 720)
        self._pictured = asyncio.Event()  # since the pictures were last started
        self._receiver: str | None = None
        self._origins: dict[int, str] = {}  # of the pages' scripts, by context
        # Step 3: the answers Google's page gets to its own requests for the keys.
        self.versions: asyncio.Queue[str] = asyncio.Queue()
        self._versions_asked: set[str] = set()

    async def start(self, language: str, scale: float = 1) -> None:
        """Start Chromium with an empty profile, as a user without rights."""
        self._profile = tempfile.mkdtemp(prefix="profile-")
        user: dict[str, Any] = {}
        if os.geteuid() == 0:
            account = pwd.getpwnam("nobody")
            os.chown(self._profile, account.pw_uid, account.pw_gid)
            user = {
                "user": account.pw_uid,
                "group": account.pw_gid,
                "extra_groups": [],
            }
        self._process = await asyncio.create_subprocess_exec(
            CHROMIUM,
            "--headless=new",
            "--no-sandbox",  # needs rights an app does not have; see `user`
            "--disable-dev-shm-usage",
            "--disable-gpu",
            "--disable-extensions",
            "--disable-sync",
            "--disable-background-networking",
            "--disable-component-update",
            "--disable-blink-features=AutomationControlled",
            "--no-first-run",
            "--mute-audio",
            f"--lang={language}",
            # Given here and not in `fit`, because the live picture only then
            # has as many pixels as the viewer's screen.
            f"--force-device-scale-factor={min(max(scale, 1), 2)}",
            f"--user-data-dir={self._profile}",
            f"--remote-debugging-port={self._port}",
            "about:blank",
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
            start_new_session=True,  # so `stop` reaches all of its processes
            env={"HOME": self._profile, "PATH": os.environ["PATH"]},
            **user,
        )
        # No limit for the whole connection: it lasts as long as the sign-in.
        self._session = ClientSession(
            timeout=ClientTimeout(total=None, sock_connect=30)
        )
        base = f"http://127.0.0.1:{self._port}/json"
        for attempts_left in reversed(range(120)):
            try:
                async with self._session.get(f"{base}/version") as answer:
                    version = await answer.json()
                async with self._session.get(base) as answer:
                    page = next(t for t in await answer.json() if t["type"] == "page")
                break
            except (OSError, StopIteration):
                if not attempts_left or self._process.returncode is not None:
                    raise LoginFailed("not_started") from None
                await asyncio.sleep(0.5)
        self._socket = await self._session.ws_connect(
            page["webSocketDebuggerUrl"], max_msg_size=0
        )
        self.spawn(self._read())
        major = version["Browser"].partition("/")[2].partition(".")[0]
        await self.send("Page.enable")
        await self.send("Runtime.enable")
        await self.send("Runtime.addBinding", name="gfmyResult")
        await self.send("Page.addScriptToEvaluateOnNewDocument", source=NO_PASSKEYS)
        await self.send(
            "Network.setUserAgentOverride",
            userAgent=version["User-Agent"].replace("HeadlessChrome", "Chrome"),
            acceptLanguage=language,
            userAgentMetadata={
                "brands": [{"brand": "Chromium", "version": major}],
                "platform": "Linux",
                "platformVersion": "",
                "architecture": "",
                "model": "",
                "mobile": False,
            },
        )

    def spawn(self, work: Any) -> asyncio.Task[None]:
        """Run something on its own, until ``stop`` at the latest."""
        task: asyncio.Task[None] = asyncio.ensure_future(work)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def _read(self) -> None:
        async for message in self._socket:
            data = json.loads(message.data)
            if (answer := self._answers.pop(data.get("id"), None)) is not None:
                if not answer.done():
                    answer.set_result(data.get("result", {}))
            elif (method := data.get("method")) == "Page.screencastFrame":
                self._pictured.set()
                self.spawn(self._show(data["params"]))
            elif method == "Runtime.bindingCalled":
                self._take_result(data["params"])
            elif method == "Runtime.executionContextCreated":
                context = data["params"]["context"]
                self._origins[context["id"]] = context["origin"]
            elif method == "Runtime.executionContextsCleared":
                self._origins.clear()
            elif method == "Inspector.targetCrashed":
                # The process of the page is gone, for example for want of memory,
                # and does not come back: the same as a lost browser.
                LOG.warning("Google's page crashed")
                await self._socket.close()
            elif method == "Page.javascriptDialogOpening":
                self.spawn(self.send("Page.handleJavaScriptDialog", accept=True))
            elif method in (
                "Network.requestWillBeSent",
                "Network.loadingFinished",
                "Network.loadingFailed",
            ):
                self._note_request(method, data["params"])
        self._versions_asked.clear()
        lost = LoginFailed("browser_closed")
        for answer in self._answers.values():
            if not answer.done():
                answer.set_exception(lost)
        self._results.put_nowait({"lost": True})

    def _take_result(self, params: dict[str, Any]) -> None:
        """Take what a page hands over.

        Any page can call this with anything, past ``window.mm`` and its check, for
        example the sign-in page of a company. So a key only counts from Google's
        own pages, and only while the unlock page is awaited.
        """
        try:
            result = json.loads(params["payload"])
        except (RecursionError, ValueError):
            result = None
        if not isinstance(result, dict):
            LOG.info("A page handed over something else than a result")
        elif "passkey" in result:
            self.spawn(self.tell(passkey=True))
        elif self._receiver is None:
            # Google's page also says that it closes, after it handed over the key.
            LOG.info("A result that nobody waits for")
        elif self._origins.get(params.get("executionContextId", 0)) != ACCOUNTS:
            LOG.warning("A result from another page than Google's unlock page")
        else:
            self._results.put_nowait(result)

    def _note_request(self, method: str, params: dict[str, Any]) -> None:
        """Follow the requests for the versions of the owner key (step 3)."""
        request = str(params.get("requestId"))
        if method == "Network.requestWillBeSent":
            url = params["request"]["url"]
            asked = VERSIONS_REQUEST.search(url)
            if (
                asked
                and "FAvFKc" in re.split(",|%2C", asked[1])
                and urlsplit(url)[:2] == urlsplit(FIND_HUB_URL)[:2]
            ):
                self._versions_asked.add(request)
        elif request not in self._versions_asked:
            return
        elif method == "Network.loadingFailed":
            LOG.info("Step 3 of 3: a request for the versions failed")
            self._versions_asked.discard(request)
        else:
            self.spawn(self._take_versions(request))

    async def _take_versions(self, request: str) -> None:
        try:
            answer = await self.send("Network.getResponseBody", requestId=request)
            body = answer.get("body")
            if isinstance(body, str) and body:
                if answer.get("base64Encoded"):
                    body = b64decode(body).decode("utf-8", "replace")
                self.versions.put_nowait(body)
            else:
                LOG.info("Step 3 of 3: an answer to copy had no text")
        except TimeoutError:
            LOG.info("Step 3 of 3: an answer could not be copied in time")
        finally:
            self._versions_asked.discard(request)

    async def versions_copied(self) -> None:
        """Wait until no request for the versions is under way, but not for long."""
        try:
            async with asyncio.timeout(COPY_LIMIT_S):
                while self._versions_asked:
                    await asyncio.sleep(0.05)
        except TimeoutError:
            LOG.info("Step 3 of 3: an answer to copy was still under way")

    async def watch_versions(self) -> None:
        """Take a copy of what Google's page is told about the owner key.

        The Find Hub page asks for the versions itself while it loads. After its
        own sign-in only the page can: the sign-in is kept in the page and not
        in the browser's cookies, so a request of ours is refused.
        """
        await self.send("Network.enable")

    async def receive_keys(self) -> None:
        """Take what the pages opened from now on hand to the Android app."""
        answer = await self.send(
            "Page.addScriptToEvaluateOnNewDocument",
            source=KEY_RECEIVER % json.dumps(ACCOUNTS),
        )
        self._receiver = answer.get("identifier")

    async def forget_keys(self) -> None:
        """Stop taking keys: the pages opened from now on are not the unlock page."""
        if self._receiver is not None:
            await self.send(
                "Page.removeScriptToEvaluateOnNewDocument", identifier=self._receiver
            )
            self._receiver = None

    async def find_hub_key(self) -> str:
        """Wait for the Find Hub key; keys for anything else are passed over."""
        while True:
            result = await self._results.get()
            if result.get("lost"):
                raise LoginFailed("browser_closed")
            if result.get("closed"):
                raise LoginFailed("cancelled")
            if (key := newest_key(result.get("keys"))) is not None:
                return key
            LOG.info("An answer without a Find Hub key: %s", shape(result.get("keys")))

    async def send(self, method: str, **params: Any) -> dict[str, Any]:
        """Send one command and return its answer."""
        number = next(self._ids)
        answer = self._answers[number] = asyncio.Future()
        try:
            await self._socket.send_json(
                {"id": number, "method": method, "params": params}
            )
        except ConnectionError:
            raise LoginFailed("browser_closed") from None
        return await asyncio.wait_for(answer, 60)

    async def evaluate(self, script: str) -> Any:
        """Return the value of a script in the page; of a promise, its result.

        ``None`` also if a busy page gives none in time: that is not the end.
        """
        try:
            answer = await self.send(
                "Runtime.evaluate",
                expression=script,
                returnByValue=True,
                awaitPromise=True,
            )
        except TimeoutError:
            return None
        return answer.get("result", {}).get("value")

    async def open(self, url: str) -> bool:
        """Open a page; say whether its server has answered in time.

        If not, the page before is still there, and the new one may yet come.
        """
        try:
            await self.send("Page.navigate", url=url)
        except TimeoutError:
            return False
        return True

    async def tell(self, **message: Any) -> None:
        """Send a message to the viewer, if one is open."""
        if self.viewer is not None and not self.viewer.closed:
            try:
                await self.viewer.send_json(message)
            except ConnectionError:
                LOG.debug("The viewer left")

    async def _show(self, frame: dict[str, Any]) -> None:
        # The next picture is only asked for once this one is delivered, so a
        # slow connection gets fewer pictures instead of a growing delay.
        await self.tell(image=frame["data"])
        await self.send("Page.screencastFrameAck", sessionId=frame["sessionId"])

    async def fit(self, width: int, height: int) -> None:
        """Give the page the size of the viewer's window and start the picture."""
        # A phone on its side leaves little height; what is more would be cut off.
        width, height = min(max(width, 300), 1000), min(max(height, 100), 1400)
        for _ in range(PICTURE_TRIES):
            await self.send("Page.stopScreencast")
            self._pictured.clear()
            await self.send(
                "Emulation.setDeviceMetricsOverride",
                width=width,
                height=height,
                deviceScaleFactor=0,  # the one given at the start
                mobile=False,
            )
            await self.send(
                "Page.startScreencast",
                format="jpeg",
                quality=80,
                maxWidth=2 * width,
                maxHeight=2 * height,
            )
            # A start sends a picture at once. One that meets a change to another
            # page can fail without a word: no picture then, and none later.
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._pictured.wait(), PICTURE_LIMIT_S)
                return
            LOG.info("No picture from the browser; starting it again")
        LOG.warning("The browser gives no picture")
        await self.tell(no_picture=True)

    async def act(self, event: dict[str, Any]) -> None:
        """Pass one tap, drag, scroll or key of the viewer to the page."""
        for name, kinds in MOUSE.items():
            for kind in kinds if name in event else ():
                await self.send(
                    "Input.dispatchMouseEvent",
                    type=kind, x=event[name][0], y=event[name][1], button="left",
                    buttons=0 if kind == "mouseReleased" else 1,
                    clickCount=0 if kind == "mouseMoved" else 1,
                )  # fmt: skip
        if (scroll := event.get("scroll")) is not None:
            await self.send(
                "Input.dispatchMouseEvent",
                type="mouseWheel", x=scroll[0], y=scroll[1], deltaX=0, deltaY=scroll[2],
            )  # fmt: skip
        elif text := event.get("text"):
            if len(text) > 1:
                await self.send("Input.insertText", text=text)
            else:
                await self._key(key=text, text=text)
        elif (key := event.get("key")) == "SelectAll":
            await self._key(
                text="", key="a", code="KeyA", windowsVirtualKeyCode=65,
                modifiers=2, commands=["selectAll"],
            )  # fmt: skip
        elif key in KEYS:
            code, text = KEYS[key]
            await self._key(key=key, code=key, windowsVirtualKeyCode=code, text=text)

    async def _key(self, *, text: str, **key: Any) -> None:
        down = {"type": "keyDown", "text": text} if text else {"type": "rawKeyDown"}
        await self.send("Input.dispatchKeyEvent", **down, **key)
        await self.send("Input.dispatchKeyEvent", type="keyUp", **key)

    async def stop(self) -> None:
        """Close Chromium and forget its profile."""
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        try:
            await asyncio.gather(*tasks, return_exceptions=True)
            # Nobody reads the answers any more; do not let a command wait for one.
            for answer in self._answers.values():
                answer.cancel()
            if (process := getattr(self, "_process", None)) is not None:
                # With its helpers, even where the first process is gone already:
                # one that lives on would write to the profile again.
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGKILL)
                await process.wait()
            if (session := getattr(self, "_session", None)) is not None:
                await session.close()
        finally:
            if (profile := getattr(self, "_profile", None)) is not None:
                # The helpers may take a moment to end.
                for _ in range(30):
                    shutil.rmtree(profile, ignore_errors=True)
                    if not os.path.exists(profile):
                        break
                    await asyncio.sleep(0.1)


MOUSE = {
    "tap": ("mousePressed", "mouseReleased"),
    "press": ("mousePressed",),
    "move": ("mouseMoved",),
    "release": ("mouseReleased",),
}
KEYS = {
    "Enter": (13, "\r"), "Backspace": (8, ""), "Tab": (9, ""), "Delete": (46, ""),
    "Escape": (27, ""), "ArrowLeft": (37, ""), "ArrowUp": (38, ""),
    "ArrowRight": (39, ""), "ArrowDown": (40, ""), "Home": (36, ""), "End": (35, ""),
}  # fmt: skip


class Login:
    """One sign-in: the three steps and the page that shows them."""

    def __init__(self, *, output: Path = OUTPUT, allowed: str = INGRESS_PROXY) -> None:
        self.output = output
        self.allowed = allowed
        self.browser = Browser()
        self.opened = asyncio.Event()
        self.user: str | None = None
        self.page = ""  # names the open page; each page makes up its own name
        self.replaced: set[str] = set()
        self.fields: dict[str, Any] = {}
        self.language = "en"
        self.scale = 1.0
        self.status: dict[str, Any] = {"step": 0}
        self.address: asyncio.Future[str] = asyncio.Future()
        # Step 3 can be given up on the page.
        self.skipped = asyncio.Event()
        self.note: dict[str, Any] = {}  # about step 3, for the last page
        self._unusable: set[str] = set()  # logged about copied answers, no numbers
        # What the page sent for Google's page, with the time it came.
        self._inputs: asyncio.Queue[tuple[float, dict[str, Any]]] = asyncio.Queue()
        self._passing_on: asyncio.Task[None] | None = None
        self._silent: dict[str, Any] = {}  # for a page opened while Google's hangs

    async def report(self, **status: Any) -> None:
        """Remember and show where the sign-in is."""
        self.status = status
        await self.browser.tell(**status)

    async def index(self, request: web.Request) -> web.Response:
        """Serve the page."""
        self._admit(request)
        return web.Response(
            text=PAGE.read_text(encoding="utf-8"),
            content_type="text/html",
            headers={"Cache-Control": "no-store"},
        )

    def _admit(self, request: web.Request) -> None:
        """Admit the proxy only, and only the person who opened the page first.

        Home Assistant lets administrators open it; the Supervisor names the
        person in a header that a browser cannot set itself.
        """
        if self.allowed != request.remote:
            raise web.HTTPForbidden
        user = request.headers.get("X-Remote-User-Id", "")
        if self.user is None:
            self.user = user
        elif self.user != user:
            # The page has the text for it, and does not connect then.
            page = PAGE.read_text(encoding="utf-8")
            page = page.replace("<html", '<html data-failed="in_use"', 1)
            raise web.HTTPForbidden(text=page, content_type="text/html")

    async def viewer(self, request: web.Request) -> web.WebSocketResponse:
        """Connect one open page; the newest one wins.

        A phone that slept has not heard that it was replaced. It stays replaced
        when it wakes up, unless the newer page is gone by then.
        """
        self._admit(request)
        socket = web.WebSocketResponse(heartbeat=20)
        await socket.prepare(request)
        browser = self.browser
        before, page = browser.viewer, request.query.get("page", "")
        if page in self.replaced and before is not None and not before.closed:
            await socket.send_json({"elsewhere": True})
            await socket.close()
            return socket
        if self.page not in ("", page):
            self.replaced.add(self.page)
        self.replaced.discard(page)
        self.page, browser.viewer = page, socket
        if before is not None:
            # On its own: a phone that sleeps does not read, and this one would wait.
            browser.spawn(self._send_away(before))
        if self._passing_on is None:
            self._passing_on = browser.spawn(self._pass_on())
        await socket.send_json({**self.status, **self.fields, **self._silent})
        async for message in socket:
            if message.type is not WSMsgType.TEXT:
                continue
            event = json.loads(message.data)
            if "address" in event or "skip" in event:
                await self._answer(event)
            else:
                self._inputs.put_nowait((time.monotonic(), event))
        return socket

    async def _pass_on(self) -> None:
        """Pass the inputs on to Google's page, one after the other.

        Apart from the connection, which has to be read all the time: it counts as
        lost when the user's page is not heard, and Google's page can hang for
        longer than that. A tap or scroll made meanwhile was meant for a picture
        that is gone, and is dropped. After a dropped tap so are the keys until the
        next one: they would land in another field, or as half a password. Typing
        without a tap goes on where it was, and so does a drag that has begun.
        """
        drags = missed = False
        answered = 0.0
        while True:
            since, event = await self._inputs.get()
            if "move" in event or "release" in event:
                if not drags:
                    continue
            elif "size" not in event:
                gone = since < answered
                if "tap" in event or "press" in event:
                    missed = gone
                if missed if "text" in event or "key" in event else gone:
                    continue
            drags = "press" in event or (drags and "release" not in event)
            work = self.browser.spawn(self._hand_over(event))
            done, _ = await asyncio.wait({work}, timeout=SILENT_LIMIT_S)
            if done:
                continue
            LOG.info("Google's page does not respond")
            self._tell_silent(True)
            await asyncio.wait({work})
            self._tell_silent(False)
            answered = time.monotonic()

    def _tell_silent(self, silent: bool) -> None:
        """Tell the user's page whether Google's hangs, without waiting for it."""
        self._silent = {"silent": True} if silent else {}
        self.browser.spawn(self.browser.tell(silent=silent))

    async def _hand_over(self, event: dict[str, Any]) -> None:
        """Pass one input on and return once Google's page has taken it."""
        try:
            while True:
                try:
                    if event:
                        await self._take(event)
                    else:
                        await self.browser.send("Runtime.evaluate", expression="1")
                    return
                except TimeoutError:
                    # The browser still has the input, and the page gets it when it
                    # goes on. But the button must not stay down, nor the picture stopped.
                    if "tap" in event:
                        event = {"release": event["tap"]}
                    elif "size" not in event:
                        event = {}
        except Exception as err:  # noqa: BLE001 - the next input still has to pass
            # Without a browser the sign-in itself ends and tells the user why.
            LOG.warning("An input was not passed on: %s", type(err).__name__)

    async def _send_away(self, before: web.WebSocketResponse) -> None:
        """Close a page that a newer one replaced."""
        # Without a word it would connect again and push the newer one out. A close
        # code does not get through the proxies in between.
        with contextlib.suppress(ConnectionError):
            await before.send_json({"elsewhere": True})
        await before.close()

    async def _take(self, event: dict[str, Any]) -> None:
        """Take one input of the page: its size, or something for Google's page."""
        browser = self.browser
        if "size" in event:
            width, height, scale = event["size"]
            browser.size = (int(width), int(height))
            self.scale = float(scale)
            language = str(event.get("language", ""))
            if re.fullmatch(r"[A-Za-z]{2,3}(-[A-Za-z0-9]{2,8})*", language):
                known = language.partition("-")[0].lower() not in WITHOUT_FONT
                self.language = language if known else "en"
            if self.opened.is_set() and self.status["step"]:
                await browser.fit(*browser.size)
            self.opened.set()
        elif self.status["step"]:
            await browser.act(event)

    async def _answer(self, event: dict[str, Any]) -> None:
        """Take what is meant for the app itself; Google's page is not needed."""
        if "address" in event:
            address = str(event["address"]).strip()
            if not ADDRESS.fullmatch(address):
                await self.browser.tell(not_an_address=True)
            elif not self.address.done():
                self.address.set_result(address)
        elif self.status["step"] == 3:  # noqa: PLR2004 - the last step
            self.skipped.set()

    async def run(self) -> None:
        """Run the sign-in once the page has been opened."""
        async with asyncio.timeout(TIME_LIMIT_S):
            result = await self._sign_in()
        # The file is written once, at the very end: the integration watches
        # /share, and the result must not lie there while the user is still
        # signing in. From here on nothing costs the sign-in any more, not even
        # the app being stopped: then the file is written without the versions.
        try:
            if versions := await self._key_versions(result["shared_key"]):
                result["owner_key_versions"] = versions
        finally:
            save(result, self.output)
            LOG.info("The sign-in is saved")

    async def _sign_in(self) -> dict[str, Any]:
        """Steps 1 and 2: the account token and the Find Hub key."""
        browser = self.browser
        await self.opened.wait()
        LOG.info("The page is open; starting the browser")
        await browser.start(self.language, self.scale)
        await self.report(step=1)
        await browser.fit(*browser.size)
        browser.spawn(self._watch_fields())

        await browser.open(SIGN_IN_URL)
        LOG.info("Step 1 of 3: waiting for the sign-in")
        while (token := await self._token()) is None:
            await asyncio.sleep(0.5)
        # Google shows the address in the user's spelling; the integration looks the
        # ID of the "Android device" up in lower case.
        address = await self._find_address()
        # The token works once and not for long: use it before anything else.
        android_id = secrets.randbelow(0xF000000000000000) + 0x1000000000000000
        account_token, spelled = await in_time(
            exchange_token, address, token, android_id
        )
        # The token belongs to the account Google names. What was typed can be
        # another spelling of it, or another account.
        address = spelled or address
        LOG.info("Step 1 of 3 is done")

        # The unlock page refuses a browser that is not signed in, and step 1
        # only signed in the "Android device".
        await self.report(step=2)
        try:
            link = await in_time(signed_in_link, address, account_token, android_id)
        except TimeoutError:
            LOG.info("No link for the browser: no answer in time")
            link = None
        asked_again = link is None or not await self._signed_in(link, seconds=10)
        if asked_again:
            LOG.info("Step 2 of 3: Google asks for a second sign-in")
            await self._signed_in(f"{ACCOUNTS}/")
        LOG.info("Step 2 of 3: waiting for the screen lock")
        await browser.receive_keys()
        opened = await browser.open(unlock_url())
        if asked_again:
            # Without its page the check below would read nothing and let any
            # account pass, whose key could still come later.
            if not opened:
                raise LoginFailed("too_long")
            # Google's page let the user choose the account anew, and the key of
            # another account must not end up next to the token of this one.
            await self._check_account(address)
        key = await browser.find_hub_key()
        LOG.info("Step 2 of 3 is done")
        return {
            "username": address,
            "aas_token": account_token,
            f"android_id_{address.lower()}": android_id,
            "shared_key": key,
        }

    async def _key_versions(self, shared_key: str) -> dict[str, dict[str, Any]]:
        """Step 3: fetch the versions of the owner key.

        Google's Find Hub page signs in on its own. Where it does not accept the
        browser's session of step 2, the user signs in there once more. Fails
        with a reason for the last page, not an error: the sign-in is complete
        without these keys. A closed page changes nothing; it can come back.
        """
        found: dict[str, dict[str, Any]] = {}
        why: str | int = "unexpected"
        try:
            await self.browser.forget_keys()
            await self.browser.watch_versions()
            await self.report(step=3)
            LOG.info("Step 3 of 3: waiting for Find Hub")
            async with asyncio.timeout(VERSIONS_LIMIT_S):
                await self.browser.open(FIND_HUB_URL)
                found, why = await self._ask_for_versions(shared_key)
        except TimeoutError:
            why = "too_long"
        except Exception as err:  # noqa: BLE001 - an extra; no text, see above
            LOG.info("Step 3 of 3: %s", type(err).__name__)
        # Whatever ended the wait, the page may have been told in the meantime, or
        # is about to be.
        await self.browser.versions_copied()
        found = merge_versions(found, self._told_the_page(shared_key) or {})
        self.note = {"versions": len(found)} if found else {"no_versions": why}
        LOG.info("Step 3 of 3 is over: %s", self.note)
        return found

    def _told_the_page(self, shared_key: str) -> dict[str, dict[str, Any]] | None:
        """Return the versions from the answers copied so far; ``None`` without a list.

        The copies are those of the page's requests and of ours alike.
        """
        found: dict[str, dict[str, Any]] | None = None
        while not self.browser.versions.empty():
            answer = self.browser.versions.get_nowait()
            try:
                found = merge_versions(found or {}, key_versions(answer, shared_key))
            except UNUSABLE as err:
                what = without_values(err)
                if (kind := re.sub(r"\d+", "", what)) not in self._unusable:
                    self._unusable.add(kind)
                    LOG.info("Step 3 of 3: a copied answer was not usable, %s", what)
        return found

    async def _ask_for_versions(
        self, shared_key: str
    ) -> tuple[dict[str, dict[str, Any]], str | int]:
        """Return the versions of the owner key, or the reason there are none.

        A number as the reason is the status Google answered with.

        Two sources. The page's own request, which `watch_versions` copies: the
        only one that works after Find Hub's own sign-in. And a request of ours,
        as the Docker login helper makes it, for a browser whose session Find
        Hub accepts. Whatever is wrong with the answer to ours, the page's may
        still bring the keys, so that one gets some more time.
        """
        fetch = FETCH_VERSIONS % json.dumps(FIND_HUB_URL.partition("?")[0])
        why: str | int
        give_up = math.inf
        while not self.skipped.is_set():
            if (found := self._told_the_page(shared_key)) is not None:
                return found, "none_opened"
            # Anything but text or a number: not there yet, or just leaving.
            try:
                async with asyncio.timeout(ASK_LIMIT_S):
                    answer = await self.browser.evaluate(fetch)
            except TimeoutError:
                LOG.info("Step 3 of 3: no answer in time; asking again")
                continue
            if not isinstance(answer, str | int | float):
                give_up = math.inf  # time on a sign-in page does not count
                await asyncio.sleep(0.5)
                continue
            try:
                if isinstance(answer, str):
                    return key_versions(answer, shared_key), "none_opened"
                what = f"the answer {int(answer)}"
                why = int(answer)
            except NoKeys as err:
                what = f"an answer without keys, {err}"
                why = "none_returned"
            except UNUSABLE as err:
                what = f"an answer in another form, {without_values(err)}"
                why = "other_form"
            if give_up == math.inf:
                give_up = time.monotonic() + NO_KEYS_RETRY_S
                LOG.info("Step 3 of 3: %s; waiting", what)
            elif time.monotonic() > give_up and self.browser.versions.empty():
                LOG.info("Step 3 of 3: still %s", what)
                return {}, why
            await asyncio.sleep(NO_KEYS_PAUSE_S)
        return {}, "skipped"

    async def _check_account(self, expected: str) -> None:
        """End the sign-in if the browser is signed in to another account.

        Also if it is one of two: which of them the key would be of is not known.
        A list that cannot be read lets the sign-in go on.
        """
        script = LIST_ACCOUNTS % json.dumps(ACCOUNTS)
        found: set[str] = set()
        same = spelling_of(expected)
        try:
            async with asyncio.timeout(ACCOUNT_CHECK_LIMIT_S):
                # Anything but text: no account page yet, or it is just leaving.
                while not isinstance(
                    answer := await self.browser.evaluate(script), str
                ):
                    await asyncio.sleep(0.3)
            found = {spelling_of(address) for address in signed_in_addresses(answer)}
        except TimeoutError:
            pass
        if same in found and len(found) > 1:
            LOG.info("The browser is signed in to another account as well")
            raise LoginFailed("two_accounts")
        if not found <= {same}:
            LOG.info("The second sign-in was for another account")
            raise LoginFailed("other_account")
        LOG.info("Account of the second sign-in: %s", "same" if found else "not read")

    async def _signed_in(self, url: str, seconds: float = math.inf) -> bool:
        """Open a page and wait until it leads to the signed-in account."""
        until = time.monotonic() + seconds
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(None if seconds == math.inf else seconds):
                await self.browser.open(url)
        while time.monotonic() < until:
            here = await self.browser.evaluate("location.href")
            if str(here).startswith(SIGNED_IN_URL):
                return True
            await asyncio.sleep(0.5)
        return False

    async def _token(self) -> str | None:
        answer = await self.browser.send("Network.getCookies", urls=[SIGN_IN_URL])
        for cookie in answer.get("cookies", ()):
            if cookie["name"] == "oauth_token" and cookie["value"]:
                return str(cookie["value"])
        return None

    async def _find_address(self) -> str:
        # The token does not last long; with a busy page, ask the user soon.
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(ASK_LIMIT_S):
                for _ in range(10):
                    found = await self.browser.evaluate(FIND_ADDRESS)
                    if isinstance(found, str) and ADDRESS.fullmatch(found.strip()):
                        return found.strip()
                    await asyncio.sleep(0.3)
        await self.report(step=1, ask_address=True)
        while not self.address.done():
            with contextlib.suppress(TimeoutError):  # a busy page is not the end
                async with asyncio.timeout(ASK_LIMIT_S):
                    await self.browser.evaluate("1")  # fails without a browser
            await asyncio.sleep(0.3)
        address = self.address.result()
        await self.report(step=1)  # a page opened from now on need not ask again
        return address

    async def _watch_fields(self) -> None:
        shown = None
        while True:
            await asyncio.sleep(0.4)
            fields = await self.browser.evaluate(FIND_FIELDS) or []
            pad = await self.browser.evaluate(FIND_PAD)
            if (fields, pad) != shown:
                shown = (fields, pad)
                self.fields = {"fields": fields, "pad": pad}
                await self.browser.tell(**self.fields)


async def _finish(login: Login) -> tuple[int, dict[str, Any]]:
    """Run the sign-in; return the exit status and the last message to the page."""
    try:
        await login.run()
        return 0, {"done": True, **login.note}
    except LoginFailed as err:
        return 1, {"failed": str(err)}
    except TimeoutError:
        return 1, {"failed": "too_long"}
    except Exception as err:  # noqa: BLE001 - its text could hold a token
        trace = err.__traceback__
        while trace is not None and trace.tb_next is not None:
            trace = trace.tb_next
        line = trace.tb_lineno if trace is not None else 0
        LOG.error("Unexpected error: %s, line %d", type(err).__name__, line)
        return 1, {"failed": "unexpected"}


async def _clean_up(login: Login, runner: web.AppRunner) -> None:
    """Close the browser, the open page and the server, whatever one of them does."""

    async def close_page() -> None:
        if login.browser.viewer is not None:
            # In a task of its own: newer versions of aiohttp pass on that a write to
            # the page was cancelled, which would look like a stop from outside.
            closing = asyncio.ensure_future(login.browser.viewer.close())
            done, _ = await asyncio.wait({closing}, timeout=CLOSE_LIMIT_S)
            closing.cancel()
            if not done or closing.cancelled() or closing.exception():
                LOG.info("The open page could not be closed")

    for step in (login.browser.stop, close_page, runner.cleanup):
        try:
            await step()
        except Exception as err:  # noqa: BLE001 - the next one still has to run
            LOG.warning("Cleaning up: %s", type(err).__name__)


async def serve(login: Login) -> int:
    """Serve the page until the sign-in is over; return the exit status."""
    app = web.Application()
    app.add_routes([web.get("/", login.index), web.get("/ws", login.viewer)])
    runner = web.AppRunner(app, access_log=None, shutdown_timeout=2)
    # In a ``finally``, because a stop from outside passes every ``except`` above.
    try:
        await runner.setup()
        await web.TCPSite(runner, port=PORT).start()
        LOG.info("Ready; waiting for the page to be opened")
        begun = time.monotonic()
        status, message = await _finish(login)
        LOG.info("Ended after %d s: %s", time.monotonic() - begun, message)
        await login.browser.tell(**message)
        return status
    finally:
        await _clean_up(login, runner)


async def main() -> int:
    """Run one sign-in; a stop from outside is a normal end."""
    task = asyncio.ensure_future(serve(Login()))
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, task.cancel)
    try:
        return await task
    except asyncio.CancelledError:
        LOG.info("Stopped")
        return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(message)s")
    logging.getLogger("asyncio").setLevel(logging.CRITICAL)
    sys.exit(asyncio.run(main()))
