# tests/test_login_app_review_1571.py
"""What the reviews of #1571 found in the sign-in app, one test for each point.

Each failed before its point was fixed. They ask for the behaviour, not for one way
to get there. Those that need Chromium or Chrome are skipped without one.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import json
import logging
import os
import shutil
import subprocess
import sys
import threading
import time
import types
from base64 import b64encode
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from tests.test_login_app_browser import (
    CHROME,
    _free_port,
    _stop_heartbeats_of_closed_sockets,
    needs_chrome,
)
from tests.test_login_app_guarantees import _client
from tests.test_login_app_stop import APP, _load

web = pytest.importorskip("aiohttp.web")
test_utils = pytest.importorskip("aiohttp.test_utils")

SHARED_KEY = bytes(range(32)).hex()
PROBES = Path(__file__).parent / "fixtures" / "signin_app_probe"
ANN, BOB = "ann@example.com", "bob@example.com"
# The smallest picture there is; the app's page shows its fields only with one.
PICTURE = "R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7"


async def _comes_true(check: Callable[[], Awaitable[Any]], seconds: float) -> bool:
    """Say whether something happens in time; the caller words the failure."""
    try:
        async with asyncio.timeout(seconds):
            while not await check():
                await asyncio.sleep(0.05)
    except TimeoutError:
        return False
    return True


async def _crash(browser: Any) -> None:
    """End the process of the page, as Chromium does where memory is short."""
    devtools = browser._socket
    await devtools.send_json({"id": -1, "method": "Page.crash"})

    async def crashed() -> bool:
        return bool(devtools.closed)

    assert await _comes_true(crashed, 20), "the page did not crash"


@asynccontextmanager
async def _users(module: Any, login: Any, count: int) -> AsyncIterator[Any]:
    """Serve the app's page; yield its address and browsers to open it with."""
    module.CHROMIUM = CHROME
    app = web.Application()
    app.add_routes([web.get("/", login.index), web.get("/ws", login.viewer)])
    users = [module.Browser(devtools_port=_free_port()) for _ in range(count)]
    try:
        async with test_utils.TestServer(app) as server:
            try:
                for user in users:
                    await user.start("en")
                yield f"http://127.0.0.1:{server.port}/", users
            finally:  # before the server, which waits for their sockets
                for user in users:
                    await user.stop()
                if login.browser.viewer is not None:
                    await login.browser.viewer.close()
                await login.browser.stop()  # and what it runs for the page
    finally:
        _stop_heartbeats_of_closed_sockets()


@needs_chrome
@pytest.mark.asyncio
async def test_two_open_pages_do_not_take_turns(socket_enabled: None) -> None:
    """R10: a page that was replaced by a newer one stays away."""
    module = _load()
    login = module.Login(allowed="127.0.0.1")
    connected: asyncio.Queue[None] = asyncio.Queue()
    viewer = login.viewer

    async def counted(request: Any) -> Any:
        connected.put_nowait(None)
        return await viewer(request)

    login.viewer = counted
    async with _users(module, login, 2) as (url, users):
        for user in users:
            await user.send("Page.navigate", url=url)
            await asyncio.wait_for(connected.get(), 20)
        # The replaced page used to be back after one second.
        third = asyncio.ensure_future(connected.get())
        came_back, _ = await asyncio.wait({third}, timeout=4)
        third.cancel()
        await asyncio.gather(third, return_exceptions=True)
        assert not came_back, (
            "R10: the older page connected again and pushed out the newer one"
        )
        assert not login.browser.viewer.closed
        # As the page says: whoever wants to go on there loads it anew.
        newer = login.browser.viewer
        names = [await user.evaluate("page") for user in users]
        await users[0].send("Page.reload")

        async def back() -> bool:
            return login.browser.viewer is not newer and newer.closed

        assert await _comes_true(back, 10)
        assert not login.browser.viewer.closed
        names.append(await users[0].evaluate("page"))
        assert len(set(names)) == 3, "every load needs a name of its own"


@needs_chrome
@pytest.mark.asyncio
async def test_the_picture_follows_the_footer_of_step_3(socket_enabled: None) -> None:
    """R11: Google's page gets the height that is left above the footer."""
    module = _load()
    login = module.Login(allowed="127.0.0.1")
    login.browser.fit = AsyncMock()
    await login.report(step=2)
    async with _users(module, login, 1) as (url, (user,)):
        await user.send("Page.navigate", url=url)
        await asyncio.wait_for(login.opened.wait(), 20)

        async def fits() -> bool:
            height = await user.evaluate("main.clientHeight")
            return bool(height == login.browser.size[1])

        assert await _comes_true(fits, 5)
        # Where the focus is after the PIN was confirmed with Enter.
        await user.evaluate("keys.focus()")
        await login.report(step=3)

        async def footer() -> bool:
            return bool(await user.evaluate("$('more').offsetHeight > 0"))

        assert await _comes_true(footer, 5)
        assert await _comes_true(fits, 5), (
            "R11: Google's page kept its old height of "
            f"{login.browser.size[1]} px; only "
            f"{await user.evaluate('main.clientHeight')} px are visible"
        )
        assert await user.evaluate(
            "main.getBoundingClientRect().bottom"
            " <= $('more').getBoundingClientRect().top"
        ), "R11: the footer lies over Google's page"


@needs_chrome
@pytest.mark.asyncio
async def test_a_crashed_page_ends_the_sign_in(
    tmp_path: Path, socket_enabled: None
) -> None:
    """R12: the user hears of it at once, not after reloading the page."""
    module = _load()
    module.CHROMIUM = CHROME

    async def page(_request: Any) -> Any:
        return web.Response(text="<title>ready</title>", content_type="text/html")

    app = web.Application()
    app.add_routes([web.get("/", page)])
    async with test_utils.TestServer(app) as server:
        module.SIGN_IN_URL = f"http://127.0.0.1:{server.port}/"
        login = module.Login(output=tmp_path / "secrets.json")
        login.browser = module.Browser(devtools_port=_free_port())
        login.opened.set()
        signing_in = asyncio.ensure_future(module._finish(login))

        async def is_open() -> bool:
            if login.status["step"] != 1:
                return False
            return await login.browser.evaluate("document.title") == "ready"

        try:
            assert await _comes_true(is_open, 30)
            await _crash(login.browser)
            ended, _ = await asyncio.wait({signing_in}, timeout=10)
            assert ended, "R12: the page crashed 10 s ago and the sign-in still waits"
            status, message = signing_in.result()
            assert status == 1
            assert message["failed"] == "browser_closed"
        finally:
            signing_in.cancel()
            await asyncio.gather(signing_in, return_exceptions=True)
            await login.browser.stop()


def _login_past_google(
    module: Any,
    monkeypatch: pytest.MonkeyPatch,
    *,
    typed: str,
    spelled: str,
    link: str | None,
) -> Any:
    """Return a sign-in whose browser and Google answer at once."""
    monkeypatch.setattr(module, "exchange_token", lambda *_args: ("aas_et/x", spelled))
    monkeypatch.setattr(module, "signed_in_link", lambda *_args: link)
    login = module.Login()
    login.browser = AsyncMock(size=(420, 720))
    login.browser.spawn = lambda work: work.close()
    login.browser.find_hub_key.return_value = SHARED_KEY
    login._token = AsyncMock(return_value="oauth2_4/once")
    login._find_address = AsyncMock(return_value=typed)
    login._signed_in = AsyncMock(return_value=True)
    login.opened.set()
    return login


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("spelled", "saved"),
    [
        ("ann@example.com", "ann@example.com"),
        ("", "a.n.n@example.com"),  # Google does not always name it
    ],
)
async def test_the_file_names_the_account_as_google_does(
    monkeypatch: pytest.MonkeyPatch, spelled: str, saved: str
) -> None:
    """R13: the typed address is only used where Google names none."""
    login = _login_past_google(
        _load(), monkeypatch, typed="a.n.n@example.com", spelled=spelled, link="link"
    )
    result = await login._sign_in()
    assert result["username"] == saved, "R13: the file has the typed address"
    assert f"android_id_{saved}" in result, "R13: the device ID has the typed address"


@pytest.mark.asyncio
async def test_a_wrong_address_does_not_admit_another_account(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """R13: the token is ann's, so a second sign-in as bob is refused.

    The user named bob when asked for the address; that does not make it his token.
    """
    module = _load()
    login = _login_past_google(
        module,
        monkeypatch,
        typed="bob@example.com",
        spelled="ann@example.com",
        link=None,
    )
    login.browser.evaluate.return_value = json.dumps(
        ["gaia.l.a.r", [["gaia.l.a", 1, "Bob", "bob@example.com"]]]
    )
    try:
        await login._sign_in()
    except module.LoginFailed:
        return
    pytest.fail("R13: bob's key was accepted next to the token of ann")


@pytest.mark.asyncio
async def test_an_unreadable_answer_of_the_page_is_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """R14: the log tells an answer that cannot be read from no answer at all."""

    async def log_of(*answers: str) -> list[str]:
        module = _load()
        module.NO_KEYS_RETRY_S = module.NO_KEYS_PAUSE_S = 0
        login = module.Login()
        login.browser.send = AsyncMock(return_value={})
        login.browser.evaluate = AsyncMock(return_value=403)
        for answer in answers:
            login.browser.versions.put_nowait(answer)
        caplog.clear()
        with caplog.at_level(logging.DEBUG):
            assert await login._key_versions(SHARED_KEY) == {}
        return [r.getMessage() for r in caplog.records if r.name == "login"]

    row = ["key", "SENTINEL-VALUE", "finder_hw", 1]
    payload = json.dumps([[None, None, None, None, None, [row]]])
    logged = await log_of(json.dumps([["wrb.fr", "FAvFKc", payload]]))
    assert "SENTINEL-VALUE" not in str(logged)
    assert logged != await log_of(), (
        "R14: the log says nothing about the answer that could not be read"
    )


@pytest.mark.parametrize("fails", ["write", "replace"])
def test_a_failed_write_leaves_no_token_behind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fails: str
) -> None:
    """R15: a full disk costs the sign-in, but no file stays in /share."""
    module = _load()
    opened = os.fdopen

    def on_a_full_disk(handle: int, *args: Any, **kwargs: Any) -> Any:
        """Lead the writing to the device that never has space."""
        full = os.open("/dev/full", os.O_WRONLY)
        os.dup2(full, handle)
        os.close(full)
        return opened(handle, *args, **kwargs)

    def refused(*_args: Any) -> None:
        raise OSError(errno.ENOSPC, "No space left on device")

    if fails == "write":
        monkeypatch.setattr(os, "fdopen", on_a_full_disk)
    else:
        monkeypatch.setattr(os, "replace", refused)
    folder = tmp_path / "googlefindmy"
    with pytest.raises(OSError, match="No space left"):
        module.save({"aas_token": "t"}, folder / "secrets.json")
    left = [path.name for path in folder.iterdir()]
    assert left == [], f"R15: {len(left)} file(s) left behind in the shared folder"


# --- After the first corrections ----------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("event", [{"text": "a"}, {"size": [390, 600, 2]}])
async def test_the_page_hears_the_end_after_typing_into_a_crash(
    socket_enabled: None, event: dict[str, Any]
) -> None:
    """A command to a browser that is gone must not cost the page its connection."""
    module = _load()
    login = module.Login(allowed="127.0.0.1")
    gone = AsyncMock(side_effect=module.LoginFailed("browser_closed"))
    login.browser.act = login.browser.fit = gone
    login.opened.set()
    await login.report(step=1)
    async with _client(login) as client:
        page = await client.ws_connect("/ws")
        assert (await page.receive_json(timeout=5))["step"] == 1
        await page.send_json(event)

        async def tried() -> bool:
            return bool(gone.await_count)

        assert await _comes_true(tried, 5)
        await asyncio.sleep(0.1)
        await login.browser.tell(failed="browser_closed")
        assert await page.receive_json(timeout=5) == {"failed": "browser_closed"}
        await page.close()


@pytest.mark.asyncio
async def test_a_replaced_page_stays_away_even_if_it_never_heard_of_it(
    socket_enabled: None,
) -> None:
    """A phone that slept meanwhile comes back by itself, not because of its user."""
    login = _load().Login(allowed="127.0.0.1")
    async with _client(login) as client:
        await (await client.ws_connect("/ws?page=phone")).close()
        computer = await client.ws_connect("/ws?page=computer")
        assert (await computer.receive_json(timeout=5))["step"] == 0
        phone = await client.ws_connect("/ws?page=phone")
        assert await phone.receive_json(timeout=5) == {"elsewhere": True}
        await login.report(step=1)
        assert await computer.receive_json(timeout=5) == {"step": 1}
        # Nobody else is there any more: now it may go on.
        await computer.close()
        phone = await client.ws_connect("/ws?page=phone")
        assert (await phone.receive_json(timeout=5))["step"] == 1
        # And its connection may break and come back like that of any other page.
        phone = await client.ws_connect("/ws?page=phone")
        assert (await phone.receive_json(timeout=5))["step"] == 1
        await phone.close()


@pytest.mark.parametrize(
    ("rows", "accepted"),
    [
        ([(ANN, 0)], True),
        ([(BOB, 0)], False),
        ([(ANN, 1), (BOB, 0)], False),
        ([(ANN, 0), (BOB, 1)], True),
        ([(ANN, 0), (BOB, 0)], False),
        ([(ANN, 1)], True),  # nobody is signed in: as good as no list
    ],
)
@pytest.mark.asyncio
async def test_only_accounts_that_are_signed_in_count(
    rows: list[tuple[str, int]], accepted: bool
) -> None:
    """Google's list also names accounts that were signed out, in field 14."""
    module = _load()
    login = module.Login()
    listed = [
        # The name can be an address as well, and says nothing about the account.
        ["gaia.l.a", 1, "x@example.org", address, "", 1, 1, 0, 0, 1, "1", 0, 0, 0, out]
        for address, out in rows
    ]
    login.browser.evaluate = AsyncMock(return_value=json.dumps(["gaia.l.a.r", listed]))
    if accepted:
        await login._check_account(ANN)
    else:
        with pytest.raises(module.LoginFailed, match="^(other|two)_accounts?$"):
            await login._check_account(ANN)


@pytest.mark.parametrize(
    ("one", "other", "same"),
    [
        ("Na.Me@gmail.com", "name@googlemail.com", True),
        ("Ann@Example.com", "ann@example.com", True),
        ("a.nn@example.com", "ann@example.com", False),
    ],
)
def test_two_spellings_of_one_address(one: str, other: str, same: bool) -> None:
    """Dots count in the addresses of a company or school, not in Google's own."""
    spelling_of = _load().spelling_of
    assert (spelling_of(one) == spelling_of(other)) is same


@pytest.mark.asyncio
async def test_an_unusable_answer_is_logged_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The app asks every few seconds, and each answer is copied as well."""
    login = _load().Login()
    with caplog.at_level(logging.INFO):
        for i in range(3):
            for answer in ("[]" + " " * 9 * i, "[[broken"):
                login.browser.versions.put_nowait(answer)
            assert login._told_the_page(SHARED_KEY) is None
    assert len([r for r in caplog.records if r.name == "login"]) == 2


def test_a_list_without_versions_hides_no_later_one() -> None:
    """Everything copied so far is read before the step ends."""
    module = _load()
    module.key_versions = lambda answer, _shared_key: json.loads(answer)
    login = module.Login()
    for answer in ("{}", '{"2": 2}', "{}"):
        login.browser.versions.put_nowait(answer)
    assert login._told_the_page(SHARED_KEY) == {"2": 2}
    login.browser.versions.put_nowait("{}")
    assert login._told_the_page(SHARED_KEY) == {}


def _answer(*rows: tuple[Any, Any, int], size: int = 32) -> str:
    """Return Google's answer with one locked key for each version, epoch and byte."""
    from Cryptodome.Cipher import AES  # noqa: PLC0415

    listed = []
    for version, epoch, byte in rows:
        cipher = AES.new(bytes.fromhex(SHARED_KEY), AES.MODE_GCM, nonce=bytes(12))
        blob = bytes(12) + b"".join(cipher.encrypt_and_digest(bytes([byte]) * size))
        listed.append([b64encode(blob).decode(), version, "finder_hw", epoch])
    payload = json.dumps([[None, None, None, None, None, listed]])
    return json.dumps([["wrb.fr", "FAvFKc", payload]])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("copied", "ours", "meanwhile", "expected"),
    [
        ([[(1, 5, 1), (2, 6, 2)], [(1, 5, 1)]], None, [], {1: 1, 2: 2}),
        ([], [(1, 5, 1)], [[(1, 5, 1), (2, 6, 2)]], {1: 1, 2: 2}),
        ([], [(1, 5, 1), (2, 6, 2)], [[(1, 7, 3)]], {1: 3, 2: 2}),
        ([[(1, 9, 1)], [(1, 5, 2)]], None, [], {1: 1}),
        ([], [(1, 9, 1)], [[(1, 5, 2)]], {1: 1}),
        ([[(1, 5, 1)], [(1, 5, 2)]], None, [], {1: 2}),
        ([], [(1, 5, 1)], [[(1, 5, 2)]], {1: 2}),
        ([[(0, 5, 3), (1, 5, 1)]], None, [], {1: 1}),
    ],
    ids=[
        "shorter-later",
        "ours-shorter",
        "newer-epoch",
        "older",
        "ours-newer",
        "tie",
        "ours-tie",
        "version-0",
    ],
)
async def test_every_answer_adds_its_versions(
    copied: list[Any], ours: Any, meanwhile: list[Any], expected: dict[int, int]
) -> None:
    """No answer takes back what another one brought; the newest epoch counts."""
    from custom_components.googlefindmy.KeyBackup import (  # noqa: PLC0415
        cloud_key_decryptor,
        vault_web_api,
    )

    login = _load().Login()
    for rows in copied:
        login.browser.versions.put_nowait(_answer(*rows))

    async def evaluate(_script: str) -> str:
        for rows in meanwhile:
            login.browser.versions.put_nowait(_answer(*rows))
        return _answer(*ours)

    login.browser.send = AsyncMock(return_value={})
    login.browser.evaluate = evaluate
    async with asyncio.timeout(5):
        found = await login._key_versions(SHARED_KEY)
    entries = vault_web_api.from_bundle_field(found)
    assert entries is not None
    key = bytes.fromhex(SHARED_KEY)
    assert {
        entry.version: cloud_key_decryptor.decrypt_owner_key(key, entry.key)[0]
        for entry in entries
    } == expected


@pytest.mark.parametrize("value", ["1", 1.0, True, None, float("inf")])
@pytest.mark.parametrize("place", ["version", "epoch"])
def test_a_version_and_its_epoch_are_whole_numbers(place: str, value: Any) -> None:
    """The integration drops the whole field for one entry with anything else."""
    row = (value, 1, 1) if place == "version" else (1, value, 1)
    with pytest.raises(ValueError, match="^$"):
        _load().key_versions(_answer(row), SHARED_KEY)


class _Wire:
    """Chromium's control port: hands on the events it is given."""

    def __init__(self, body: str, asked: set[str]) -> None:
        self.body = body
        self.asked = asked
        self.events: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()

    def tell(self, method: str, **params: Any) -> None:
        self.events.put_nowait({"method": f"Network.{method}", "params": params})

    async def send_json(self, command: dict[str, Any]) -> None:
        assert command["method"] == "Network.getResponseBody"
        # Until its answer is read, a request is still under way.
        assert command["params"]["requestId"] in self.asked
        self.events.put_nowait({"id": command["id"], "result": {"body": self.body}})

    async def __aiter__(self) -> AsyncIterator[Any]:
        while (event := await self.events.get()) is not None:
            yield types.SimpleNamespace(data=json.dumps(event))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("end", "expected"),
    [
        ("loadingFinished", {"1", "2"}),
        ("loadingFailed", {"1"}),
        ("lost", {"1"}),
        ("silence", {"1"}),
    ],
)
async def test_an_answer_under_way_still_counts(
    monkeypatch: pytest.MonkeyPatch, end: str, expected: set[str]
) -> None:
    """The page has asked already when our own, shorter answer ends the wait."""
    module = _load()
    # Only the silent request may use up the time.
    limit = 0 if end == "silence" else 60
    monkeypatch.setattr(module, "COPY_LIMIT_S", limit)
    login = module.Login()
    wire = _Wire(_answer((1, 5, 1), (2, 6, 2)), login.browser._versions_asked)
    login.browser._socket = wire
    url = "https://www.google.com/_/x/data/batchexecute?rpcids=FAvFKc&rt=c"
    wire.tell("requestWillBeSent", requestId="7", request={"url": url})

    async def ours(_shared_key: str) -> Any:
        while not login.browser._versions_asked:
            await asyncio.sleep(0)
        return module.key_versions(_answer((1, 5, 1)), SHARED_KEY), "none_opened"

    copied = login.browser.versions_copied

    async def then_the_end() -> None:
        assert login.browser._versions_asked == {"7"}
        if end == "lost":
            wire.events.put_nowait(None)
        elif end != "silence":
            wire.tell(end, requestId="7")
        await copied()

    monkeypatch.setattr(login, "_ask_for_versions", ours)
    monkeypatch.setattr(login.browser, "versions_copied", then_the_end)
    for name in ("forget_keys", "watch_versions"):
        monkeypatch.setattr(login.browser, name, AsyncMock())
    navigate = AsyncMock(return_value={})
    send = login.browser.send

    async def command(method: str, **params: Any) -> Any:
        call = navigate if method == "Page.navigate" else send
        return await call(method, **params)

    monkeypatch.setattr(login.browser, "send", command)
    reader = asyncio.create_task(login.browser._read())
    try:
        async with asyncio.timeout(10):
            assert set(await login._key_versions(SHARED_KEY)) == expected
    finally:
        reader.cancel()


def test_a_key_of_another_length_is_left_out() -> None:
    """The integration drops the whole field for that as well."""
    assert _load().key_versions(_answer((1, 5, 1), size=31), SHARED_KEY) == {}


@pytest.mark.asyncio
async def test_a_deeply_nested_answer_costs_no_other(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The last look at the copies is outside of what catches every error."""
    login = _load().Login()
    login.browser.send = AsyncMock(return_value={})
    login.skipped.set()
    login.browser.versions.put_nowait("[[" * 100_000)
    login.browser.versions.put_nowait(_answer((1, 5, 1)))
    with caplog.at_level(logging.INFO):
        assert set(await login._key_versions(SHARED_KEY)) == {"1"}
    assert "a copied answer was not usable, RecursionError" in caplog.text


@pytest.mark.parametrize(
    ("call", "end"),
    [
        ("exchange_token", "{'failed': 'too_long'} 0"),
        ("signed_in_link", "{'done': True} 1"),  # with a second sign-in instead
    ],
)
def test_the_app_ends_although_google_never_answers(call: str, end: str) -> None:
    """In a process of its own, because the point is that the process ends."""
    ended = subprocess.run(
        [sys.executable, str(PROBES / "google_never_answers.py"), str(APP), call],
        capture_output=True, text=True, timeout=20, check=False,
    )  # fmt: skip
    assert ended.stdout.strip() == end, ended.stderr
    # The call failed after the end; Python would print the text of its error.
    assert ended.stderr == ""


@pytest.mark.asyncio
async def test_no_process_of_the_browser_outlives_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A helper that lives on would write to the deleted profile again."""
    # As root the app starts it as another user, who cannot reach ``tmp_path``.
    monkeypatch.setattr(os, "geteuid", lambda: 1000)
    module = _load()
    chromium = shutil.copy(PROBES / "chromium_with_a_helper.sh", tmp_path)
    os.chmod(chromium, 0o500)
    module.CHROMIUM = str(chromium)
    browser = module.Browser(devtools_port=_free_port())
    try:
        with pytest.raises(module.LoginFailed, match="not_started"):
            await browser.start("en")
    finally:
        await browser.stop()
    helper = int((tmp_path / "helper").read_text())
    try:
        await asyncio.sleep(0.2)
        assert not os.path.exists(browser._profile)
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.kill(helper, 9)


def _key(byte: int) -> dict[str, int]:
    return {str(i): byte for i in range(32)}


@pytest.mark.parametrize(
    "entries",
    [
        [{"epoch": 1, "key": _key(1)}, {"epoch": 2, "key": _key(2)}],
        [{"epoch": 2, "key": _key(1)}, {"epoch": 2, "key": _key(2)}],
        [{"epoch": 1, "key": _key(1)}, {"epoch": 2, "key": None}],
        [{"epoch": 1, "key": _key(1)}, {"epoch": 2, "key": {"0": "x"}}],
        [{"epoch": None, "key": _key(2)}, {"epoch": 1, "key": _key(1)}],
        ["x", {"epoch": 1, "key": _key(1)}],
        [{"epoch": 1, "key": _key(1)}, {"epoch": float("inf"), "key": _key(2)}],
    ],
)
def test_the_newest_key_is_the_one_the_integration_takes(entries: list[Any]) -> None:
    """One broken entry does not cost the others."""
    from custom_components.googlefindmy.KeyBackup import (  # noqa: PLC0415
        response_parser,
    )

    answer = json.dumps({"finder_hw": entries})
    expected = response_parser.get_fmdn_shared_key(answer).hex()
    assert _load().newest_key(answer) == expected


def test_a_short_key_does_not_replace_a_whole_one() -> None:
    """Stricter than the integration, which would take it and then fail."""
    short = {"epoch": 2, "key": {"0": 1}}
    whole = {"epoch": 1, "key": _key(1)}
    answer = json.dumps({"finder_hw": [whole, short]})
    assert _load().newest_key(answer) == "01" * 32


@pytest.mark.asyncio
async def test_a_refused_sign_in_says_so(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """On the page, and with Google's reason in the log if it is a known one."""
    module = _load()
    google = types.ModuleType("gpsoauth")
    google.exchange_token = lambda *_args: {"Error": "BadAuthentication"}  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "gpsoauth", google)
    with (
        caplog.at_level(logging.INFO),
        pytest.raises(module.LoginFailed, match="refused"),
    ):
        await module.in_time(module.exchange_token, ANN, "SENTINEL-VALUE", 1)
    assert "Google refused the sign-in: BadAuthentication" in caplog.text
    assert "SENTINEL-VALUE" not in caplog.text


@pytest.mark.asyncio
async def test_an_answered_call_leaves_no_thread_behind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A thread lives on for a moment after it has handed over its answer."""
    module = _load()
    threads: list[threading.Thread] = []

    class Slow(threading.Thread):
        def run(self) -> None:
            threads.append(self)
            super().run()
            time.sleep(0.05)

    monkeypatch.setattr(module.threading, "Thread", Slow)
    assert await module.in_time(lambda: "answer") == "answer"
    assert [thread.is_alive() for thread in threads] == [False]


@pytest.mark.asyncio
async def test_the_profile_is_deleted_even_if_it_takes_two_tries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A helper may write once more while it ends."""
    module = _load()
    browser = module.Browser()
    browser._profile = str(tmp_path / "profile")
    os.mkdir(browser._profile)
    delete = shutil.rmtree
    tries: list[str] = []

    def second_time(path: str, **options: Any) -> None:
        tries.append(path)
        if len(tries) > 1:
            delete(path, **options)

    monkeypatch.setattr(module.shutil, "rmtree", second_time)
    await browser.stop()
    assert not os.path.exists(browser._profile)


@pytest.mark.asyncio
async def test_a_crash_ends_the_question_for_the_address() -> None:
    """Not only after the user has answered it for nothing."""
    module = _load()
    login = module.Login()
    asked = module.LoginFailed("browser_closed")
    busy = TimeoutError()  # which says nothing about the browser
    login.browser.evaluate = AsyncMock(side_effect=[None] * 10 + [busy, asked])
    async with asyncio.timeout(15):
        with pytest.raises(module.LoginFailed, match="browser_closed"):
            await login._find_address()
    assert login.status == {"step": 1, "ask_address": True}


def _event(method: str, **params: Any) -> Any:
    return types.SimpleNamespace(data=json.dumps({"method": method, "params": params}))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "payload", ["1", "null", '"passkey"', "[broken", "[" * 200_000]
)
async def test_a_page_cannot_end_the_connection_with_nonsense(payload: str) -> None:
    """Any page in the browser can call the function that hands over results."""
    browser = _load().Browser()

    async def messages() -> AsyncIterator[Any]:
        context = {"id": 7, "origin": "https://accounts.google.com"}
        yield _event("Runtime.executionContextCreated", context=context)
        # A frame without an origin of its own, inside a page of Google's.
        frame = {"id": 8, "origin": "://"}
        yield _event("Runtime.executionContextCreated", context=frame)
        key = '{"keys": "a frame"}'
        yield _event("Runtime.bindingCalled", payload=key, executionContextId=8)
        for given in (payload, '{"closed": true}'):
            yield _event("Runtime.bindingCalled", payload=given, executionContextId=7)

    browser._socket = messages()
    browser._receiver = "1"
    await browser._read()
    assert browser._results.get_nowait() == {"closed": True}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("language", "used"),
    [("de-DE", "de-DE"), ("zh-TW", "en"), ("ja", "en"), ("ko-KR", "en")],
)
async def test_google_is_not_asked_for_a_language_without_a_font(
    language: str, used: str
) -> None:
    """The image has no Chinese, Japanese or Korean characters."""
    login = _load().Login()
    await login._take({"size": [390, 600, 1], "language": language})
    assert login.language == used


@pytest.mark.asyncio
async def test_a_low_window_is_not_cut_off() -> None:
    """A phone on its side: the lower edge of Google's page could not be reached."""
    browser = _load().Browser()
    browser.send = AsyncMock(side_effect=lambda *_, **__: browser._pictured.set())
    await browser.fit(700, 200)
    heights = [call.kwargs.get("height") for call in browser.send.await_args_list]
    assert 200 in heights


@pytest.mark.asyncio
@pytest.mark.parametrize(("works_at", "starts"), [(1, 1), (3, 3), (None, 4)])
async def test_the_pictures_are_started_until_one_comes(
    monkeypatch: pytest.MonkeyPatch, works_at: int | None, starts: int
) -> None:
    """Started while the page changes, Chromium can stay without a picture for good."""
    module = _load()
    monkeypatch.setattr(module, "PICTURE_LIMIT_S", 0.05)
    monkeypatch.setattr(module, "PICTURE_TRIES", 4)
    browser = module.Browser()
    begun = 0

    async def send(method: str, **_params: Any) -> dict[str, Any]:
        nonlocal begun
        if method == "Page.stopScreencast":
            browser._pictured.set()  # a late picture of the last start
        begun += method == "Page.startScreencast"
        if begun == works_at:
            browser._pictured.set()
        return {}

    browser.send = send
    async with asyncio.timeout(5):
        await browser.fit(390, 600)
    assert begun == starts


@needs_chrome
@pytest.mark.asyncio
async def test_a_page_says_so_when_the_app_is_gone(socket_enabled: None) -> None:
    """Home Assistant's proxy opens the socket first and only then finds no app."""
    module = _load()
    login = module.Login(allowed="127.0.0.1")

    app_is_there = [True]

    async def without_app(request: Any) -> Any:
        proxy = web.WebSocketResponse()
        await proxy.prepare(request)
        if app_is_there:  # once, and it ends in the last step
            app_is_there.clear()
            await proxy.send_json({"step": 3})
        await proxy.close()
        return proxy

    login.viewer = without_app
    async with _users(module, login, 1) as (url, (user,)):
        await user.send(  # twenty tries, one a second
            "Page.addScriptToEvaluateOnNewDocument",
            source="const later = setTimeout;"
            "window.setTimeout = (work, ms) => later(work, ms / 20);",
        )
        await user.send("Page.navigate", url=url)

        async def not_connected() -> bool:
            text = await user.evaluate("document.getElementById('step')?.textContent")
            return bool(text == "Not connected")

        assert await _comes_true(not_connected, 10)
        # Nobody is left who could skip the step.
        assert await user.evaluate("$('more').hidden")


@asynccontextmanager
async def _open_page(module: Any, login: Any, step: int) -> AsyncIterator[Any]:
    """Yield a user in front of a page with a picture, and what the page sends."""
    sent: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    login.browser.fit = AsyncMock()

    async def act(event: dict[str, Any]) -> None:
        sent.put_nowait(event)

    login.browser.act = act
    login.fields = {"fields": [[10, 60, 300, 40, "email"], [10, 160, 300, 40, "text"]]}
    await login.report(step=step)
    async with _users(module, login, 1) as (url, (user,)):
        await user.send("Page.navigate", url=url)
        await asyncio.wait_for(login.opened.wait(), 20)
        await login.browser.tell(image=PICTURE)

        async def shown() -> bool:
            return bool(await user.evaluate("note.hidden && fields.length === 2"))

        assert await _comes_true(shown, 10)
        yield user, sent


@needs_chrome
@pytest.mark.asyncio
async def test_the_page_grows_again_after_a_reconnection_while_typing(
    socket_enabled: None,
) -> None:
    """With the keyboard open the window is low, and that must not stay so."""
    module = _load()
    login = module.Login(allowed="127.0.0.1")
    async with _open_page(module, login, 1) as (user, _sent):

        async def window(height: int) -> None:
            await user.send(
                "Emulation.setDeviceMetricsOverride",
                width=390, height=height, deviceScaleFactor=1, mobile=True,
            )  # fmt: skip

        async def fits() -> bool:
            height = await user.evaluate("main.clientHeight")
            return bool(height == login.browser.size[1])

        await window(700)
        assert await _comes_true(fits, 5)
        high = login.browser.size[1]
        await user.evaluate("keys.focus()")
        await window(400)
        await login.browser.viewer.close()  # the page connects again by itself
        assert await _comes_true(fits, 10)
        assert login.browser.size[1] < high
        await window(700)
        assert await _comes_true(fits, 5), "Google's page stayed low"


@needs_chrome
@pytest.mark.asyncio
async def test_the_last_step_can_be_skipped_with_the_keyboard(
    socket_enabled: None,
) -> None:
    """Shift+Tab leads out of Google's page, and Enter then presses the button."""
    module = _load()
    login = module.Login(allowed="127.0.0.1")
    async with _open_page(module, login, 3) as (user, sent):

        async def press(key: str, code: int, *, shift: bool = False) -> None:
            text = {"text": "\r"} if key == "Enter" else {}
            for kind in ("keyDown", "keyUp"):
                await user.send(
                    "Input.dispatchKeyEvent", type=kind, key=key, code=key,
                    windowsVirtualKeyCode=code, modifiers=8 if shift else 0, **text,
                )  # fmt: skip

        await user.evaluate("keys.focus()")
        await press("Tab", 9)
        assert await asyncio.wait_for(sent.get(), 5) == {"key": "Tab"}
        await press("Tab", 9, shift=True)
        assert await user.evaluate("document.activeElement.id") == "skip"
        assert sent.empty()
        # Whoever goes on typing is back on Google's page.
        await user.send("Input.dispatchKeyEvent", type="keyDown", key="a", text="a")
        assert await asyncio.wait_for(sent.get(), 5) == {"text": "a"}
        await press("Tab", 9, shift=True)
        await press("Control", 17)  # as screen readers use it
        await press("Enter", 13)
        await asyncio.wait_for(login.skipped.wait(), 5)
        assert sent.empty()


@needs_chrome
@pytest.mark.asyncio
@pytest.mark.parametrize("pointer", ["finger", "mouse"])
async def test_a_word_being_composed_stays_in_its_field(
    socket_enabled: None, pointer: str
) -> None:
    """Phone keyboards finish a word late: only when the user taps elsewhere."""
    module = _load()
    login = module.Login(allowed="127.0.0.1")
    async with _open_page(module, login, 1) as (user, sent):
        if pointer == "finger":
            await user.send("Emulation.setTouchEmulationEnabled", enabled=True)
        top = await user.evaluate("main.getBoundingClientRect().top")
        left = await user.evaluate("view.getBoundingClientRect().left")

        async def tap(y: int) -> None:
            at = {"x": left + 50, "y": top + y}
            if pointer == "mouse":
                await user.act({"tap": [at["x"], at["y"]]})
                return
            for kind, points in (("touchStart", [at]), ("touchEnd", [])):
                await user.send(
                    "Input.dispatchTouchEvent", type=kind, touchPoints=points
                )

        async def focused() -> bool:
            return bool(await user.evaluate("document.activeElement === keys"))

        # The picture is one pixel; give it the size of Google's page.
        await user.evaluate("view.style.height = '600px'")
        await tap(80)
        assert await _comes_true(focused, 5)
        while not {"tap", "release"} & (await asyncio.wait_for(sent.get(), 5)).keys():
            pass
        await user.send(
            "Input.imeSetComposition", text="ann", selectionStart=3, selectionEnd=3
        )
        await tap(180)
        first = await asyncio.wait_for(sent.get(), 5)
        assert first == {"text": "ann"}
        assert await focused()


@needs_chrome
@pytest.mark.asyncio
async def test_the_question_for_the_address_has_the_focus(
    socket_enabled: None,
) -> None:
    """The user can type at once, as everywhere else in the sign-in."""
    module = _load()
    login = module.Login(allowed="127.0.0.1")
    async with _open_page(module, login, 1) as (user, _sent):
        await login.report(step=1, ask_address=True)

        async def focused() -> bool:
            return await user.evaluate("document.activeElement.type") == "email"

        assert await _comes_true(focused, 5)
