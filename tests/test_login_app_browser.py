# tests/test_login_app_browser.py
"""The login app against a stand-in for Google, through a real browser.

A second Chromium plays the user: it opens the app's own page, taps the fields
and types, so the picture, the taps and the keys are all covered. Skipped where
no Chromium or Chrome is installed.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import importlib.util
import json
import logging
import os
import random
import shutil
import socket
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, Mock

import pytest

aiohttp_web = pytest.importorskip("aiohttp.web")

APP = Path(__file__).parents[1] / "googlefindmy_signin" / "app" / "login.py"
CHROME = shutil.which("chromium") or shutil.which("google-chrome")
KEY = bytes(range(32))
OWNER_KEYS = {1: b"a" * 32, 2: b"b" * 32}
# How long a test waits for something that has to come. It goes on as soon as it is
# there, so this only ends a test that hangs; a busy machine must not reach it.
PATIENCE_S = 120


def _vault_answer(
    *, foreign_key: bool = False, shared_key: bytes = KEY, empty: bool = False
) -> str:
    """Return what Google's Find Hub page gets, with one entry nobody asked for.

    ``empty``: the answer a real sign-in got at first, a frame without a payload.
    """
    from Cryptodome.Cipher import AES  # noqa: PLC0415

    def locked(key: bytes, shared_key: bytes) -> str:
        cipher = AES.new(shared_key, AES.MODE_GCM, nonce=bytes(12))
        return base64.b64encode(
            bytes(12) + b"".join(cipher.encrypt_and_digest(key))
        ).decode()

    rows = [
        [locked(key, shared_key), version, "finder_hw", 1_700_000_000 + version, None]
        for version, key in OWNER_KEYS.items()
    ]
    rows.append([locked(b"old", shared_key), 1, "chromesync", 1_800_000_000, None])
    if foreign_key:
        rows.append([locked(b"c" * 32, b"x" * 32), 3, "finder_hw", 1, None])
    payload = json.dumps([[None, None, None, None, None, rows]])
    frame = ["wrb.fr", "FAvFKc", payload, None, None, None, "generic"]
    if empty:
        frame = ["wrb.fr", "FAvFKc", None, None, None, [16], "generic"]
    chunks = [
        [["di", 42]],
        [frame],
        [["af.httprm", 41, "-1", 7]],
    ]
    lines = [json.dumps(chunk, separators=(",", ":")) for chunk in chunks]
    return ")]}'\n\n" + "".join(f"{len(line)}\n{line}\n" for line in lines)


needs_chrome = pytest.mark.skipif(CHROME is None, reason="needs Chromium or Chrome")


def _load() -> Any:
    spec = importlib.util.spec_from_file_location("gfmy_login_app", APP)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.CHROMIUM = CHROME
    return module


_ports_given: set[int] = set()


def _free_port() -> int:
    """Return a port of this run alone, so no run meets the browser of another.

    It is only bound later. Until then nobody else may get it: it lies below the
    ports the system gives out by itself, and no two calls return the same one.
    """
    while True:
        port = random.randrange(20_000, 32_000)
        with socket.socket() as probe, contextlib.suppress(OSError):
            if port not in _ports_given:
                probe.bind(("127.0.0.1", port))
                _ports_given.add(port)
                return port


def test_a_port_is_given_to_nobody_else(monkeypatch: pytest.MonkeyPatch) -> None:
    """A second server on it answered the app instead of its browser."""
    monkeypatch.setattr(random, "randrange", Mock(side_effect=[20_001, 20_001, 20_002]))
    monkeypatch.setattr(socket, "socket", MagicMock())
    monkeypatch.setitem(globals(), "_ports_given", set())
    assert [_free_port(), _free_port()] == [20_001, 20_002]
    monkeypatch.undo()
    assert _free_port() < 32_768


def _stop_heartbeats_of_closed_sockets() -> None:
    """Cancel the ping timers aiohttp can leave behind on a closed WebSocket.

    Data that arrives while the server closes the socket starts the timer again:
    https://github.com/aio-libs/aiohttp/issues/14125. Harmless in the app, whose
    process ends; the check for open timers after a test must not see it. Only
    these timers: one of an open socket would be a fault of the app.
    """
    loop = asyncio.get_running_loop()
    for timer in list(getattr(loop, "_scheduled", ())):
        owner = getattr(getattr(timer, "_callback", None), "__self__", None)
        if isinstance(owner, aiohttp_web.WebSocketResponse) and owner.closed:
            timer.cancel()


def _html(body: str) -> Any:
    return aiohttp_web.Response(
        text=f"<!doctype html><meta name=viewport content='width=device-width'><body style='margin:0;font:20px sans-serif'>{body}",
        content_type="text/html",
    )


CTRL, META = 2, 4  # modifier keys, as Chromium's control port counts them
DRAWN = (0, 1, 2, 4, 6)  # a Z without its last line
# Google's page for a phone with a pattern: dots to draw over, then a button.
PATTERN = (
    "<h1 style='height:60px;margin:0'>Pattern</h1><div id=pad style='position:relative;"
    "width:270px;height:270px;user-select:none'>"
    + "".join(
        f"<div style='position:absolute;width:10px;height:10px;"
        f"left:{40.3 + i % 3 * 90}px;top:{40.4 + i // 3 * 90}px'>o</div>"
        for i in range(9)
    )
    + "</div><button id=next style='display:block;width:270px;height:40px'>Next</button>"
    "<div style='height:2000px'></div><script>let on=false,drawn=[];"
    "pad.onmousedown=()=>{on=true;drawn=[]};window.onmouseup=()=>{on=false};"
    "window.onmousemove=e=>{if(!on||!e.buttons)return;[...pad.children].forEach((d,i)=>{"
    "const r=d.getBoundingClientRect();if(Math.hypot(e.clientX-r.x-5,e.clientY-r.y-5)<25"
    "&&!drawn.includes(i))drawn.push(i)})};"
    f"next.onclick=()=>{{if(drawn.join()==='{','.join(map(str, DRAWN))}')GIVE}}</script>"
)


# Every page of Google carries such data, with values of its own.
OTHER_PAGE_DATA = (
    "<script>window.WIZ_global_data={FdrFJe:'1',cfb2h:'other',SNlM0e:'x'}</script>"
)


def _google(
    seen: dict[str, Any],
    *,
    pattern: bool,
    second_account: str,
    step3: str,
    shows_address: bool,
) -> Any:
    """Return an app with the pages the login visits."""

    async def sign_in(_request: Any) -> Any:
        return _html(
            "<h1 style='height:60px;margin:0'>Sign in</h1><form method=post action=/done>"
            "<input name=email type=email style='display:block;width:300px;height:40px'>"
            "<input name=password type=password style='display:block;width:300px;height:40px'>"
            "</form><div style='height:3000px'></div>"
            # A passkey request must fail like a closed dialog, not wait for ever.
            "<script>navigator.credentials.get({publicKey:{challenge:new Uint8Array(16)}})"
            ".catch(e=>{document.title='passkey '+e.name})</script>"
            # Google's page for Android hands over the account's other keys here,
            # and nothing but the unlock page may be listening.
            "<script>window.mm?.setVaultSharedKeys('1',JSON.stringify("
            "{chromesync:[{epoch:1,key:{0:1}}]}));window.mm?.closeView()</script>"
            "<script>document.forms[0].onkeydown=e=>{if(e.key==='Enter')document.forms[0].submit()}</script>"
        )

    async def done(request: Any) -> Any:
        seen.update(await request.post())
        shown = f" data-email='{seen['email']}'" if shows_address else ""
        answer = _html(f"<div{shown}>loading</div>")
        # By hand: set_cookie would put quotes around the slash.
        answer.headers.add("Set-Cookie", "oauth_token=oauth2_4/once; Path=/; HttpOnly")
        return answer

    def signed_in() -> Any:
        answer = aiohttp_web.HTTPFound("/myaccount")
        answer.headers.add("Set-Cookie", "SID=signed-in; Path=/; HttpOnly")
        return answer

    async def link(_request: Any) -> Any:
        seen["link"] = True
        raise signed_in()

    async def root(_request: Any) -> Any:
        """Ask again; this one page needs no typing to be passed."""
        seen["second_sign_in"] = True
        return _html("<form method=post action=/second></form><script>"
                     "setTimeout(()=>document.forms[0].submit(),300)</script>")  # fmt: skip

    async def second(_request: Any) -> Any:
        raise signed_in()

    async def unlock(request: Any) -> Any:
        assert request.cookies.get("SID") == "signed-in"
        seen["kdi"] = request.query["kdi"]
        vault = {
            "finder_hw": [
                {"epoch": 1, "key": {str(i): 0 for i in range(32)}},
                {"epoch": 2, "key": {str(i): b for i, b in enumerate(KEY)}},
            ]
        }
        give = f"mm.setVaultSharedKeys('', {json.dumps(json.dumps(vault))})"
        if pattern:
            return _html(OTHER_PAGE_DATA + PATTERN.replace("GIVE", give))
        return _html(
            f"{OTHER_PAGE_DATA}<h1 style='height:60px;margin:0'>PIN</h1>"
            "<input id=p type=tel style='display:block;width:300px;height:40px'>"
            # Keys of other domains may come first here as well.
            "<script>mm.setVaultSharedKeys('1',JSON.stringify({chromesync:[]}));"
            "p.onkeydown=e=>{if(e.key==='Enter'&&p.value==='2468')"
            f"{give}}}</script>"
        )

    async def account(_request: Any) -> Any:
        return _html("account")

    async def list_accounts(request: Any) -> Any:
        """Name the account of the browser's session, as Google does for Chromium."""
        assert request.query["json"] == "standard"
        seen["listed"] = True
        rows = []
        if request.cookies.get("SID") == "signed-in":
            address = second_account if "second_sign_in" in seen else "ann@example.com"
            photo = "https://lh3.example/a/ann@example.com"  # no address as a whole
            rows.append(["gaia.l.a", 1, "Ann", address, photo, 1, 1, 0, None, 1, "17"])
        return aiohttp_web.json_response(["gaia.l.a.r", rows])

    # Find Hub signs in on its own: the session of step 2 does not count. After
    # that sign-in the page keeps it itself, not in a cookie, and only the page's
    # own requests are answered. With "cookie" and "late" Find Hub accepts the
    # session of step 2: nobody signs in, and anyone in the browser may ask.
    with_cookie = step3 in ("cookie", "late")
    batch = "/android/find/_/BoqWebFindMyDeviceUi/data/batchexecute"

    async def find_hub(request: Any) -> Any:
        assert request.cookies.get("SID") == "signed-in"
        seen["find_hub"] = True
        token = request.query.get("access_token")
        if token is None and not with_cookie:
            raise aiohttp_web.HTTPFound("/o/oauth2/cl")
        own_request = ""
        if token is not None:
            own_request = (
                f"fetch('{batch}?rpcids=WZfWSd%2CFAvFKc&rt=c',{{method:'POST',"
                f"headers:{{Authorization:'Bearer {token}'}},body:'page'}})"
            )
        # The data of the page arrives later than the page.
        return _html(
            "devices<script>setTimeout(()=>{window.WIZ_global_data="
            f"{{FdrFJe:'-12',cfb2h:'build',SNlM0e:'at:1'}};{own_request}}},700)</script>"
        )

    async def find_hub_sign_in(_request: Any) -> Any:
        return _html(
            f"{OTHER_PAGE_DATA}<h1 style='height:60px;margin:0'>Find Hub</h1>"
            "<form method=post action=/o/done>"
            "<input name=email type=email style='display:block;width:300px;height:40px'>"
            "<input name=password type=password style='display:block;width:300px;height:40px'>"
            "</form><script>document.forms[0].onkeydown=e=>{if(e.key==='Enter')"
            "document.forms[0].submit()};"
            # Only the unlock page of step 2 may hand keys over.
            "document.title='mm '+typeof window.mm</script>"
        )

    async def find_hub_done(request: Any) -> Any:
        form = await request.post()
        seen["find_hub_account"] = form["email"]
        whose = "own" if form["email"] == "ann@example.com" else "other"
        raise aiohttp_web.HTTPFound(
            f"/android/find/?device=1&rs=1&access_token={whose}"
        )

    async def vault_versions(request: Any) -> Any:
        seen["asked"] = seen.get("asked", 0) + 1
        token = request.headers.get("Authorization", "").removeprefix("Bearer ")
        if step3 == "refused" or (step3 == "page only" and not token):
            raise aiohttp_web.HTTPForbidden
        if not token:  # the app's own request
            form = await request.post()
            assert (form["at"], request.query["f.sid"]) == ("at:1", "-12")
            assert json.loads(form["f.req"]) == [[["FAvFKc", "[]", None, "generic"]]]
        whose = token or ("own" if with_cookie else None)
        # Refused without a sign-in; right after one the answer may be empty too.
        if (
            whose is None or step3 == "empty" or (step3 == "late" and seen["asked"] < 3)  # noqa: PLR2004
        ):
            return aiohttp_web.Response(text=_vault_answer(empty=True))
        seen["told_the_page"] = bool(token)
        return aiohttp_web.Response(
            text=_vault_answer(shared_key=KEY if whose == "own" else b"o" * 32)
        )

    app = aiohttp_web.Application()
    app.add_routes(
        [
            aiohttp_web.get("/EmbeddedSetup", sign_in),
            aiohttp_web.post("/done", done),
            aiohttp_web.get("/MergeSession", link),
            aiohttp_web.get("/", root),
            aiohttp_web.post("/second", second),
            aiohttp_web.get("/myaccount", account),
            aiohttp_web.post("/ListAccounts", list_accounts),
            aiohttp_web.get("/android/find/", find_hub),
            aiohttp_web.get("/o/oauth2/cl", find_hub_sign_in),
            aiohttp_web.post("/o/done", find_hub_done),
            aiohttp_web.post(batch, vault_versions),
            aiohttp_web.get("/encryption/unlock/android", unlock),
        ]
    )
    return app


async def _until(check: Any, what: str) -> Any:
    loop = asyncio.get_running_loop()
    end = loop.time() + PATIENCE_S
    while loop.time() < end:
        if value := await check():
            return value
        await asyncio.sleep(0.1)
    raise AssertionError(f"timed out: {what}")


async def _sign_in(
    tmp_path: Path,
    shots: Path | None = None,
    *,
    with_link: bool = True,
    pattern: str = "",
    second_account: str = "Ann@Example.com",
    step3: str = "",
    address: str = "ann@example.com",
    asks_address: bool = False,
) -> dict[str, Any]:
    """Run the app and a user against the stand-in; ``step3`` names a course of it.

    By default the user signs in to Find Hub there and gets the key versions.
    """
    module = _load()
    seen: dict[str, Any] = {}
    # By hand, not with ``caplog``: script/try_login_app.py runs this without pytest.
    log = logging.getLogger("login")
    logged: list[str] = []
    reads_along = logging.Handler()
    reads_along.emit = lambda record: logged.append(record.getMessage())  # type: ignore[method-assign]
    level = log.level
    log.setLevel(logging.DEBUG)
    log.addHandler(reads_along)
    google = _google(
        seen,
        pattern=bool(pattern),
        second_account=second_account,
        step3=step3,
        shows_address=not asks_address,
    )
    runner = aiohttp_web.AppRunner(google)
    await runner.setup()
    site = aiohttp_web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = runner.addresses[0][1]
    module.ACCOUNTS = f"http://127.0.0.1:{port}"
    module.SIGN_IN_URL = f"{module.ACCOUNTS}/EmbeddedSetup"
    module.SIGNED_IN_URL = f"{module.ACCOUNTS}/myaccount"
    module.FIND_HUB_URL = f"{module.ACCOUNTS}/android/find/"
    module.NO_KEYS_RETRY_S, module.NO_KEYS_PAUSE_S = 3, 1
    # Never reached before PATIENCE_S: at its end the app looks at the answers once
    # more, and a wait that misses them would pass that way.
    module.VERSIONS_LIMIT_S = 3 if step3 == "timeout" else 2 * PATIENCE_S
    # Nor this one: the app would take a slow page for a hanging one and drop inputs.
    module.SILENT_LIMIT_S = 2 * PATIENCE_S
    module.PORT = _free_port()
    module.exchange_token = lambda address, token, _id: (
        f"aas_et/{address}/{token}",
        address,
    )
    link = f"{module.ACCOUNTS}/MergeSession" if with_link else None
    module.signed_in_link = lambda _address, _token, _id: link

    output = tmp_path / "out" / "secrets.json"
    login = module.Login(output=output, allowed="127.0.0.1")
    login.browser = module.Browser(devtools_port=_free_port())
    serving = asyncio.ensure_future(module.serve(login))
    user = module.Browser(devtools_port=_free_port())

    async def shot(name: str) -> None:
        if shots is not None:
            answer = await user.send("Page.captureScreenshot", format="png")
            (shots / f"{name}.png").write_bytes(base64.b64decode(answer["data"]))

    async def text() -> str:
        return str(await user.evaluate("document.body.innerText"))

    async def drag(points: list[tuple[float, float]]) -> None:
        """Draw a line through the points, with a finger or the mouse."""
        path = [points[0]]
        for (x0, y0), (x1, y1) in zip(points, points[1:], strict=False):
            path += [
                (x0 + (x1 - x0) * i / 8, y0 + (y1 - y0) * i / 8) for i in range(1, 9)
            ]
        for i, (x, y) in enumerate(path):
            if pattern == "mouse":
                await user.act({"move" if i else "press": [x, y]})
            else:
                await user.send(
                    "Input.dispatchTouchEvent",
                    type="touchMove" if i else "touchStart",
                    touchPoints=[{"x": x, "y": y}],
                )
            await asyncio.sleep(0.02)
        if pattern == "mouse":
            await user.act({"release": list(path[-1])})
        else:
            await user.send("Input.dispatchTouchEvent", type="touchEnd", touchPoints=[])

    async def select_all(modifier: int) -> None:
        """Press the shortcut on the user's keyboard."""
        key = {"key": "a", "code": "KeyA", "windowsVirtualKeyCode": 65}
        for kind in ("rawKeyDown", "keyUp"):
            await user.send(
                "Input.dispatchKeyEvent", type=kind, modifiers=modifier, **key
            )

    async def scrolled() -> bool:
        before = float(await login.browser.evaluate("scrollY"))
        await asyncio.sleep(0.5)
        return before > 30 and before == await login.browser.evaluate("scrollY")

    async def reload() -> None:
        """Load the user's page anew and return once the new one is there."""
        before = await user.evaluate("page")
        assert before, "without its name the old page would pass for the new one"
        await user.send("Page.reload")

        async def is_new() -> bool:
            return await user.evaluate("page") not in (None, before)

        await _until(is_new, "the page opened anew")

    async def pad_is_known() -> bool:
        """The user's page has heard where the pad is now; a finger draws there.

        It draws on the picture. Until that is there, a text is in its place, and
        a finger on the text does nothing.
        """
        pad = await login.browser.evaluate(module.FIND_PAD)
        touched = "document.elementFromPoint(innerWidth / 2, innerHeight / 2)"
        return (
            pad is not None
            and pad == await user.evaluate("pad")
            and bool(await user.evaluate(f"{touched} === view"))
        )

    try:
        await user.start("en-GB")
        await user.send(
            "Emulation.setDeviceMetricsOverride",
            width=390, height=700, deviceScaleFactor=2, mobile=True,
        )  # fmt: skip
        await user.send("Page.navigate", url=f"http://127.0.0.1:{module.PORT}/")

        async def fields(count: int) -> Any:
            return await _until(
                lambda: user.evaluate(f"!view.hidden && fields.length === {count}"),
                f"{count} fields",
            )

        top = 45  # the app's own header line
        await fields(2)

        async def passkey_hint() -> bool:
            # In full: what the header cuts off is the part that helps.
            return "try another way" in await text() and bool(
                await user.evaluate("$('step').scrollWidth <= $('step').clientWidth")
            )

        await _until(passkey_hint, "passkey hint")
        assert await login.browser.evaluate("document.title") == (
            "passkey NotAllowedError"
        )
        await shot("1-sign-in")
        await user.act({"tap": [100, top + 80]})
        await asyncio.sleep(0.3)
        await user.act({"text": "wrong@example.com"})
        await select_all(CTRL)  # what is typed next replaces it
        for letter in address:
            await user.act({"text": letter})
        await user.act({"text": "x"})
        await user.act({"key": "Backspace"})
        await user.act({"tap": [100, top + 120]})
        await asyncio.sleep(0.3)
        await user.act({"text": "wrong"})
        await select_all(META)
        await user.act({"text": "pass word"})  # pasted in one piece
        # The quick picture gives way to one that is sharp on this screen.
        await _until(lambda: user.evaluate("view.naturalWidth === 780"), "sharpness")
        await shot("2-typed")
        await user.act({"key": "Enter"})

        if asks_address:

            async def asked() -> bool:
                return bool(
                    await user.evaluate(
                        "!view.hidden && !note.hidden && !!note.querySelector('input')"
                    )
                )

            await _until(asked, "the question for the address")
            await reload()
            await _until(asked, "the question after a reload")
            await asyncio.sleep(1)  # the first picture used to hide the question
            assert await asked()
            await shot("2-address")

            async def answer(address: str) -> None:
                await user.evaluate(
                    f"note.querySelector('input').value='{address}';"
                    "note.querySelector('button').click()"
                )

            async def turned_down() -> bool:
                return await asked() and "whole address" in await text()

            await answer("ann@example")
            await _until(turned_down, "the question after half an address")
            assert await user.evaluate("note.querySelector('input').value") == (
                "ann@example"
            )
            await shot("2-address-again")
            await answer(address)

        if second_account.casefold() != "ann@example.com":
            return {
                "status": await asyncio.wait_for(serving, PATIENCE_S),
                "seen": seen,
                "page": await text(),
                "file": output,
            }
        if not pattern:
            await fields(1)

        async def second_step() -> bool:
            return "Step 2 of 3" in await text()

        await _until(second_step, "step 2")
        if pattern == "touch":  # a page opened anew goes on where it was
            show = login.browser._show

            async def show_late(frame: dict[str, Any]) -> None:
                await asyncio.sleep(3)  # as on a busy machine
                await show(frame)

            login.browser._show = show_late
            await reload()
        if pattern:
            await _until(pad_is_known, "the pad")
            if pattern == "touch":
                login.browser._show = show
            if pattern == "touch":  # next to the pad a finger still scrolls
                await drag([(330, top + 450), (330, top + 350)])
                await _until(scrolled, "scrolling")
                await login.browser.evaluate("scrollTo(0, 0)")
                await _until(pad_is_known, "the pad after scrolling")
            await drag([(45 + i % 3 * 90, top + 105 + i // 3 * 90) for i in DRAWN])
            await _until(
                lambda: login.browser.evaluate(f"drawn.length === {len(DRAWN)}"),
                "the drawn pattern",
            )
            await shot("3-pattern")
            await user.act({"tap": [100, top + 350]})
        else:
            await user.act({"tap": [100, top + 80]})
            await asyncio.sleep(0.3)
            for digit in "2468":
                await user.act({"text": digit})
            await asyncio.sleep(0.5)
            await shot("3-pin")
            await user.act({"key": "Enter"})

        # Step 3 follows without a question. Nothing lies in /share until it is over.
        seen["saved_before"] = output.exists()
        if step3 not in ("cookie", "late"):

            async def third_step() -> bool:
                return "Step 3 of 3" in await text()

            await _until(third_step, "step 3")
            await _until(
                lambda: login.browser.evaluate("document.title === 'mm undefined'"),
                "Find Hub's own sign-in page",
            )
            assert "Skip this step" in await text()
            await shot("4-find-hub")
            seen["saved_before"] |= output.exists()
            if step3 == "stopped":
                serving.cancel()
                await asyncio.wait([serving], timeout=PATIENCE_S)
                assert serving.cancelled()
                return {
                    "status": 0,
                    "seen": seen,
                    "page": "You are signed in",
                    "file": output,
                    "result": json.loads(output.read_text()),
                    "browser": login.browser,
                }
            if step3 == "reopened":  # away for a while, as for a prompt of Google's
                await user.send("Page.navigate", url="about:blank")
                await asyncio.sleep(3)
                assert not serving.done() and not output.exists()
                await user.send("Page.navigate", url=f"http://127.0.0.1:{module.PORT}/")
                await _until(third_step, "step 3 again")
            if step3 == "crashed":  # as it does where memory is short
                devtools = login.browser._socket

                await devtools.send_json({"id": -1, "method": "Page.crash"})

                async def crashed() -> bool:
                    return bool(devtools.closed)

                await _until(crashed, "the crash")
            elif step3 == "skip":
                await user.evaluate("document.getElementById('skip').click()")
            elif step3 != "timeout":
                await fields(2)
                await user.act({"tap": [100, top + 80]})
                await asyncio.sleep(0.3)
                who = "bob@example.com" if step3 == "other" else "ann@example.com"
                await user.act({"text": who})
                await user.act({"tap": [100, top + 120]})
                await asyncio.sleep(0.3)
                await user.act({"text": "pass word"})
                await user.act({"key": "Enter"})
        status = await asyncio.wait_for(serving, PATIENCE_S)
        await shot("5-done")
        return {
            "status": status,
            "seen": seen,
            "page": await text(),
            "file": output,
            "result": json.loads(output.read_text()),
            "note": login.note,
        }
    finally:
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)
        await user.stop()
        await runner.cleanup()
        _stop_heartbeats_of_closed_sockets()
        log.removeHandler(reads_along)
        log.setLevel(level)
        seen["log"] = "\n".join(logged)


@needs_chrome
@pytest.mark.asyncio
async def test_whole_sign_in(tmp_path: Path, socket_enabled: None) -> None:
    """Typing into the app's page reaches Google; its answers reach the file.

    Without any choice on the page the key versions are part of it. The app's own
    request for them is refused; it reads what Find Hub's page is told.
    """
    run = await _sign_in(tmp_path)
    _check(run)
    assert "second_sign_in" not in run["seen"]
    assert "listed" not in run["seen"]
    assert run["seen"]["told_the_page"]
    assert run["seen"]["find_hub_account"] == "ann@example.com"
    assert not run["seen"]["saved_before"]
    assert run["note"] == {"versions": 2}
    assert "The keys for newer trackers are included (versions: 2)." in run["page"]


@needs_chrome
@pytest.mark.asyncio
async def test_second_sign_in_without_a_link(
    tmp_path: Path, socket_enabled: None
) -> None:
    """Google may refuse the link; its own page then asks the user again."""
    run = await _sign_in(tmp_path, with_link=False)
    _check(run)
    assert "second_sign_in" in run["seen"]
    assert "listed" in run["seen"]


@needs_chrome
@pytest.mark.asyncio
async def test_second_sign_in_with_another_account(
    tmp_path: Path, socket_enabled: None
) -> None:
    """The key of another account is never saved next to this one's token."""
    run = await _sign_in(tmp_path, with_link=False, second_account="bob@example.com")
    assert run["status"] == 1
    assert "another Google account" in run["page"]
    assert "kdi" in run["seen"]  # refused on the unlock page, before any key
    _check_log(run)
    assert not run["file"].exists()


def test_accounts_of_the_browser() -> None:
    """Only whole addresses count, wherever Google's list holds them."""
    module = _load()
    row = ["gaia.l.a", 1, "Ann", " Ann@Example.com ", "https://x/a@b.example/p", 1]
    assert module.signed_in_addresses(json.dumps(["gaia.l.a.r", [row]])) == {
        "ann@example.com"
    }
    unreadable = (None, "", "<html>", "[" * 200_000)
    for other in (*unreadable, '["gaia.l.a.r",[]]', '{"a":"ann@example.com"}'):
        assert module.signed_in_addresses(other) == set()


@needs_chrome
@pytest.mark.asyncio
@pytest.mark.parametrize(("step3", "asked"), [("cookie", 1), ("late", 3)])
async def test_key_versions_where_the_session_is_accepted(
    tmp_path: Path, socket_enabled: None, step3: str, asked: int
) -> None:
    """Where Find Hub accepts the session, step 3 needs nothing from the user.

    An answer without keys right after the sign-in is not the last word there.
    """
    run = await _sign_in(tmp_path, step3=step3)
    _check(run)
    assert "find_hub_account" not in run["seen"]
    assert run["seen"]["asked"] == asked


@needs_chrome
@pytest.mark.asyncio
async def test_a_refused_request_of_ours_leaves_the_one_of_the_page(
    tmp_path: Path, socket_enabled: None
) -> None:
    """Google may refuse the app with a 403 and still answer its own page."""
    run = await _sign_in(tmp_path, step3="page only")
    _check(run)
    assert run["seen"]["told_the_page"]


@needs_chrome
@pytest.mark.asyncio
async def test_step_3_goes_on_while_the_page_is_closed(
    tmp_path: Path, socket_enabled: None
) -> None:
    """On a phone, Google's prompt takes the user away from the page for a while."""
    _check(await _sign_in(tmp_path, step3="reopened"))


@needs_chrome
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("step3", "why"),
    [
        ("skip", "the step was skipped."),
        ("refused", "Google answered 403."),
        ("empty", "Google returned none for this sign-in."),
        ("other", "Google holds none that this account's key opens."),
        ("timeout", "the sign-in on Find Hub took too long."),
        ("crashed", "something went wrong."),
    ],
)
async def test_sign_in_is_complete_without_the_key_versions(
    tmp_path: Path, socket_enabled: None, step3: str, why: str
) -> None:
    """Step 3 can be skipped or fail, and costs nothing but its keys."""
    run = await _sign_in(tmp_path, step3=step3)
    _check(run, versions=False)
    assert not run["seen"]["saved_before"]
    assert f"The keys for newer trackers are not included: {why}" in run["page"]


@needs_chrome
@pytest.mark.asyncio
async def test_a_stop_during_step_3_keeps_the_sign_in(
    tmp_path: Path, socket_enabled: None
) -> None:
    """Stopping the app then saves the finished steps and ends the browser."""
    run = await _sign_in(tmp_path, step3="stopped")
    _check(run, versions=False)
    assert not run["seen"]["saved_before"]
    assert run["browser"]._process.returncode is not None


@needs_chrome
@pytest.mark.asyncio
async def test_the_question_for_the_address_survives_a_reload(
    tmp_path: Path, socket_enabled: None
) -> None:
    """Google's page may not name the account; the question stays until answered.

    The ID is stored under the address in lower case, where the integration looks.
    """
    run = await _sign_in(tmp_path, asks_address=True, address="Ann@Example.com")
    _check(run, address="Ann@Example.com")


def test_key_versions_are_what_the_integration_reads() -> None:
    """The app's small reader gives the result of the integration's parser."""
    from custom_components.googlefindmy.KeyBackup import (  # noqa: PLC0415
        cloud_key_decryptor,
        vault_web_api,
    )

    module = _load()
    answer = _vault_answer()
    found = module.key_versions(answer, KEY.hex())
    parsed = vault_web_api.parse_batchexecute(answer)
    assert found == vault_web_api.to_bundle_field(parsed.entries)
    entries = vault_web_api.from_bundle_field(found)
    assert entries is not None
    assert {
        entry.version: cloud_key_decryptor.decrypt_owner_key(KEY, entry.key)
        for entry in entries
    } == OWNER_KEYS
    # The fetch script is a copy as well: same request, same page values.
    for part in ("FAvFKc", "BoqWebFindMyDeviceUi/data/batchexecute", "X-Same-Domain"):
        assert part in module.FETCH_VERSIONS
        assert part in vault_web_api.FETCH_SCRIPT
    assert module.FIND_HUB_URL == vault_web_api.FIND_MY_DEVICE_URL

    # A version locked with another key is of no use and is left out.
    assert module.key_versions(_vault_answer(foreign_key=True), KEY.hex()) == found
    assert module.key_versions(answer, bytes(32).hex()) == {}
    # An answer without keys says so, with Google's reason and no value.
    with pytest.raises(module.NoKeys, match=r"^\[null,null,null,\[16\],text7\]$"):
        module.key_versions(_vault_answer(empty=True), KEY.hex())
    assert module.outline(["secret", 12345, [True, None, 7]]) == (
        "[text6,int,[bool,null,7]]"
    )
    # An answer in another form is named for the log, without anything from it.
    with pytest.raises(LookupError, match=r"^\d+ \['di', 'er'\]$"):
        module.key_versions('3\n[["di",42],["er",null,"secret"]]\n', KEY.hex())
    # Neither is a tag that is not known to be one.
    with pytest.raises(module.OtherAnswer, match=r"^\d+ \['text11', '7', 'di'\]$"):
        module.key_versions('3\n[["SecretToken",42],[7],["di"]]\n', KEY.hex())


@needs_chrome
@pytest.mark.asyncio
@pytest.mark.parametrize("pattern", ["mouse", "touch"])
async def test_pattern_lock(tmp_path: Path, socket_enabled: None, pattern: str) -> None:
    """A screen lock pattern can be drawn with the mouse and with a finger."""
    _check(await _sign_in(tmp_path, pattern=pattern))


@pytest.mark.asyncio
async def test_only_the_person_who_started_is_admitted(socket_enabled: None) -> None:
    """Another administrator cannot look in, and nothing but the proxy can."""
    test_utils = pytest.importorskip("aiohttp.test_utils")
    module = _load()
    login = module.Login(allowed="127.0.0.1")
    app = aiohttp_web.Application()
    app.add_routes(
        [aiohttp_web.get("/", login.index), aiohttp_web.get("/ws", login.viewer)]
    )
    async with test_utils.TestClient(test_utils.TestServer(app)) as client:

        async def status(user: str, path: str = "/") -> int:
            answer = await client.get(path, headers={"X-Remote-User-Id": user})
            told = 'data-failed="in_use"' in await answer.text()
            assert told is (user == "bob")
            return int(answer.status)

        assert await status("ann") == 200
        assert await status("bob") == 403
        assert await status("bob", "/ws") == 403
        assert login.browser.viewer is None
        assert await status("ann") == 200
        assert await status("ann", "/ws") == 400  # let in, but no WebSocket
        login.allowed = module.INGRESS_PROXY
        assert await status("ann") == 403
        assert await status("ann", "/ws") == 403


def test_answers_without_a_usable_key() -> None:
    """Other answers are passed over and described without their values."""
    module = _load()
    key = {str(i): b for i, b in enumerate(KEY)}
    good = json.dumps({"finder_hw": [{"epoch": 3, "key": key}]})
    assert module.newest_key(good) == KEY.hex()
    deep = "[" * 200_000
    for other in (None, "", "[]", "{}", '{"finder_hw":[]}', '{"finder_hw":[{}]}', deep):
        assert module.newest_key(other) is None
    assert module.shape(deep) == "str"
    described = module.shape('{"chromesync":[{"epoch":77,"key":{"0":99}}]}')
    assert described == "{'chromesync': ['epoch', 'key']}"


def _check_log(run: dict[str, Any]) -> None:
    """Nothing of what the user or Google gave is in the log of a whole sign-in."""
    log = run["seen"]["log"].replace("\\", "")  # of quoted text
    assert "Step 1 of 3 is done" in log
    secrets = ["example.com", "pass word", "2468", "oauth2_4", "aas_et", "MergeSession"]
    secrets += [str(run["seen"]["kdi"]), KEY.hex(), "at:1"]
    secrets += ['"31": 31', str(list(KEY))[1:-1]]  # the key in Google's forms
    result = run.get("result", {})
    secrets += [str(v) for k, v in result.items() if k.startswith("android_id_")]
    versions = result.get("owner_key_versions", {}).values()
    for version in versions:
        locked = str(version["key"])
        secrets += [locked, base64.b64encode(bytes.fromhex(locked)).decode()]
    assert [secret for secret in secrets if secret.casefold() in log.casefold()] == []


def _check(
    run: dict[str, Any], *, versions: bool = True, address: str = "ann@example.com"
) -> None:
    _check_log(run)
    assert run["status"] == 0
    assert run["seen"]["email"] == address
    assert run["seen"]["password"] == "pass word"
    assert "You are signed in" in run["page"]
    result = run["result"]
    assert result["username"] == address
    assert result["aas_token"] == f"aas_et/{address}/oauth2_4/once"
    assert result["shared_key"] == KEY.hex()
    assert isinstance(result["android_id_ann@example.com"], int)
    assert sorted(result.get("owner_key_versions", {})) == (
        ["1", "2"] if versions else []
    )
    assert os.stat(run["file"]).st_mode & 0o777 == 0o600
