# tests/test_login_app_frozen_page.py
"""The sign-in app while Google's page hangs, for example in a script of its own.

The app used to wait for that page before it read the user's page again, and lost
the connection to it. The tests with a real page need Chromium or Chrome and are
skipped without one.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock
from urllib.parse import quote

import pytest

from tests.test_login_app_browser import CHROME, PATIENCE_S, _free_port, needs_chrome
from tests.test_login_app_guarantees import _client, _hears
from tests.test_login_app_review_1571 import PICTURE, _comes_true, _users
from tests.test_login_app_stop import _load

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytest.importorskip("aiohttp.web")

ANN = "ann@example.com"
AT = [50, 60]


class _HangingPage:
    """Takes inputs like Google's page and hangs at those of one kind."""

    def __init__(self, login: Any, hangs_at: str) -> None:
        self.taken: list[dict[str, Any]] = []
        self.goes_on = asyncio.Event()
        self._hangs_at = hangs_at
        login.browser.act = self._act
        login.browser.fit = AsyncMock()

    async def _act(self, event: dict[str, Any]) -> None:
        self.taken.append(event)
        if self._hangs_at in event:
            await self.goes_on.wait()

    async def has_taken(self, count: int) -> bool:
        async def check() -> bool:
            return len(self.taken) >= count

        return await _comes_true(check)


@asynccontextmanager
async def _connected(login: Any) -> AsyncIterator[tuple[Any, Any]]:
    """Open the user's page in step 1; yield the server's client and the page."""
    login.opened.set()
    await login.report(step=1)
    async with _client(login) as client:
        page = await client.ws_connect("/ws")
        try:
            assert await _hears(page) == {"step": 1}
            yield client, page
        finally:
            await page.close()


def _login(monkeypatch: pytest.MonkeyPatch) -> Any:
    module = _load()
    monkeypatch.setattr(module, "SILENT_LIMIT_S", 0.05)
    return module.Login(allowed="127.0.0.1")


@pytest.mark.asyncio
async def test_the_app_hears_the_user_while_the_page_hangs(
    monkeypatch: pytest.MonkeyPatch, socket_enabled: None
) -> None:
    """What is meant for the app itself does not wait for Google's page."""
    login = _login(monkeypatch)
    google = _HangingPage(login, "tap")
    async with _connected(login) as (_, page):
        await page.send_json({"tap": AT})
        assert await google.has_taken(1)
        await page.send_json({"skip": True})  # not in this step
        await page.send_json({"address": "ann"})
        told = [await _hears(page) for _ in range(2)]
        assert {"not_an_address": True} in told
        assert {"silent": True} in told
        assert not login.skipped.is_set()
        await page.send_json({"address": ANN})
        assert await asyncio.wait_for(login.address, PATIENCE_S) == ANN
        login.status = {"step": 3}
        await page.send_json({"skip": True})
        await asyncio.wait_for(login.skipped.wait(), PATIENCE_S)
        assert not google.goes_on.is_set()


@pytest.mark.asyncio
async def test_a_page_opened_meanwhile_hears_it_as_well(
    monkeypatch: pytest.MonkeyPatch, socket_enabled: None
) -> None:
    """And no page hears it once Google's goes on."""
    login = _login(monkeypatch)
    google = _HangingPage(login, "tap")
    async with _connected(login) as (client, page):
        await page.send_json({"tap": AT})
        assert await _hears(page) == {"silent": True}
        newer = await client.ws_connect("/ws")
        assert await _hears(newer) == {"step": 1, "silent": True}
        google.goes_on.set()
        assert await _hears(newer) == {"silent": False}
        newest = await client.ws_connect("/ws")
        assert await _hears(newest) == {"step": 1}
        await newer.close()
        await newest.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("first", "meanwhile", "taken"),
    [
        # A dropped tap takes along what is typed up to the next one.
        ({"tap": AT}, [{"tap": AT}, {"text": "a"}, {"key": "Enter"}], []),
        ({"text": "a"}, [{"text": "b"}, {"tap": AT}, {"text": "c"}], [{"text": "b"}]),
        # The field of what is only typed is still the one it was typed for.
        (
            {"text": "a"},
            [{"text": "b"}, {"key": "Enter"}],
            [{"text": "b"}, {"key": "Enter"}, {"text": "late"}],
        ),
        (
            {"tap": AT},
            [{"scroll": [*AT, 9]}, {"text": "a"}],
            [{"text": "a"}, {"text": "late"}],
        ),
        # A drag is dropped as a whole or not at all, and the button goes up.
        ({"tap": AT}, [{"press": AT}, {"move": AT}], []),
        ({"press": AT}, [{"press": AT}, {"move": AT}], [{"move": AT}, {"release": AT}]),
        (
            {"press": AT},
            [{"move": AT}, {"scroll": [*AT, 9]}, {"release": AT}, {"move": AT}],
            [{"move": AT}, {"release": AT}, {"text": "late"}],
        ),
    ],
)
async def test_inputs_for_a_picture_that_is_gone_are_dropped(
    monkeypatch: pytest.MonkeyPatch,
    socket_enabled: None,
    first: dict[str, Any],
    meanwhile: list[dict[str, Any]],
    taken: list[dict[str, Any]],
) -> None:
    """They would land on another page, or the text in another field."""
    login = _login(monkeypatch)
    google = _HangingPage(login, next(iter(first)))
    async with _connected(login) as (_, page):
        await page.send_json(first)
        assert await _hears(page) == {"silent": True}
        for event in [*meanwhile, {"size": [390, 600, 2]}, {"address": ANN}]:
            await page.send_json(event)
        await asyncio.wait_for(login.address, PATIENCE_S)  # so all of them have arrived
        google.goes_on.set()
        assert await _hears(page) == {"silent": False}
        # The rest of what was begun, and then something new.
        new = [{"scroll": [*AT, 1]}, {"tap": AT}, {"text": "new"}]
        for event in [{"release": AT}, {"text": "late"}, *new]:
            await page.send_json(event)
        assert await google.has_taken(len(taken) + 4)
        assert google.taken == [first, *taken, *new]
        login.browser.fit.assert_awaited_once_with(390, 600)  # a size is no input


@pytest.mark.asyncio
async def test_a_dropped_tap_counts_until_the_next_one(
    monkeypatch: pytest.MonkeyPatch, socket_enabled: None
) -> None:
    """Also when the page hangs a second time in between."""
    login = _login(monkeypatch)
    google = _HangingPage(login, "scroll")
    scroll = {"scroll": [*AT, 9]}
    async with _connected(login) as (_, page):
        for event in ({"tap": AT}, {"text": "a"}):
            await page.send_json(scroll)
            assert await _hears(page) == {"silent": True}
            await page.send_json(event)
            await page.send_json({"address": "ann"})
            assert await _hears(page) == {"not_an_address": True}
            google.goes_on.set()  # the event has arrived
            assert await _hears(page) == {"silent": False}
            google.goes_on.clear()
        for event in ({"text": "b"}, {"tap": AT}, {"text": "c"}):
            await page.send_json(event)
        assert await google.has_taken(4)
        assert google.taken == [scroll, scroll, {"tap": AT}, {"text": "c"}]


@pytest.mark.asyncio
async def test_a_slow_page_loses_nothing(
    monkeypatch: pytest.MonkeyPatch, socket_enabled: None
) -> None:
    """Inputs may have to wait: only a page that hangs has a picture that is gone."""
    module = _load()
    # Never reached: a slow computer must not make the page look like a hanging one.
    monkeypatch.setattr(module, "SILENT_LIMIT_S", 2 * PATIENCE_S)
    login = module.Login(allowed="127.0.0.1")
    google = _HangingPage(login, "scroll")
    inputs = [{"scroll": [*AT, 9]}, {"tap": AT}, {"text": "a"}, {"key": "Enter"}]
    async with _connected(login) as (_, page):
        for event in [*inputs, {"address": ANN}]:
            await page.send_json(event)
        await asyncio.wait_for(login.address, PATIENCE_S)  # so all of them have arrived
        google.goes_on.set()  # before the user is told
        assert await google.has_taken(len(inputs))
        assert google.taken == inputs


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("event", "sent"),
    [
        ({"text": "a"}, ["keyDown", "1"]),
        # Without the second half the button would stay down.
        ({"tap": AT}, ["mousePressed", "mouseReleased"]),
    ],
)
async def test_an_input_is_over_when_the_page_answers_again(
    event: dict[str, Any], sent: list[str]
) -> None:
    """One answer that takes too long is none yet; the page may still hang."""
    login = _load().Login()
    login.status = {"step": 1}
    login.browser.send = AsyncMock(side_effect=[TimeoutError(), {}])
    await login._hand_over(event)
    assert [
        call.kwargs.get("type") or call.kwargs["expression"]
        for call in login.browser.send.await_args_list
    ] == sent


@pytest.mark.asyncio
async def test_a_size_is_set_anew_after_a_hanging_page() -> None:
    """Given up halfway, it would leave the pictures stopped."""
    login = _load().Login()
    login.opened.set()
    login.status = {"step": 1}
    login.browser.fit = AsyncMock(side_effect=[TimeoutError(), None])
    await login._hand_over({"size": [390, 600, 2]})
    assert [call.args for call in login.browser.fit.await_args_list] == [
        (390, 600),
        (390, 600),
    ]


@pytest.mark.asyncio
async def test_an_unusable_input_does_not_stop_the_next(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    socket_enabled: None,
) -> None:
    """The log names the kind of the error only: its text could quote the input."""
    login = _login(monkeypatch)
    act = login.browser.act = AsyncMock(side_effect=[ValueError("secret"), None])
    with caplog.at_level(logging.INFO, logger="login"):
        async with _connected(login) as (_, page):
            await page.send_json({"text": "secret"})
            await page.send_json({"text": "b"})

            async def both() -> bool:
                return bool(act.await_count == 2)

            assert await _comes_true(both)
    assert [r.getMessage() for r in caplog.records if r.name == "login"] == [
        "An input was not passed on: ValueError"
    ]


@pytest.mark.asyncio
async def test_nothing_goes_on_after_the_browser_is_stopped(
    monkeypatch: pytest.MonkeyPatch, socket_enabled: None
) -> None:
    """Also while Google's page hangs."""
    login = _login(monkeypatch)
    google = _HangingPage(login, "tap")
    async with _connected(login) as (_, page):
        await page.send_json({"tap": AT})
        assert await google.has_taken(1)
        await login.browser.stop()
        assert login._passing_on.cancelled()
        assert not login.browser._tasks


@needs_chrome
@pytest.mark.asyncio
async def test_a_real_page_that_hangs(
    monkeypatch: pytest.MonkeyPatch, socket_enabled: None
) -> None:
    """A script keeps the page busy for longer than the connection may be silent."""
    module = _load()
    monkeypatch.setattr(module, "SILENT_LIMIT_S", 1)
    monkeypatch.setattr(module, "CHROMIUM", CHROME)
    # Pings as in the app, only faster: unread for 3 s, the connection is lost.
    response = module.web.WebSocketResponse
    monkeypatch.setattr(
        module.web, "WebSocketResponse", lambda heartbeat: response(heartbeat=2)
    )
    login = module.Login(allowed="127.0.0.1")
    login.browser = module.Browser(devtools_port=_free_port())
    html = (
        "<body style='margin:0;height:100vh'><script>window.taps=0;"
        "onmousedown=()=>{if(!taps++){const e=Date.now()+5000;while(Date.now()<e);}}"
        "</script>"
    )
    heard: asyncio.Queue[Any] = asyncio.Queue()

    async def read(page: Any) -> None:
        """Read all the time, as a browser does; that also answers the pings."""
        async for message in page:
            heard.put_nowait(message.json())

    async def hears(silent: bool) -> None:
        async with asyncio.timeout(PATIENCE_S):
            while (await heard.get()).get("silent") != silent:
                pass

    async def drawn() -> bool:
        """Before that, a tap can meet nothing."""
        script = "new Promise(done => requestAnimationFrame(() => done(window.taps)))"
        return bool(await login.browser.evaluate(script) == 0)

    async def tapped() -> bool:
        return bool(await login.browser.evaluate("taps") == 2)

    async with _client(login) as client:
        page = await client.ws_connect("/ws")
        reading = asyncio.ensure_future(read(page))
        try:
            await login.browser.start("en")
            await login.browser.open("data:text/html," + quote(html))
            assert await _comes_true(drawn)
            await login.report(step=1)
            await page.send_json({"tap": AT})
            await hears(True)
            await page.send_json({"tap": AT})
            await page.send_json({"address": ANN})
            # Sooner than the page goes on, which takes 5 s.
            assert await asyncio.wait_for(login.address, 3) == ANN
            await hears(False)
            assert await login.browser.evaluate("taps") == 1
            await page.send_json({"tap": AT})
            assert await _comes_true(tapped)
            assert not reading.done(), "the connection was lost"
        finally:
            await page.close()
            await asyncio.gather(reading, return_exceptions=True)


@needs_chrome
@pytest.mark.asyncio
async def test_the_user_reads_that_the_page_hangs(socket_enabled: None) -> None:
    """Next to whatever the page shows, and never after the end."""
    module = _load()
    login = module.Login(allowed="127.0.0.1")
    login.browser.fit = AsyncMock()
    await login.report(step=1)
    async with _users(module, login, 1) as (url, (user,)):
        await user.send("Page.navigate", url=url)
        await asyncio.wait_for(login.opened.wait(), PATIENCE_S)

        async def shows(script: str) -> bool:
            async def check() -> bool:
                return bool(await user.evaluate(script))

            return await _comes_true(check)

        text = "$('silent').textContent.includes('not responding')"
        height = "$('silent').offsetHeight"
        await login.browser.tell(image=PICTURE)
        assert await shows("!view.hidden && note.hidden")
        assert await user.evaluate(f"{height} === 0")
        before = await user.evaluate("main.clientHeight")
        await login.browser.tell(silent=True)
        assert await shows(f"{text} && {height} > 20")
        # Not cut off, and Google's page keeps its size.
        assert await user.evaluate("$('silent').scrollWidth <= innerWidth")
        assert await user.evaluate("main.clientHeight") == before
        # The question for the address stays, and so does the hint.
        await login.report(step=1, ask_address=True)
        assert await shows(f"!!note.querySelector('input') && {text}")
        await login.browser.tell(silent=False)
        assert await shows(f"!{text} && {height} === 0")
        # A lost connection takes it away; a new one brings it back if need be.
        await login.browser.tell(silent=True)
        assert await shows(text)
        await login.browser.viewer.close()
        assert await shows(f"!{text} && socket.readyState === 1")
        await login.browser.tell(silent=True)
        assert await shows(text)
        await login.browser.tell(done=True)
        await login.browser.tell(silent=True)
        await login.browser.tell(passkey=True)  # so all of them have arrived
        assert await shows("$('step').textContent.startsWith('No passkeys')")
        assert await user.evaluate(f"!{text}")
