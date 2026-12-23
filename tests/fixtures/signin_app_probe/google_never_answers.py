# tests/fixtures/signin_app_probe/google_never_answers.py
"""Run a sign-in in which one call of gpsoauth hangs until the app has ended.

Arguments: the path of ``login.py`` and the function that hangs. Prints the last
message to the page and how often the account was checked.
"""

from __future__ import annotations

import asyncio
import importlib.util
import sys
import threading
from typing import Any
from unittest.mock import AsyncMock


def main() -> None:
    """Sign in, and let the call fail when nobody waits for it any more."""
    path, hangs = sys.argv[1:]
    spec = importlib.util.spec_from_file_location("app", path)
    assert spec is not None and spec.loader is not None
    app: Any = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(app)
    ended = threading.Event()

    def hang(*_args: Any) -> None:
        ended.wait()
        raise ValueError("SENTINEL-VALUE")

    app.GPSOAUTH_LIMIT_S = 0.2
    app.exchange_token = lambda *_args: ("aas_et/x", "")
    app.save = lambda *_args: None
    setattr(app, hangs, hang)

    async def sign_in() -> None:
        login = app.Login()
        login.browser = AsyncMock(size=(420, 720))
        login.browser.spawn = lambda work: work.close()
        login.browser.find_hub_key.return_value = "00"
        login._token = AsyncMock(return_value="t")
        login._find_address = AsyncMock(return_value="ann@example.com")
        login._signed_in = AsyncMock(return_value=True)
        login._check_account = AsyncMock()
        login._key_versions = AsyncMock(return_value={})
        login.opened.set()
        print((await app._finish(login))[1], login._check_account.await_count)

    # A process of its own, so there is no event loop of the tests to use.
    with asyncio.Runner() as runner:
        runner.run(sign_in())
    ended.set()
    for thread in threading.enumerate():
        if thread is not threading.current_thread():
            assert thread.daemon, "Python would wait for it, and the app not end"
            thread.join(5)


if __name__ == "__main__":
    main()
