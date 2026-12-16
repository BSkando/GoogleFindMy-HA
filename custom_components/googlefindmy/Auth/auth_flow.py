# custom_components/googlefindmy/Auth/auth_flow.py
#
#  GoogleFindMyTools - A set of tools to interact with the Google Find My API
#  Copyright © 2024 Leon Böttger. All rights reserved.
#

from __future__ import annotations

import argparse
import contextlib
import os
import re
import sys
import time
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any, Final, cast

from custom_components.googlefindmy.browser_deps import missing_browser_dependency

try:
    from selenium.common.exceptions import (
        InvalidSessionIdException,
        NoSuchWindowException,
        TimeoutException,
        WebDriverException,
    )
    from selenium.webdriver.support.ui import WebDriverWait
except ImportError as _err:  # pragma: no cover - needs a selenium-less environment
    raise missing_browser_dependency(_err) from _err

from custom_components.googlefindmy.chrome_driver import (
    PAGE_LOAD_WAIT_S,
    LoginLoadReport,
    create_driver,
    safe_quit_driver,
    wait_for_page_load,
)

if TYPE_CHECKING:  # pragma: no cover - import-time typing block
    from collections.abc import Callable

    from selenium.webdriver.remote.webdriver import WebDriver

# Opt-in for consoles that carry a user but report no tty (IDE run windows).
_ENV_ASSUME_INTERACTIVE = "GOOGLEFINDMY_ASSUME_INTERACTIVE"

# How long the flow waits for the login to produce the ``oauth_token`` cookie.
# Named so the timeout message can quote it without the two drifting apart.
# Five minutes for the user, plus the time the page may need to load: the
# navigation returns at once, so loading runs inside this wait.
_LOGIN_WAIT_SECONDS = 300 + PAGE_LOAD_WAIT_S

# True while ``restart_on_closed_window`` runs a step again after its window was
# closed. The desktop gate reads it: the user already confirmed this sign-in
# once, and the line printed before the restart promises a new window, not a
# question. A context variable rather than a parameter, because the restart
# loop knows it is reopening and the gate is two calls further down, inside the
# step it runs (review F1, PR #1482).
_REOPENING: ContextVar[bool] = ContextVar("googlefindmy_login_reopening", default=False)


class LoginAborted(Exception):
    """The login ended without a token, and nothing went wrong.

    Closing the browser window and letting the wait run out are *decisions*, not
    failures: the user either changed their mind or could not complete the form.
    Both used to surface as a selenium traceback from the bottom of the wait
    (``InvalidSessionIdException: session deleted as the browser has closed the
    connection``), which reads like a defect in the tool and buries the one line
    that matters. This type carries that "no token, no defect" verdict up to the
    CLI boundary, which turns it into a message and an exit code.

    It is deliberately *not* a ``RuntimeError``: ``main.py`` inspects
    ``RuntimeError`` to decide whether a missing browser package is to blame,
    and an abort has nothing to do with the driver install.
    """


class LoginWindowClosed(LoginAborted):
    """The user closed the sign-in window before the step had its result.

    Kept apart from the other aborts (an expired wait) because it is the one a
    caller may answer by opening the window again: closing it is often an
    accident, and the step it belongs to has produced nothing yet. A crash never
    arrives as this type; ``_describe_lost_session`` sends it down the traceback
    path first.
    """


def restart_on_closed_window[T](
    run: Callable[[], T],
    *,
    step: int,
    total: int,
    max_restarts: int = 2,
) -> T:
    """Run *run*; when its window is closed, say so and run it again.

    At most ``max_restarts`` times. The loss after that propagates unchanged, so
    the caller reports it with today's cancellation message and status. Only
    ``LoginWindowClosed`` restarts: a crash, an expired wait or a window the
    program closed itself never reach this handler as that type.
    """
    restarts = 0
    while True:
        reopening = _REOPENING.set(restarts > 0)
        try:
            return run()
        except LoginWindowClosed:
            if restarts >= max_restarts:
                raise
            restarts += 1
            print(
                f"[AuthFlow] The sign-in window {step} of {total} was closed before "
                f"it finished; opening it again ({restarts} of {max_restarts}). "
                "Press Ctrl+C here to cancel.",
                flush=True,
            )
        finally:
            _REOPENING.reset(reopening)


# Evidence that the browser *died* rather than being closed. Chromedriver
# announces a crash through the same channels as a closed window -- an
# ``InvalidSessionIdException``, or a ``WebDriverException`` whose message
# mentions a lost DevTools connection -- so these phrases are what tells the two
# apart, and they outrank every abort signal below. Reporting a crash as "you
# cancelled" would exit 130 with a reassuring sentence and discard the traceback
# of a real defect, which is the opposite of what this classifier is for.
_CRASH_MARKERS = (
    "session deleted because of page crash",
    "chrome not reachable",
    "tab crashed",
    "cannot connect to chrome at",
    "devtoolsactiveport file doesn't exist",
)

# Evidence that the *window* is gone: each phrase either names the window or
# says the browser itself closed the connection. A bare "disconnected: not
# connected to DevTools" is deliberately absent -- it is the generic symptom of
# any lost connection, a crash included, so on its own it proves nothing about
# who ended the session.
_WINDOW_GONE_MARKERS = (
    "no such window",
    "target window already closed",
    "web view not found",
    "session deleted as the browser has closed the connection",
)


def in_container_login() -> bool:
    """Return True inside the docker-login container.

    The entrypoint sets ``GOOGLEFINDMY_CONTAINER_LOGIN=1`` there. Chrome then
    runs in the container and is driven through the noVNC viewer, so the
    terminal has to say where to look; Home Assistant never sets the variable.
    """
    return os.environ.get("GOOGLEFINDMY_CONTAINER_LOGIN") == "1"


def container_sign_in_notice(
    *, heading: str, last_step: str, notes: tuple[str, ...] = ()
) -> str:
    """Return the block that sends the user to the noVNC viewer.

    One text for both sign-ins, so the viewer address and its password stand
    directly above every wait, not only above the first one: a sign-in 2 of 2
    that resumes from an incomplete file has no sign-in 1 of 2 before it, and
    otherwise prints nothing while it waits up to seven minutes (host run
    2026-11-27, F-H4), and even after sign-in 1 of 2 the password line had
    scrolled 22 to 94 lines up by then (F-H5).
    """
    url = os.environ.get("GOOGLEFINDMY_NOVNC_URL") or "http://localhost:7900"
    # The entrypoint mints a per-run password and exports it here for a
    # LAN-hardened bind; on the loopback default it stays unset and the
    # base image's fixed "secret" is what the viewer actually accepts.
    password = os.environ.get("GOOGLEFINDMY_NOVNC_PASSWORD", "secret")
    lines = [
        "==================================================",
        heading,
        f"  1. Open {url} in your browser (password: {password}).",
        "  2. Chrome opens by itself in that view within a few seconds.",
        f"  3. {last_step}",
        *notes,
        "--------------------------------------------------",
        "If a character will not type (the '@' of your address is",
        "the usual one), paste it instead: open the panel on the left",
        "edge of the viewer, put the text in the Clipboard box, then",
        "press Ctrl+V in the browser field.",
        "==================================================",
    ]
    return "\n".join(f"[AuthFlow] {line}" for line in lines)


def _describe_lost_session(err: WebDriverException) -> str | None:
    """Return an abort reason when *err* means "the browser window is gone".

    Selenium reports that event under more than one type and, for the generic
    ``WebDriverException``, only in the message -- so the message is read first,
    and a crash marker ends the classification immediately. Only then do the
    window-gone phrases and the two typed cases (``NoSuchWindowException``,
    ``InvalidSessionIdException``) count as a cancellation: both types also fire
    when Chrome dies on its own, and the crash check above is what keeps such a
    failure on the traceback path instead of turning it into a friendly
    "you cancelled" line. A ``TimeoutException`` is excluded before any of that
    -- see the first branch.
    """
    if isinstance(err, TimeoutException):
        # A timeout alone proves nothing about the window. Chromedriver also
        # reports a window closed during a navigation this way, but a crashed
        # tab gives the same message; `lost_session_reason` asks the browser.
        # Reading a stray window phrase out of a *timeout* message would
        # turn a stalled driver into a "you cancelled" line and exit 130 --
        # at the navigation, at the poll and at the cookie read alike, not just
        # at the wait. (The e-mail extraction is not on that list: it swallows
        # its own failures and returns None.)
        return None
    message = (getattr(err, "msg", None) or str(err) or "").lower()
    if any(marker in message for marker in _CRASH_MARKERS):
        return None
    if any(marker in message for marker in _WINDOW_GONE_MARKERS):
        return "the browser window was closed"
    if isinstance(err, (NoSuchWindowException, InvalidSessionIdException)):
        return "the browser window was closed"
    return None


# Sign-in 2 of 2 (`KeyBackup/shared_key_flow.py`) asks the same question about
# its own window; one classifier keeps a crash on the traceback path there too.
describe_lost_session = _describe_lost_session


# Chromedriver still lists a closed window for a moment: up to 0.7 s in 40
# closes, measured 2026-12-10. The margin is for a slow host; a timed-out command
# with the window still open waits this long before it counts as a failure.
_WINDOW_LIST_SETTLE_S: Final = 2.0
_WINDOW_LIST_POLL_S: Final = 0.1
# Seams for the clock, so tests run without waiting.
_monotonic = time.monotonic
_sleep = time.sleep


def lost_session_reason(err: WebDriverException, driver: WebDriver) -> str | None:
    """Return an abort reason like ``describe_lost_session``, timeouts included.

    A window closed while a page navigates mostly arrives as a
    ``TimeoutException`` ("aborted by navigation", "target frame detached"),
    and a crashed tab sends the same text. The open windows tell them apart:
    none left, or a session that is gone, means closed; a crashed tab and a
    stalled page stay listed. The list can lag behind the close, so it is asked
    for up to ``_WINDOW_LIST_SETTLE_S``. Any other answer proves nothing, so
    the timeout stays a driver failure.

    Pass only a command that timed out, never an expired wait: the user may
    close the window right after the deadline, and that is no reason to reopen
    it. Limits: a crashed tab that is closed while this asks, and a browser
    process killed as a whole, count as closed.
    """
    reason = _describe_lost_session(err)
    if reason is not None or not isinstance(err, TimeoutException):
        return reason
    deadline = _monotonic() + _WINDOW_LIST_SETTLE_S
    try:
        while driver.window_handles:
            if _monotonic() >= deadline:
                return None
            _sleep(_WINDOW_LIST_POLL_S)
    except WebDriverException as probe:
        return _describe_lost_session(probe)
    except Exception:  # noqa: BLE001 - e.g. urllib3, when the driver is gone
        return None
    return "the browser window was closed"


def _parse_cli_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse command-line arguments for the standalone auth flow helper."""

    parser = argparse.ArgumentParser(
        description="Run the Google account OAuth login flow via Chrome."
    )
    parser.add_argument(
        "--chrome-path",
        default=None,
        help="Path to the Chrome/Chromium binary (overrides auto-detection).",
    )
    parser.add_argument(
        "--chrome-version",
        type=int,
        default=None,
        help=(
            "Chrome major version to pin (e.g. 149). Overrides auto-detection; "
            "useful when the stable channel is ahead of your installed Chrome."
        ),
    )
    return parser.parse_args(argv)


def _stdin_is_attended() -> bool:
    """Return True when a human can answer a prompt on standard input.

    ``isatty`` is the signal, with one escape hatch: an IDE console (PyCharm,
    VS Code) proxies stdin through a pipe and reports ``isatty() == False``
    while a user is very much sitting in front of it, and the desktop prompt
    right below explicitly addresses PyCharm users. Setting
    ``GOOGLEFINDMY_ASSUME_INTERACTIVE=1`` asserts "there is someone here" for
    exactly that case; it is a deliberate opt-in, so an unattended process does
    not get the same treatment by accident.

    ``sys.stdin`` can be ``None`` (pythonw, some embeddings) and ``isatty`` can
    raise on a closed stream, so both are treated as "nobody there".
    """
    if os.environ.get(_ENV_ASSUME_INTERACTIVE) == "1":
        return True
    stream = sys.stdin
    if stream is None:
        return False
    try:
        return bool(stream.isatty())
    except (AttributeError, OSError, ValueError):
        return False


def _announce_and_gate(*, headless: bool) -> None:
    """Tell the user what is about to happen, and let them stop it.

    Split out of ``request_oauth_account_token_flow`` so that function is left
    with the browser work alone: everything here happens *before* a driver
    exists, and none of it can fail in a way the caller has to clean up. It
    raises ``RuntimeError`` when there is nobody to drive the desktop login.
    """
    # ``headless`` is the interactivity signal: an automated caller passes True,
    # an attended terminal session passes False. The historical test
    # ``"homeassistant" in sys.modules`` is NOT usable for this and was removed:
    # it is true in *every* standalone CLI run, either because Home Assistant is
    # installed and pulled in by the import graph, or because main.py injects
    # ``homeassistant.*`` stubs into sys.modules itself when it is not. The CLI
    # therefore fabricated exactly the signal the heuristic read, which silently
    # disabled the desktop gate below and let an unattended process open a
    # browser (measured 2026-07-28). Note that the integration itself never calls
    # this function: the only production caller is main.py (the standalone CLI).
    #
    # Inside the docker-login container Chrome runs *in the container* and is
    # driven through the noVNC viewer, not on the user's own desktop. The
    # entrypoint sets GOOGLEFINDMY_CONTAINER_LOGIN=1 there, so without this signal
    # the user would be told to "install Chrome on your system" -- wrong for the
    # container, where they must open the noVNC URL.
    is_container = in_container_login()

    if not headless:
        if is_container:
            print(
                container_sign_in_notice(
                    heading="Action required to sign in to Google:",
                    last_step="Sign in to Google there, then come back to this "
                    "terminal.",
                )
            )
            # No stdin gate in the container: Chrome runs *inside* the container
            # and the user drives it through noVNC. Blocking on input() here
            # would leave that viewer showing an empty desktop until someone
            # pressed Enter in a terminal they may not even be looking at, and
            # the pre-start prompt used to arrive before the display was ready.
            # The terminal still has to stay attached, because main.py asks for
            # the account e-mail on stdin when auto-detection fails.
        elif _REOPENING.get():
            # The window is opened again after the user closed it. They saw
            # these instructions and pressed Enter for this sign-in already;
            # asking again would leave the promised window unopened until they
            # notice the prompt.
            return
        else:
            print("""[AuthFlow] This script will now open Google Chrome on your device to login to your Google account.
> Please make sure that Chrome is installed on your system.
> For macOS users only: Make that you allow Python (or PyCharm) to control Chrome if prompted.
        """)

            # Press enter to continue: on the desktop path Chrome takes over the
            # user's own screen, so they get to decide when that happens. No
            # terminal means nobody is there to decide, and launching a browser
            # (plus its process cleanup) unattended is what let a test subprocess
            # reach the Chrome flow at all. Abort before create_driver().
            #
            # The check is ``isatty``, not "does the read fail": a pipe supplies
            # bytes without a human, and consuming a line here would eat the
            # account e-mail that main.py reads from the same stdin afterwards.
            # A non-tty is therefore refused rather than read. The desktop login
            # cannot be scripted anyway -- signing in to Google happens by hand in
            # the browser window -- so nothing usable is lost.
            if not _stdin_is_attended():
                msg = (
                    "[AuthFlow] The interactive Chrome login needs an attended "
                    "terminal (stdin is not a terminal). Run it from a terminal; "
                    f"set {_ENV_ASSUME_INTERACTIVE}=1 if you are sitting at an "
                    "IDE console that proxies stdin; use the docker-login "
                    "container (GOOGLEFINDMY_CONTAINER_LOGIN=1); or call the "
                    "flow with headless=True."
                )
                raise RuntimeError(msg)
            try:
                input("[AuthFlow] Press Enter to continue...")
            except EOFError as err:
                # The terminal was closed between the check and the read.
                msg = (
                    "[AuthFlow] Standard input closed while waiting for "
                    "confirmation; not starting Chrome."
                )
                raise RuntimeError(msg) from err


def request_oauth_account_token_flow(
    headless: bool = False,
    *,
    chrome_path: str | None = None,
    chrome_version: int | None = None,
) -> tuple[str, str | None]:
    """Open Chrome for Google login and return ``(oauth_token, email)``.

    The *email* is extracted from the Chrome session after login if possible.
    It may be ``None`` when the DOM selectors fail (e.g. Google changes their
    page layout) — callers should fall back to prompting the user.

    Raises:
        LoginAborted: The user ended the login without a token, by closing the
            window or by letting the wait expire. A finished run, not a defect.
        WebDriverException: The driver failed — it crashed, stalled, or timed
            out on a command. Raised with its own type and traceback, because
            the CLI turns only ``LoginAborted`` into a cancellation status.
        BrowserPackagesUnusable: Selenium or Chrome is absent or broken. The CLI
            branches on this type to print an install hint.
        RuntimeError: The terminal is unattended, stdin closed while the gate
            waited, the driver could not be started, or the wait completed with
            a missing or malformed cookie.
        OSError: The driver could not be replaced on disk — ``PermissionError``
            from a locked ChromeDriver binary reaches the caller unchanged.
    """
    # Everything the user sees before the browser exists -- the instruction
    # block, and the gate that lets them decline -- lives in one place.
    _announce_and_gate(headless=headless)

    # Automatically install and set up the Chrome driver
    if not headless:
        print("[AuthFlow] Installing ChromeDriver...")

    load = LoginLoadReport.begin("sign-in 1 of 2", quiet=headless)
    driver: WebDriver = create_driver(
        chrome_path=chrome_path, chrome_version=chrome_version, headless=headless
    )

    try:
        load.report("browser started")
        # Open the browser and navigate to the URL
        driver.get("https://accounts.google.com/EmbeddedSetup")

        # Wait until the "oauth_token" cookie is set.
        #
        # Two of the ways this wait can end without a token are decisions, not
        # defects: the user closes the window, or they never finish the form.
        # Those two are translated into LoginAborted here, at the only place
        # that knows what the wait was for, so the CLI can say one sentence
        # instead of printing a selenium stack that points at a lambda. A third
        # way is a defect and stays one: the driver failing a poll command.
        if not headless:
            print("[AuthFlow] Waiting for 'oauth_token' cookie to be set...")
        # The expiring deadline and a driver that times out on a poll command
        # raise the *same* selenium type, so the handler below cannot separate
        # them by type. ``until`` lets a predicate's exception propagate
        # unchanged (unless it is one of its ``ignored_exceptions``, which by
        # default is only ``NoSuchElementException``) and constructs a *new*
        # exception of its own when the deadline expires -- which makes
        # identity an exact test rather than a heuristic.
        poll_failure: TimeoutException | None = None

        def _oauth_token_is_set(d: WebDriver) -> bool:
            nonlocal poll_failure
            try:
                return d.get_cookie("oauth_token") is not None
            except TimeoutException as exc:
                poll_failure = exc
                raise

        try:
            WebDriverWait(driver, _LOGIN_WAIT_SECONDS).until(_oauth_token_is_set)
        except TimeoutException as err:
            if err is poll_failure:
                # The driver timed out on a command, and the user's deadline
                # has not necessarily passed. Keep the type, the message and
                # the traceback rather than reporting a cancellation that did
                # not happen.
                raise
            msg = (
                "[AuthFlow] No login completed within "
                f"{_LOGIN_WAIT_SECONDS // 60} minutes, so no account token was "
                "received. Nothing was saved; start the login again when you "
                "are ready."
            )
            raise LoginAborted(msg) from err
        # Get the value of the "oauth_token" cookie
        cookie = driver.get_cookie("oauth_token")
        if cookie is None:
            msg = "OAuth token cookie missing despite wait completion"
            raise RuntimeError(msg)

        oauth_token_cookie: dict[str, Any] = cast(dict[str, Any], cookie)
        oauth_token_value = oauth_token_cookie.get("value")
        if not isinstance(oauth_token_value, str):
            msg = "OAuth token cookie value is missing or not a string"
            raise RuntimeError(msg)

        # Try to extract the logged-in email from the page before closing.
        email: str | None = _email_from_finished_page(driver, quiet=headless)

        # Print the value of the "oauth_token" cookie
        if not headless:
            print("[AuthFlow] Retrieved Account Token successfully.")
            if email:
                print(f"[AuthFlow] Detected account: {mask_account(email)}")
            # The program closes this window itself in the ``finally`` below.
            # Say so first: a window that vanishes without a word looks like a
            # failure, and the user might close the next one in reaction.
            print(
                "[AuthFlow] Sign-in 1 of 2 finished; this window closes now. "
                "Sign-in 2 of 2 opens shortly unless the key is already stored.",
                flush=True,
            )

        return oauth_token_value, email

    except WebDriverException as err:
        # Closing the window kills the session, and every command issued after
        # that point reports it -- the navigation, the wait, the cookie read.
        # (Not the page wait and the e-mail extraction after the cookie: those
        # failures are swallowed, the token is already here.)
        # Catching it around the whole interaction rather
        # than around the wait alone means the user gets the same one-line
        # verdict wherever they happened to close it.
        reason = lost_session_reason(err, driver)
        if reason is None:
            # Not an abort. Let the real failure keep its own type and message
            # rather than dressing a driver defect up as a cancellation.
            raise
        msg = (
            f"[AuthFlow] Login cancelled: {reason} before Google issued an "
            "account token. Nothing was saved; start the login again to retry."
        )
        raise LoginWindowClosed(msg) from err

    finally:
        load.report("at the end")
        # Close the browser (safe_quit handles WinError 6 on Windows)
        safe_quit_driver(driver)


# One address: a local part of RFC 5322 atext and dots, one "@", a domain of at
# least two labels; letters outside ASCII count, as in internationalised
# addresses. Cookie values never hold spaces (RFC 6265, cookie-octet) but may
# hold an "@" followed by "&", "=" or "/", which no domain label contains, so the
# whole value has to fit, not just its "@" count.
_ACCOUNT_SHAPE = re.compile(r"[\w.!#$%&'*+/=?^`{|}~-]+@[\w-]+(?:\.[\w-]+)+")


def is_account_address(value: str | None) -> bool:
    """Return whether ``value`` has the shape of one account address."""

    return value is not None and _ACCOUNT_SHAPE.fullmatch(value.strip()) is not None


def mask_account(account: str | None) -> str:
    """Return the masked form of one account address for terminal output.

    Only a value of address shape is masked (``is_account_address``); anything
    else becomes ``<unknown>``. The session scan can return cookie values that
    merely contain an ``@``, and the shared masker keeps everything after the
    first ``@`` in clear text.
    """

    if not is_account_address(account):
        return "<unknown>"
    # Imported here so this module keeps its module-level import set: the
    # browser boundary test crawls those imports from this file.
    from custom_components.googlefindmy.Auth.aas_token_retrieval import (  # noqa: PLC0415
        _mask_email_for_logs,
    )

    return _mask_email_for_logs(account)


def same_account(first: str, second: str) -> bool:
    """Return whether two account addresses name the same Google account.

    Case and surrounding whitespace do not count. Dots in a Gmail address do:
    Google ignores them, this check does not, because a false "different" has a
    way out (``--no-account-check``) while a false "same" mixes two accounts in
    one credential file. Both sign-ins compare through this one function.
    """

    return first.strip().casefold() == second.strip().casefold()


def masked_account_pair(
    file_account: str, signed_in_account: str
) -> tuple[str, str, str]:
    """Return both masked addresses and a note when the masks look alike.

    The mask keeps the first character and the domain, so two different
    addresses can print as the same (or nearly the same) text; the note tells
    the reader that the difference sits in the hidden part.
    """

    file_mask = mask_account(file_account)
    signed_in_mask = mask_account(signed_in_account)
    note = (
        " (the two addresses differ in characters hidden here)"
        if file_mask.casefold() == signed_in_mask.casefold()
        and file_mask != "<unknown>"
        else ""
    )
    return file_mask, signed_in_mask, note


def _email_from_finished_page(driver: WebDriver, *, quiet: bool) -> str | None:
    """Let the page finish loading, then read the account address from it.

    Never raises: the token is already here when this runs, so nothing that goes
    wrong in the wait (a window closed by then included) may cost it, like the
    failures the extraction swallows itself.
    """
    with contextlib.suppress(Exception):
        wait_for_page_load(driver, quiet=quiet)
    return _extract_email_from_session(driver)


def _extract_email_from_session(driver: WebDriver) -> str | None:
    """Best-effort extraction of the Google account email from the Chrome session.

    Google's EmbeddedSetup page stores the email in various places after login.
    We try several strategies; if none works we return ``None`` and the caller
    can fall back to a manual prompt.
    """
    # Strategy 1: data-email attribute (common in Google account pages)
    for selector in (
        "[data-email]",
        "#profileIdentifier",
    ):
        try:
            result = driver.execute_script(
                f"var el = document.querySelector('{selector}');"
                "if (!el) return null;"
                "return el.dataset.email || el.textContent || null;"
            )
            if isinstance(result, str) and is_account_address(result):
                return result.strip()
        except Exception:  # noqa: BLE001
            continue

    # Strategy 2: scan all cookies for one that is an address as a whole; a
    # value that merely holds an "@" is skipped, not taken.
    try:
        for c in driver.get_cookies():
            val = c.get("value", "")
            if isinstance(val, str) and is_account_address(val):
                return val.strip()
    except Exception:  # noqa: BLE001
        pass

    return None


if __name__ == "__main__":
    _args = _parse_cli_args()
    request_oauth_account_token_flow(
        chrome_path=_args.chrome_path, chrome_version=_args.chrome_version
    )
