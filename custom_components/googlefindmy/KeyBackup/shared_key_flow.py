# custom_components/googlefindmy/KeyBackup/shared_key_flow.py
#
#  GoogleFindMyTools - A set of tools to interact with the Google Find My API
#  Copyright © 2024 Leon Böttger. All rights reserved.
#

from __future__ import annotations

import argparse
import functools
import json
import logging
import sys
import time
from collections.abc import Callable
from typing import TYPE_CHECKING, Final, cast

from custom_components.googlefindmy.browser_deps import (
    BrowserPackagesUnusable,
    missing_browser_dependency,
)

try:
    from selenium.common.exceptions import (
        NoSuchWindowException,
        TimeoutException,
        WebDriverException,
    )
    from selenium.webdriver.support import expected_conditions as ec
    from selenium.webdriver.support.ui import WebDriverWait
except ImportError as _err:  # pragma: no cover - needs a selenium-less environment
    raise missing_browser_dependency(_err) from _err

from custom_components.googlefindmy.Auth.auth_flow import (
    LoginWindowClosed,
    _extract_email_from_session,
    container_sign_in_notice,
    describe_lost_session,
    in_container_login,
    lost_session_reason,
    masked_account_pair,
    restart_on_closed_window,
    same_account,
)
from custom_components.googlefindmy.chrome_driver import (
    PAGE_LOAD_WAIT_S,
    LoginLoadReport,
    create_driver,
    safe_quit_driver,
    wait_for_page_load,
)
from custom_components.googlefindmy.KeyBackup.response_parser import (
    get_fmdn_shared_key,
)
from custom_components.googlefindmy.KeyBackup.shared_key_request import (
    get_security_domain_request_url,
)
from custom_components.googlefindmy.KeyBackup.vault_web_api import (
    FETCH_SCRIPT,
    FIND_MY_DEVICE_URL,
    SharedKeyCancelledOnPage,
    SharedKeyFlowDeadlineError,
    SharedKeyStepAborted,
    SignInAccountMismatch,
    VaultCause,
    VaultFetchResult,
    parse_batchexecute,
)
from custom_components.googlefindmy.redaction import describe_keys, describe_payload

if TYPE_CHECKING:  # pragma: no cover - import-time typing block
    from selenium.webdriver.chromium.webdriver import ChromiumDriver
    from selenium.webdriver.remote.webdriver import WebDriver


LOGGER = logging.getLogger(__name__)

# The alert loop has a budget instead of waiting forever for a page that never
# answers. A constant on purpose, not a user setting. The unlock page loads
# inside this budget, so its loading time comes on top of the user's 300 s.
ALERT_DEADLINE_S: Final = 300 + PAGE_LOAD_WAIT_S
# The same time for the user, plus the time the page may need to load: the
# navigation returns at once, so loading runs inside this wait.
SIGN_IN_TIMEOUT_S: Final = 300 + PAGE_LOAD_WAIT_S
# Upper bound for the Find My Device page's data and for the in-page fetch.
VAULT_FETCH_TIMEOUT_S: Final = 30
# Seam for the clock, so tests can drive the deadline without sleeping.
_monotonic = time.monotonic

# The page is ready for the fetch once its batchexecute parameters exist;
# `SNlM0e` is the anti-CSRF value the fetch script sends as `at`.
_WIZ_READY_SCRIPT = (
    "return Boolean(window.WIZ_global_data && window.WIZ_global_data.SNlM0e);"
)

# What the unlock page calls to hand over the key; in the Android app the web
# view provides it. An alert carries the call to the loop that waits for it.
_KEY_RECEIVER_SCRIPT: Final = """
window.mm = {
    setVaultSharedKeys: function(str, vaultKeys) {
        console.log('setVaultSharedKeys called with:', str, vaultKeys);
        alert(JSON.stringify({ method: 'setVaultSharedKeys', str: str, vaultKeys: vaultKeys }));
    },
    closeView: function() {
        console.log('closeView called');
        alert(JSON.stringify({ method: 'closeView' }));
    }
};
"""
# The registered form runs in every document of the window, frames and foreign
# pages included; only Google's own sign-in pages may get the receiver.
_KEY_RECEIVER_ON_NEW_DOCUMENT: Final = (
    "if (window.top === window && "
    "location.origin === 'https://accounts.google.com') {"
    f"{_KEY_RECEIVER_SCRIPT}"
    "}"
)

# What the user reads when sign-in 2 of 2 ends because of them. Sign-in 1 of 2
# has already written its tokens (`_FileCache.set` saves at once), so a new run
# only repeats this step; saying so keeps the user from starting over in vain.
WINDOW_CLOSED_MESSAGE: Final = (
    "[AuthFlow] The sign-in window 2 of 2 was closed before Google sent the key. "
    "The result of sign-in 1 of 2 is kept; run the login again to finish "
    "sign-in 2 of 2."
)
SIGN_IN_EXPIRED_MESSAGE: Final = (
    "[AuthFlow] Sign-in 2 of 2 was not finished within "
    f"{SIGN_IN_TIMEOUT_S // 60} minutes. The result of sign-in 1 of 2 is kept; "
    "run the login again to finish sign-in 2 of 2."
)
ACCOUNT_UNCONFIRMED_MESSAGE: Final = (
    "[AuthFlow] Sign-in 2 of 2 stopped: the Google page did not finish loading, "
    "so the signed-in account could not be checked. The result of sign-in 1 of 2 "
    "is kept; run the login again to finish sign-in 2 of 2."
)
# The page in between looks like the end of the login to anyone who uses Find My
# Device: a user closed the window there, before the PIN was asked for.
DEVICE_PAGE_MESSAGE: Final = (
    "[AuthFlow] Signed in to Google, but not finished yet: the window may show "
    "your device list for a moment. Leave it open; the page that asks for the "
    "PIN comes next, and the window closes by itself at the end."
)
CANCELLED_ON_PAGE_MESSAGE: Final = (
    "[AuthFlow] Sign-in 2 of 2 was cancelled on the Google page before it sent "
    "the key. The result of sign-in 1 of 2 is kept; run the login again to "
    "finish sign-in 2 of 2."
)

# Alert payloads on this channel carry vault key material. Anything that reaches
# a log record is reduced to shape: type, length, key names. Redacting by key
# name would not be enough here, because these branches exist precisely for
# payloads whose shape is unknown, where the sensitive field may sit under a name
# nobody anticipated.


def _parse_cli_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse command-line arguments for the standalone shared key helper."""

    parser = argparse.ArgumentParser(
        description="Run the manual shared key retrieval flow via Chrome."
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


def _result_from_answer(answer: object) -> VaultFetchResult:
    """Turn the callback value of `FETCH_SCRIPT` into a `VaultFetchResult`.

    The script hands back `{ok, status, text}` or `{ok: false, error}`. Anything
    but a successful answer with a text body is `http_status`; neither the status
    code nor the error text is kept, because only the cause may be reported.
    """

    if not isinstance(answer, dict) or answer.get("ok") is not True:
        return VaultFetchResult((), VaultCause.HTTP_STATUS)
    text = answer.get("text")
    if not isinstance(text, str):
        return VaultFetchResult((), VaultCause.HTTP_STATUS)
    return parse_batchexecute(text)


def _page_data_ready(page: WebDriver) -> bool:
    """Return whether the page already exposes its batchexecute parameters."""

    return bool(page.execute_script(_WIZ_READY_SCRIPT))


class _WaitExpired(Exception):
    """A wait of this module ran out of time; nothing is known about the window."""


def _wait_until(
    driver: WebDriver, timeout: float, condition: Callable[[WebDriver], bool]
) -> None:
    """Wait for *condition*; raise `_WaitExpired` when the time is up.

    An expiring wait and a driver command that times out inside the condition
    raise the same type; only the first is the deadline. `until` re-raises a
    condition's exception unchanged and builds a new one when the time is up, so
    identity tells them apart (as in sign-in 1 of 2, `Auth/auth_flow.py`).
    """
    poll_failure: list[TimeoutException] = []

    def _recording(page: WebDriver) -> bool:
        try:
            return condition(page)
        except TimeoutException as exc:
            poll_failure.append(exc)
            raise

    try:
        WebDriverWait(driver, timeout).until(_recording)
    except TimeoutException as err:
        if poll_failure and err is poll_failure[-1]:
            raise
        raise _WaitExpired(f"not finished within {timeout:.0f} s") from err


def _ask_vault(driver: WebDriver) -> VaultFetchResult:
    """Run `FETCH_SCRIPT` once in the current page."""

    driver.set_script_timeout(VAULT_FETCH_TIMEOUT_S)
    _wait_until(driver, VAULT_FETCH_TIMEOUT_S, _page_data_ready)
    return _result_from_answer(driver.execute_async_script(FETCH_SCRIPT))


def fetch_vault_entries(driver: WebDriver) -> VaultFetchResult:
    """Fetch every vault entry of the signed-in account; never raises.

    Navigates the already signed-in session to `FIND_MY_DEVICE_URL`, waits until
    the page exposes its batchexecute parameters and runs `FETCH_SCRIPT` there,
    because the request needs the cookies and `WIZ_global_data` of that session.
    It does not wait for the map and the pictures: one that hangs kept the
    device list open for the whole load limit, and the user took it for the end
    of the login. If that early request gets no answer, for example because the
    page moved on, one more follows on the finished page, within the same load
    limit; an answer, also a refusal, is final.
    A navigation, wait or script failure becomes `http_status`, unless it says
    the window was closed: that is `window_closed`, so the caller can open the
    step again instead of reporting a failed request. The parser assigns every
    other cause. Only the entry count and the cause are logged.
    """

    try:
        driver.get(FIND_MY_DEVICE_URL)
        # Loading has its own budget; the limits in `_ask_vault` start after it.
        deadline = _monotonic() + PAGE_LOAD_WAIT_S
        loaded = wait_for_page_load(driver, enough=_page_data_ready)
        try:
            result = _ask_vault(driver)
        except Exception:  # a closed window raises again below
            left = deadline - _monotonic()
            if loaded or left <= 0:
                raise
            wait_for_page_load(driver, left)
            result = _ask_vault(driver)
    except Exception as exc:  # every driver failure maps to one cause
        result = VaultFetchResult((), _failure_cause(exc, driver))
    LOGGER.debug("Vault fetch: %s entries, cause=%s", len(result.entries), result.cause)
    return result


SIGNED_IN_URL_FRAGMENT: Final = "https://myaccount.google.com"


def _signed_in_or_window_gone(driver: WebDriver) -> bool:
    """Wait predicate of the sign-in: True once Google shows the account page.

    A closed window does not always make the next command raise. Through the
    Selenium grid on the QNAP host, ``current_url`` answered ``None`` after the
    user closed the window of sign-in 2, and ``ec.url_contains`` then failed
    with ``TypeError``, which ended the login instead of reopening the window.
    ``None`` is therefore checked against the open windows: none left raises
    ``NoSuchWindowException``, which ``until`` passes through unchanged and
    ``describe_lost_session`` classifies as a closed window; an open window
    keeps the wait going. If asking for the windows raises a WebDriver error,
    that error is classified like any other command's, so a crash reported
    there keeps its traceback. Not measured: whether the grid also answers
    ``None`` with no windows after Chrome crashed; that case would be reported
    as a closed window.
    """
    url = driver.current_url
    if url is None:
        if not driver.window_handles:
            raise NoSuchWindowException("no such window: the sign-in window was closed")
        return False
    return SIGNED_IN_URL_FRAGMENT in url


def _driver_unreachable(exc: BaseException) -> bool:
    """Return True when *exc* says the local ChromeDriver no longer answers.

    Ctrl+C reaches the ChromeDriver child process together with the program,
    and this step runs in an executor thread that does not see the interrupt.
    Its next command then fails inside urllib3 (``MaxRetryError`` caused by a
    refused connection), which is no ``WebDriverException`` and so reached the
    generic handler with a full traceback ahead of ``Exiting.`` (host run
    2026-11-27, F-H3). The refused connection is what tells it apart; the chain
    is walked because urllib3 wraps it twice.

    Limit: a ChromeDriver that died on its own, or a driver endpoint that
    refuses connections, looks the same and also ends with one warning; its
    traceback is then only logged at DEBUG. A ``WebDriverException`` is not
    checked here, because Selenium passes urllib3 errors through unwrapped.
    """
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        if isinstance(current, ConnectionRefusedError):
            return True
        seen.add(id(current))
        current = current.__cause__ or current.__context__
    return False


def _announce_sign_in_wait(*, heading: str, last_step: str) -> None:
    """Point the user at the noVNC viewer before a silent wait, in the container."""
    if not in_container_login():
        return
    print(
        container_sign_in_notice(
            heading=heading,
            last_step=last_step,
            notes=(
                "This terminal stays quiet while the sign-in waits, for up to "
                f"{SIGN_IN_TIMEOUT_S // 60} minutes.",
            ),
        ),
        flush=True,
    )


def _failure_cause(exc: BaseException, driver: WebDriver) -> VaultCause:
    """Return `window_closed` for a window the user closed, else `http_status`."""

    if isinstance(exc, WebDriverException) and lost_session_reason(exc, driver):
        return VaultCause.WINDOW_CLOSED
    return VaultCause.HTTP_STATUS


def request_shared_key_flow(
    *,
    chrome_path: str | None = None,
    chrome_version: int | None = None,
    vault_sink: Callable[[VaultFetchResult], None] | None = None,
    expected_account: str | None = None,
) -> str | None:
    """Run sign-in 2 of 2; reopen its window at most twice if the user closes it.

    The restart lives here, on the one dynamic route Home Assistant code has to
    the browser (`shared_key_retrieval` -> this module), behind the terminal
    guard there; the once-per-process guard counts retrievals, not windows. A
    window closed once more than it is reopened raises `SharedKeyStepAborted`
    with the message for the terminal. `SharedKeyCancelledOnPage` and the
    deadline are never restarted.

    With ``expected_account`` the signed-in account is compared with it right
    after the sign-in; another account raises `SignInAccountMismatch` (never
    restarted). Without it, or when no address can be read, nothing changes.
    """
    try:
        return restart_on_closed_window(
            functools.partial(
                _shared_key_flow_once,
                chrome_path=chrome_path,
                chrome_version=chrome_version,
                vault_sink=vault_sink,
                expected_account=expected_account,
            ),
            step=2,
            total=2,
        )
    except LoginWindowClosed as err:
        raise SharedKeyStepAborted(str(err)) from err


def _check_signed_in_account(
    driver: WebDriver, expected_account: str | None, *, page_loaded: bool
) -> bool:
    """Return whether the flow may go on with the signed-in account.

    Raises `SignInAccountMismatch` when the browser signed in with another
    account. No expected account (the Home Assistant path,
    ``--no-account-check``) and no readable address on a finished page both let
    the flow go on. False only when an account is expected, the page never
    finished loading (``page_loaded``) and no address is readable: the address
    may be the part that is missing, and the key of another account must not be
    saved. The log names the verdict, never an address.
    """

    if expected_account is None:
        return True
    detected = _extract_email_from_session(driver)
    # The reader returns only address-shaped values (is_account_address).
    if not detected:
        LOGGER.debug("Account check after sign-in: %s", "not detected")
        return page_loaded
    if same_account(expected_account, detected):
        LOGGER.debug("Account check after sign-in: %s", "match")
        return True
    LOGGER.debug("Account check after sign-in: %s", "mismatch")
    file_mask, signed_in_mask, note = masked_account_pair(expected_account, detected)
    raise SignInAccountMismatch(
        f"Sign-in 2 of 2 used the Google account {signed_in_mask}, but the "
        f"credential file is for {file_mask}{note}."
    )


def _register_key_receiver(driver: WebDriver) -> bool:
    """Have the browser set ``window.mm`` before a page runs its own scripts.

    Set once after the page loaded, it misses a PIN entered while a part of the
    page still loads, and it can be gone when Google leads through another page
    and back. Returns False when the browser refuses the command; the caller
    then sets the receiver after the load. A closed window is not a refusal and
    passes through.
    """
    try:
        # Every driver `create_driver` returns is a Chromium one.
        cast("ChromiumDriver", driver).execute_cdp_cmd(
            "Page.addScriptToEvaluateOnNewDocument",
            {"source": _KEY_RECEIVER_ON_NEW_DOCUMENT},
        )
    except WebDriverException as exc:
        if describe_lost_session(exc) is not None:
            raise
        LOGGER.debug("Key receiver not registered: %s", type(exc).__name__)
        return False
    return True


def _shared_key_flow_once(  # noqa: PLR0911, PLR0912, PLR0915 - one protocol
    *,
    chrome_path: str | None,
    chrome_version: int | None,
    vault_sink: Callable[[VaultFetchResult], None] | None,
    expected_account: str | None = None,
) -> str | None:
    """Execute the manual shared key retrieval flow via Selenium, one window.

    With `vault_sink`, the vault entries are fetched once in the same session,
    after sign-in and before the unlock page, and handed to the sink. Neither a
    failed fetch nor a sink that raises changes the outcome of the flow.

    Raises `LoginWindowClosed` when the user closes the window, the vault fetch
    included; the sink then receives nothing, because the step is opened again
    and the sink keeps only the first result it gets. Raises
    `SharedKeyCancelledOnPage` when the unlock page calls ``closeView``. Both
    are raised after the driver quit, like the deadline.
    """

    _announce_sign_in_wait(
        heading="Sign-in 2 of 2 needs you in the browser view:",
        last_step="Sign in to Google there, then enter the screen lock PIN of "
        "one of your Android devices when Google asks for it. Your device list "
        "may show in between; leave the window open until it closes by itself.",
    )
    load = LoginLoadReport.begin("sign-in 2 of 2")
    driver: WebDriver | None = None
    try:
        driver = create_driver(chrome_path=chrome_path, chrome_version=chrome_version)
    except BrowserPackagesUnusable:
        # Not a runtime Selenium failure, and the only one worth telling apart
        # here: returning `None` for it erases the single piece of information
        # the user needs, and every caller then has to guess it back from a
        # message that no longer says it.
        raise
    except Exception:
        LOGGER.exception("Failed to initialize ChromeDriver for shared key flow")
        return None

    try:
        load.report("browser started")
        driver.get("https://accounts.google.com/")

        try:
            _wait_until(driver, SIGN_IN_TIMEOUT_S, _signed_in_or_window_gone)
        except _WaitExpired:
            print(SIGN_IN_EXPIRED_MESSAGE, flush=True)
            return None
        LOGGER.info("Signed in successfully during shared key flow")
        # Before the vault and the unlock page: a key of another account must
        # never be read, let alone saved. The address is read from the finished
        # page, and the next navigation starts only after it.
        page_loaded = wait_for_page_load(driver)
        if not _check_signed_in_account(
            driver, expected_account, page_loaded=page_loaded
        ):
            print(ACCOUNT_UNCONFIRMED_MESSAGE, flush=True)
            return None

        if vault_sink is not None:
            print(DEVICE_PAGE_MESSAGE, flush=True)
            vault = fetch_vault_entries(driver)
            if vault.cause is VaultCause.WINDOW_CLOSED:
                raise LoginWindowClosed(WINDOW_CLOSED_MESSAGE)
            # Own `try`: an exception from the sink must not reach the outer
            # handler below, which would end the flow with `None` before the
            # unlock page ever opened.
            try:
                vault_sink(vault)
            except Exception as exc:
                LOGGER.debug("Vault sink raised: %s", type(exc).__name__)

        security_url = get_security_domain_request_url()
        registered = _register_key_receiver(driver)
        driver.get(security_url)
        deadline = _monotonic() + ALERT_DEADLINE_S
        # With the receiver in place the alert can open while the page loads.
        # A script command would then fail and dismiss it together with the
        # key, so nothing but the alert loop may talk to the page from here on.
        if not registered:
            wait_for_page_load(driver)
            driver.execute_script(_KEY_RECEIVER_SCRIPT)

        while _monotonic() < deadline:
            try:
                WebDriverWait(driver, 0.5).until(ec.alert_is_present())
            except TimeoutException:
                continue

            alert = driver.switch_to.alert
            message: str = alert.text
            alert.accept()

            try:
                data = json.loads(message)
            except json.JSONDecodeError:
                LOGGER.warning(
                    "Discarding malformed alert payload (%s)",
                    describe_payload(message),
                )
                continue

            method = data.get("method")
            if method == "setVaultSharedKeys":
                vault_keys = data.get("vaultKeys")
                if not isinstance(vault_keys, str):
                    LOGGER.error(
                        "Missing or invalid vaultKeys payload (%s); alert %s",
                        describe_payload(vault_keys),
                        describe_keys(data),
                    )
                    continue

                shared_key = get_fmdn_shared_key(vault_keys)
                shared_key_hex: str = shared_key.hex()
                LOGGER.info("Received shared key from authentication flow")
                # The `finally` below closes this window. Say so first: a
                # window that vanishes without a word looks like a failure.
                print(
                    "[AuthFlow] Sign-in 2 of 2 finished; this window closes now.",
                    flush=True,
                )
                return shared_key_hex

            if method == "closeView":
                LOGGER.info("closeView invoked; terminating browser session")
                raise SharedKeyCancelledOnPage(CANCELLED_ON_PAGE_MESSAGE)

            LOGGER.debug("Unhandled alert payload: %s", describe_keys(data))

        LOGGER.warning("Shared key flow ended: cause=%s", VaultCause.ALERT_DEADLINE)

    except (LoginWindowClosed, SharedKeyStepAborted, SignInAccountMismatch):
        raise
    except WebDriverException as err:
        # Closing the window kills the session, and the next command reports
        # it: the sign-in wait, the navigation to the unlock page, the alert
        # wait. A crash arrives through the same types; the classifier keeps it
        # on the old path.
        if lost_session_reason(err, driver) is None:
            LOGGER.exception("Shared key flow terminated unexpectedly")
            return None
        raise LoginWindowClosed(WINDOW_CLOSED_MESSAGE) from err
    except Exception as err:
        if _driver_unreachable(err):
            # One line instead of a traceback; the detail stays available
            # under --debug for a driver that died on its own.
            LOGGER.warning(
                "Shared key flow ended: the browser driver is no longer reachable (%s)",
                type(err).__name__,
            )
            LOGGER.debug("Unreachable driver detail", exc_info=True)
            return None
        LOGGER.exception("Shared key flow terminated unexpectedly")
        return None
    finally:
        load.report("at the end")
        safe_quit_driver(driver)
    # Only the deadline reaches this line; raised after the driver quit.
    raise SharedKeyFlowDeadlineError(
        f"The sign-in was not finished within {ALERT_DEADLINE_S} s."
    )


def request_vault_entries_flow(
    *, chrome_path: str | None = None, chrome_version: int | None = None
) -> VaultFetchResult:
    """Run the vault-only sign-in; reopen its window at most twice if closed.

    Path (c) of sign-in 2 of 2. A window closed once more than it is reopened
    returns `window_closed`, so the login tool names the window instead of a
    failed request. Never raises otherwise, like the single attempt.
    """

    def _attempt() -> VaultFetchResult:
        result = _vault_entries_flow_once(
            chrome_path=chrome_path, chrome_version=chrome_version
        )
        if result.cause is VaultCause.WINDOW_CLOSED:
            # The restart helper reopens on this type only.
            raise LoginWindowClosed(VaultCause.WINDOW_CLOSED.value)
        return result

    try:
        return restart_on_closed_window(_attempt, step=2, total=2)
    except LoginWindowClosed:
        return VaultFetchResult((), VaultCause.WINDOW_CLOSED)


def _vault_entries_flow_once(
    *, chrome_path: str | None, chrome_version: int | None
) -> VaultFetchResult:
    """Sign in and fetch the vault entries, without opening the unlock page.

    For a cached shared key whose bundle lacks the version field: the user only
    goes through the Google sign-in, the shared key is neither requested nor
    changed. `BrowserPackagesUnusable` passes through like in
    `request_shared_key_flow`; a window the user closed becomes
    `window_closed`, every other failure, including a sign-in that does not
    finish in time, `http_status`. Never raises otherwise.
    """

    _announce_sign_in_wait(
        heading="One more Google sign-in is needed (no PIN this time):",
        last_step="Sign in to Google there; the window closes by itself afterwards.",
    )
    load = LoginLoadReport.begin("sign-in 2 of 2")
    driver: WebDriver | None = None
    try:
        driver = create_driver(chrome_path=chrome_path, chrome_version=chrome_version)
    except BrowserPackagesUnusable:
        raise
    except Exception as exc:
        # Type only, like the handler below: a driver error message can carry
        # page content.
        LOGGER.warning(
            "Failed to initialize ChromeDriver for vault entries flow (%s)",
            type(exc).__name__,
        )
        return VaultFetchResult((), VaultCause.HTTP_STATUS)

    try:
        load.report("browser started")
        driver.get("https://accounts.google.com/")
        _wait_until(driver, SIGN_IN_TIMEOUT_S, _signed_in_or_window_gone)
        LOGGER.info("Signed in successfully during vault entries flow")
        # The account page finishes before the next navigation replaces it.
        wait_for_page_load(driver)
        return fetch_vault_entries(driver)
    except Exception as exc:
        # `_WaitExpired` when the sign-in does not finish; only the type is
        # logged, the message of a driver error can carry page content. A
        # window the user closed is `window_closed`, so the caller can open it
        # again.
        cause = _failure_cause(exc, driver)
        LOGGER.warning(
            "Vault entries flow ended: cause=%s (%s)", cause, type(exc).__name__
        )
        return VaultFetchResult((), cause)
    finally:
        load.report("at the end")
        safe_quit_driver(driver)


def _main() -> int:
    """Run the flow as a command and report the outcome in the exit status.

    `request_shared_key_flow` returns `None` for most failures, including the
    one that got more likely when the browser packages left `manifest.json`:
    they are simply not installed. A caller that ignores that return exits 0
    on a run that retrieved nothing, and a script around it cannot tell the
    difference. The packages are named here because at this point they are the
    likeliest reason, and this is the last place that still knows. An unlock
    page that is not completed within ``ALERT_DEADLINE_S`` raises
    `SharedKeyFlowDeadlineError`; it is reported as a timeout, not a traceback.
    """

    args = _parse_cli_args()
    try:
        key = request_shared_key_flow(
            chrome_path=args.chrome_path, chrome_version=args.chrome_version
        )
    except BrowserPackagesUnusable as err:
        print(f"\n{err}\n", file=sys.stderr)
        return 1
    except SharedKeyStepAborted as err:
        # The user ended the step; the message says which way and what is kept.
        print(f"\n{err}\n", file=sys.stderr)
        return 130
    except SharedKeyFlowDeadlineError:
        print(
            "\nThe unlock page was not completed within "
            f"{ALERT_DEADLINE_S // 60} minutes. Run the tool again.",
            file=sys.stderr,
        )
        return 1
    if key:
        print(key)
        return 0

    from custom_components.googlefindmy.browser_deps import (  # noqa: PLC0415
        MISSING_BROWSER_PACKAGES_HINT,
        browser_packages_missing,
    )

    print(
        "\nThe shared key could not be retrieved. See the log above.", file=sys.stderr
    )
    if browser_packages_missing():
        print(f"\n{MISSING_BROWSER_PACKAGES_HINT}\n", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(_main())
