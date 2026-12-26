from __future__ import annotations

import atexit
import contextlib
import importlib
import logging
import os
import platform
import re
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, Final, NamedTuple, Protocol, cast

from custom_components.googlefindmy.browser_deps import (
    MISSING_BROWSER_PACKAGES_HINT,
    BrowserPackagesUnusable,
    missing_browser_dependency,
)

try:
    from selenium.common.exceptions import TimeoutException
    from selenium.webdriver.chrome.webdriver import WebDriver
    from selenium.webdriver.remote.webdriver import WebDriver as RemoteWebDriver
except ImportError as _err:  # pragma: no cover - needs a selenium-less environment
    raise missing_browser_dependency(_err) from _err

# Platform-specific import for Windows registry access
_winreg: ModuleType | None = None
if sys.platform == "win32":  # pragma: no cover - Windows-only import
    import winreg as _winreg

# Optional imports for webdriver-manager fallback
_selenium_webdriver: Any = None
_chrome_service_cls: Any = None
_chrome_driver_manager_cls: Any = None
_WEBDRIVER_MANAGER_AVAILABLE = False

try:
    from selenium import webdriver as _selenium_webdriver_module
    from selenium.webdriver.chrome.service import Service as _ChromeServiceClass
    from webdriver_manager.chrome import (
        ChromeDriverManager as _ChromeDriverManagerClass,
    )

    _selenium_webdriver = _selenium_webdriver_module
    _chrome_service_cls = _ChromeServiceClass
    _chrome_driver_manager_cls = _ChromeDriverManagerClass
    _WEBDRIVER_MANAGER_AVAILABLE = True
except ImportError:
    pass

LOGGER = logging.getLogger(__name__)

# Navigation returns at once instead of waiting for the page's load event. With
# the default ("normal") one resource that never finishes keeps ``driver.get``
# blocked until selenium's HTTP client gives up after 120 s with urllib3's
# ``ReadTimeoutError``, which ended the login on a page that was already usable
# (BSkando/GoogleFindMy-HA#258). A step that needs the finished page asks for it
# with ``wait_for_page_load``.
PAGE_LOAD_STRATEGY: Final = "none"
# The limit that applied before, as the client's read timeout.
PAGE_LOAD_WAIT_S: Final = 120
_PAGE_LOAD_NOTICE_S: Final = 5
_PAGE_LOAD_POLL_S: Final = 0.5
# "enter nothing": the login reads this page or leaves it next. On the unlock
# page it waits only if the browser refused to take the key receiver in advance;
# there a PIN entered during the wait would be lost.
PAGE_STILL_LOADING_MESSAGE: Final = (
    "[AuthFlow] The Google page is still loading. Please keep the browser window "
    "open and enter nothing there yet; the login goes on when the page is ready, "
    f"after {PAGE_LOAD_WAIT_S // 60} minutes at the latest."
)
PAGE_WAIT_OVER_MESSAGE: Final = (
    "[AuthFlow] The wait for the Google page is over; the login goes on. You can "
    "use the browser window again."
)
# Seams for the clock, so tests can drive the wait without sleeping.
_monotonic = time.monotonic
_sleep = time.sleep

# Environment variable overrides for the layered resolution chain
# (priority: CLI argument > environment variable > auto-detection).
_ENV_CHROME_PATH = "GOOGLEFINDMY_CHROME_PATH"
_ENV_CHROME_VERSION = "GOOGLEFINDMY_CHROME_VERSION"

# undetected-chromedriver (measured against 3.5.5) names its download
# "linux64" on every Linux, whatever the CPU. On an ARM host that x86-64
# ChromeDriver cannot run: the service exits at once ("Status code was: -5" in
# an arm64 container under Docker Desktop on Apple Silicon) and every strategy
# fails the same way. Chrome for Testing has offered a linux-arm64 driver since
# 153.0.8001.0, but undetected-chromedriver never asks for it; the driver that
# matches the installed browser is the one the distribution or the container
# image ships.
_ARM_MACHINES: Final = frozenset({"aarch64", "arm64", "armv7l", "armv8l"})
_SYSTEM_CHROMEDRIVER_PATHS: Final = (
    "/usr/bin/chromedriver",
    "/usr/lib/chromium/chromedriver",
    "/usr/lib/chromium-browser/chromedriver",
)
# One private copy per source path for the life of the process, so the
# strategies that follow each other reuse it.
_driver_copies: dict[str, str] = {}


def _system_chromedriver() -> str | None:
    """Return the ChromeDriver installed on a Linux ARM system, if any.

    ``None`` everywhere else, which leaves the download to
    undetected-chromedriver as before.
    """
    if platform.system() != "Linux" or platform.machine().lower() not in _ARM_MACHINES:
        return None
    found = shutil.which("chromedriver")
    if found:
        return found
    for candidate in _SYSTEM_CHROMEDRIVER_PATHS:
        if os.path.isfile(candidate):
            return candidate
    return None


def _driver_executable_kwargs() -> dict[str, str]:
    """Keyword arguments that point undetected-chromedriver at a native driver.

    Empty unless :func:`_system_chromedriver` finds one. undetected-chromedriver
    patches the driver file in place, and the installed one usually belongs to
    root, so it gets a copy in a private temporary directory that is removed
    when the process ends.
    """
    source = _system_chromedriver()
    if source is None:
        return {}
    copy = _driver_copies.get(source)
    if copy is None or not os.path.isfile(copy):
        try:
            directory = tempfile.mkdtemp(prefix="googlefindmy-chromedriver-")
            atexit.register(shutil.rmtree, directory, ignore_errors=True)
            copy = shutil.copy2(source, os.path.join(directory, "chromedriver"))
            # copy2 takes the source's mode along. The patching needs a writable
            # file and the start an executable one; neither is certain there.
            os.chmod(copy, stat.S_IRWXU)
        except OSError as err:
            LOGGER.warning(
                "Could not prepare a copy of the system ChromeDriver %s (%s); "
                "undetected-chromedriver will download its own, which does not "
                "run on this ARM system.",
                source,
                err,
            )
            return {}
        _driver_copies[source] = copy
        LOGGER.info(
            "ARM Linux detected: using the system ChromeDriver %s instead of the "
            "x86-64 download.",
            source,
        )
    return {"driver_executable_path": copy}


def _load_uc() -> Any:
    """Import undetected-chromedriver with a stub fallback.

    GitHub runners remove ``distutils`` from the standard library, which breaks
    ``undetected_chromedriver`` imports. Rather than failing at module import
    time, fall back to a lightweight stub that raises a descriptive error when
    used. Tests can monkeypatch the stub as needed.
    """

    try:
        return importlib.import_module("undetected_chromedriver")
    except ImportError as err:
        LOGGER.debug(
            "undetected_chromedriver is unavailable; falling back to stub: %s", err
        )
        error = err

        class _StubChromeOptions:
            def __init__(self) -> None:
                self.arguments: list[str] = []
                self.binary_location: str | None = None

            def add_argument(self, argument: str) -> None:
                self.arguments.append(argument)

        def _stub_chrome(*args: object, **kwargs: object) -> WebDriver:
            # This is where a selenium-only environment actually fails: the
            # import above is lazy, so nothing earlier notices that
            # undetected-chromedriver is absent. Carry the install hint here
            # rather than leaving a generic driver error at the end of the
            # strategy chain.
            #
            # The signature accepts whatever the real strategies pass
            # (`version_main`, `browser_executable_path`, ...). A narrower one
            # would raise TypeError before this hint is reached, and the
            # strategy chain would swallow it as a generic driver failure.
            raise BrowserPackagesUnusable(
                f"{MISSING_BROWSER_PACKAGES_HINT}\n\n"
                "undetected_chromedriver could not be imported; if it is "
                "installed, check its runtime dependencies (including "
                "setuptools' distutils module)"
            ) from error

        return SimpleNamespace(ChromeOptions=_StubChromeOptions, Chrome=_stub_chrome)


_UC_CACHE = SimpleNamespace(module=None)


def _neutralize_uc_finalizer(module: Any) -> None:
    """Silence undetected_chromedriver's ``Chrome.__del__`` re-quit noise.

    uc's ``Chrome.__del__`` calls ``self.quit()`` during garbage collection.
    After our own ``safe_quit_driver`` has already torn the driver down, that GC
    re-quit raises ``OSError [WinError 6] (The handle is invalid)`` on Windows —
    pure teardown noise that alarms users reading the log.

    We do NOT replace ``__del__`` with a no-op: that would also disable uc's
    cleanup of a *partially constructed* driver.  When ``uc.Chrome(...)`` raises
    after the browser already launched (e.g. a Chrome/driver version mismatch),
    the strategy helpers in this module never receive a ``driver`` object, so
    their ``_quit_driver(driver)`` is a no-op and uc's own ``__del__`` is the
    only thing that would kill the orphaned browser process and remove its temp
    profile.  uc's ``weakref.finalize(self._ensure_close)`` reaper only kills the
    chromedriver *service* process, not the browser or the temp dir, so a no-op
    would leak both until interpreter exit.

    Instead we wrap the original ``__del__`` so its cleanup still runs but any
    exception it raises is swallowed.  This kills the redundant-quit noise
    without weakening cleanup on failed constructions.

    Idempotent and guarded: only a real ``Chrome`` class that still defines its
    own ``__del__`` is wrapped (the import-failure stub and an already-wrapped
    module are skipped; a uc release without its own ``__del__`` is left
    untouched rather than having one fabricated).
    """
    chrome = getattr(module, "Chrome", None)
    if not isinstance(chrome, type):
        return  # import stub (SimpleNamespace with a function), nothing to wrap
    if getattr(chrome, "_gfmy_del_neutralized", False):
        return  # already wrapped in this process
    if "__del__" not in chrome.__dict__:
        return  # no own __del__ to wrap; do not fabricate one

    original_del = chrome.__dict__["__del__"]

    def _quiet_del(self: Any) -> None:
        # Preserve uc's cleanup (service + browser process + temp profile) for
        # failed constructions; only swallow the redundant-quit error it raises
        # after our safe_quit_driver has already torn the driver down.
        with contextlib.suppress(Exception):
            original_del(self)

    # ``chrome`` is narrowed to ``type`` by the isinstance guard above, which
    # mypy treats as having no assignable ``__del__``/marker attributes. Assign
    # through an ``Any`` alias so the dynamic class patch stays type-clean
    # without resorting to ``setattr`` (which ruff B010 would flag).
    chrome_cls: Any = chrome
    chrome_cls.__del__ = _quiet_del
    chrome_cls._gfmy_del_neutralized = True


def _get_uc_module() -> Any:
    """Lazily import and cache ``undetected_chromedriver``."""

    if _UC_CACHE.module is None:
        module = cast(Any, _load_uc())
        _neutralize_uc_finalizer(module)
        _UC_CACHE.module = module

    return _UC_CACHE.module


def _reset_uc_cache(module: Any | None = None) -> None:
    """Reset the cached ``undetected_chromedriver`` module.

    This helper exists for tests that need to inject a stub without
    importing the real dependency.
    """

    _UC_CACHE.module = module


type ChromeOptions = Any


def get_chrome_version(chrome_path: str, *, prefer_binary: bool = False) -> int | None:
    """Get Chrome version from executable.

    Parameters
    ----------
    chrome_path: str
        Path to the Chrome executable.
    prefer_binary: bool
        When ``True``, skip the Windows registry lookup and query the given
        binary directly via ``--version``. Set this for an explicit/env path
        override: the registry reports the registered default Chrome, which may
        differ from the overridden binary. Auto-detection leaves this ``False``
        so the registry-first fast path is preserved (no behavior change).

    Returns
    -------
    int | None
        The major Chrome version number, or None if it could not be determined.
    """
    try:
        if platform.system() == "Windows":
            # Try the registry first only for auto-detected Chrome. For an
            # explicit/env override the registry may report a different
            # binary's version, so query the selected binary directly instead.
            if _winreg is not None and not prefer_binary:
                try:
                    key = _winreg.OpenKey(
                        _winreg.HKEY_CURRENT_USER, r"Software\Google\Chrome\BLBeacon"
                    )
                    version, _ = _winreg.QueryValueEx(key, "version")
                    _winreg.CloseKey(key)
                    return int(version.split(".")[0])
                except Exception:  # noqa: BLE001 - defensive fallback
                    pass
            # Fallback: run chrome with --version
            result = subprocess.run(
                [chrome_path, "--version"],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            version_match = re.search(r"(\d+)\.\d+\.\d+\.\d+", result.stdout)
            if version_match:
                return int(version_match.group(1))
        else:
            result = subprocess.run(
                [chrome_path, "--version"],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            version_match = re.search(r"(\d+)\.\d+\.\d+\.\d+", result.stdout)
            if version_match:
                return int(version_match.group(1))
    except Exception as err:  # noqa: BLE001 - defensive logging
        LOGGER.debug("Could not determine Chrome version: %s", err)
    return None


def _is_container_login() -> bool:
    """Return True when running inside the docker-login container.

    The entrypoint sets ``GOOGLEFINDMY_CONTAINER_LOGIN=1`` for the standalone
    login process (``Auth/auth_flow.py`` reads the same signal). Inside the
    ``selenium/standalone-chrome`` base image the broad process kills below are
    actively harmful: matching ``chrome``/``chromedriver`` against the *full*
    command line hits the Java Selenium Grid node (its argv references both).
    That node's unexpected exit makes supervisord tear down the whole stack --
    xvfb, vnc and noVNC included -- destroying the very display the login needs.
    undetected-chromedriver manages its own driver lifecycle, so the pre-emptive
    kill is unnecessary here anyway.

    The ancestry filter in ``_terminate_matching_processes`` does **not** make
    this guard redundant: the Grid node is a sibling under supervisord, not an
    ancestor of the login process, so nothing would spare it.
    """
    return os.environ.get("GOOGLEFINDMY_CONTAINER_LOGIN") == "1"


# Depth limit for the ancestry walk. A realistic chain is four to six levels
# (shell -> pytest -> python -m ... -> helper); the limit only guards against a
# corrupted PPID table, it is not a functional bound.
_ANCESTRY_MAX_DEPTH = 64

# ``ps -o pid=,ppid=`` yields exactly these two fields per row.
_PS_ROW_FIELDS = 2


def _read_ppid_from_proc(pid: int) -> int | None:
    """Return the parent PID of *pid* from ``/proc``, or ``None`` if unknown.

    Reads ``/proc/<pid>/status`` rather than ``/proc/<pid>/stat``: the parent PID
    lives in field 4 of ``stat``, but field 2 (``comm``) may itself contain
    spaces and parentheses, so a positional split is only correct after an
    ``rpartition(')')`` dance. ``status`` is line oriented and parses safely.
    """
    try:
        with open(f"/proc/{pid}/status", encoding="utf-8") as handle:
            for line in handle:
                if line.startswith("PPid:"):
                    return int(line.split(":", 1)[1].strip())
    except (OSError, ValueError):  # pragma: no cover - racy/foreign process
        return None
    return None


def _ppid_map_from_ps() -> dict[int, int]:
    """Return a ``{pid: ppid}`` map via ``ps`` for systems without ``/proc``.

    One ``ps`` call for the whole table instead of one call per ancestry level:
    cheaper, and a single seam for tests. The trailing ``=`` in the format
    suppresses the header on both Linux and BSD/macOS.
    """
    mapping: dict[int, int] = {}
    try:
        result = subprocess.run(
            ["ps", "-A", "-o", "pid=,ppid="],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):  # pragma: no cover - defensive
        LOGGER.debug("Could not enumerate processes via ps")
        return mapping
    for line in result.stdout.splitlines():
        parts = line.split()
        if len(parts) < _PS_ROW_FIELDS:
            continue
        try:
            mapping[int(parts[0])] = int(parts[1])
        except ValueError:
            continue
    return mapping


def _protected_pids() -> frozenset[int] | None:
    """Return self plus every ancestor, or ``None`` if the walk was incomplete.

    ``pkill -f``/``pgrep -f`` match the *full command line*, so any ancestor
    whose argv happens to carry the pattern is a target. That is not theory: a
    pytest invocation listing ``tests/test_chrome_driver.py`` was killed by its
    own grandchild (exit 143). Excluding only ``os.getpid()`` would not help,
    because the process that dies is the *grandparent*.

    A partial answer is worse than none: it looks like a protection while the
    grandparent is already unprotected, which is exactly the original bug. So an
    interrupted walk (unreadable ``/proc`` under ``hidepid``, no ``ps``, a
    corrupted table) returns ``None`` and the caller skips the cleanup entirely.
    Skipping is safe -- the pre-kill is best effort -- while a wrong kill is not.
    """
    proc_available = os.path.isdir("/proc/self")
    ppid_map: dict[int, int] = {} if proc_available else _ppid_map_from_ps()

    def _parent_of(pid: int) -> int | None:
        if proc_available:
            parent = _read_ppid_from_proc(pid)
            if parent is not None:
                return parent
            # /proc exists but this entry is unreadable (hidepid, foreign uid).
            # Fall back to ps once instead of silently truncating the chain.
            if not ppid_map:
                ppid_map.update(_ppid_map_from_ps())
        return ppid_map.get(pid)

    protected: set[int] = {os.getpid(), os.getppid()}
    # ``visited`` tracks the walk itself and must stay separate from
    # ``protected``: the latter is pre-seeded with the direct parent, so reusing
    # it as the cycle guard would abort the walk on its very first step.
    current = os.getpid()
    visited: set[int] = {current}
    for _ in range(_ANCESTRY_MAX_DEPTH):
        parent = _parent_of(current)
        if parent is None:
            LOGGER.debug(
                "Could not resolve the parent of PID %s; skipping process cleanup "
                "rather than risking a partial ancestry filter.",
                current,
            )
            return None
        if parent == 0:
            # PPid 0 means the parent is not visible in this PID namespace:
            # ``current`` is PID 1, or a process that entered the namespace
            # from outside (``docker exec``, e.g. a dev container terminal;
            # likewise ``nsenter`` or ``kubectl exec``), whose real parent
            # lives outside the container. Either way there is nothing above
            # it to protect, so the chain is complete.
            return frozenset(protected)
        if parent in visited:
            # A cycle proves the PPID data is inconsistent, not that the chain
            # was walked to the end. Some ancestor above the loop is missing from
            # the set, and signalling it is exactly the failure this prevents.
            LOGGER.debug(
                "Cycle in the PPID chain at PID %s; skipping process cleanup.",
                parent,
            )
            return None
        protected.add(parent)
        visited.add(parent)
        current = parent

    LOGGER.debug(
        "Ancestry walk exceeded %s levels; skipping process cleanup.",
        _ANCESTRY_MAX_DEPTH,
    )
    return None


def _pgrep_pids(pattern: str) -> list[int]:
    """Return the PIDs whose full command line matches *pattern*.

    Same selection semantics as ``pkill -f <pattern>`` (both tools share the
    procps/BSD matcher), but the result is a list we can filter before killing.
    Exit code 1 means "no match" and is not an error.
    """
    try:
        result = subprocess.run(
            ["pgrep", "-f", pattern],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        LOGGER.debug("pgrep unavailable; skipping cleanup for pattern %r", pattern)
        return []
    if result.returncode not in (0, 1):
        LOGGER.debug("pgrep exited with %s for pattern %r", result.returncode, pattern)
        return []
    pids: list[int] = []
    for line in result.stdout.split():
        try:
            pids.append(int(line))
        except ValueError:
            continue
    return pids


def _terminate_matching_processes(pattern: str) -> int:
    """Signal every process matching *pattern*, except self and its ancestors.

    Replaces the historical ``subprocess.run(["pkill", "-f", pattern])``. The
    selection is identical, but ``pkill`` only ever spares *itself* -- not the
    caller, and not the caller's ancestry -- which made the cleanup lethal to its
    own process tree whenever the pattern appeared in an ancestor's command line.
    Doing the selection here keeps the behaviour testable.

    Returns the number of processes that were signalled. Returns ``0`` without
    touching anything when the ancestry could not be resolved completely: a
    partial filter would reproduce the very bug this replaces.
    """
    protected = _protected_pids()
    if protected is None:
        return 0
    signalled = 0
    for pid in _pgrep_pids(pattern):
        if pid <= 1 or pid in protected:
            continue
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            continue  # Already gone between pgrep and kill.
        except PermissionError:
            LOGGER.debug("Not allowed to terminate PID %s", pid)
            continue
        signalled += 1
    return signalled


def _kill_existing_chrome_processes() -> None:
    """Terminate any existing Chrome processes to avoid conflicts.

    This helps prevent issues when Chrome is already running or has zombie processes.
    """
    if _is_container_login():
        # In the selenium/standalone-chrome image a broad ``pkill -f chrome``
        # kills the Grid node and collapses the noVNC/X stack (see
        # _is_container_login). Skip the pre-kill; undetected-chromedriver
        # cleans up its own driver.
        LOGGER.debug(
            "Container login detected; skipping broad Chrome pre-kill to "
            "preserve the Selenium/noVNC stack."
        )
        return
    try:
        if platform.system() == "Windows":
            subprocess.run(
                ["taskkill", "/f", "/im", "chrome.exe"],
                capture_output=True,
                check=False,
            )
        else:
            _terminate_matching_processes("chrome")
        time.sleep(2)  # Allow time for processes to terminate
    except Exception:  # pragma: no cover - defensive, best-effort cleanup
        LOGGER.debug("Failed to kill existing Chrome processes (non-fatal)")


def find_chrome() -> str | None:
    """Locate the Chrome executable on the current system.

    Returns
    -------
    str | None
        The absolute path to the Chrome binary if it could be resolved, otherwise ``None``.
    """
    # Expand %USERNAME% for Windows paths
    username = os.environ.get("USERNAME", os.environ.get("USER", ""))

    possible_paths = [
        # Windows paths
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
        r"C:\ProgramData\chocolatey\bin\chrome.exe",
        os.path.expandvars(
            r"C:\Users\%USERNAME%\AppData\Local\Google\Chrome\Application\chrome.exe"
        ),
        f"C:\\Users\\{username}\\AppData\\Local\\Google\\Chrome\\Application\\chrome.exe",
        # Additional Windows paths for Chrome installed per-user
        os.path.join(
            os.environ.get("LOCALAPPDATA", ""),
            "Google",
            "Chrome",
            "Application",
            "chrome.exe",
        ),
        os.path.join(
            os.environ.get("PROGRAMFILES", ""),
            "Google",
            "Chrome",
            "Application",
            "chrome.exe",
        ),
        os.path.join(
            os.environ.get("PROGRAMFILES(X86)", ""),
            "Google",
            "Chrome",
            "Application",
            "chrome.exe",
        ),
        # Linux paths
        "/usr/bin/google-chrome",
        "/usr/bin/google-chrome-stable",
        "/usr/local/bin/google-chrome",
        "/opt/google/chrome/chrome",
        "/snap/bin/chromium",
        "/usr/bin/chromium",
        "/usr/bin/chromium-browser",
        # macOS paths
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
        os.path.expanduser(
            "~/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
        ),
    ]

    # Filter out empty paths and check for existence
    for path in possible_paths:
        if path and os.path.exists(path):
            LOGGER.debug("Found Chrome at: %s", path)
            return path

    # Use system command to find Chrome
    try:
        if platform.system() == "Windows":
            # Try multiple executable names on Windows
            for name in ["chrome", "google-chrome", "chromium"]:
                chrome_path = shutil.which(name)
                if chrome_path:
                    return chrome_path
            # Try using 'where' command on Windows
            try:
                result = subprocess.run(
                    ["where", "chrome.exe"],
                    capture_output=True,
                    text=True,
                    timeout=5,
                    check=False,
                )
                if result.returncode == 0 and result.stdout.strip():
                    return result.stdout.strip().split("\n")[0]
            except Exception:  # noqa: BLE001 - defensive fallback
                pass
        else:
            for name in [
                "google-chrome",
                "google-chrome-stable",
                "chromium",
                "chromium-browser",
            ]:
                chrome_path = shutil.which(name)
                if chrome_path:
                    return chrome_path
    except Exception:  # pragma: no cover - defensive logging
        LOGGER.exception("Failed to resolve Chrome binary via PATH lookup")

    return None


# Optional BCP-47 language tag for the login browser (e.g. "de-DE", "pt-BR").
# Unset means "do not choose for the user": Chrome keeps its own default.
ENV_LOGIN_LOCALE = "GOOGLEFINDMY_LOGIN_LOCALE"

# A language tag as Chrome accepts it: a two- or three-letter primary language,
# optionally followed by script and region subtags ("de", "de-DE", "zh-Hant-TW").
# Validated rather than passed through for two reasons: the value is spliced into
# a command line, and the primary length limit is what makes a plain mistake
# ("German", "Deutsch") visible instead of silently ineffective.
_LOCALE_PATTERN = re.compile(r"^[A-Za-z]{2,3}(-[A-Za-z0-9]{2,8}){0,2}$")

# The POSIX "no localisation" locale, in the spellings a shell hands out. It is
# not a malformed language tag, it is a stated absence of one, so it must not be
# warned about. That distinction is what gives the setting an opt-out cmd.exe can
# type at all: `login.sh` can express "no preference" as an empty value, but
# cmd.exe DELETES a variable that is set to nothing, so on Windows the empty case
# does not exist and the launcher goes on to ask the OS for its culture. (A bare
# `docker compose run` needs no opt-out: docker-compose.yml reads GFMY_LOCALE and
# nothing else, so it never picks up a host locale to begin with.) The suffix arm
# takes both POSIX separators, `.` for the codeset and `@` for the modifier, the
# same two the normalisation below strips -- otherwise `C@euro` would miss this
# rule and earn the "expected a language tag" warning it is the opposite of.
_NO_LOCALE_PATTERN = re.compile(r"^(C|POSIX)([.@].*)?$")


def _login_locale(env: Mapping[str, str]) -> str | None:
    """Return the requested login language tag, or ``None`` to leave it to Chrome.

    A malformed value is ignored rather than fatal: a login must not fail over a
    cosmetic preference, and the caller cannot fix a typo mid-flow. It is logged
    at warning level so the user learns why their setting had no effect.

    An empty value and the POSIX ``C``/``POSIX`` locale are not malformed, they
    say "no preference", so both return ``None`` in silence. ``C`` is the form
    every caller can express: ``login.sh`` also accepts an empty value, but
    ``login.cmd`` cannot, because cmd.exe deletes a variable set to nothing.

    Note what is validated and what is not: everything from the first ``.`` or
    ``@`` onwards is *dropped*, not inspected, and only the remainder -- with
    ``_`` read as ``-`` -- has to look like a language tag. Together that is what
    makes ``de_DE.UTF-8`` work, and it also
    means ``de-DE.anything`` quietly becomes ``de-DE``. Tightening that would
    have to tell a codeset from a typo -- ``UTF-8``, ``utf8``, ``ISO-8859-1``,
    ``euro`` -- and a false reject there costs the user their language for no
    gain, so the normalisation is logged instead of second-guessed.
    """
    raw = (env.get(ENV_LOGIN_LOCALE) or "").strip()
    if not raw or _NO_LOCALE_PATTERN.match(raw):
        return None
    # Accept the one near-miss worth accepting: POSIX locales ("de_DE.UTF-8",
    # "pt_BR@euro") are what a shell hands out, and translating them costs one
    # line, while rejecting them would send users hunting for the difference
    # between a locale and a language tag.
    candidate = raw.split(".", 1)[0].split("@", 1)[0].replace("_", "-")
    if not _LOCALE_PATTERN.match(candidate):
        LOGGER.warning(
            "Ignoring %s=%r: expected a language tag such as 'de-DE' or 'fr'",
            ENV_LOGIN_LOCALE,
            raw,
        )
        return None
    if candidate != raw:
        # What was missing was the *pairing*: _apply_login_locale already logs
        # the tag that survived, but not what the user actually set, so a value
        # that was merely cut short read exactly like one that was accepted
        # whole. A rejected value announces itself above at warning level.
        LOGGER.debug(
            "Normalised %s=%r to the language tag %r",
            ENV_LOGIN_LOCALE,
            raw,
            candidate,
        )
    return candidate


class _AcceptsChromeArguments(Protocol):
    """The one thing both option builders have in common.

    Documents the requirement; it does not currently enforce it at either call
    site, and saying otherwise would be a control claim this file cannot cash.
    Both callers pass an object typed ``Any`` (the uc module is resolved
    dynamically, ``_selenium_webdriver`` is imported lazily), and mypy checks
    nothing against a protocol when the argument is ``Any``. It becomes binding
    the moment either of those grows a real type, which is the cheapest way to
    have the guarantee waiting rather than to add it later.
    """

    def add_argument(self, argument: str) -> None: ...  # pragma: no cover


def _apply_login_locale(
    options: _AcceptsChromeArguments, env: Mapping[str, str]
) -> str | None:
    """Put the user's language on ``options``, or leave it untouched.

    Every Chrome this module starts goes through one of two option builders, and
    a user who sets the variable means the login they get, not the one strategy
    that happened to win. Keeping the two switches here rather than in each
    builder is the point: a third builder that forgets them is then caught by
    ``test_every_chrome_options_builder_applies_the_login_locale`` -- within
    that test's measured extent, which is module-level ``def``/``async def`` in
    this file that name ``ChromeOptions`` directly. A builder reached through an
    alias or built at import time is outside it, and outside anything short of
    running the code.

    Both switches are needed and neither is optional: ``--lang`` localises the
    browser, ``--accept-lang`` the page Google serves for it. Returns the applied
    tag, or ``None`` when nothing was requested.
    """
    locale = _login_locale(env)
    if locale is None:
        return None
    options.add_argument(f"--lang={locale}")
    options.add_argument(f"--accept-lang={locale}")
    # Logged here rather than left to the callers: a rejected value already says
    # so at warning level, but an accepted one that never reached the browser
    # used to leave no trace at all, which is the harder half to diagnose.
    LOGGER.debug("Login browser language set to %s", locale)
    return locale


def get_options(*, headless: bool = False) -> ChromeOptions:
    """Create Chrome options that match the integration's requirements.

    Parameters
    ----------
    headless: bool
        Whether the browser should run in headless mode.

    Returns
    -------
    undetected_chromedriver.ChromeOptions
        The configured Chrome options instance.
    """

    chrome_options = _get_uc_module().ChromeOptions()
    chrome_options.page_load_strategy = PAGE_LOAD_STRATEGY
    if not headless:
        chrome_options.add_argument("--start-maximized")
    else:
        chrome_options.add_argument("--headless")
    chrome_options.add_argument("--disable-extensions")
    chrome_options.add_argument("--disable-gpu")
    chrome_options.add_argument("--no-sandbox")
    chrome_options.add_argument("--disable-dev-shm-usage")
    # The two flags below relax the browser's own origin isolation. They are
    # under discussion (BSkando/GoogleFindMy-HA#214), so here is what is known:
    #
    # * Scope. ``get_options`` is reached only through ``create_driver``, and
    #   ``create_driver`` only from the manual command-line entry points
    #   (``Auth/auth_flow.py``, ``KeyBackup/shared_key_flow.py``,
    #   ``get_oauth_token.py``). No module Home Assistant loads imports this one:
    #   an import-graph walk from ``__init__.py``, ``config_flow.py`` and
    #   ``eid_resolver.py`` reaches no browser package.
    # * The one exception, stated rather than glossed over.
    #   ``KeyBackup/shared_key_retrieval.py`` -> ``_interactive_flow_hex`` loads
    #   the browser flow through ``importlib.import_module``, which no import
    #   graph sees. Its guard in ``_retrieve_shared_key_hex`` used to ask whether
    #   a terminal was attached, and a foreground Home Assistant answers yes, so
    #   these flags *could* be applied inside the Home Assistant process. That
    #   guard now asks two questions instead: ``GOOGLEFINDMY_CLI_PROCESS``, which
    #   ``main.py`` sets on its own process and Home Assistant never sets, and
    #   whether somebody is there to answer the browser prompt. Either one alone
    #   is refused. That is a default, not a guarantee: the variable is inherited
    #   like any other, and the refusal message deliberately tells an unforeseen
    #   command-line wrapper to set it. Someone who exports it into a Home
    #   Assistant process is answering the question the guard asks.
    # * Provenance. They arrived with commit 5219da9f, described as taken from
    #   the upstream tool. That is not accurate: leonboe1/GoogleFindMyTools sets
    #   exactly three arguments in its own ``get_options`` (``--start-maximized``,
    #   ``--no-sandbox``, ``--disable-dev-shm-usage``) and obtains the same keys
    #   through the same flow without these two.
    # * Second sign that they may be dispensable: our own fallback path,
    #   ``_try_webdriver_manager_fallback``, starts Chrome for the same purpose
    #   and sets neither.
    #
    # Not removed on that evidence alone. Verifying a removal takes a real Google
    # sign-in with 2FA on a real desktop; it cannot be automated, cannot be
    # repeated in CI, and one successful run would not prove it holds for every
    # account and Chrome build. The gain would be zero (no attack path in the
    # Home Assistant runtime, see scope), the loss on a mistake is every user's
    # only route to their own credentials. Whoever removes them owes that
    # measurement.
    chrome_options.add_argument("--disable-web-security")
    chrome_options.add_argument("--allow-running-insecure-content")

    # Language. Nothing here forces one: without the variable Chrome keeps its
    # own default (English in a bare container), which is the right fallback for
    # a login page nobody should have to translate.
    _apply_login_locale(chrome_options, os.environ)

    return chrome_options


def get_driver(
    chrome_path: str | None,
    *,
    chrome_version: int | None = None,
    headless: bool = False,
) -> WebDriver:
    """Initialize and return an undetected Chrome driver.

    Parameters
    ----------
    chrome_path: str | None
        Path to the Chrome executable.
    chrome_version: int | None
        Optional explicit Chrome major version override (highest priority).
    headless: bool
        Whether to run the browser in headless mode.

    Returns
    -------
    WebDriver
        Configured Chrome WebDriver instance.
    """

    options = get_options(headless=headless)
    if chrome_path:
        options.binary_location = chrome_path

    # Apply the same resolution invariant as the main path: never escalate to
    # version_main=None while a version is known (explicit/env/detected).
    # chrome_path here is always an explicit override, so query the binary
    # directly (prefer_binary) instead of trusting the Windows registry.
    detected = (
        get_chrome_version(chrome_path, prefer_binary=True) if chrome_path else None
    )
    resolved_version, _source = _resolve_chrome_version(
        explicit=chrome_version,
        env_raw=os.environ.get(_ENV_CHROME_VERSION),
        detected=detected,
    )

    return cast(
        WebDriver,
        _get_uc_module().Chrome(
            options=options,
            version_main=resolved_version,
            **_driver_executable_kwargs(),
        ),
    )


def _try_webdriver_manager_fallback(
    *, headless: bool = False, resolved_path: str | None = None
) -> WebDriver | None:
    """Try to use webdriver-manager as a fallback for standard Selenium.

    Parameters
    ----------
    headless: bool
        Whether the browser should run without a window, mirroring the
        caller's request to :func:`create_driver`.
    resolved_path: str | None
        The Chrome binary the four earlier strategies were pointed at, or
        ``None`` to let Selenium look for one itself.

    Returns
    -------
    WebDriver | None
        A WebDriver instance if successful, otherwise None.
    """
    if not _WEBDRIVER_MANAGER_AVAILABLE:
        LOGGER.debug("webdriver-manager not available, skipping fallback")
        return None

    driver: WebDriver | None = None
    try:
        LOGGER.info("Attempting webdriver-manager fallback...")
        service = _chrome_service_cls(_chrome_driver_manager_cls().install())
        options = _selenium_webdriver.ChromeOptions()
        options.page_load_strategy = PAGE_LOAD_STRATEGY
        # Still not a copy of get_options(): the two origin-isolation flags it
        # sets are absent here on purpose, and their absence is the evidence
        # that they are dispensable (see the note there). What does belong on
        # every path is what the *caller* asked for, and strategy 5 used to be
        # the one path that forgot it (Codex review, PR #1261).
        #
        # What is applied here, and why each is not optional:
        #   - the page load strategy: the sign-in flows wait for the page
        #     themselves and must not block in the navigation instead.
        #   - the window mode: a visible window is useless in an environment
        #     that has no display, which is exactly the one that asked for
        #     headless. --disable-gpu rides along because get_options() sets it
        #     unconditionally and headless without it is the documented failure
        #     combination on older builds and on Windows.
        #   - the Chrome binary: the four earlier strategies all honour
        #     GOOGLEFINDMY_CHROME_PATH, so a fallback that starts whatever
        #     Chrome happens to be on PATH either fails on a machine that has
        #     none, or silently runs a different browser than the user chose.
        #   - the language: the sign-in page has to be readable whichever
        #     strategy opened it.
        #
        # Still *not* honoured here, and for a measured reason rather than a
        # suspected one: the resolved Chrome major version. webdriver-manager
        # (measured against 4.1.2) takes it as
        # ChromeDriverManager(driver_version=...) and passes that string
        # verbatim to get_url_for_version_and_platform, which selects from the
        # Chrome-for-Testing list by *substring* and then takes the last match.
        # Measured against a synthetic known-good list: a pin on the newest
        # milestone does resolve correctly, but "120" selects 133.0.6943.120,
        # because that build's patch component contains those digits. So the pin
        # is honoured or silently redirected to an unrelated newer driver
        # depending on what else is in the list -- and the silent case is the
        # likely one here, since users reach for GOOGLEFINDMY_CHROME_VERSION
        # precisely when their Chrome is *behind* the stable channel. The
        # library's own major-to-full resolution runs only when driver_version
        # is left unset, and starts from the browser it detects rather than from
        # the version we resolved. Honouring the pin properly therefore means a
        # signature change here plus an HTTP call of our own against the
        # Chrome-for-Testing metadata -- a bad trade on a last-resort path whose
        # job is to produce *some* working driver.
        if headless:
            options.add_argument("--headless")
            options.add_argument("--disable-gpu")
        else:
            options.add_argument("--start-maximized")
        if resolved_path:
            options.binary_location = resolved_path
        options.add_argument("--no-sandbox")
        options.add_argument("--disable-dev-shm-usage")
        _apply_login_locale(options, os.environ)

        driver = cast(
            WebDriver,
            _selenium_webdriver.Chrome(service=service, options=options),
        )
        LOGGER.warning(
            "Started using webdriver-manager (standard Selenium). "
            "This uses standard Selenium without bot detection bypass!"
        )
        return driver
    except Exception as err:  # noqa: BLE001 - fallback should not raise
        _quit_driver(driver)
        LOGGER.debug("webdriver-manager fallback failed: %s", err)
        return None


def _print_status(text: str) -> None:
    """Print a line whose failure must not matter.

    A closed stdout (``... | tee log`` ended by the same Ctrl+C) would otherwise
    replace the real outcome and, from a ``finally``, keep the browser open.
    """
    with contextlib.suppress(OSError, ValueError):
        print(text, flush=True)


def wait_for_page_load(
    driver: RemoteWebDriver,
    timeout: float = PAGE_LOAD_WAIT_S,
    *,
    quiet: bool = False,
    enough: Callable[[RemoteWebDriver], bool] | None = None,
) -> bool:
    """Wait until the current page finished loading; False when time ran out.

    With ``enough`` the wait also ends, with False, as soon as that check on the
    unfinished page is true: the caller then has what it needs.

    Needed because navigation itself no longer waits (``PAGE_LOAD_STRATEGY``).
    A page that never finishes is not an error: the caller decides what it can
    still do with it. Chromedriver ends a script after 30 s with
    ``TimeoutException`` while the server has not answered yet, so that type
    means "not loaded so far" here and the question is asked again. Every other
    driver error (closed window, crash) passes through unchanged. A slow page gets
    one line when the wait shows and one when it is over; ``quiet`` drops both for
    the automated path, which prints nothing.
    """
    start = _monotonic()
    notice_due = not quiet
    loaded = False
    satisfied = False
    while True:
        with contextlib.suppress(TimeoutException):
            loaded = driver.execute_script("return document.readyState") == "complete"
            satisfied = not loaded and enough is not None and enough(driver)
        elapsed = _monotonic() - start
        if loaded or satisfied or elapsed >= timeout:
            LOGGER.debug("Page finished loading: %s, after %.0f s", loaded, elapsed)
            if not quiet and not notice_due:
                _print_status(PAGE_WAIT_OVER_MESSAGE)
            return loaded
        if notice_due and elapsed >= _PAGE_LOAD_NOTICE_S:
            notice_due = False
            _print_status(PAGE_STILL_LOADING_MESSAGE)
        _sleep(_PAGE_LOAD_POLL_S)


class LoginLoadReport:
    """Print CPU and memory load at a few moments of one sign-in.

    A sign-in that fails on a small machine looks the same in the log as one
    that fails for another reason; these lines tell them apart. They are printed
    rather than logged because the login tool shows log records below WARNING
    only with ``--debug``. CPU is the average since the previous moment, so the
    first line has none. Without a readable ``/proc`` nothing is printed: a
    diagnostic line must never end a login. ``quiet`` is the automated path,
    which prints nothing at all.
    """

    def __init__(
        self, step: str, *, quiet: bool = False, proc: Path = Path("/proc")
    ) -> None:
        self._step = step
        self._quiet = quiet
        self._proc = proc
        self._cpu: _CpuTimes | None = None

    @classmethod
    def begin(cls, step: str, *, quiet: bool = False) -> LoginLoadReport:
        """Start the report of one sign-in with the line before the browser."""
        load = cls(step, quiet=quiet)
        load.report("before the browser start")
        return load

    def report(self, moment: str) -> None:
        """Print one line for ``moment``; skip whatever cannot be read."""
        if self._quiet:
            return
        previous, self._cpu = self._cpu, _read_cpu_times(self._proc)
        parts = [
            part
            for part in (_cpu_load(previous, self._cpu), _memory_load(self._proc))
            if part is not None
        ]
        if parts:
            _print_status(
                f"[AuthFlow] System load, {self._step}, {moment}: {', '.join(parts)}."
            )


class _CpuTimes(NamedTuple):
    """Counters of the ``cpu`` line in ``/proc/stat``, in clock ticks."""

    total: int
    idle: int
    iowait: int
    cores: int


def _read_cpu_times(proc: Path) -> _CpuTimes | None:
    """Read the summed CPU counters, or ``None`` when they are not readable."""
    try:
        lines = (proc / "stat").read_text(encoding="ascii").splitlines()
        # user nice system idle iowait irq softirq steal; the guest columns
        # after them are already part of user and nice.
        ticks = [int(value) for value in lines[0].split()[1:9]]
        return _CpuTimes(
            total=sum(ticks),
            idle=ticks[3],
            iowait=ticks[4],
            cores=sum(re.match(r"cpu\d", line) is not None for line in lines),
        )
    except (OSError, ValueError, IndexError):
        return None


def _cpu_load(before: _CpuTimes | None, now: _CpuTimes | None) -> str | None:
    """Describe the average CPU load between two readings."""
    if before is None or now is None or now.total <= before.total:
        return None
    total = now.total - before.total
    # The kernel documents that iowait may decrease; never print below zero.
    iowait = max(0, now.iowait - before.iowait)
    busy = max(0, total - (now.idle - before.idle) - iowait)
    return (
        f"CPU {100 * busy / total:.0f}% busy, "
        f"{100 * iowait / total:.0f}% waiting for disk ({now.cores} cores)"
    )


def _memory_load(proc: Path) -> str | None:
    """Describe the available memory, or ``None`` when it is not readable."""
    try:
        lines = (proc / "meminfo").read_text(encoding="ascii").splitlines()
        kib = {line.split(":")[0]: int(line.split()[1]) for line in lines}
        available, total = kib["MemAvailable"], kib["MemTotal"]
    except (OSError, ValueError, IndexError, KeyError):
        return None
    return f"memory {available // 1024} of {total // 1024} MiB available"


def safe_quit_driver(driver: RemoteWebDriver | None) -> None:
    """Safely quit the Chrome driver, handling WinError 6 and other errors.

    Parameters
    ----------
    driver: RemoteWebDriver | None
        The WebDriver instance to quit, or None.
    """
    if driver is None:
        return

    try:
        # Try normal quit first
        driver.quit()
    except OSError as err:
        # Handle "WinError 6: The handle is invalid" and similar errors
        LOGGER.debug("OSError during driver quit (usually harmless): %s", err)
    except Exception as err:  # noqa: BLE001 - cleanup should not raise
        LOGGER.debug("Error during driver quit: %s", err)
    finally:
        # Force kill any remaining processes
        try:
            if _is_container_login():
                # ``pkill -f chromedriver`` would also match the Selenium Grid
                # node and tear down the shared noVNC/X stack (see
                # _is_container_login). ``driver.quit()`` above already released
                # this driver, so leave the shared container stack alone.
                LOGGER.debug(
                    "Container login detected; skipping chromedriver "
                    "force-kill to preserve the Selenium/noVNC stack."
                )
            elif platform.system() == "Windows":
                subprocess.run(
                    ["taskkill", "/f", "/im", "chromedriver.exe"],
                    capture_output=True,
                    check=False,
                )
            else:
                _terminate_matching_processes("chromedriver")
        except Exception:  # noqa: BLE001 - cleanup should not raise
            pass


def _quit_driver(driver: WebDriver | None) -> None:
    """Silently quit a partially-initialized driver to avoid leftover Chrome windows."""
    if driver is not None:
        with contextlib.suppress(Exception):
            driver.quit()


def create_driver(
    chrome_path: str | None = None,
    *,
    chrome_version: int | None = None,
    headless: bool = False,
) -> WebDriver:
    """Backward-compatible wrapper for driver creation with multiple fallbacks.

    Attempts driver creation in this order:
    1. Standard creation with version_main for Chrome version compatibility
    2. Fallback with explicit Chrome path from system
    3. Fallback without specifying version
    4. Headless mode
    5. webdriver-manager fallback (standard Selenium)

    On Windows, ``undetected_chromedriver`` may fail with ``WinError 32``
    (file in use) if a previous ChromeDriver process hasn't fully released
    its lock on ``chromedriver.exe``.  This function retries up to 3 times
    with a short delay to handle transient file locks.
    """
    max_retries = 3
    for attempt in range(max_retries):
        try:
            return _create_driver_inner(
                chrome_path=chrome_path,
                chrome_version=chrome_version,
                headless=headless,
            )
        except (PermissionError, OSError) as err:
            # WinError 32 (file in use) or WinError 183 (file already exists)
            err_str = str(err)
            is_file_lock = "WinError 32" in err_str or "WinError 183" in err_str
            if not is_file_lock or attempt >= max_retries - 1:
                raise
            LOGGER.info(
                "ChromeDriver file lock detected (attempt %d/3), "
                "waiting for lock release...",
                attempt + 1,
            )
            time.sleep(3)
        except RuntimeError:
            if attempt >= max_retries - 1 or platform.system() != "Windows":
                raise
            # All strategies failed — on Windows this may be due to file locks;
            # retry after a delay.
            LOGGER.info(
                "All ChromeDriver strategies failed (attempt %d/3), "
                "retrying after delay...",
                attempt + 1,
            )
            time.sleep(3)

    # Should not reach here, but satisfy type checker
    return _create_driver_inner(  # pragma: no cover - loop always returns or raises
        chrome_path=chrome_path, chrome_version=chrome_version, headless=headless
    )


def _is_file_lock_error(err: BaseException) -> bool:
    """Check if an exception is a Windows file lock error (WinError 32/183)."""
    msg = str(err)
    return "WinError 32" in msg or "WinError 183" in msg


def _is_version_mismatch_error(err: BaseException) -> bool:
    """Check if an exception looks like a Chrome/driver version mismatch.

    undetected-chromedriver surfaces Selenium's "only supports Chrome version N"
    message when the driver and the installed browser disagree on the version.
    """
    return "only supports Chrome version" in str(err)


def _log_version_mismatch_hint(
    error: BaseException | None,
    *,
    detected_version: int | None,
    resolved_version: int | None,
    version_source: str,
) -> None:
    """Log an actionable hint when the last failure was a version mismatch.

    Replaces Selenium's bare "only supports Chrome version" line with the
    detected/used versions, the override source and how to pin a version.
    """
    if error is None or not _is_version_mismatch_error(error):
        return
    LOGGER.error(
        "Chrome/driver version mismatch (detected: %s, requested/used: %s, "
        "source: %s). Pin a matching major version via --chrome-version or the "
        "%s environment variable (set it to your installed Chrome major "
        "version).",
        detected_version or "Unknown",
        resolved_version or "Unknown",
        version_source,
        _ENV_CHROME_VERSION,
    )


def _major_from_version_string(value: object) -> int | None:
    """Parse the leading integer major from a Chrome capability version string.

    Chrome reports ``browserVersion`` as ``"150.0.7258.66"`` and
    ``chromedriverVersion`` as ``"150.0.7258.66 (<hash>)"``; both start with the
    major. Returns ``None`` for anything unparseable so the guard degrades to a
    debug log instead of raising.
    """
    if not isinstance(value, str):
        return None
    head = value.strip().split(".", 1)[0]
    try:
        return int(head)
    except ValueError:
        return None


def _warn_on_driver_version_mismatch(
    driver: WebDriver, *, detected_version: int | None
) -> None:
    """Warn if the live ChromeDriver major differs from the running Chrome major.

    Runs AFTER a driver was constructed successfully. It compares the majors of
    the session that actually launched -- Chrome (``browserVersion``) against
    ChromeDriver (``chrome.chromedriverVersion``) -- and, defensively,
    cross-checks the detected Chrome major. Missing or unparseable capabilities
    degrade to a debug log. This guard NEVER raises and NEVER aborts a working
    session: a mismatch that still produced a driver is warned about, not
    treated as a failure (the runtime path stays non-fatal; the hard check lives
    at image build time).
    """
    try:
        caps = getattr(driver, "capabilities", None)
        if not isinstance(caps, dict):
            LOGGER.debug(
                "Driver exposes no capabilities mapping; skipping version guard."
            )
            return
        browser_major = _major_from_version_string(caps.get("browserVersion"))
        chrome_caps = caps.get("chrome")
        driver_major = _major_from_version_string(
            chrome_caps.get("chromedriverVersion")
            if isinstance(chrome_caps, dict)
            else None
        )
        if browser_major is None or driver_major is None:
            LOGGER.debug(
                "Version guard incomplete (chrome major: %s, driver major: %s); "
                "capabilities missing expected keys.",
                browser_major,
                driver_major,
            )
            return
        if browser_major != driver_major:
            LOGGER.warning(
                "ChromeDriver major %s does not match the running Chrome major "
                "%s. The session started, but if location requests fail, pin the "
                "major via the %s environment variable.",
                driver_major,
                browser_major,
                _ENV_CHROME_VERSION,
            )
        elif detected_version is not None and detected_version != browser_major:
            LOGGER.debug(
                "Detected Chrome major %s differs from the live session's Chrome "
                "major %s (the driver major %s matches the session).",
                detected_version,
                browser_major,
                driver_major,
            )
    except Exception as err:  # noqa: BLE001 - a guard must never break driver creation
        LOGGER.debug("Post-construction version guard skipped: %s", err)


def _parse_env_version(env_raw: str | None) -> int | None:
    """Parse a ``GOOGLEFINDMY_CHROME_VERSION`` value into a major version int.

    An unset, empty or whitespace-only value yields ``None``. A non-integer
    value is ignored with a warning (so resolution falls through to the next
    lower-priority source) rather than raising.
    """
    if env_raw is None:
        return None
    stripped = env_raw.strip()
    if not stripped:
        return None
    try:
        return int(stripped)
    except ValueError:
        LOGGER.warning(
            "Ignoring invalid %s=%r (not an integer); "
            "falling back to lower-priority source",
            _ENV_CHROME_VERSION,
            env_raw,
        )
        return None


def _resolve_chrome_version(
    *, explicit: int | None, env_raw: str | None, detected: int | None
) -> tuple[int | None, str]:
    """Resolve the effective Chrome major version and its provenance.

    Priority: ``explicit`` (CLI) > environment variable > ``detected`` (auto).
    Returns ``(version, source)`` where ``source`` is one of ``"cli"``,
    ``"env"``, ``"auto"`` or ``"none"``. An invalid/empty env value is skipped
    (see :func:`_parse_env_version`).
    """
    if explicit is not None:
        return explicit, "cli"
    parsed_env = _parse_env_version(env_raw)
    if parsed_env is not None:
        return parsed_env, "env"
    if detected is not None:
        return detected, "auto"
    return None, "none"


def _resolve_chrome_path(
    *, explicit: str | None, env_raw: str | None, detected: str | None
) -> tuple[str | None, str]:
    """Resolve the effective Chrome binary path and its provenance.

    Priority: ``explicit`` (CLI) > environment variable > ``detected`` (auto).
    An empty/whitespace-only env value is treated as unset. The three sources
    are kept separate on purpose: collapsing ``explicit or detected`` before
    consulting the env var would make the env unreachable between CLI and auto.
    Returns ``(path, source)``.
    """
    if explicit:
        return explicit, "cli"
    if env_raw and env_raw.strip():
        return env_raw.strip(), "env"
    if detected:
        return detected, "auto"
    return None, "none"


def _try_strategy_default(
    *, resolved_path: str | None, version_main: int | None, headless: bool
) -> tuple[WebDriver | None, BaseException | None]:
    """Strategy 1: default creation, passing ``version_main`` if detected.

    Returns ``(driver, error)``. ``driver`` is ``None`` on failure and ``error``
    is the caught exception (``None`` on success), letting the caller track
    ``all_file_lock`` and surface a version-mismatch hint on total failure.
    """
    driver: WebDriver | None = None
    try:
        options = get_options(headless=headless)
        if resolved_path:
            options.binary_location = resolved_path
        driver = cast(
            WebDriver,
            _get_uc_module().Chrome(
                options=options,
                version_main=version_main,
                **_driver_executable_kwargs(),
            ),
        )
        LOGGER.debug("ChromeDriver started successfully.")
        return driver, None
    except Exception as err:  # noqa: BLE001
        _quit_driver(driver)
        LOGGER.warning("Strategy 1 (default) failed: %s", err)
        return None, err


def _try_strategy_explicit_path(
    *, resolved_path: str, version_main: int | None, headless: bool
) -> tuple[WebDriver | None, BaseException | None]:
    """Strategy 2: pass ``browser_executable_path`` explicitly.

    See :func:`_try_strategy_default` for the return contract.
    """
    driver: WebDriver | None = None
    try:
        options = get_options(headless=headless)
        driver = cast(
            WebDriver,
            _get_uc_module().Chrome(
                options=options,
                version_main=version_main,
                browser_executable_path=resolved_path,
                **_driver_executable_kwargs(),
            ),
        )
        LOGGER.debug("ChromeDriver started with browser_executable_path.")
        return driver, None
    except Exception as err:  # noqa: BLE001
        _quit_driver(driver)
        LOGGER.warning("Strategy 2 (explicit path) failed: %s", err)
        return None, err


def _try_strategy_no_version(
    *, resolved_path: str | None, headless: bool
) -> tuple[WebDriver | None, BaseException | None]:
    """Strategy 3: attempt creation without specifying a version.

    See :func:`_try_strategy_default` for the return contract.
    """
    driver: WebDriver | None = None
    try:
        options = get_options(headless=headless)
        if resolved_path:
            options.binary_location = resolved_path
        driver = cast(
            WebDriver,
            _get_uc_module().Chrome(
                options=options, version_main=None, **_driver_executable_kwargs()
            ),
        )
        LOGGER.debug("ChromeDriver started without explicit version.")
        return driver, None
    except Exception as err:  # noqa: BLE001
        _quit_driver(driver)
        LOGGER.warning("Strategy 3 (no version) failed: %s", err)
        return None, err


def _try_strategy_headless(
    *, resolved_path: str | None, version_main: int | None
) -> tuple[WebDriver | None, BaseException | None]:
    """Strategy 4: retry in headless mode.

    See :func:`_try_strategy_default` for the return contract.
    """
    LOGGER.info("Trying headless mode...")
    driver: WebDriver | None = None
    try:
        headless_options = get_options(headless=True)
        if resolved_path:
            headless_options.binary_location = resolved_path
        driver = cast(
            WebDriver,
            _get_uc_module().Chrome(
                options=headless_options,
                version_main=version_main,
                **_driver_executable_kwargs(),
            ),
        )
        LOGGER.debug("ChromeDriver started in headless mode.")
        return driver, None
    except Exception as err:  # noqa: BLE001
        _quit_driver(driver)
        LOGGER.warning("Strategy 4 (headless) failed: %s", err)
        return None, err


def _create_driver_inner(
    chrome_path: str | None = None,
    *,
    chrome_version: int | None = None,
    headless: bool = False,
) -> WebDriver:
    """Internal driver creation, orchestrating the strategy fallbacks.

    Resolution follows the layered chain CLI argument > environment variable >
    auto-detection for both the Chrome path and the Chrome version. The version
    is resolved independently of the path so an explicit version override still
    applies when no binary path can be located.
    """
    # Kill any existing Chrome processes to avoid conflicts
    _kill_existing_chrome_processes()

    # Resolve path and version from their three independent sources. The sources
    # are kept separate (no chrome_path-or-find_chrome collapse) so the env var
    # can take effect between an explicit argument and auto-detection.
    resolved_path, path_source = _resolve_chrome_path(
        explicit=chrome_path,
        env_raw=os.environ.get(_ENV_CHROME_PATH),
        detected=find_chrome(),
    )
    # For an explicit/env path override, bypass the Windows registry so the
    # overridden binary's own version is detected (the registry reports the
    # registered default Chrome). Auto-detection keeps the registry-first path.
    detected_version = (
        get_chrome_version(resolved_path, prefer_binary=path_source != "auto")
        if resolved_path
        else None
    )
    if detected_version:
        LOGGER.debug("Detected Chrome version: %d", detected_version)
    resolved_version, version_source = _resolve_chrome_version(
        explicit=chrome_version,
        env_raw=os.environ.get(_ENV_CHROME_VERSION),
        detected=detected_version,
    )
    if resolved_version is not None and resolved_path is None:
        LOGGER.warning(
            "Chrome version override is set (version=%s, source=%s) but no Chrome "
            "binary path could be resolved; undetected-chromedriver must locate "
            "Chrome on its own (binary_location/browser_executable_path unset).",
            resolved_version,
            version_source,
        )

    # Build the ordered list of strategy attempts. Strategy 2 only applies when
    # a path is resolved; strategy 3 (let uc pick the version) only when no
    # version could be resolved -- with a known version it would duplicate
    # strategy 1 and, in the old code, escalate to the latest stable driver;
    # strategy 4 (headless retry) only when not already headless. Every strategy
    # uses resolved_version so we never escalate to None while a version is
    # known. Each attempt returns (driver, saw_non_file_lock_error).
    attempts: list[Callable[[], tuple[WebDriver | None, BaseException | None]]] = [
        lambda: _try_strategy_default(
            resolved_path=resolved_path,
            version_main=resolved_version,
            headless=headless,
        )
    ]
    if resolved_path:
        attempts.append(
            lambda: _try_strategy_explicit_path(
                resolved_path=resolved_path,
                version_main=resolved_version,
                headless=headless,
            )
        )
    if resolved_version is None:
        attempts.append(
            lambda: _try_strategy_no_version(
                resolved_path=resolved_path, headless=headless
            )
        )
    if not headless:
        attempts.append(
            lambda: _try_strategy_headless(
                resolved_path=resolved_path, version_main=resolved_version
            )
        )

    # Track whether all failures are file-lock related (Windows) and keep the
    # last error so we can surface a targeted version-mismatch hint.
    all_file_lock = True
    last_error: BaseException | None = None
    for attempt in attempts:
        driver, error = attempt()
        if driver is not None:
            _warn_on_driver_version_mismatch(driver, detected_version=detected_version)
            return driver
        if error is not None:
            last_error = error
            if not _is_file_lock_error(error):
                all_file_lock = False

    # Strategy 5: webdriver-manager fallback
    fallback_driver = _try_webdriver_manager_fallback(
        headless=headless, resolved_path=resolved_path
    )
    if fallback_driver is not None:
        _warn_on_driver_version_mismatch(
            fallback_driver, detected_version=detected_version
        )
        return fallback_driver

    # If all failures were file-lock related, raise PermissionError so the
    # outer retry loop in create_driver() can wait and retry.
    if all_file_lock and platform.system() == "Windows":
        raise PermissionError(
            "All ChromeDriver strategies failed due to file lock (WinError 32/183). "
            "A previous ChromeDriver process may still be running."
        )

    # All strategies failed -- report detected vs. used version and its source
    # so the failure is diagnosable instead of just echoing Selenium's raw line.
    _log_version_mismatch_hint(
        last_error,
        detected_version=detected_version,
        resolved_version=resolved_version,
        version_source=version_source,
    )
    # A package that cannot be loaded is not a driver problem, and the advice
    # below does not address it. Raised after the strategies and the
    # webdriver-manager fallback have had their turn, so nothing that could
    # still have worked is cut short; only the wording of the final failure
    # changes.
    if isinstance(last_error, BrowserPackagesUnusable):
        raise last_error

    raise RuntimeError(
        "Failed to start ChromeDriver after all attempts.\n"
        "Possible solutions:\n"
        "1. Make sure Google Chrome is installed and up-to-date\n"
        "2. Try: pip install --upgrade undetected-chromedriver selenium webdriver-manager\n"
        f"3. Current detected path: {resolved_path or 'None'}\n"
        f"4. detected: {detected_version or 'Unknown'}; "
        f"requested/used: {resolved_version or 'Unknown'}; source: {version_source}\n"
        "5. Check if Chrome is blocked by antivirus or firewall"
    )
