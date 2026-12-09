# tests/fixtures/stop_probe/write_end.py
"""Start the login CLI and wait for SIGTERM at the end of sign-in 2 of 2.

``docker stop`` sends SIGTERM from outside the process. The argument names the
moment the caller sends it at:

``write``
    The one write of the bundle (``_FileCache._write_now``) is under way. The
    stand-in for ``_atomic_write_json`` writes ``WRITE_STARTED`` to stderr and
    blocks for one second before it writes, standing in for a slow disk.
``wait``
    The bundle has no push data yet and the run waits for them. The stand-in for
    ``_setup_fcm_receiver`` writes ``PUSH_WAIT_STARTED`` to stderr.
``wait-other-thread``
    As ``wait``, but the probe stops itself: half a second into the wait a
    second thread sends SIGTERM to itself and writes ``SIGNAL_SENT``. The
    kernel may hand the SIGTERM of ``docker stop`` to any thread; this one
    takes it on purpose, so the main thread's ``select`` is not interrupted.

The stand-in for the menu that follows the write block writes ``MENU_REACHED``
to stderr, so the caller can see that a stop went unnoticed. Network access and
sign-in 1 of 2 are replaced by stand-ins; the write block, the stop handling and
the event loop are the CLI's own. The caller sets ``GOOGLEFINDMY_SECRETS_PATH``
and puts the repository root on ``PYTHONPATH``.
"""

from __future__ import annotations

import os
import signal
import sys
import threading
import time
from pathlib import Path
from typing import Any

import aiohttp

from custom_components.googlefindmy import main as cli_main
from custom_components.googlefindmy.NovaApi.ListDevices import (
    nbe_list_devices as nbe,
)

_PUSH_DATA: dict[str, Any] = {
    "gcm": {"android_id": "1", "security_token": "2"},
    "fcm": {"registration": {"token": "push-token"}},
}


class _Session:
    async def __aenter__(self) -> _Session:
        return self

    async def __aexit__(self, *exc: object) -> bool:
        return False


class _Fcm:
    async def async_stop(self) -> None:
        return None


def _session(*_args: object, **_kwargs: object) -> _Session:
    return _Session()


def _connector(**_kwargs: object) -> object:
    return object()


async def _menu(**_kwargs: object) -> None:
    print("MENU_REACHED", file=sys.stderr, flush=True)


def _signed_in() -> None:
    """Stand in for sign-in 1; the stored username is enough here."""


async def _aas(cache: Any) -> None:
    await cache.set("aas_token", "aas_et/TOKEN")


async def _vault(cache: Any) -> None:
    await cache.set("shared_key", "aa" * 32)
    await cache.set("owner_key", "bb" * 32)
    await cache.set("owner_key_versions", [1])


async def _clear_adm(cache: Any) -> None:
    cache.sync_pop("adm_token_user@example.com")


async def _push_data_at_once(cache: Any) -> _Fcm:
    await cache.set("fcm_credentials", _PUSH_DATA)
    return _Fcm()


async def _push_data_never(_cache: Any) -> _Fcm:
    print("PUSH_WAIT_STARTED", file=sys.stderr, flush=True)
    return _Fcm()


async def _push_data_never_stopped_by_a_thread(_cache: Any) -> _Fcm:
    def _stop_from_this_thread() -> None:
        time.sleep(0.5)  # the run is asleep in the push wait by then
        signal.pthread_kill(threading.get_ident(), signal.SIGTERM)
        print("SIGNAL_SENT", file=sys.stderr, flush=True)

    threading.Thread(target=_stop_from_this_thread, daemon=True).start()
    return _Fcm()


def _install_slow_bundle_write() -> None:
    real_write = cli_main._atomic_write_json

    def _slow_write(target: Path, data: dict[str, Any]) -> None:
        if "shared_key" in data:
            print("WRITE_STARTED", file=sys.stderr, flush=True)
            time.sleep(1.0)
        real_write(target, data)

    setattr(cli_main, "_atomic_write_json", _slow_write)  # noqa: B010


def main() -> None:
    """Patch the stand-ins in and start the CLI through its real entry point."""
    moment = sys.argv[1]
    os.environ.pop("GOOGLEFINDMY_ENTRY_ID", None)
    setattr(aiohttp, "ClientSession", _session)  # noqa: B010
    setattr(aiohttp, "TCPConnector", _connector)  # noqa: B010
    setattr(nbe, "_async_cli_main", _menu)  # noqa: B010
    setattr(cli_main, "_ensure_authenticated", _signed_in)  # noqa: B010
    setattr(cli_main, "_ensure_aas_token", _aas)  # noqa: B010
    setattr(cli_main, "_ensure_vault_keys", _vault)  # noqa: B010
    setattr(cli_main, "_clear_stale_adm_token", _clear_adm)  # noqa: B010
    if moment == "write":
        setattr(cli_main, "_setup_fcm_receiver", _push_data_at_once)  # noqa: B010
        _install_slow_bundle_write()
    elif moment in ("wait", "wait-other-thread"):
        receiver = (
            _push_data_never
            if moment == "wait"
            else _push_data_never_stopped_by_a_thread
        )
        setattr(cli_main, "_setup_fcm_receiver", receiver)  # noqa: B010
        # A poll step far longer than the caller's bound: no timer wakes the
        # loop, so the stop only ends the run in time if the signal handler
        # wakes ``select`` itself.
        setattr(cli_main, "_PUSH_REGISTRATION_WAIT_S", 120.0)  # noqa: B010
        setattr(cli_main, "_PUSH_REGISTRATION_POLL_S", 60.0)  # noqa: B010
    else:
        raise SystemExit(f"unknown moment {moment!r}")
    cli_main._main([])


if __name__ == "__main__":
    main()
