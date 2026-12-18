# tests/test_main_account_mismatch.py
"""Sign-in 1 of 2 compares the signed-in account with the credential file.

The first sign-in used to keep the ``username`` of ``secrets.json`` whatever
account the browser signed in with, so a prefilled file or a ``--reauth`` run
for another account ended in a bundle that mixed two accounts. ``main`` now
compares the detected account with the file before anything is written:

* without ``--reauth`` a different account ends the run with status 3 and the
  file stays as it was;
* with ``--reauth`` the detected account replaces ``username``;
* ``--no-account-check`` keeps the old behaviour.

Every message carries masked addresses only (AGENTS.md section 5).
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from custom_components.googlefindmy import main as cli_main

_EXIT_ACCOUNT_MISMATCH = 3


def _setup(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    stored: dict[str, Any],
    detected: str | None,
) -> tuple[Path, list[dict[str, Any]]]:
    """Point the CLI at a temporary file and stub the browser sign-in."""

    path = tmp_path / "secrets.json"
    path.write_text(json.dumps(stored), encoding="utf-8")
    monkeypatch.setenv("GOOGLEFINDMY_SECRETS_PATH", str(path))
    monkeypatch.delenv("GOOGLEFINDMY_CONTAINER_LOGIN", raising=False)
    monkeypatch.setattr(
        cli_main, "_run_oauth_flow_or_exit", lambda flow: ("oauth2_4/NEW", detected)
    )
    writes: list[dict[str, Any]] = []
    real_write = cli_main._atomic_write_json

    def _spy(target: Path, data: dict[str, Any]) -> None:
        writes.append(dict(data))
        real_write(target, data)

    monkeypatch.setattr(cli_main, "_atomic_write_json", _spy)
    # The warning reads the file and may wait for Enter (tests/AGENTS.md).
    monkeypatch.setattr(
        cli_main, "_warn_before_replacing_unconsumed_bundle", lambda: None
    )
    monkeypatch.setattr(cli_main, "_register_file_cache", lambda entry: object())
    monkeypatch.setattr(cli_main, "_run_cli_bootstrap", lambda *a: None)

    def _run(coro: object) -> int:
        close: Callable[[], None] | None = getattr(coro, "close", None)
        if close is not None:
            close()
        return 0

    monkeypatch.setattr(asyncio, "run", _run)
    return path, writes


def _stored(path: Path) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def _assert_masked_only(text: str) -> None:
    assert "alice@example.com" not in text
    assert "bob@example.com" not in text


def test_a_different_account_ends_the_run_and_saves_nothing(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """No ``--reauth``, another account: status 3, file untouched."""

    path, writes = _setup(
        monkeypatch,
        tmp_path,
        {"username": "alice@example.com", "shared_key": "ab" * 32},
        "bob@example.com",
    )
    before = path.read_bytes()

    with pytest.raises(SystemExit) as excinfo:
        cli_main._main([])

    assert excinfo.value.code == _EXIT_ACCOUNT_MISMATCH
    assert path.read_bytes() == before
    assert writes == []
    err = capsys.readouterr().err
    assert "a***@example.com" in err
    assert "b***@example.com" in err
    assert "Nothing was saved." in err
    assert "--reauth" in err
    _assert_masked_only(err)


def test_case_and_surrounding_spaces_do_not_count(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The same account in another spelling signs in as before."""

    path, _ = _setup(
        monkeypatch, tmp_path, {"username": "Alice@Example.com"}, "  alice@example.com "
    )

    cli_main._main([])

    stored = _stored(path)
    assert stored["oauth_token"] == "oauth2_4/NEW"
    assert stored["username"] == "Alice@Example.com"
    assert "Sign-in 1 of 2 used" not in capsys.readouterr().err


def test_a_dot_in_a_gmail_address_counts_and_the_note_says_why(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Dots count; masks that look alike get a note."""

    path, writes = _setup(
        monkeypatch,
        tmp_path,
        {"username": "firstlast@gmail.com"},
        "First.Last@gmail.com",
    )

    with pytest.raises(SystemExit) as excinfo:
        cli_main._main([])

    assert excinfo.value.code == _EXIT_ACCOUNT_MISMATCH
    assert writes == []
    err = capsys.readouterr().err
    assert "F***@gmail.com" in err
    assert "f***@gmail.com" in err
    assert "differ in characters hidden here" in err
    assert "firstlast@gmail.com" not in err
    assert "First.Last@gmail.com" not in err


@pytest.mark.parametrize("detected", [None, ""])
def test_no_detected_account_keeps_the_file_account(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    detected: str | None,
) -> None:
    """Nothing detected, nothing to compare: today's behaviour."""

    path, _ = _setup(monkeypatch, tmp_path, {"username": "alice@example.com"}, detected)

    cli_main._main([])

    stored = _stored(path)
    assert stored["username"] == "alice@example.com"
    assert stored["oauth_token"] == "oauth2_4/NEW"
    captured = capsys.readouterr()
    assert "Sign-in 1 of 2 used" not in captured.err
    assert "switched" not in captured.out


def test_reauth_switches_to_the_signed_in_account(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """``--reauth`` with another account takes it over."""

    path, _ = _setup(
        monkeypatch,
        tmp_path,
        {
            "username": "alice@example.com",
            "oauth_token": "old",
            "android_id_alice@example.com": 7,
        },
        "bob@example.com",
    )

    cli_main._main(["--reauth"])

    stored = _stored(path)
    assert stored["username"] == "bob@example.com"
    assert stored["oauth_token"] == "oauth2_4/NEW"
    # Only the account name changes; other keys stay (bug-fix minimum).
    assert stored["android_id_alice@example.com"] == 7
    out = capsys.readouterr().out
    assert "switched the credential file from" in out
    assert "a***@example.com" in out
    assert "b***@example.com" in out
    _assert_masked_only(out)


def test_reauth_with_the_same_account_prints_no_switch(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """``--reauth`` with the same account changes nothing about it."""

    path, _ = _setup(
        monkeypatch,
        tmp_path,
        {"username": "alice@example.com", "oauth_token": "old"},
        "alice@example.com",
    )

    cli_main._main(["--reauth"])

    assert _stored(path)["username"] == "alice@example.com"
    assert "switched" not in capsys.readouterr().out


def test_a_file_without_account_takes_the_detected_one(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """No ``username`` yet: the detected address becomes it."""

    path, _ = _setup(monkeypatch, tmp_path, {}, "bob@example.com")

    cli_main._main([])

    assert _stored(path)["username"] == "bob@example.com"


@pytest.mark.parametrize("reauth", [False, True])
def test_a_detected_value_that_is_no_address_keeps_the_file_account(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    reauth: bool,
) -> None:
    """A cookie value with an "@" is no account: no stop, no switch to it."""

    path, _ = _setup(
        monkeypatch,
        tmp_path,
        {"username": "alice@example.com"},
        "AKx9@mail.example&sig=SECRETVALUE",
    )

    cli_main._main(["--reauth"] if reauth else [])

    assert _stored(path)["username"] == "alice@example.com"
    captured = capsys.readouterr()
    assert "SECRETVALUE" not in captured.out + captured.err


def test_a_first_run_never_saves_a_value_that_is_no_address(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """No ``username`` yet and no address detected: ask, as before."""

    path, _ = _setup(monkeypatch, tmp_path, {}, "AKx9@mail.example&sig=SECRETVALUE")
    monkeypatch.setattr("builtins.input", lambda prompt="": "carol@example.com")

    cli_main._main([])

    assert _stored(path)["username"] == "carol@example.com"


def _no_prompt(prompt: str = "") -> str:
    raise AssertionError(f"input() must not be called: {prompt!r}")


def test_the_announced_account_stops_another_signed_in_account(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """No file account, ``GOOGLEFINDMY_ACCOUNT_EMAIL`` names another: status 3.

    The login add-on announces its option in the environment instead of
    writing it into the file before the sign-in.
    """

    path, writes = _setup(monkeypatch, tmp_path, {}, "bob@example.com")
    monkeypatch.setenv("GOOGLEFINDMY_ACCOUNT_EMAIL", "alice@example.com")
    monkeypatch.setenv("GOOGLEFINDMY_ADDON_LOGIN", "1")
    before = path.read_bytes()

    with pytest.raises(SystemExit) as excinfo:
        cli_main._main([])

    assert excinfo.value.code == _EXIT_ACCOUNT_MISMATCH
    assert path.read_bytes() == before
    assert writes == []
    err = capsys.readouterr().err
    assert "but the option google_email is for a***@example.com" in err
    assert "Nothing was saved." in err
    _assert_masked_only(err)


def test_reauth_over_the_announced_account_names_no_file_switch(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Add-on with ``reauth`` and no file account: the line names the source.

    The replaced account came from ``GOOGLEFINDMY_ACCOUNT_EMAIL``; the file held
    none, so a "switched the credential file" line would be untrue.
    """

    path, _ = _setup(monkeypatch, tmp_path, {}, "bob@example.com")
    monkeypatch.setenv("GOOGLEFINDMY_ACCOUNT_EMAIL", "alice@example.com")

    cli_main._main(["--reauth"])

    assert _stored(path)["username"] == "bob@example.com"
    out = capsys.readouterr().out
    assert "switched the announced account from a***@example.com" in out
    assert "credential file" not in out
    _assert_masked_only(out)


def test_the_announced_account_lets_the_same_account_through(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Same account as announced: the run goes on and stores it."""

    path, _ = _setup(monkeypatch, tmp_path, {}, "Alice@Example.com")
    monkeypatch.setenv("GOOGLEFINDMY_ACCOUNT_EMAIL", " alice@example.com ")

    cli_main._main([])

    assert _stored(path)["username"] == "Alice@Example.com"
    assert _stored(path)["oauth_token"] == "oauth2_4/NEW"


def test_the_announced_account_replaces_the_prompt(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """No address detected: the announced account is stored, nothing is asked."""

    path, _ = _setup(monkeypatch, tmp_path, {}, None)
    monkeypatch.setenv("GOOGLEFINDMY_ACCOUNT_EMAIL", "alice@example.com")
    monkeypatch.setattr("builtins.input", _no_prompt)

    cli_main._main([])

    assert _stored(path)["username"] == "alice@example.com"


def test_the_file_account_wins_over_the_announced_one(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A ``username`` in the file is compared, not the announced account."""

    path, _ = _setup(
        monkeypatch, tmp_path, {"username": "bob@example.com"}, "bob@example.com"
    )
    monkeypatch.setenv("GOOGLEFINDMY_ACCOUNT_EMAIL", "alice@example.com")

    cli_main._main([])

    assert _stored(path)["username"] == "bob@example.com"


@pytest.mark.parametrize("value", ["a@b", "q", "@example.com"])
def test_an_announced_value_without_address_shape_stops_before_the_browser(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    value: str,
) -> None:
    """A set but unusable value never falls back to the prompt (stdin holds ``q``)."""

    path, writes = _setup(monkeypatch, tmp_path, {}, None)
    monkeypatch.setenv("GOOGLEFINDMY_ACCOUNT_EMAIL", value)
    monkeypatch.setattr("builtins.input", _no_prompt)

    def _no_browser(flow: object) -> tuple[str, str | None]:
        raise AssertionError("the browser must not open")

    monkeypatch.setattr(cli_main, "_run_oauth_flow_or_exit", _no_browser)

    with pytest.raises(SystemExit) as excinfo:
        cli_main._main([])

    assert excinfo.value.code == 1
    assert writes == []
    assert _stored(path) == {}
    assert "GOOGLEFINDMY_ACCOUNT_EMAIL" in capsys.readouterr().err


@pytest.mark.parametrize("stored", ["", 123])
def test_an_empty_or_odd_username_counts_as_no_account(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, stored: object
) -> None:
    """Nothing usable to compare against: no stop, as without ``username``."""

    path, _ = _setup(monkeypatch, tmp_path, {"username": stored}, "bob@example.com")

    cli_main._main([])

    assert _stored(path)["username"] == "bob@example.com"


def test_the_diagnosis_with_reauth_still_stops_and_writes_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The diagnosis is read-only: ``--reauth`` does not make it switch accounts."""

    path, writes = _setup(
        monkeypatch, tmp_path, {"username": "alice@example.com"}, "bob@example.com"
    )
    before = path.read_bytes()

    with pytest.raises(SystemExit) as excinfo:
        cli_main._main(["--diagnose-owner-key-versions", "--reauth"])

    assert excinfo.value.code == cli_main._EXIT_ACCOUNT_MISMATCH
    assert path.read_bytes() == before
    assert writes == []


def test_no_account_check_keeps_the_old_behaviour(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """``--no-account-check`` signs in as before, no abort."""

    path, _ = _setup(
        monkeypatch, tmp_path, {"username": "alice@example.com"}, "bob@example.com"
    )

    cli_main._main(["--no-account-check"])

    stored = _stored(path)
    assert stored["username"] == "alice@example.com"
    assert stored["oauth_token"] == "oauth2_4/NEW"


@pytest.mark.parametrize("container", [False, True])
def test_every_flag_in_the_sign_in_one_message_is_an_option(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    container: bool,
) -> None:
    """The remedy names only flags main.py accepts, the way out among them."""

    _setup(monkeypatch, tmp_path, {"username": "alice@example.com"}, "bob@example.com")
    if container:
        monkeypatch.setenv("GOOGLEFINDMY_CONTAINER_LOGIN", "1")

    with pytest.raises(SystemExit):
        cli_main._main([])

    err = capsys.readouterr().err
    flags = set(re.findall(r"--[a-z][a-z-]+", err))
    options = {
        option
        for action in cli_main._build_cli_parser()._actions
        for option in action.option_strings
    }
    assert "--no-account-check" in flags
    assert flags <= options, flags - options
    if container:
        assert "data/secrets.json next to the launcher" in err
        assert "GFMY_ARGS=--reauth" in err
    else:
        assert str(tmp_path / "secrets.json") in err


def test_the_diagnosis_checks_the_account_too(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The diagnosis signs in too; its remedy cannot point at --reauth."""

    path, writes = _setup(
        monkeypatch, tmp_path, {"username": "alice@example.com"}, "bob@example.com"
    )
    before = path.read_bytes()

    with pytest.raises(SystemExit) as excinfo:
        cli_main._main(["--diagnose-owner-key-versions"])

    assert excinfo.value.code == _EXIT_ACCOUNT_MISMATCH
    assert path.read_bytes() == before
    assert writes == []
    err = capsys.readouterr().err
    assert "--reauth" not in err
    assert "--diagnose-owner-key-versions" in err
    _assert_masked_only(err)


def test_no_account_check_reaches_the_diagnosis(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The switch is set before the diagnosis branch."""

    path, _ = _setup(
        monkeypatch, tmp_path, {"username": "alice@example.com"}, "bob@example.com"
    )

    with pytest.raises(SystemExit) as excinfo:
        cli_main._main(["--diagnose-owner-key-versions", "--no-account-check"])

    assert excinfo.value.code == 0
    assert _stored(path)["username"] == "alice@example.com"


# ---------------------------------------------------------------------------
# Sign-in 2 of 2: the real chain from ``main._ensure_vault_keys`` through
# ``shared_key_retrieval`` into ``shared_key_flow``; only the driver, the waits
# and the key parser are doubles (``tests/test_login_window_restart.py``).
# ---------------------------------------------------------------------------

from tests.helpers.shared_key_flow_doubles import FakeDriver as _StepTwoDriver  # noqa: E402
from tests.test_login_window_restart import _SET_KEYS, _step_two  # noqa: E402
from tests.test_main_owner_key_versions import _CountingCache, _run  # noqa: E402


class _AccountStepTwoDriver(_StepTwoDriver):
    """Sign-in 2 of 2 whose page shows ``account`` as the signed-in address."""

    def __init__(self, payloads: list[str], account: str | None) -> None:
        super().__init__(payloads)
        self.account = account

    def execute_script(self, script: str) -> Any:
        if "querySelector" in script:
            return self.account
        return super().execute_script(script)


def _file(**extra: object) -> dict[str, object]:
    data: dict[str, object] = {
        "username": "alice@example.com",
        "oauth_token": "o",
        "owner_key": "00" * 32,
    }
    data.update(extra)
    return data


def _console(capsys: pytest.CaptureFixture[str]) -> str:
    captured = capsys.readouterr()
    return captured.out + captured.err


@pytest.mark.asyncio
async def test_another_account_in_sign_in_two_ends_with_status_3(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The key of another account is never saved; masked text only."""
    _step_two(monkeypatch, [_AccountStepTwoDriver([_SET_KEYS], "bob@example.com")])
    cache = _CountingCache(_file())

    code = await _run(cache)

    assert code == _EXIT_ACCOUNT_MISMATCH
    assert cache.data.get("shared_key") is None
    err = capsys.readouterr().err
    assert "Sign-in 2 of 2 used the Google account b***@example.com" in err
    assert "a***@example.com" in err
    assert "The key was not saved" in err
    _assert_masked_only(err)


@pytest.mark.asyncio
async def test_a_username_that_is_no_address_prints_nothing_of_it(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Both sign-in 2 of 2 texts mask through the strict masker."""
    _step_two(monkeypatch, [_AccountStepTwoDriver([_SET_KEYS], "bob@example.com")])

    await _run(_CountingCache(_file(username="sid=1; tok@x.y SECRETPART")))

    assert "SECRETPART" not in _console(capsys)


@pytest.mark.asyncio
async def test_every_flag_in_the_sign_in_two_message_is_an_option(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The remedy names only flags main.py accepts, the way out among them."""
    _step_two(monkeypatch, [_AccountStepTwoDriver([_SET_KEYS], "bob@example.com")])

    await _run(_CountingCache(_file()))

    err = capsys.readouterr().err
    flags = set(re.findall(r"--[a-z][a-z-]+", err))
    options = {
        option
        for action in cli_main._build_cli_parser()._actions
        for option in action.option_strings
    }
    assert "--no-account-check" in flags
    assert flags <= options, flags - options


@pytest.mark.asyncio
async def test_sign_in_two_names_the_account_to_use_masked(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Before the browser opens, the expected account is named."""
    _step_two(monkeypatch, [_AccountStepTwoDriver([_SET_KEYS], None)])
    cache = _CountingCache(_file())

    await cli_main._ensure_shared_key(cache)

    out = _console(capsys)
    assert "Sign in with the account of the credential file: a***@example.com" in out
    assert "alice@example.com" not in out
    assert cache.data.get("shared_key") == bytes(range(32)).hex()


@pytest.mark.asyncio
async def test_a_stored_key_needs_no_hint_and_no_browser(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Nothing to sign in for, nothing to say."""
    _step_two(monkeypatch, [])
    cache = _CountingCache(_file(shared_key="ab" * 32))

    await cli_main._ensure_shared_key(cache)

    assert "Sign in with the account" not in _console(capsys)


@pytest.mark.parametrize(
    ("account_check", "expected"), [(True, "alice@example.com"), (False, None)]
)
@pytest.mark.asyncio
async def test_no_account_check_reaches_sign_in_two(
    monkeypatch: pytest.MonkeyPatch, account_check: bool, expected: str | None
) -> None:
    """``--no-account-check`` hands no account to the flow."""
    from custom_components.googlefindmy.KeyBackup import (  # noqa: PLC0415
        shared_key_retrieval,
    )

    calls: list[dict[str, Any]] = []

    async def _record(**kwargs: Any) -> bytes:
        calls.append(kwargs)
        return bytes(32)

    monkeypatch.setattr(shared_key_retrieval, "async_get_shared_key", _record)
    options = cli_main._RunOptions(account_check=account_check)
    token = cli_main._RUN_OPTIONS.set(options)
    try:
        await cli_main._ensure_shared_key(_CountingCache(_file()))
    finally:
        cli_main._RUN_OPTIONS.reset(token)

    assert len(calls) == 1
    assert calls[0]["expected_account"] == expected


_SIGN_IN_ONE_LEAD = (
    "If sign-in 1 of 2 uses another account than the file names and the run has "
    "no `--reauth`, the login stops with exit status `3` before it saves anything "
    "and prints:"
)
_SIGN_IN_TWO_LEAD = (
    "If sign-in 2 of 2 uses another account than the file names, the login "
    "stops with exit status `3` before it saves the key and prints:"
)


@pytest.mark.asyncio
async def test_the_guide_quotes_each_account_mismatch_message(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """``## Forcing a fresh login`` quotes both messages, each after its own lead-in.

    Both are rendered through the real path in the container form the guide is
    written for (AGENTS.md: a quoted message is guarded by its code path), and
    the status comes from the code, not the prose.
    """
    from tests.test_auth_flow import _documented_quotes  # noqa: PLC0415

    _setup(monkeypatch, tmp_path, {"username": "alice@example.com"}, "bob@example.com")
    monkeypatch.setenv("GOOGLEFINDMY_CONTAINER_LOGIN", "1")
    with pytest.raises(SystemExit) as ended:
        cli_main._main([])
    sign_in_one = " ".join(capsys.readouterr().err.split())
    sign_in_one_code = ended.value.code

    _step_two(monkeypatch, [_AccountStepTwoDriver([_SET_KEYS], "bob@example.com")])
    sign_in_two_code = await _run(_CountingCache(_file()))
    sign_in_two = " ".join(capsys.readouterr().err.split())

    quotes = _documented_quotes("Forcing a fresh login")
    for lead, message, code in (
        (_SIGN_IN_ONE_LEAD, sign_in_one, sign_in_one_code),
        (_SIGN_IN_TWO_LEAD, sign_in_two, sign_in_two_code),
    ):
        after = [(prose, block) for prose, block in quotes if prose.endswith(lead)]
        assert [block for _, block in after] == [message], (lead, after, message)
        assert code == cli_main._EXIT_ACCOUNT_MISMATCH
        assert f"exit status `{code}`" in after[0][0]
    _assert_masked_only(sign_in_one + sign_in_two)


@pytest.mark.asyncio
async def test_a_file_without_account_names_none_and_checks_none(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """No ``username`` in the file: no account to name, none to compare against."""
    from custom_components.googlefindmy.KeyBackup import (  # noqa: PLC0415
        shared_key_retrieval,
    )

    calls: list[dict[str, Any]] = []

    async def _record(**kwargs: Any) -> bytes:
        calls.append(kwargs)
        return bytes(32)

    monkeypatch.setattr(shared_key_retrieval, "async_get_shared_key", _record)
    data = _file()
    del data["username"]

    await cli_main._ensure_shared_key(_CountingCache(data))

    assert "Sign in with the account" not in _console(capsys)
    assert len(calls) == 1
    assert calls[0]["username"] is None
    assert calls[0]["expected_account"] is None
