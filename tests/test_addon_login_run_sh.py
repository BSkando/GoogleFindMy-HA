# tests/test_addon_login_run_sh.py
"""Behaviour and contract tests for ``googlefindmy_login/run.sh``.

``run.sh`` is the start wrapper of the Home Assistant add-on. It reads the add-on
options, copies the installed integration to ``/app/gfmy``, checks an existing
``/share/googlefindmy/secrets.json`` against the option ``google_email`` (an
integration older than the add-on gets the address pre-filled instead) and starts
the integration's own ``docker-login/entrypoint.sh``. The tests run it against a fake integration under
``tmp_path``; every root it touches is overridable through ``GFMY_ADDON_*``
variables, and ``GFMY_ADDON_SUDO`` points at a stub that runs the command as the
test user. The fake ``entrypoint.sh`` records its path, environment and stdin.
"""

from __future__ import annotations

import json
import os
import re
import signal
import stat
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path

import pytest

from tests.test_docker_login_hardening import _extract_shell_block

ROOT = Path(__file__).resolve().parents[1]
RUN_SH = ROOT / "googlefindmy_login" / "run.sh"
INTEGRATION = ROOT / "custom_components" / "googlefindmy"
DOCKER_LOGIN = INTEGRATION / "docker-login"

EMAIL = "owner@example.com"
OTHER_EMAIL = "other@example.com"

# What main.py of an integration that takes the account from the environment
# contains; run.sh looks for exactly this text.
ACCOUNT_READ = 'os.environ.get("GOOGLEFINDMY_ACCOUNT_EMAIL"'
STUB_MAIN = f"import os\n\n{ACCOUNT_READ}, '')\nprint('main')\n"

STUB_ENTRYPOINT = """#!/usr/bin/env bash
out="$GFMY_TEST_RECORD"
printf '%s' "${BASH_SOURCE[0]}" > "$out.script"
env -0 > "$out.env"
cat > "$out.stdin"
if [ -n "${GFMY_TEST_SLEEP:-}" ]; then
  sleep 300 &
  # Ended as well: it would hold the output open, and the test waits for that.
  trap 'echo term > "$out.signal"; kill "$!"; exit 143' TERM
  : > "$out.ready"
  wait "$!"
fi
exit "${GFMY_TEST_EXIT:-0}"
"""

# Runs the command as the test user. ``cat`` of the options file works only through
# this stub: the file is mode 000, like the root-owned 0600 file in the add-on.
# ``GFMY_TEST_LOCKED`` names mode 000 folders (separated by ``:``, outermost
# first) that stand for root-owned 0700 folders the login user cannot enter
# (BSkando/GoogleFindMy-HA#260); the stub opens them for the duration of the
# command only, so a path is reachable through this stub and, while it runs, also
# through any other process of the test user.
STUB_SUDO = """#!/usr/bin/env bash
printf '%s\\n' "$*" >> "$GFMY_TEST_SUDO_LOG"
if [ "$1" = cat ]; then
  chmod u+r "$2"
  rc=0
  cat "$2" || rc=$?
  chmod 000 "$2"
  exit "$rc"
fi
if [ -n "${GFMY_TEST_LOCKED:-}" ]; then
  IFS=: read -r -a locked <<<"$GFMY_TEST_LOCKED"
  for path in "${locked[@]}"; do chmod u+rwx "$path"; done
  rc=0
  "$@" || rc=$?
  for ((i = ${#locked[@]} - 1; i >= 0; i--)); do chmod 000 "${locked[i]}"; done
  exit "$rc"
fi
exec "$@"
"""

LOOPBACK_HOSTS = ("127.0.0.1", "127.1.2.3", "::1", "[::1]", "localhost", "LocalHost")


@dataclass
class AddonFixture:
    """Paths of one fake add-on container."""

    tmp: Path
    options: Path
    integration: Path
    share: Path
    app_dir: Path
    novnc_target: Path
    build_requirements: Path
    record: Path
    sudo_log: Path

    @property
    def secrets(self) -> Path:
        return self.share / "googlefindmy" / "secrets.json"

    def write_options(self, **overrides: object) -> None:
        options: dict[str, object] = {
            "google_email": EMAIL,
            "reauth": False,
            "debug": False,
        }
        options.update(overrides)
        self.options.chmod(0o600)
        self.options.write_text(json.dumps(options), encoding="utf-8")
        self.options.chmod(0)

    def env(self, **extra: str) -> dict[str, str]:
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(self.tmp),
            "GFMY_ADDON_OPTIONS": str(self.options),
            "GFMY_ADDON_HA_ROOT": str(self.tmp / "homeassistant"),
            "GFMY_ADDON_SHARE": str(self.share),
            "GFMY_ADDON_APP_DIR": str(self.app_dir),
            "GFMY_ADDON_NOVNC_TARGET": str(self.novnc_target),
            "GFMY_ADDON_BUILD_REQUIREMENTS": str(self.build_requirements),
            "GFMY_ADDON_USER": _run(["id", "-un"]),
            "GFMY_ADDON_GROUP": _run(["id", "-gn"]),
            "GFMY_ADDON_SUDO": str(self.tmp / "sudo-stub"),
            "GFMY_TEST_RECORD": str(self.record),
            "GFMY_TEST_SUDO_LOG": str(self.sudo_log),
            # Inherited values that run.sh must clear before entrypoint.sh starts.
            "GFMY_CLEARTEXT": "1",
            "GFMY_NOVNC_HARDEN": "1",
            "GFMY_NOVNC_TLS": "1",
            "GFMY_HOST_UID": "4242",
            "GFMY_HOST_GID": "4242",
        }
        env.update(extra)
        return env

    def run(self, **extra: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["bash", str(RUN_SH)],
            env=self.env(**extra),
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )

    def entrypoint_env(self) -> dict[str, str]:
        raw = (self.record.parent / (self.record.name + ".env")).read_bytes()
        pairs = [item.split(b"=", 1) for item in raw.split(b"\0") if item]
        return {key.decode(): value.decode() for key, value in pairs}

    def recorded(self, suffix: str) -> Path:
        return self.record.parent / (self.record.name + suffix)


def _run(cmd: list[str]) -> str:
    return subprocess.run(
        cmd, capture_output=True, text=True, check=True
    ).stdout.strip()


@pytest.fixture
def addon(tmp_path: Path) -> AddonFixture:
    integration = tmp_path / "homeassistant" / "custom_components" / "googlefindmy"
    (integration / "Auth").mkdir(parents=True)
    (integration / "docker-login" / "data").mkdir(parents=True)
    (integration / "main.py").write_text(STUB_MAIN, encoding="utf-8")
    (integration / "requirements.txt").write_text("aiohttp\n", encoding="utf-8")
    (integration / "Auth" / "secrets.json").write_text('{"x": 1}\n', encoding="utf-8")
    (integration / "Auth" / "token_cache.py").write_text("# kept\n", encoding="utf-8")
    (integration / "docker-login" / "data" / "secrets.json").write_text(
        '{"y": 2}\n', encoding="utf-8"
    )
    entrypoint = integration / "docker-login" / "entrypoint.sh"
    entrypoint.write_text(STUB_ENTRYPOINT, encoding="utf-8")
    # The HACS ZIP does not restore the executable bit (F1).
    entrypoint.chmod(0o644)
    novnc = integration / "docker-login" / "start-novnc.sh"
    novnc.write_text("#!/usr/bin/env bash\necho novnc\n", encoding="utf-8")
    novnc.chmod(0o644)

    sudo = tmp_path / "sudo-stub"
    sudo.write_text(STUB_SUDO, encoding="utf-8")
    sudo.chmod(0o755)

    build_requirements = tmp_path / "app" / "requirements.txt"
    build_requirements.parent.mkdir(parents=True)
    build_requirements.write_text("aiohttp\n", encoding="utf-8")
    (tmp_path / "opt").mkdir()
    share = tmp_path / "share"
    share.mkdir()

    fixture = AddonFixture(
        tmp=tmp_path,
        options=tmp_path / "options.json",
        integration=integration,
        share=share,
        app_dir=tmp_path / "app" / "gfmy",
        novnc_target=tmp_path / "opt" / "start-novnc.sh",
        build_requirements=build_requirements,
        record=tmp_path / "record",
        sudo_log=tmp_path / "sudo.log",
    )
    fixture.options.write_text("{}", encoding="utf-8")
    fixture.write_options()
    return fixture


# --- behaviour ----------------------------------------------------------------


def test_entrypoint_runs_from_the_copy_outside_custom_components(
    addon: AddonFixture,
) -> None:
    result = addon.run()
    assert result.returncode == 0, result.stderr
    script = Path(addon.recorded(".script").read_text(encoding="utf-8"))
    assert script == addon.app_dir / "docker-login" / "entrypoint.sh"
    # main.py detects the standalone case by its parent folder.
    assert addon.app_dir.parent.name != "custom_components"
    assert (addon.app_dir / "main.py").is_file()


def test_entrypoint_without_executable_bit_still_starts(addon: AddonFixture) -> None:
    source = addon.integration / "docker-login" / "entrypoint.sh"
    assert stat.S_IMODE(source.stat().st_mode) == 0o644
    result = addon.run()
    assert result.returncode == 0, result.stderr
    assert addon.recorded(".script").is_file()


def test_environment_for_entrypoint(addon: AddonFixture) -> None:
    addon.write_options(keyboard_layout="de", locale="de-DE")
    result = addon.run()
    assert result.returncode == 0, result.stderr
    env = addon.entrypoint_env()
    assert env["GOOGLEFINDMY_SECRETS_PATH"] == str(addon.secrets)
    assert env["GOOGLEFINDMY_ACCOUNT_EMAIL"] == EMAIL
    assert env["GOOGLEFINDMY_CONTAINER_LOGIN"] == "1"
    assert env["PYTHONUNBUFFERED"] == "1"
    assert env["GFMY_KEYBOARD_FIX"] == "1"
    assert env["GFMY_KEYBOARD_LAYOUT"] == "de"
    assert env["GOOGLEFINDMY_LOGIN_LOCALE"] == "de-DE"
    assert env["GFMY_ARGS"] == ""
    for name in (
        "GFMY_CLEARTEXT",
        "GFMY_NOVNC_HARDEN",
        "GFMY_NOVNC_TLS",
        "GFMY_HOST_UID",
        "GFMY_HOST_GID",
    ):
        assert env.get(name, "") == "", name


def test_reauth_and_debug_become_flags(addon: AddonFixture) -> None:
    addon.write_options(reauth=True, debug=True)
    result = addon.run()
    assert result.returncode == 0, result.stderr
    args = addon.entrypoint_env()["GFMY_ARGS"].split()
    assert sorted(args) == ["--debug", "--reauth"]
    # The add-on never switches the account check off.
    assert "--no-account-check" not in args


def test_stdin_answers_the_device_prompt_with_q(addon: AddonFixture) -> None:
    result = addon.run()
    assert result.returncode == 0, result.stderr
    assert addon.recorded(".stdin").read_text(encoding="utf-8") == "q\n"


def test_options_are_read_through_sudo(addon: AddonFixture) -> None:
    if os.geteuid() == 0:
        pytest.skip("root reads a mode 000 file directly")
    with pytest.raises(PermissionError):
        addon.options.read_text(encoding="utf-8")
    result = addon.run()
    assert result.returncode == 0, result.stderr
    calls = addon.sudo_log.read_text(encoding="utf-8").splitlines()
    assert f"cat {addon.options}" in calls


def test_no_bundle_is_created_before_the_sign_in(addon: AddonFixture) -> None:
    """The output folder exists, ``secrets.json`` only comes with the sign-in."""

    result = addon.run()
    assert result.returncode == 0, result.stderr
    assert not addon.secrets.exists()
    assert stat.S_IMODE(addon.secrets.parent.stat().st_mode) == 0o700
    assert "older than this add-on" not in result.stdout + result.stderr


def test_an_existing_bundle_without_account_stays_as_it_is(
    addon: AddonFixture,
) -> None:
    addon.secrets.parent.mkdir(mode=0o700)
    addon.secrets.write_text(json.dumps({"aas_token": "t", "fcm": {"a": 1}}))
    addon.secrets.chmod(0o600)
    before = addon.secrets.read_bytes()
    result = addon.run()
    assert result.returncode == 0, result.stderr
    assert addon.secrets.read_bytes() == before


def test_an_existing_bundle_of_the_same_account_is_untouched(
    addon: AddonFixture,
) -> None:
    addon.secrets.parent.mkdir(mode=0o700)
    addon.secrets.write_text(json.dumps({"username": EMAIL.upper(), "aas_token": "t"}))
    before = addon.secrets.read_bytes()
    result = addon.run()
    assert result.returncode == 0, result.stderr
    assert addon.secrets.read_bytes() == before


def test_an_existing_bundle_of_another_account_stops(addon: AddonFixture) -> None:
    addon.secrets.parent.mkdir(mode=0o700)
    addon.secrets.write_text(json.dumps({"username": OTHER_EMAIL, "aas_token": "t"}))
    before = addon.secrets.read_bytes()
    result = addon.run()
    assert result.returncode == 2
    assert addon.secrets.read_bytes() == before
    output = result.stdout + result.stderr
    assert "another Google account" in output
    assert EMAIL not in output and OTHER_EMAIL not in output
    assert not addon.recorded(".script").exists()


def test_a_broken_bundle_stops(addon: AddonFixture) -> None:
    addon.secrets.parent.mkdir(mode=0o700)
    addon.secrets.write_text("{not json")
    before = addon.secrets.read_bytes()
    result = addon.run()
    assert result.returncode == 1
    assert addon.secrets.read_bytes() == before
    assert "[addon] ERROR:" in result.stderr
    assert not addon.recorded(".script").exists()


def test_an_unreadable_bundle_stops_with_a_line_not_a_traceback(
    addon: AddonFixture,
) -> None:
    if os.geteuid() == 0:
        pytest.skip("root reads a mode 000 file directly")
    addon.secrets.parent.mkdir(mode=0o700)
    addon.secrets.write_text(json.dumps({"username": EMAIL}))
    addon.secrets.chmod(0)
    try:
        result = addon.run()
    finally:
        addon.secrets.chmod(0o600)
    assert result.returncode == 1
    assert "[addon] ERROR: cannot read" in result.stderr
    assert "PermissionError" in result.stderr
    assert "Traceback" not in result.stderr
    assert not addon.recorded(".script").exists()


@pytest.mark.parametrize(
    "old_main",
    [
        "print('main')\n",
        # The name alone (here in a comment) is no read of the variable.
        "# GOOGLEFINDMY_ACCOUNT_EMAIL\nprint('main')\n",
    ],
)
def test_an_older_integration_gets_the_address_pre_filled(
    addon: AddonFixture, old_main: str
) -> None:
    """Without the read in main.py the add-on falls back to the old pre-fill.

    An older ``main.py`` would ask for the address, and stdin carries ``q``.
    """

    (addon.integration / "main.py").write_text(old_main, encoding="utf-8")
    result = addon.run()
    assert result.returncode == 0, result.stderr
    assert json.loads(addon.secrets.read_text(encoding="utf-8")) == {"username": EMAIL}
    assert stat.S_IMODE(addon.secrets.stat().st_mode) == 0o600
    assert "older than this add-on; update it" in result.stdout


def test_the_fallback_check_looks_for_the_read_main_py_performs() -> None:
    """run.sh and main.py share one literal; a rename breaks this test, not users."""

    main_text = (INTEGRATION / "main.py").read_text(encoding="utf-8")
    assert ACCOUNT_READ in main_text
    assert f"grep -qF '{ACCOUNT_READ}'" in _run_sh_text()


def test_a_symlinked_output_folder_stops_without_touching_its_target(
    addon: AddonFixture,
) -> None:
    """Anything with write access to /share could plant the link.

    ``install -d`` follows it as root and would hand the target to the login
    user with mode 0700.
    """
    target = addon.tmp / "elsewhere"
    target.mkdir(mode=0o755)
    (addon.share / "googlefindmy").symlink_to(target)
    result = addon.run()
    assert result.returncode == 1
    assert "symbolic link" in result.stdout + result.stderr
    assert target.stat().st_mode & 0o777 == 0o755
    assert list(target.iterdir()) == []
    assert not addon.recorded(".script").exists()


def test_symlink_check_sees_through_an_untraversable_share(
    addon: AddonFixture,
) -> None:
    """The link check runs as root, like the ``install -d`` it protects.

    Checked as the login user, ``[ -L ]`` answers "no link" when /share is not
    traversable for that user, and ``install -d`` then follows the planted link
    as root (BSkando/GoogleFindMy-HA#260).
    """
    if os.geteuid() == 0:
        pytest.skip("root enters a mode 000 folder directly")
    target = addon.tmp / "elsewhere"
    target.mkdir(mode=0o755)
    (addon.share / "googlefindmy").symlink_to(target)
    addon.share.chmod(0)
    try:
        result = addon.run(GFMY_TEST_LOCKED=str(addon.share))
    finally:
        addon.share.chmod(0o755)
    # The target is the point: on the old check it became 0700 for the login user.
    assert target.stat().st_mode & 0o777 == 0o755
    assert list(target.iterdir()) == []
    assert "symbolic link" in result.stdout + result.stderr
    assert result.returncode == 1
    assert not addon.recorded(".script").exists()


def test_untraversable_config_root_still_finds_and_copies_the_integration(
    addon: AddonFixture,
) -> None:
    """/homeassistant may be root-owned 0700 (BSkando/GoogleFindMy-HA#260).

    The check for the integration and the reading side of the copy run as
    root; the login user could not even see that the integration exists.
    """
    if os.geteuid() == 0:
        pytest.skip("root enters a mode 000 folder directly")
    custom_components = addon.integration.parent
    ha_root = custom_components.parent
    custom_components.chmod(0)
    ha_root.chmod(0)
    try:
        result = addon.run(GFMY_TEST_LOCKED=f"{ha_root}:{custom_components}")
    finally:
        ha_root.chmod(0o755)
        custom_components.chmod(0o755)
    assert result.returncode == 0, result.stdout + result.stderr
    script = Path(addon.recorded(".script").read_text(encoding="utf-8"))
    assert script == addon.app_dir / "docker-login" / "entrypoint.sh"
    assert (addon.app_dir / "main.py").is_file()
    calls = addon.sudo_log.read_text(encoding="utf-8").splitlines()
    assert f"test -f {addon.integration}/main.py" in calls
    # Only the reading side of the tar pipe runs through sudo, so the copy
    # belongs to the login user. The stub never changes the user, which is
    # why the sudo log is the evidence, not the owner of the copied files.
    tar_calls = [call for call in calls if call.startswith("tar ")]
    assert len(tar_calls) == 1, tar_calls
    assert tar_calls[0].startswith(f"tar -C {addon.integration} ")
    assert tar_calls[0].endswith(" -cf - ."), tar_calls
    # Also an extracting tar behind a wrapper (sudo env tar, sudo sh -c).
    assert not any(" -xf" in call for call in calls), calls


def test_missing_integration_stops_without_writing(addon: AddonFixture) -> None:
    (addon.integration / "main.py").unlink()
    result = addon.run()
    assert result.returncode == 1
    assert "install the integration first" in result.stdout + result.stderr
    assert list(addon.share.iterdir()) == []
    assert not addon.app_dir.exists()
    assert not addon.recorded(".script").exists()


def test_changed_requirements_print_a_hint_and_continue(addon: AddonFixture) -> None:
    (addon.integration / "requirements.txt").write_text("aiohttp>=4\n")
    result = addon.run()
    assert result.returncode == 0, result.stderr
    assert "rebuild/update the add-on" in result.stdout + result.stderr


def test_matching_requirements_print_no_hint(addon: AddonFixture) -> None:
    result = addon.run()
    assert result.returncode == 0, result.stderr
    assert "rebuild/update the add-on" not in result.stdout + result.stderr


def test_start_novnc_is_installed_executable(addon: AddonFixture) -> None:
    result = addon.run()
    assert result.returncode == 0, result.stderr
    source = addon.integration / "docker-login" / "start-novnc.sh"
    assert addon.novnc_target.read_bytes() == source.read_bytes()
    assert stat.S_IMODE(addon.novnc_target.stat().st_mode) == 0o755


def test_copy_skips_credentials(addon: AddonFixture) -> None:
    # A leftover of an interrupted atomic write of secrets.json (main.py,
    # _atomic_write_json): tar reads as root and would copy it otherwise.
    leftover = addon.integration / "Auth" / ".secrets.json.k3x9q.tmp"
    leftover.write_text('{"z": 3}\n', encoding="utf-8")
    leftover.chmod(0o600)  # as tempfile.mkstemp creates it
    result = addon.run()
    assert result.returncode == 0, result.stderr
    assert not (addon.app_dir / "Auth" / "secrets.json").exists()
    assert not (addon.app_dir / "Auth" / leftover.name).exists()
    assert not (addon.app_dir / "docker-login" / "data").exists()
    assert (addon.app_dir / "Auth" / "token_cache.py").is_file()


def test_novnc_host_sets_bind_and_url(addon: AddonFixture) -> None:
    addon.write_options(novnc_host="192.168.1.50")
    result = addon.run()
    assert result.returncode == 0, result.stderr
    env = addon.entrypoint_env()
    assert env["GFMY_NOVNC_BIND"] == "192.168.1.50"
    assert env["GOOGLEFINDMY_NOVNC_URL"] == "http://192.168.1.50:7900"


def test_empty_novnc_host_binds_all_interfaces(addon: AddonFixture) -> None:
    # An inherited URL host must not reach entrypoint.sh: with a wildcard bind
    # it would switch on TLS for a host nobody configured.
    result = addon.run(GFMY_NOVNC_URL_HOST="inherited.example")
    assert result.returncode == 0, result.stderr
    env = addon.entrypoint_env()
    assert env["GFMY_NOVNC_BIND"] == "0.0.0.0"
    assert env["GOOGLEFINDMY_NOVNC_URL"].endswith(":7900")
    assert env.get("GFMY_NOVNC_URL_HOST", "") == ""


def _entrypoint_hardening_block() -> str:
    """Return the noVNC hardening block of ``entrypoint.sh``, or raise.

    The block is executed, so it goes through the braked extractor that
    ``tests/AGENTS.md`` requires (if/fi balance, ``must_contain``,
    ``max_lines``): a mis-grab must raise, never run (Codex on #1521).
    """
    text = (DOCKER_LOGIN / "entrypoint.sh").read_text(encoding="utf-8")
    guard = 'if [ "${GFMY_NOVNC_HARDEN:-}" != "1" ]; then'
    return (
        _extract_shell_block(
            text,
            banner=guard,
            opener=guard,
            must_contain=(
                "_gfmy_bind=",
                "GFMY_NOVNC_URL_HOST",
                'GOOGLEFINDMY_NOVNC_URL="http://${_gfmy_bind}:7900"',
            ),
            max_lines=60,
            label="the noVNC hardening block",
        )
        + "\n"
    )


@pytest.mark.parametrize(
    ("novnc_host", "url", "url_host"),
    [
        ("192.168.1.50", "http://192.168.1.50:7900", "192.168.1.50"),
        ("2001:db8::1", "http://[2001:db8::1]:7900", "[2001:db8::1]"),
        ("[2001:db8::1]", "http://[2001:db8::1]:7900", "[2001:db8::1]"),
    ],
)
def test_novnc_url_survives_the_entrypoint_hardening(
    addon: AddonFixture, novnc_host: str, url: str, url_host: str
) -> None:
    """Contract: the URL run.sh builds is the one entrypoint.sh prints.

    The hardening block of entrypoint.sh rebuilt the URL from the bind when no
    URL host was set, which dropped the IPv6 brackets (Codex on #1521, F6).
    """
    addon.write_options(novnc_host=novnc_host)
    result = addon.run()
    assert result.returncode == 0, result.stderr
    env = {
        name: value
        for name, value in addon.entrypoint_env().items()
        if name.startswith(("GFMY_", "GOOGLEFINDMY_"))
    }
    env["PATH"] = os.environ.get("PATH", "/usr/bin:/bin")
    script = (
        _entrypoint_hardening_block()
        + 'printf "%s\\n" "${GOOGLEFINDMY_NOVNC_URL}" "${GFMY_NOVNC_URL_HOST:-}"'
        + ' "${GFMY_NOVNC_TLS:-}"\n'
    )
    shown = subprocess.run(
        ["bash", "-c", script],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=True,
    ).stdout.splitlines()
    assert shown == [url, url_host, "1"]


def test_option_values_arrive_literally(addon: AddonFixture) -> None:
    marker = addon.tmp / "ran"
    value = f"de$(touch {marker})`touch {marker}`'\"; touch {marker}"
    addon.write_options(keyboard_layout=value)
    result = addon.run()
    assert result.returncode == 0, result.stderr
    assert addon.entrypoint_env()["GFMY_KEYBOARD_LAYOUT"] == value
    assert not marker.exists()


def test_run_sh_does_not_evaluate_shell_source() -> None:
    # AGENTS.md, section 11.2: never eval/exec (Codex on #1521).
    code = [
        line
        for line in _run_sh_text().splitlines()
        if not line.lstrip().startswith("#")
    ]
    hits = [line for line in code if re.search(r"(^|[;&|(\s])(eval|exec)\s", line)]
    assert hits == []


@pytest.mark.parametrize("host", LOOPBACK_HOSTS)
def test_loopback_novnc_host_is_rejected(addon: AddonFixture, host: str) -> None:
    # A loopback bind switches the hardening off in entrypoint.sh, while the
    # Supervisor still publishes 7900 on the LAN (F3).
    addon.write_options(novnc_host=host)
    result = addon.run()
    assert result.returncode == 1
    assert "loopback" in result.stdout + result.stderr
    assert list(addon.share.iterdir()) == []
    assert not addon.recorded(".script").exists()


def test_account_mismatch_exit_gets_its_own_line(addon: AddonFixture) -> None:
    result = addon.run(GFMY_TEST_EXIT="3")
    assert result.returncode == 3
    output = result.stdout + result.stderr
    assert "differs from google_email" in output
    assert EMAIL not in output


def test_other_exit_codes_pass_through(addon: AddonFixture) -> None:
    result = addon.run(GFMY_TEST_EXIT="1")
    assert result.returncode == 1
    assert "differs from google_email" not in result.stdout + result.stderr


def test_sigterm_reaches_the_entrypoint(addon: AddonFixture) -> None:
    proc = subprocess.Popen(
        ["bash", str(RUN_SH)],
        env=addon.env(GFMY_TEST_SLEEP="1"),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 120
        while not addon.recorded(".ready").exists():
            assert time.monotonic() < deadline, "entrypoint stub did not start"
            time.sleep(0.05)
        time.sleep(0.2)
        # Not send_signal: that would note an early end, and nothing would be cleaned up.
        os.kill(proc.pid, signal.SIGTERM)
        proc.communicate(timeout=120)
    finally:
        if proc.returncode is None:
            # With its children: one that lives on would hold the output open.
            os.killpg(proc.pid, signal.SIGKILL)
            proc.communicate()
    assert proc.returncode == 143
    assert addon.recorded(".signal").read_text(encoding="utf-8").strip() == "term"


# --- contracts ----------------------------------------------------------------


def test_both_sign_in_gates_admit_the_add_on(
    addon: AddonFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Contract: what run.sh hands entrypoint.sh passes both browser gates.

    The add-on has no terminal; stdin is the here-string that answers the
    device prompt. Sign-in 1 of 2 (`Auth/auth_flow.py`) and sign-in 2 of 2
    (`KeyBackup/shared_key_retrieval.py`) each decide on their own whether
    someone is there. Measured on the device 2026-12-07: sign-in 1 passed,
    sign-in 2 was refused before Chrome opened, and main.py printed only
    "vault key retrieval failed".
    """
    import io  # noqa: PLC0415
    import sys  # noqa: PLC0415

    from custom_components.googlefindmy.Auth import auth_flow  # noqa: PLC0415
    from custom_components.googlefindmy.KeyBackup import (  # noqa: PLC0415
        shared_key_retrieval as skr,
    )

    result = addon.run()
    assert result.returncode == 0, result.stderr
    for name in list(os.environ):
        if name.startswith(("GFMY_", "GOOGLEFINDMY_")):
            monkeypatch.delenv(name)
    for name, value in addon.entrypoint_env().items():
        if name.startswith(("GFMY_", "GOOGLEFINDMY_")):
            monkeypatch.setenv(name, value)
    # main.py marks its own process before the sign-in starts.
    monkeypatch.setenv(skr._ENV_CLI_PROCESS, "1")
    stdin = io.StringIO(addon.recorded(".stdin").read_text(encoding="utf-8"))
    assert not stdin.isatty()
    monkeypatch.setattr(sys, "stdin", stdin)

    assert auth_flow.in_container_login(), "sign-in 1 of 2 would ask for a desktop"
    skr._require_attended_cli_session()


# Remedies that only exist on a command line or in the Docker login helper.
_NOT_IN_THE_ADD_ON = (
    "--reauth",
    "--no-account-check",
    "GFMY_ARGS",
    "echo '{}'",
    "next to the launcher",
    "--diagnose-owner-key-versions",
)


def test_the_add_on_log_offers_only_add_on_remedies(
    addon: AddonFixture,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    """Contract: with run.sh's environment, the integration's texts fit the add-on.

    The add-on has no command line and no `GFMY_ARGS`; its own `[addon]` lines
    name the options to change. Measured on the device 2026-12-07 (run L5):
    the account check printed `--reauth`, `GFMY_ARGS=--reauth` and
    `echo '{}' > data/secrets.json` above them, and a cut-short run named
    "data/secrets.json next to the launcher". Each text that can reach the
    add-on log runs here with exactly the environment run.sh exports.
    """
    from custom_components.googlefindmy import main as cli_main  # noqa: PLC0415
    from tests.test_docker_login_partial_bundle_notice import (  # noqa: PLC0415
        _NOTICE_NEEDLES,
        _function,
    )

    result = addon.run()
    assert result.returncode == 0, result.stderr
    env = {
        name: value
        for name, value in addon.entrypoint_env().items()
        if name.startswith(("GFMY_", "GOOGLEFINDMY_"))
    }
    for name in list(os.environ):
        if name.startswith(("GFMY_", "GOOGLEFINDMY_")):
            monkeypatch.delenv(name)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    secrets = Path(env["GOOGLEFINDMY_SECRETS_PATH"])
    capsys.readouterr()

    texts: dict[str, str] = {}
    cli_main._report_sign_in_one_mismatch(
        "a@example.com", "b@example.com", secrets, diagnosis=False
    )
    texts["sign-in 1 of 2"] = capsys.readouterr().err
    cli_main._report_sign_in_two_mismatch(
        RuntimeError("Sign-in 2 of 2 used another Google account."), "a@example.com"
    )
    texts["sign-in 2 of 2"] = capsys.readouterr().err

    partial = tmp_path / "partial.json"
    partial.write_text('{"aas_token": "aas_et/X"}', encoding="utf-8")
    block = _function("notice_partial_bundle", _NOTICE_NEEDLES, 25)
    notice = subprocess.run(
        ["bash", "-c", f"_login_ran=1\n{block}\nnotice_partial_bundle 1\n"],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
        env={**env, "PATH": "/usr/bin:/bin", "GOOGLEFINDMY_SECRETS_PATH": str(partial)},
    )
    assert notice.returncode == 0, notice.stderr
    texts["partial bundle"] = notice.stderr

    assert "Nothing was saved." in texts["sign-in 1 of 2"]
    assert "The key was not saved" in texts["sign-in 2 of 2"]
    assert str(secrets) in texts["sign-in 1 of 2"]
    assert str(partial) in texts["partial bundle"]
    for where, text in texts.items():
        for needle in _NOT_IN_THE_ADD_ON:
            assert needle not in text, f"{where}: {needle!r} in {text!r}"


def _run_sh_text() -> str:
    return RUN_SH.read_text(encoding="utf-8")


def test_exported_names_exist_in_the_integration() -> None:
    exported = set(
        re.findall(r"^\s*export\s+([A-Z][A-Z0-9_]*)", _run_sh_text(), re.MULTILINE)
    )
    names = {name for name in exported if name.startswith(("GFMY_", "GOOGLEFINDMY_"))}
    assert names, "run.sh exports no GFMY_/GOOGLEFINDMY_ variable"
    known = "\n".join(
        path.read_text(encoding="utf-8")
        for path in (
            DOCKER_LOGIN / "entrypoint.sh",
            DOCKER_LOGIN / "docker-compose.yml",
            INTEGRATION / "main.py",
        )
    )
    unknown = sorted(name for name in names if name not in known)
    assert not unknown, f"run.sh exports names the integration does not read: {unknown}"


def test_login_logic_stays_in_the_integration() -> None:
    text = _run_sh_text()
    for pattern in (
        "x11vnc",
        "openssl",
        "secrets.choice",
        "supervisord",
        "storepasswd",
    ):
        assert pattern not in text, pattern
    assert "--no-account-check" not in text


def test_device_listing_accepts_q() -> None:
    source = (
        INTEGRATION / "NovaApi" / "ListDevices" / "nbe_list_devices.py"
    ).read_text(encoding="utf-8")
    assert '.strip().lower() == "q"' in source


def test_main_asks_for_the_email_only_without_username() -> None:
    lines = (INTEGRATION / "main.py").read_text(encoding="utf-8").splitlines()
    prompts = [
        index
        for index, line in enumerate(lines)
        if "input(" in line and "Google account email" in line
    ]
    assert prompts, "main.py has no e-mail prompt any more"
    for index in prompts:
        indent = len(lines[index]) - len(lines[index].lstrip())
        guard = None
        for back in range(index - 1, -1, -1):
            line = lines[back]
            if line.strip() and len(line) - len(line.lstrip()) < indent:
                if line.strip().startswith(("if ", "else:", "elif ")):
                    if line.strip() == "if not has_user:":
                        guard = back
                        break
                    indent = len(line) - len(line.lstrip())
                    continue
                break
        assert guard is not None, (
            f"e-mail prompt at line {index + 1} is not under 'if not has_user:'"
        )
