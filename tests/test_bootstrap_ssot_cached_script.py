# tests/test_bootstrap_ssot_cached_script.py
"""Behaviour tests for ``script/bootstrap_ssot_cached.sh``.

The script picks the Home Assistant test plugin by interpreter version, downloads
the wheels into a wheelhouse, checks them against ``script/ssot_wheel_manifest.txt``,
installs them and finally removes the other plugin. The tests run the real script
under ``bash`` with ``PYTHON`` pointing at a fake interpreter under ``tmp_path``:

* every call is appended as one JSON line to a log file (a file, not stdout, as
  for the stubs in ``tests/AGENTS.md``);
* ``-c CODE`` runs the script's own version probe in a real interpreter whose
  ``sys.version_info`` is replaced by a named tuple with the same five fields, so
  the tests measure the real switch and its boundary instead of a copy of it;
* ``pip download`` writes one empty wheel per requested package, ``pip install``
  only reports the configured exit status and ``pip uninstall`` always succeeds.

The expected plugin names and argument lists are constants of this module, never
read from the script. ``PATH`` is inherited because the script needs ``find``,
``grep`` and ``dirname``; nothing is stubbed through ``PATH``. A missing ``bash``
fails the tests instead of skipping them.

Not covered: the behaviour of the real ``pip`` (resolution, prompts, exit status
of ``uninstall`` for a package that is not installed) and a failing ``pip
uninstall``.
"""

from __future__ import annotations

import json
import os
import shlex
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "script" / "bootstrap_ssot_cached.sh"

NEW_PLUGIN = "pytest-homeassistant"
LEGACY_PLUGIN = "pytest-homeassistant-custom-component"

FAKE_PYTHON = """\
import json
import os
import subprocess
import sys
from pathlib import Path

args = sys.argv[1:]
with open(os.environ["FAKE_PY_LOG"], "a", encoding="utf-8") as log:
    log.write(json.dumps(args) + "\\n")

if args[:1] == ["-c"]:
    major, minor, micro = (int(part) for part in os.environ["FAKE_PYTHON_VERSION"].split("."))
    prefix = (
        "import collections, sys\\n"
        "sys.version_info = collections.namedtuple("
        "'version_info', 'major minor micro releaselevel serial')"
        f"({major}, {minor}, {micro}, 'final', 0)\\n"
    )
    probe = subprocess.run([sys.executable, "-c", prefix + args[1]], check=False)
    sys.exit(probe.returncode)

if args[:3] == ["-m", "pip", "download"]:
    status = int(os.environ.get("FAKE_DOWNLOAD_RC", "0"))
    if status:
        sys.exit(status)
    dest = Path(args[args.index("--dest") + 1])
    skipped = set(os.environ.get("FAKE_DOWNLOAD_SKIP", "").split())
    for name in args[3:]:
        if name.startswith("-") or name == str(dest) or name in skipped:
            continue
        (dest / f"{name.replace('-', '_')}-1.0-py3-none-any.whl").write_bytes(b"")
    sys.exit(0)

if args[:3] == ["-m", "pip", "install"]:
    sys.exit(int(os.environ.get("FAKE_INSTALL_RC", "0")))

if args[:3] == ["-m", "pip", "uninstall"]:
    sys.exit(0)

sys.exit(97)
"""


@dataclass
class Sandbox:
    """Fake interpreter, wheelhouse and call log of one script run."""

    tmp: Path
    python: Path
    log: Path
    wheelhouse: Path

    def run(
        self, *, default_wheelhouse: bool = False, **extra: str
    ) -> subprocess.CompletedProcess[str]:
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(self.tmp),
            "PYTHON": str(self.python),
            "FAKE_PY_LOG": str(self.log),
        }
        if not default_wheelhouse:
            env["WHEELHOUSE"] = str(self.wheelhouse)
        env.update(extra)
        return subprocess.run(
            ["bash", str(SCRIPT)],
            cwd=self.tmp,
            env=env,
            capture_output=True,
            text=True,
            check=False,
            timeout=120,
        )

    def calls(self) -> list[list[str]]:
        if not self.log.exists():
            return []
        lines = self.log.read_text(encoding="utf-8").splitlines()
        return [json.loads(line) for line in lines]

    def pip_calls(self) -> list[list[str]]:
        return [call for call in self.calls() if call[:1] != ["-c"]]

    def download(self, plugin: str) -> list[str]:
        return [
            "-m",
            "pip",
            "download",
            "--dest",
            str(self.wheelhouse),
            "--exists-action=i",
            "homeassistant",
            plugin,
            "setuptools",
            "wheel",
        ]

    def install(self, plugin: str) -> list[str]:
        return [
            "-m",
            "pip",
            "install",
            "--no-index",
            "--find-links",
            str(self.wheelhouse),
            "--upgrade",
            "setuptools",
            "wheel",
            "homeassistant",
            plugin,
        ]


def _uninstall(plugin: str) -> list[str]:
    return ["-m", "pip", "uninstall", "--yes", plugin]


@pytest.fixture
def sandbox(tmp_path: Path) -> Sandbox:
    """Create the fake interpreter behind a bash wrapper (no long shebang)."""

    stub = tmp_path / "fake_python.py"
    stub.write_text(FAKE_PYTHON, encoding="utf-8")
    wrapper = tmp_path / "python"
    wrapper.write_text(
        "#!/usr/bin/env bash\n"
        f'exec {shlex.quote(sys.executable)} {shlex.quote(str(stub))} "$@"\n',
        encoding="utf-8",
    )
    wrapper.chmod(0o755)
    return Sandbox(
        tmp=tmp_path,
        python=wrapper,
        log=tmp_path / "calls.jsonl",
        wheelhouse=tmp_path / "wheelhouse",
    )


@pytest.mark.parametrize(
    ("version", "plugin", "other"),
    [
        pytest.param("3.13.0", LEGACY_PLUGIN, NEW_PLUGIN, id="declared-floor"),
        pytest.param("3.14.1", LEGACY_PLUGIN, NEW_PLUGIN, id="just-below-3.14.2"),
        pytest.param("3.14.2", NEW_PLUGIN, LEGACY_PLUGIN, id="exactly-3.14.2"),
        pytest.param("3.15.0", NEW_PLUGIN, LEGACY_PLUGIN, id="newer"),
    ],
)
def test_plugin_follows_interpreter_and_other_plugin_is_removed_last(
    sandbox: Sandbox, version: str, plugin: str, other: str
) -> None:
    """Download, install and removal use the plugin for this interpreter."""

    result = sandbox.run(FAKE_PYTHON_VERSION=version)

    assert result.returncode == 0, result.stderr
    calls = sandbox.calls()
    assert calls[0][0] == "-c"
    assert calls[1:] == [
        sandbox.download(plugin),
        sandbox.install(plugin),
        _uninstall(other),
    ]


def test_failed_install_keeps_the_other_plugin(sandbox: Sandbox) -> None:
    """The other plugin is removed only after the install succeeded."""

    result = sandbox.run(FAKE_PYTHON_VERSION="3.14.2", FAKE_INSTALL_RC="1")

    assert result.returncode != 0
    assert sandbox.pip_calls() == [
        sandbox.download(NEW_PLUGIN),
        sandbox.install(NEW_PLUGIN),
    ]


def test_failed_download_stops_before_install(sandbox: Sandbox) -> None:
    """A failed download alone stops the run; the manifest check is disabled here."""

    empty_manifest = sandbox.tmp / "empty_manifest.txt"
    empty_manifest.write_text("# no patterns\n", encoding="utf-8")

    result = sandbox.run(
        FAKE_PYTHON_VERSION="3.14.2",
        FAKE_DOWNLOAD_RC="1",
        SSOT_MANIFEST=str(empty_manifest),
    )

    assert result.returncode != 0
    assert sandbox.pip_calls() == [sandbox.download(NEW_PLUGIN)]


def test_missing_wheel_stops_before_install(sandbox: Sandbox) -> None:
    """The real manifest rejects a wheelhouse without the ``wheel`` wheel."""

    result = sandbox.run(FAKE_PYTHON_VERSION="3.14.2", FAKE_DOWNLOAD_SKIP="wheel")

    assert result.returncode == 1
    assert "Missing expected wheel(s): wheel-*-py3-none-any.whl" in result.stderr
    assert "SKIP_WHEELHOUSE_REFRESH=0" not in result.stderr
    assert sandbox.pip_calls() == [sandbox.download(NEW_PLUGIN)]


def test_cached_wheelhouse_is_reused_without_download(sandbox: Sandbox) -> None:
    """``SKIP_WHEELHOUSE_REFRESH=1`` installs from the existing wheelhouse."""

    sandbox.wheelhouse.mkdir()
    for name in ("homeassistant", "pytest_homeassistant", "setuptools", "wheel"):
        (sandbox.wheelhouse / f"{name}-1.0-py3-none-any.whl").write_bytes(b"")

    result = sandbox.run(FAKE_PYTHON_VERSION="3.14.2", SKIP_WHEELHOUSE_REFRESH="1")

    assert result.returncode == 0, result.stderr
    assert "Reusing cached wheels" in result.stderr
    assert sandbox.pip_calls() == [
        sandbox.install(NEW_PLUGIN),
        _uninstall(LEGACY_PLUGIN),
    ]


@pytest.mark.parametrize("skip", [None, "0"], ids=["unset", "zero"])
def test_filled_cache_is_refreshed_unless_reuse_is_requested(
    sandbox: Sandbox, skip: str | None
) -> None:
    """A filled wheelhouse is downloaded again unless ``SKIP_WHEELHOUSE_REFRESH=1``."""

    sandbox.wheelhouse.mkdir()
    for name in ("homeassistant", "pytest_homeassistant", "setuptools", "wheel"):
        (sandbox.wheelhouse / f"{name}-1.0-py3-none-any.whl").write_bytes(b"")
    extra = {} if skip is None else {"SKIP_WHEELHOUSE_REFRESH": skip}

    result = sandbox.run(FAKE_PYTHON_VERSION="3.14.2", **extra)

    assert result.returncode == 0, result.stderr
    assert sandbox.pip_calls() == [
        sandbox.download(NEW_PLUGIN),
        sandbox.install(NEW_PLUGIN),
        _uninstall(LEGACY_PLUGIN),
    ]


def test_default_wheelhouse_is_relative_to_the_working_directory(
    sandbox: Sandbox,
) -> None:
    """Without ``WHEELHOUSE`` the wheels go to ``.wheelhouse/ssot`` under the cwd."""

    # The script passes its default as given, relative to its working directory.
    sandbox.wheelhouse = Path(".wheelhouse/ssot")

    result = sandbox.run(default_wheelhouse=True, FAKE_PYTHON_VERSION="3.14.2")

    assert result.returncode == 0, result.stderr
    assert sandbox.pip_calls() == [
        sandbox.download(NEW_PLUGIN),
        sandbox.install(NEW_PLUGIN),
        _uninstall(LEGACY_PLUGIN),
    ]
    assert sorted(
        path.name for path in (sandbox.tmp / sandbox.wheelhouse).iterdir()
    ) == [
        "homeassistant-1.0-py3-none-any.whl",
        "pytest_homeassistant-1.0-py3-none-any.whl",
        "setuptools-1.0-py3-none-any.whl",
        "wheel-1.0-py3-none-any.whl",
    ]


def test_incomplete_cache_names_the_refresh_switch(sandbox: Sandbox) -> None:
    """A cached wheelhouse missing a wheel points at the refresh switch."""

    sandbox.wheelhouse.mkdir()
    (sandbox.wheelhouse / "homeassistant-1.0-py3-none-any.whl").write_bytes(b"")

    result = sandbox.run(FAKE_PYTHON_VERSION="3.14.2", SKIP_WHEELHOUSE_REFRESH="1")

    assert result.returncode == 1
    assert "Set SKIP_WHEELHOUSE_REFRESH=0 to refresh the cache." in result.stderr
    assert sandbox.pip_calls() == []


def test_absent_manifest_skips_the_check(sandbox: Sandbox) -> None:
    """Without a manifest file the run installs whatever was downloaded."""

    result = sandbox.run(
        FAKE_PYTHON_VERSION="3.14.2",
        FAKE_DOWNLOAD_SKIP="wheel",
        SSOT_MANIFEST=str(sandbox.tmp / "does_not_exist.txt"),
    )

    assert result.returncode == 0, result.stderr
    assert sandbox.pip_calls() == [
        sandbox.download(NEW_PLUGIN),
        sandbox.install(NEW_PLUGIN),
        _uninstall(LEGACY_PLUGIN),
    ]
