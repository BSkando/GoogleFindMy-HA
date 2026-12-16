# tests/fixtures/bootstrap_python_stub/fake_python.py
"""Pretend to be the ``PYTHON`` interpreter of ``bootstrap_ssot_cached.sh``.

Every call is appended as one JSON line to the file named by ``FAKE_PY_LOG``.

Environment:
``FAKE_PY_LOG``          file that receives the argument list of each call;
``FAKE_PYTHON_VERSION``  ``major.minor.micro`` reported to the ``-c`` probe;
``FAKE_DOWNLOAD_RC``     exit status of ``pip download`` (default 0);
``FAKE_DOWNLOAD_SKIP``   package names ``pip download`` does not write;
``FAKE_INSTALL_RC``      exit status of ``pip install`` (default 0).

``-c CODE`` runs the script's own probe in a real interpreter whose
``sys.version_info`` is replaced by a named tuple with the same five fields.
``pip download`` writes one empty wheel per requested package into ``--dest``,
``pip install`` only reports its configured exit status and ``pip uninstall``
always succeeds. Any other call exits with 97.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path


def _probe(code: str) -> int:
    major, minor, micro = (
        int(part) for part in os.environ["FAKE_PYTHON_VERSION"].split(".")
    )
    prefix = (
        "import collections, sys\n"
        "sys.version_info = collections.namedtuple("
        "'version_info', 'major minor micro releaselevel serial')"
        f"({major}, {minor}, {micro}, 'final', 0)\n"
    )
    return subprocess.run([sys.executable, "-c", prefix + code], check=False).returncode


def _download(args: list[str]) -> int:
    status = int(os.environ.get("FAKE_DOWNLOAD_RC", "0"))
    if status:
        return status
    dest = Path(args[args.index("--dest") + 1])
    skipped = set(os.environ.get("FAKE_DOWNLOAD_SKIP", "").split())
    for name in args[3:]:
        if name.startswith("-") or name == str(dest) or name in skipped:
            continue
        (dest / f"{name.replace('-', '_')}-1.0-py3-none-any.whl").write_bytes(b"")
    return 0


def main(args: list[str]) -> int:
    with open(os.environ["FAKE_PY_LOG"], "a", encoding="utf-8") as log:
        log.write(json.dumps(args) + "\n")
    if args[:1] == ["-c"]:
        return _probe(args[1])
    if args[:3] == ["-m", "pip", "download"]:
        return _download(args)
    if args[:3] == ["-m", "pip", "install"]:
        return int(os.environ.get("FAKE_INSTALL_RC", "0"))
    if args[:3] == ["-m", "pip", "uninstall"]:
        return 0
    return 97


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
