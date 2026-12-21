#!/usr/bin/env python3
# tests/fixtures/semgrep_stub/semgrep.py
"""Pretend to be ``semgrep scan`` for one workflow step.

Environment:
``STUB_ARGS``     file that receives the command-line arguments, one per line;
``STUB_CONTENT``  when non-empty, written to the ``--output=<file>`` target,
                  as Semgrep does even when its scan fails;
``STUB_RC``       exit code to end with.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path


def main(argv: list[str]) -> int:
    """Record ``argv``, write the configured output and return ``STUB_RC``."""

    Path(os.environ["STUB_ARGS"]).write_text(
        "".join(f"{arg}\n" for arg in argv), encoding="utf-8"
    )
    content = os.environ.get("STUB_CONTENT", "")
    outputs = [
        arg.removeprefix("--output=") for arg in argv if arg.startswith("--output=")
    ]
    if content and outputs and outputs[-1]:
        Path(outputs[-1]).write_text(content, encoding="utf-8")
    return int(os.environ["STUB_RC"])


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
