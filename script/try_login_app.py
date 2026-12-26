# script/try_login_app.py
"""Run the whole sign-in of tests/test_login_app_browser.py without pytest.

For the sign-in app's own image, which has Chromium but no test tools. It takes no
options, prints one line when every run worked and fails with a traceback otherwise.
"""

from __future__ import annotations

import asyncio
import importlib
import sys
import tempfile
import types
from pathlib import Path
from typing import Any


def _pytest_stub() -> types.ModuleType:
    """Return what the test module needs from pytest at import time."""
    stub: Any = types.ModuleType("pytest")
    stub.importorskip = importlib.import_module
    stub.mark = types.SimpleNamespace(
        skipif=lambda *_args, **_kwargs: lambda test: test,
        asyncio=lambda test: test,
        parametrize=lambda *_args, **_kwargs: lambda test: test,
    )
    return stub  # type: ignore[no-any-return]


def main() -> int:
    """Sign in with a PIN and with a pattern, then once without step 3."""
    sys.modules["pytest"] = _pytest_stub()
    sys.path.insert(0, str(Path(__file__).parents[1] / "tests"))
    check: Any = importlib.import_module("test_login_app_browser")

    for options in ({}, {"pattern": "touch"}, {"step3": "skip"}):
        run = asyncio.run(check._sign_in(Path(tempfile.mkdtemp()), **options))
        check._check(run, versions="step3" not in options)
    print("The whole sign-in works.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
