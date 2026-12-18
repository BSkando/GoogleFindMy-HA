"""Run the whole sign-in of tests/test_login_app_browser.py without pytest.

For the login app's own image, which has Chromium but no test tools.
"""

from __future__ import annotations

import asyncio
import importlib
import sys
import tempfile
import types
from pathlib import Path
from typing import Any

stub: Any = types.ModuleType("pytest")
stub.importorskip = importlib.import_module
stub.mark = types.SimpleNamespace(
    skipif=lambda *_args, **_kwargs: lambda test: test,
    asyncio=lambda test: test,
    parametrize=lambda *_args, **_kwargs: lambda test: test,
)
sys.modules["pytest"] = stub
sys.path.insert(0, str(Path(__file__).parents[1] / "tests"))

check: Any = importlib.import_module("test_login_app_browser")

for lock in ("", "touch"):
    check._check(asyncio.run(check._sign_in(Path(tempfile.mkdtemp()), pattern=lock)))
# The optional step: one more sign-in on Find Hub, then the key versions.
extra = asyncio.run(check._sign_in(Path(tempfile.mkdtemp()), extra="fetch"))
check._check(extra, versions=True)
print("The whole sign-in works.")
