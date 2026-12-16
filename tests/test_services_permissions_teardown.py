# tests/test_services_permissions_teardown.py
"""Stub-world probe that runs after ``tests/test_services_permissions.py``.

The permission tests import ``custom_components.googlefindmy.services`` freshly
against the real Home Assistant modules. Their fixture hands every module the
import creates to ``monkeypatch``, so the session continues with modules bound
to the stubs. This file sorts after the permission tests and checks that state
from the stub world: a ``services`` module imported here must use the stubbed
device registry, not the real one.

The probe only measures something when it runs after the permission tests in
the same process. Serially that is the default file order. Under
``pytest-xdist`` it holds because ``tests/conftest.py`` puts both files into one
work unit (``_XDIST_SHARED_FILE_SCOPES``, ``--dist loadfile`` from
``addopts``). The first assertion guards that: when the permission tests were
collected but did not all run in this process before the probe (another
``--dist`` mode that splits the files, or a serial order that puts this file
first), the probe fails instead of passing without checking anything. Run on its own, without
the permission tests, it passes trivially.
"""

from __future__ import annotations

import importlib
import sys

import pytest

PERMISSION_TESTS_FILE = "tests/test_services_permissions.py"


def test_services_binds_stub_registry_after_permission_tests(
    request: pytest.FixtureRequest, nodeids_run_in_this_process: set[str]
) -> None:
    """No ``services`` module bound to the real Home Assistant modules is left."""

    collected = {
        item.nodeid
        for item in request.session.items
        if item.nodeid.startswith(f"{PERMISSION_TESTS_FILE}::")
    }
    missing = sorted(collected - nodeids_run_in_this_process)
    assert not missing, (
        f"{len(missing)} of the {len(collected)} collected tests in "
        f"{PERMISSION_TESTS_FILE} did not run in this process before this probe, "
        f"so it would check nothing (first: {missing[0] if missing else ''}). "
        "Under pytest-xdist run with --dist loadfile (the addopts default), which "
        "tests/conftest.py groups via _XDIST_SHARED_FILE_SCOPES."
    )

    services = importlib.import_module("custom_components.googlefindmy.services")
    assert services.dr is sys.modules["homeassistant.helpers.device_registry"]
    assert services.Unauthorized is sys.modules["homeassistant.exceptions"].Unauthorized
