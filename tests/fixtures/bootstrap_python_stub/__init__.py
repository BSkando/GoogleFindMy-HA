# tests/fixtures/bootstrap_python_stub/__init__.py
"""Stand-in ``PYTHON`` interpreter for ``script/bootstrap_ssot_cached.sh``.

``tests/test_bootstrap_ssot_cached_script.py`` points ``PYTHON`` at a bash
wrapper that runs ``fake_python.py`` with the real interpreter, so every call
the script makes (version probe, ``pip download``, ``pip install``,
``pip uninstall``) is recorded instead of executed. The stub was a string
literal inside the test until review of PR #1555 pointed at
``tests/AGENTS.md``: no linter read it. As a file it is read by ``ruff`` and
``mypy`` like every other test module. Never imported, never collected: pytest
only collects ``test_*.py`` and ``*_test.py``.
"""
