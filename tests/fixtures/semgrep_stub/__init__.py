# tests/fixtures/semgrep_stub/__init__.py
"""Stand-in ``semgrep`` executable for the scan steps of ``semgrep.yml``.

``tests/test_semgrep_workflow_exit_codes.py`` copies ``semgrep.py`` into a
temporary directory as ``semgrep``, puts that directory first on ``PATH`` and
runs the workflow's scan steps verbatim, so each step talks to this stub
instead of the real scanner. The stub was a string literal inside the test
until review of PR #1525 pointed at ``tests/AGENTS.md``: no linter read it. As
a file it is read by ``ruff`` like every other test module. Never imported,
never collected: pytest only collects ``test_*.py`` and ``*_test.py``.
"""
