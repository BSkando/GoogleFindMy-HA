# tests/fixtures/socket_guard_probe/__init__.py
"""Deliberate network refusals for the guard ``fail_on_blocked_socket``.

``tests/test_guard_socket_blocked_fails.py`` runs ``refusal_cases.py`` in a
child pytest process, so the real ``tests/conftest.py`` and its guard load
there, and counts the guard's reports per test phase.  Every case reaches a
non-loopback address and swallows the refusal; most of them fail on purpose.

Never collected by the normal run: pytest only collects ``test_*.py`` and
``*_test.py``.  The outer test imports the two constants of
``refusal_cases.py``; nothing else imports it.
"""
