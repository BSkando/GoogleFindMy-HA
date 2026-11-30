# tests/fixtures/undefined_alias_probe/__init__.py
"""Probe for the removal of the deprecated ``UNDEFINED`` aliases (Core 2027.12).

``tests/test_config_flow_undefined_alias_runtime.py`` runs
``simulate_removal.py`` as a real process. Only a fresh interpreter can import
``config_flow`` after the alias names were deleted from
``homeassistant.helpers.typing`` without touching the Home Assistant stubs that
``tests/conftest.py`` installs for every other test, and only a fresh
interpreter shows which subentry flow class the import binds on the installed
core. The child prints one JSON line; the test asserts on it.

Never imported, never collected: pytest only collects ``test_*.py`` and
``*_test.py``.
"""
