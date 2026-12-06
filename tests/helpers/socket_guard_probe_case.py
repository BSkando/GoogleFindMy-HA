# tests/helpers/socket_guard_probe_case.py
"""Inner case for the network guard test.

Only ``tests/test_guard_socket_blocked_fails.py`` runs this file, as an
explicit argument of an inner pytest run; without the ``test_`` prefix normal
collection skips it.  The case reaches a non-loopback address and swallows
the refusal, the way ``homeassistant.components.network.util`` does, so only
the guard ``fail_on_blocked_socket`` in ``tests/conftest.py`` can make it fail.
"""

from __future__ import annotations

import contextlib
import socket

#: TEST-NET-1 (RFC 5737): reserved for documentation, never routed.
PROBE_HOST = "192.0.2.1"


def test_a_swallowed_refusal() -> None:
    """Connect to a documentation address and swallow whatever is raised."""

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        with contextlib.suppress(Exception):
            sock.connect((PROBE_HOST, 9))
    finally:
        sock.close()
