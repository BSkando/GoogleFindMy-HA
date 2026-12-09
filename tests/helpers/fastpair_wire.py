# tests/helpers/fastpair_wire.py
"""Wire bytes of a synthetic Fast Pair device-list entry (identifier type 5).

The bytes are built from field numbers only, so they stay the same whatever names
the schema declares; parse them with ``DeviceUpdate_pb2``. The shape follows one
observed entry (Pixel Buds Pro): identifier type 5 with its canonical ID at
``1.5.2.1.1``, no fields 3 and 4 at the top, and field 10 whose only sub-field 11
has the shape of ``DeviceInformation`` (registration at ``10.11.1``, access at
``10.11.3``, no location at ``10.11.2``). Every value is synthetic.
"""

from __future__ import annotations

FAST_PAIR_ID = "fp-0000-test-0001"
FAST_PAIR_NAME = "Example Buds"
# 32 printable bytes, so a leak is visible as text, hex and Base64 alike.
FAST_PAIR_KEY = b"EXAMPLEKEY-0123456789abcdefghijk"
FAST_PAIR_IMAGE_URL = "https://img.example.invalid/fp-bud-1.png"

IDENTIFIER_TYPE_FAST_PAIR = 5
DEVICE_TYPE_EARBUDS = 26

_WIRE_VARINT = 0
_WIRE_LEN = 2


def varint(value: int) -> bytes:
    """Encode a non-negative integer as a protobuf varint."""
    if value < 0:
        raise ValueError("negative varint")
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def varint_field(number: int, value: int) -> bytes:
    """Encode one varint field."""
    return varint(number << 3 | _WIRE_VARINT) + varint(value)


def len_field(number: int, payload: bytes) -> bytes:
    """Encode one length-delimited field."""
    return varint(number << 3 | _WIRE_LEN) + varint(len(payload)) + payload


def fast_pair_entry(
    *,
    canonic_id: str = FAST_PAIR_ID,
    name: str = FAST_PAIR_NAME,
    device_type: int = DEVICE_TYPE_EARBUDS,
    key: bytes = FAST_PAIR_KEY,
    image_url: str = FAST_PAIR_IMAGE_URL,
) -> bytes:
    """Return the wire bytes of one ``DeviceMetadata`` entry of a Fast Pair device."""
    identifier = varint_field(2, IDENTIFIER_TYPE_FAST_PAIR) + len_field(
        5, len_field(2, len_field(1, len_field(1, canonic_id.encode())))
    )
    type_information = len_field(1, name.encode()) + varint_field(2, device_type)
    registration = len_field(2, type_information) + len_field(19, len_field(1, key))
    access = varint_field(2, 1) + varint_field(3, 1)
    information = len_field(1, registration) + len_field(3, access)
    return (
        len_field(1, identifier)
        + len_field(5, name.encode())
        + len_field(6, len_field(1, image_url.encode()))
        + len_field(10, len_field(11, information))
    )


def devices_list(*entries: bytes) -> bytes:
    """Return the wire bytes of a ``DevicesList`` holding ``entries``."""
    return b"".join(len_field(2, entry) for entry in entries)
