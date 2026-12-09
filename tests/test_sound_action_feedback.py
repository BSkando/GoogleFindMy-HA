# tests/test_sound_action_feedback.py
"""``sound_action_feedback_of`` reads the outer fields of a sound acknowledgement.

A Play Sound or Stop Sound is answered by pushes whose
``deviceMetadata.information.locationInformation`` carries an outer field:
field 1 after a start, field 2 after a stop (observed 2026-11-30, n=2 models).
Inside it, field 1 (length 2) means "accepted by Google" and field 3 means
"executed by the tracker", with length 3 after a start and length 0 after a
stop. In the measured pushes the third push carries field 3 alone; the plan's
matrix also lists field 1 together with field 3, so both shapes are pinned.

Only the measured shapes count as executed. Any other shape of field 3 gives
``executed=None`` and one DEBUG line with numbers, wire types and lengths, never
a byte of the payload. The helper never raises. Every wire form below is built
with ``bytes.fromhex``; none is copied from a live push.
"""

from __future__ import annotations

import dataclasses
import logging
from types import SimpleNamespace

import pytest

from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2
from custom_components.googlefindmy.ProtoDecoders.decoder import (
    SoundActionFeedback,
    sound_action_feedback_of,
)

_LOGGER_NAME = "custom_components.googlefindmy.ProtoDecoders.decoder"

# Inner fields (synthetic payloads; 0xa5 is neither text nor a clean parse).
_I1 = "0a02a5a5"  # field 1, length-delimited, 2 bytes: accepted
_I3_START = "1a03a5a5a5"  # field 3, length 3: start executed
_I3_STOP = "1a00"  # field 3, length 0: stop executed
_I3_LEN4 = "1a045a5a5a5a"  # field 3, length 4: not a measured shape
_I3_VARINT = "1801"  # field 3 as a varint: not a measured shape
_SENTINEL_HEX = "5a5a"


def _len_field(number: int, payload: bytes) -> bytes:
    assert len(payload) < 0x80
    return bytes(((number << 3) | 2, len(payload))) + payload


def _device_update(outer: dict[int, str]) -> DeviceUpdate_pb2.DeviceUpdate:
    """Wire path ``deviceMetadata(3).information(4).locationInformation(2).#n``."""
    location = b"".join(
        _len_field(number, bytes.fromhex(inner)) for number, inner in outer.items()
    )
    wire = _len_field(3, _len_field(4, _len_field(2, location)))
    return DeviceUpdate_pb2.DeviceUpdate.FromString(wire)


@pytest.mark.parametrize(
    ("outer", "expected"),
    [
        pytest.param(
            {1: _I1 + _I3_START},
            SoundActionFeedback(phase="start", accepted=True, executed=True),
            id="F1-i1-i3-len3",
        ),
        pytest.param(
            {1: _I3_START},
            SoundActionFeedback(phase="start", accepted=False, executed=True),
            id="F1-i3-len3-measured-push3",
        ),
        pytest.param(
            {2: _I1 + _I3_STOP},
            SoundActionFeedback(phase="stop", accepted=True, executed=True),
            id="F2-i1-i3-len0",
        ),
        pytest.param(
            {2: _I3_STOP},
            SoundActionFeedback(phase="stop", accepted=False, executed=True),
            id="F2-i3-len0-measured-push3",
        ),
        pytest.param(
            {1: _I1},
            SoundActionFeedback(phase="start", accepted=True, executed=False),
            id="F1-only-i1",
        ),
        pytest.param(
            {2: _I1},
            SoundActionFeedback(phase="stop", accepted=True, executed=False),
            id="F2-only-i1",
        ),
    ],
)
def test_measured_shapes(outer: dict[int, str], expected: SoundActionFeedback) -> None:
    assert sound_action_feedback_of(_device_update(outer)) == expected


@pytest.mark.parametrize(
    ("outer", "phase"),
    [
        pytest.param({1: _I1 + _I3_LEN4}, "start", id="F1-i3-len4"),
        pytest.param({1: _I1 + _I3_STOP}, "start", id="F1-i3-len0"),
        pytest.param({2: _I1 + _I3_START}, "stop", id="F2-i3-len3"),
        pytest.param({1: _I1 + _I3_VARINT}, "start", id="F1-i3-varint"),
        pytest.param({1: _I3_START + _I3_START}, "start", id="F1-i3-twice"),
    ],
)
def test_other_shapes_are_not_executed_and_log_no_content(
    outer: dict[int, str], phase: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger=_LOGGER_NAME)
    feedback = sound_action_feedback_of(_device_update(outer))
    assert feedback is not None
    assert feedback.phase == phase
    assert feedback.executed is None
    records = [r for r in caplog.records if r.name == _LOGGER_NAME]
    assert len(records) == 1
    assert records[0].levelno == logging.DEBUG
    text = records[0].getMessage()
    assert "#3" in text
    assert _SENTINEL_HEX not in text
    assert "a5a5" not in text
    assert "\\x" not in text


def test_inner_field_four_bytes_shows_its_length_only(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger=_LOGGER_NAME)
    sound_action_feedback_of(_device_update({1: _I1 + _I3_LEN4}))
    (record,) = [r for r in caplog.records if r.name == _LOGGER_NAME]
    assert "#3:len=4" in record.getMessage()


def test_unknown_inner_field_gives_neither_accepted_nor_executed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger=_LOGGER_NAME)
    feedback = sound_action_feedback_of(_device_update({1: "2001"}))
    assert feedback == SoundActionFeedback(phase="start", accepted=False, executed=None)
    (record,) = [r for r in caplog.records if r.name == _LOGGER_NAME]
    assert "#4:wire=0" in record.getMessage()


@pytest.mark.parametrize(
    "garbage",
    [
        pytest.param("fffefd", id="invalid-tag"),
        pytest.param("0a7f01", id="truncated-length"),
        pytest.param("1a", id="tag-without-length"),
    ],
)
def test_garbage_gives_none(garbage: str, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger=_LOGGER_NAME)
    assert sound_action_feedback_of(_device_update({1: garbage})) is None
    for record in caplog.records:
        assert garbage not in record.getMessage()


def test_both_outer_fields_prefer_the_stop(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger=_LOGGER_NAME)
    feedback = sound_action_feedback_of(_device_update({1: _I3_START, 2: _I3_STOP}))
    assert feedback == SoundActionFeedback(phase="stop", accepted=False, executed=True)
    messages = [r.getMessage() for r in caplog.records if r.name == _LOGGER_NAME]
    assert len(messages) == 1
    assert "a5a5" not in messages[0]


def test_missing_field_gives_none() -> None:
    assert sound_action_feedback_of(DeviceUpdate_pb2.DeviceUpdate()) is None
    update = DeviceUpdate_pb2.DeviceUpdate()
    update.deviceMetadata.information.locationInformation.reports.reportsField5 = 1
    assert sound_action_feedback_of(update) is None


class _Exploding:
    @property
    def deviceMetadata(self) -> object:  # noqa: N802 - mirrors the proto name
        raise RuntimeError("boom")


@pytest.mark.parametrize(
    "stand_in",
    [
        pytest.param(None, id="none"),
        pytest.param(object(), id="object"),
        pytest.param(SimpleNamespace(deviceMetadata=None), id="no-metadata"),
        pytest.param(
            SimpleNamespace(
                deviceMetadata=SimpleNamespace(
                    information=SimpleNamespace(
                        locationInformation=SimpleNamespace(
                            locationInformationField1="1a03",
                            locationInformationField2=None,
                        )
                    )
                )
            ),
            id="text-not-bytes",
        ),
        pytest.param(_Exploding(), id="raising-attribute"),
    ],
)
def test_foreign_objects_give_none(stand_in: object) -> None:
    assert sound_action_feedback_of(stand_in) is None


def test_feedback_is_frozen() -> None:
    feedback = SoundActionFeedback(phase="start", accepted=True, executed=False)
    with pytest.raises(dataclasses.FrozenInstanceError):
        feedback.executed = True  # type: ignore[misc]
