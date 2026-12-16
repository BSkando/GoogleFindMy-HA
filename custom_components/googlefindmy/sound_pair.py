# custom_components/googlefindmy/sound_pair.py
"""Pair rule for the Play/Stop sound actions of one device.

Google lists the actions a device accepts in ``supportedActions`` of its device
list entry. A sound needs a start and a stop action of the same kind: the
phone pair (action 1 rings, action 5 stops the ring) or the tracker pair
(action 31 plays, action 32 stops). A device offers sound only when one pair is
complete; half a pair would start a sound nobody can stop from Home Assistant,
or offer a stop without a start.

``pair_state`` classifies the reported actions, ``sound_route`` names the pair
a request uses. When both pairs are complete, the phone pair wins: a phone that
also lists the tracker actions rings through the phone action.

``plan_sound_button_misses`` counts the lists in which a device reports no
sound action at all. The sound buttons go only after ``required`` such lists in
a row, so one odd list never removes a button an automation uses.

Pure: no Home Assistant import, no I/O, no logging.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from typing import Literal, NamedTuple

PairState = Literal["complete", "partial", "none", "unknown"]
SoundRoute = Literal["phone", "tracker"]

PHONE_PAIR: frozenset[int] = frozenset({1, 5})
TRACKER_PAIR: frozenset[int] = frozenset({31, 32})
SOUND_ACTIONS: frozenset[int] = PHONE_PAIR | TRACKER_PAIR


def _phone_pair_complete(actions: frozenset[int]) -> bool:
    return PHONE_PAIR <= actions


def _tracker_pair_complete(actions: frozenset[int]) -> bool:
    return TRACKER_PAIR <= actions


def pair_state(actions: Collection[int] | None) -> PairState:
    """Return the state of the sound pairs in ``actions``.

    ``"unknown"`` for no reported action at all (the list said nothing),
    ``"complete"`` when the phone or the tracker pair is complete,
    ``"partial"`` when some sound action is listed but no pair is complete,
    and ``"none"`` when the device lists actions but no sound action.
    """
    if not actions:
        return "unknown"
    present = frozenset(actions)
    if _phone_pair_complete(present) or _tracker_pair_complete(present):
        return "complete"
    return "partial" if SOUND_ACTIONS.intersection(present) else "none"


def sound_route(actions: Collection[int] | None) -> SoundRoute | None:
    """Return the pair a sound request uses, or ``None`` without a complete pair.

    The phone pair comes first when both pairs are complete.
    """
    present = frozenset(actions or ())
    if _phone_pair_complete(present):
        return "phone"
    if _tracker_pair_complete(present):
        return "tracker"
    return None


class SoundMissPlan(NamedTuple):
    """Outcome of one count of lists without a sound action.

    ``misses`` is the new count per device, ``remove`` the devices whose sound
    buttons go in this cycle (sorted).
    """

    misses: dict[str, int]
    remove: tuple[str, ...]


def plan_sound_button_misses(
    previous: Mapping[str, int],
    actions_by_device: Mapping[str, Collection[int] | None],
    *,
    list_counts: bool,
    required: int,
) -> SoundMissPlan:
    """Count the lists in which a device reports no sound action.

    Only a complete list (fetched in this cycle, no skip reason) changes
    anything; otherwise the counts stay and nothing is removed. A device that
    reports no action at all keeps its count, because an empty list says
    nothing. A device that reports actions but none of the sound actions
    counts one more miss, up to ``required``; its sound buttons go in the
    cycle the count reaches ``required``. Any sound action resets the count.
    """
    misses = dict(previous)
    if not list_counts:
        return SoundMissPlan(misses, ())
    remove: list[str] = []
    for device_id, reported in actions_by_device.items():
        actions = frozenset(reported or ())
        if not actions:
            continue
        if SOUND_ACTIONS.isdisjoint(actions):
            before = misses.get(device_id, 0)
            count = min(before + 1, required)
            misses[device_id] = count
            if before < required <= count:
                remove.append(device_id)
        else:
            misses.pop(device_id, None)
    return SoundMissPlan(misses, tuple(sorted(remove)))


__all__ = [
    "PHONE_PAIR",
    "SOUND_ACTIONS",
    "TRACKER_PAIR",
    "PairState",
    "SoundMissPlan",
    "SoundRoute",
    "pair_state",
    "plan_sound_button_misses",
    "sound_route",
]
