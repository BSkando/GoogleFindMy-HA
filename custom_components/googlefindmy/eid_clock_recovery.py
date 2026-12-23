# custom_components/googlefindmy/eid_clock_recovery.py
"""Recover the beacon clock of a tracker whose counter left the expected window.

The resolver derives the EID counter of a tracker from its pairing date and
scans a few rotation periods around that expectation. A tracker whose clock
runs elsewhere advertises EIDs of a counter far outside that window and is
never matched, although its identity key is right. A clock behind the
pairing date is inferred from the specification (a battery change: it
continues from the last value it stored, or from zero if it stores none). A
clock ahead of it is measured (``docs/FMDN.md`` S3.3.1, "Further places to
start"): trackers provisioned anew shortly before were found on counters
decades ahead of their pairing date. Why is not known; a tracker that keeps
counting across a new provisioning instead of starting at zero is a
hypothesis, and it would not yield values that large. The search therefore
assumes nothing about why a clock is where it is; it only chooses where to
look first.

Units: a counter is the tracker's clock in seconds, a 32-bit value from 0 to
``FHNA_COUNTER_MASK``. EIDs change once per rotation window, so the search
only tries counters that are multiples of ``ROTATION_PERIOD`` (1024 s): the
whole counter is 4 194 304 windows. The search treats the counter as a plain
range and clips at both ends instead of wrapping (the lookup windows of a
stored anchor do wrap, ``eid_resolver.py``); a clock started at 0 reaches the
end after 136 years. An epoch (:class:`ClockAnchor`) is the wall-clock Unix
second at which the counter was 0; it lies before 1970 for a counter larger
than the Unix time, and that is valid.

The Find Hub Network Accessory Specification (v1.3, section "Recovery from
power loss") recommends that a Provider stores its clock at least once per day
and resumes from the stored value, and it expects resolvers to cover "this
type of power loss recovery". It defines an operation to read the clock, none
to set it, so the offset stays until the tracker is provisioned again.

This module holds the three pieces the resolver needs for that case, all free
of resolver state so that the search can run in an executor thread:

* :class:`HeardEidBuffer` remembers, in memory only, EIDs that were heard:
  the resolver keeps one for those that matched no device, the targets of a
  search, and one for those that matched, for a cross-check of the search.
* :func:`search_clock_counter` walks the rotation-aligned counters of a
  tracker's keys, nearest to the expectation first, and reports the counter
  that yields a target. It can start at further counters as well, a caller's
  hint and the clocks of trackers whose anchor is stored, and then walks
  outwards from all of them in turn.
* :class:`ClockAnchor` is the persisted result: the wall-clock time at which
  the tracker's counter was zero. The resolver treats it as one more anchor
  next to the pairing date.

Privacy (root ``AGENTS.md``, section 5): an EID that did not resolve belongs
to somebody else's tracker until proven otherwise. The buffers therefore
never leave memory, they keep no address, and nothing in this module logs an
EID or a key.
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Final

from .FMDNCrypto.eid_generator import (
    EIK_LENGTH,
    FHNA_COUNTER_MASK,
    LEGACY_EID_LENGTH,
    MODERN_EID_LENGTH,
    ROTATION_PERIOD,
    EidVariant,
    _serialize_variant,
    build_table10_prf_input,
    derive_component_key,
    prf_aes_256_ecb,
)

# Upper bound of remembered unresolved EIDs. A neighbourhood with many foreign
# trackers produces a few new EIDs per rotation period; the bound keeps the
# buffer small whatever the surroundings look like.
UNRESOLVED_MAX_ENTRIES: Final = 512

# An unresolved EID older than this is dropped. Two rotation periods (2048 s)
# plus the rotation jitter (up to 204 s) fit, so an EID heard shortly before a
# rotation is still a target shortly after the next one.
UNRESOLVED_MAX_AGE_S: Final = 45 * 60

# How often recording a sighting also sweeps out aged entries, in seconds of
# the sightings' own clock. Reading the buffer always sweeps; this bounds how
# long an aged entry stays in memory while the buffer is only written.
_PRUNE_EVERY_S: Final = 60.0

# How far past the expected counter a search reaches unless the caller asks
# for another reach. A clock that started at provisioning cannot run ahead of
# the pairing date by more than its drift. A clock that kept counting across
# a new provisioning (a hypothesis, not measured) would be ahead by the
# tracker's age at that provisioning, so the default reaches three years:
# about 92 000 rotation windows, which the slower rate below covers in about
# two and a half minutes per identity key, inside the default time budget.
SEARCH_AHEAD_DEFAULT_DAYS: Final = 3 * 365

# The reach that covers the whole 32-bit counter, whatever the expectation.
SEARCH_AHEAD_MAX_DAYS: Final = -(-(FHNA_COUNTER_MASK + 1) // 86400)

# The highest counter a caller may name as a hint: the end of the counter.
SEARCH_COUNTER_MAX: Final = FHNA_COUNTER_MASK

# Wall-clock limit of one search unless the caller asks for another, rests
# included. Rates for 20-byte targets and one identity key with the rests
# (``docs/FMDN.md`` S3.3.1, "Cost"): about 2 000 counters per second on a
# desktop CPU (measured), about 590 on a small virtual machine (derived from
# a rate measured there with shorter rests), both before the fixed-base table
# made the search faster (same section). The derivation runs in Python,
# so a slower CPU (a single-board computer) is expected to search several
# times slower; that is not measured. The default leaves room for a CPU about
# three times slower and covers a clock that is a few years off; the whole
# counter (4 194 304 rotation windows) takes about two hours at the slower
# rate, and the maximum leaves room to cover it on a slower CPU and for
# several keys. The rate falls with every further candidate identity key and
# component series, since each adds derivations per counter.
SEARCH_TIME_BUDGET_S: Final = 900.0
SEARCH_TIME_BUDGET_MAX_S: Final = 24 * 60 * 60

# A sighting may carry a time this far past the wall clock (sources differ a
# little) before the buffer takes the wall clock to have been set back.
_CLOCK_STEP_BACK_S: Final = 60.0

# A search is CPU-bound Python in a worker thread, so it competes with the
# event loop for the interpreter lock, and a waiting thread only gets the lock
# after the switch interval (5 ms by default) each time it needs it. A sleep
# hands the lock over at once. A search may run for hours, so after every
# stretch of work it rests as long as the stretch took, in wall time: it takes
# at most about half of one CPU core, on every machine and for every device,
# and the event loop gets the lock within one stretch. The stretch is at
# least ``_PAUSE_AFTER_S``, read before every key derivation, so a device with
# many key series rests within one counter. The rest is at most
# ``_PAUSE_MAX_S``: a stretch that took longer was mostly time the thread did
# not run (another thread held the lock, the machine was suspended), which
# needs no rest. It waits on the stop flag, so a cancelled search does not
# sleep it out. Measured in ``docs/FMDN.md`` S3.3.1, "Cost".
_PAUSE_AFTER_S: Final = 0.002
_PAUSE_MAX_S: Final = 1.0

_UNIX_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)

# A matched counter is the start of a rotation window. The tracker's clock at
# the sighting lies in that window or, because the rotation is delayed by 1 to
# 204 s, shortly behind it. Half a period is the centre of that range and
# keeps the anchor within about one rotation period of the truth.
_ANCHOR_CENTRE_S: Final = ROTATION_PERIOD // 2

# Results of a search (``ClockSearchResult.result``).
RESULT_MATCH: Final = "match"
RESULT_NO_MATCH: Final = "no_match"
RESULT_NO_TARGETS: Final = "no_targets"
RESULT_TIME_BUDGET_EXHAUSTED: Final = "time_budget_exhausted"
RESULT_CANCELLED: Final = "cancelled"

# Where a counter the search starts at comes from: the clock a tracker would
# show had it run since provisioning, a counter the caller supplied, and the
# clock of a tracker whose anchor is stored, carried forward to now.
CENTRE_EXPECTED: Final = "expected"
CENTRE_HINT: Final = "hint"
CENTRE_ANCHOR: Final = "anchor"

# The P-256 variants come in pairs that share one scalar multiplication: the
# 20-byte form is the 32-byte x coordinate cut to 20 bytes (see the comment on
# the ``*_X20_TRUNC_*`` members of ``EidVariant``). Computing the long form
# once per pair halves the P-256 work of a search. Specification variants come
# first, as in the resolver's ``_unlocked_variants``.
_P256_PAIRS: Final[tuple[tuple[EidVariant, EidVariant], ...]] = (
    (EidVariant.SPEC_P256_X32_BE, EidVariant.SPEC_P256_X20_TRUNC_BE),
    (EidVariant.MODERN_P256_X32_BE, EidVariant.MODERN_P256_X20_TRUNC_BE),
    (EidVariant.MODERN_P256_X32_LE_SCALAR, EidVariant.MODERN_P256_X20_TRUNC_LE),
)


@dataclass(slots=True, frozen=True)
class HeardEid:
    """What a buffer keeps of an advertised EID besides the EID itself.

    Attributes:
        observed_at: Wall-clock time of the newest sighting.
        rssi: Strongest signal of all sightings, in dBm; ``None`` if no
            caller reported one.
        frame_length: Length in bytes of the payload the newest sighting came
            in (frame type, EID and hashed flags); ``None`` if unknown.
        device_ids: Home Assistant device registry ids the newest sighting
            was attributed to; empty for an EID that matched no device.

    Deliberately no address: the address of an advertisement that matched no
    device is a stable identifier of somebody else's tracker.
    """

    observed_at: float
    rssi: int | None = None
    frame_length: int | None = None
    device_ids: tuple[str, ...] = ()


class HeardEidBuffer:
    """Bounded, in-memory record of advertised EIDs.

    Maps each EID to a :class:`HeardEid`. Entries leave by age
    (:data:`UNRESOLVED_MAX_AGE_S`) or, when the buffer is full, the one
    added or updated longest ago first (insertion order, not the time a
    sighting carries). Age is swept on every read and, while sightings keep
    arriving, at least every :data:`_PRUNE_EVERY_S` on write, measured
    against the newest sighting; the buffer has no timer of its own, so
    without new sightings an aged entry stays until the next read or
    :meth:`clear`. The buffer is written on the event loop only; a search
    receives a snapshot (:meth:`targets`), never the buffer itself.

    A wall clock set back would leave the newest sighting noted in its
    future, and every later sighting would count as aged against it. The
    buffer therefore starts its age reckoning anew once the newest sighting
    lies more than :data:`_CLOCK_STEP_BACK_S` past ``time.time()``.
    """

    __slots__ = ("_entries", "_max_age", "_max_entries", "_newest", "_next_prune")

    def __init__(
        self,
        *,
        max_entries: int = UNRESOLVED_MAX_ENTRIES,
        max_age: float = UNRESOLVED_MAX_AGE_S,
    ) -> None:
        """Create an empty buffer with the given bounds."""
        self._entries: OrderedDict[bytes, HeardEid] = OrderedDict()
        self._max_entries = max_entries
        self._max_age = max_age
        # The newest sighting time noted, and when the next write sweeps.
        self._newest: float | None = None
        self._next_prune: float | None = None

    def note(
        self,
        eid: bytes,
        observed_at: float,
        *,
        rssi: int | None = None,
        frame_length: int | None = None,
        device_ids: tuple[str, ...] = (),
    ) -> None:
        """Record a sighting of ``eid`` at wall-clock time ``observed_at``.

        Sightings do not arrive in order (Home Assistant replays its
        advertisement history), so an older sighting never replaces what a
        newer one recorded; it can still raise the strongest signal. One
        older than the age limit, counted from the newest sighting noted, is
        not kept at all. Only the two EID lengths the protocol knows are kept.
        """
        if len(eid) not in (LEGACY_EID_LENGTH, MODERN_EID_LENGTH):
            return
        if isinstance(rssi, bool) or not isinstance(rssi, int):
            # The value comes from whoever called the resolver, which may be
            # another integration; anything but a plain number is no strength.
            rssi = None
        if self._newest is not None and self._newest > time.time() + _CLOCK_STEP_BACK_S:
            # The wall clock was set back: what was newest lies ahead of it.
            self._newest = None
            self._next_prune = None
        if self._newest is None or observed_at > self._newest:
            self._newest = observed_at
        horizon = self._newest - self._max_age
        if self._next_prune is None or self._newest >= self._next_prune:
            self._prune(horizon)
            self._next_prune = self._newest + _PRUNE_EVERY_S
        if observed_at < horizon:
            # Aged already when it arrives (a replayed history): no target.
            return
        previous = self._entries.get(eid)
        if previous is None:
            self._entries[eid] = HeardEid(observed_at, rssi, frame_length, device_ids)
            while len(self._entries) > self._max_entries:
                self._entries.popitem(last=False)
            return

        strongest = previous.rssi
        if rssi is not None and (strongest is None or rssi > strongest):
            strongest = rssi
        if previous.observed_at >= observed_at:
            if strongest != previous.rssi:
                self._entries[eid] = replace(previous, rssi=strongest)
            return
        self._entries[eid] = HeardEid(
            observed_at,
            strongest,
            frame_length if frame_length is not None else previous.frame_length,
            device_ids,
        )
        self._entries.move_to_end(eid)

    def targets(self, now: float) -> dict[bytes, HeardEid]:
        """Return a snapshot ``{eid: sighting}`` and drop aged entries."""
        self._prune(now - self._max_age)
        return dict(self._entries)

    def _prune(self, horizon: float) -> None:
        """Drop every entry whose newest sighting lies before ``horizon``."""
        for eid in [
            eid for eid, heard in self._entries.items() if heard.observed_at < horizon
        ]:
            del self._entries[eid]

    def discard(self, eid: bytes) -> None:
        """Forget ``eid``, for example once it has been attributed to a device."""
        self._entries.pop(eid, None)

    def clear(self) -> None:
        """Forget every entry."""
        self._entries.clear()
        self._newest = None
        self._next_prune = None

    def __len__(self) -> int:
        """Return the number of remembered EIDs, aged ones included."""
        return len(self._entries)


@dataclass(slots=True, frozen=True)
class ClockAnchor:
    """Persisted beacon clock of one tracker, learned from one sighting.

    The sighting is one a search matched, or one that showed that the clock
    restarted near a pairing date (``_offset_to_learned_clock`` in the
    resolver).

    Attributes:
        device_id: Home Assistant device registry id of the tracker.
        epoch: Wall-clock time (Unix seconds) at which the tracker's counter
            was zero. ``now - epoch`` is the counter the tracker uses now, to
            within about one rotation period. Negative (before 1970) for a
            counter larger than the Unix time; that is a valid value.
        pair_date: The pairing date the device reported when the anchor was
            learned, ``None`` if it reported none, also when a substitute
            date was in force (``DeviceIdentity.pair_date_is_fallback``;
            files written by earlier versions may hold one). A later pairing
            date means the tracker was provisioned again, which restarts its
            clock; an earlier one is no such evidence (the resolver keeps the
            anchor).
        key_fingerprint: One-way fingerprint (hex) of the identity key the
            match was found under. Another key yields other EIDs, so the
            anchor says nothing about it.
        variant: ``EidVariant`` value of the matching derivation; diagnostic.
            Stored for a reader of the file; nothing reads it back.
        counter: The rotation-aligned counter that matched; diagnostic.
        learned_at: Wall-clock time of the sighting the match is based on;
            it orders the anchors a later search starts at, newest first.
    """

    device_id: str
    epoch: int
    pair_date: int | None
    key_fingerprint: str = field(repr=False)
    variant: str
    counter: int
    learned_at: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize the anchor for storage."""
        return {
            "device_id": self.device_id,
            "epoch": self.epoch,
            "pair_date": self.pair_date,
            "key_fingerprint": self.key_fingerprint,
            "variant": self.variant,
            "counter": self.counter,
            "learned_at": self.learned_at,
        }

    @classmethod
    def from_dict(cls, payload: object) -> ClockAnchor | None:
        """Deserialize a stored anchor, or return ``None`` if it is unusable.

        Storage is read back after restarts and version changes, so every
        field is checked; a record that fails a check is dropped instead of
        being repaired, because a wrong anchor only costs lookup windows that
        never match, while a guessed one could hide that. ``epoch`` gets no
        range check: a negative one is valid (see the attribute).
        """
        if not isinstance(payload, Mapping):
            return None
        device_id = payload.get("device_id")
        fingerprint = payload.get("key_fingerprint")
        variant = payload.get("variant")
        epoch = _plain_int(payload.get("epoch"))
        counter = _plain_int(payload.get("counter"))
        learned_at = _plain_int(payload.get("learned_at"))
        if (
            not isinstance(device_id, str)
            or not device_id
            or not isinstance(fingerprint, str)
            or not fingerprint
            or not isinstance(variant, str)
            or epoch is None
            or counter is None
            or learned_at is None
            or not 0 <= counter <= FHNA_COUNTER_MASK
        ):
            return None
        return cls(
            device_id=device_id,
            epoch=epoch,
            pair_date=_plain_int(payload.get("pair_date")),
            key_fingerprint=fingerprint,
            variant=variant,
            counter=counter,
            learned_at=learned_at,
        )


def _plain_int(value: object) -> int | None:
    """Return ``value`` if it is an ``int`` and not a ``bool``, else ``None``."""
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return None


def anchor_epoch(observed_at: float, counter: int) -> int:
    """Return the wall-clock time at which the tracker's counter was zero.

    ``counter`` is the rotation-aligned counter of an EID sighted at
    ``observed_at``. The clock at the sighting is taken as the centre of the
    range the window allows (see :data:`_ANCHOR_CENTRE_S`).
    """
    return int(observed_at) - counter - _ANCHOR_CENTRE_S


def counter_zero_date(epoch: int) -> str:
    """Return the UTC calendar date of wall-clock second ``epoch``, as ISO text.

    For a report: the day a clock started is something a person can compare
    with what they know about the tracker, a counter is not. ``epoch`` may be
    negative (see :func:`anchor_epoch` for a counter above the Unix time), so
    the date is computed from the epoch instead of through a timestamp
    conversion, which rejects such values on some platforms.
    """
    return (_UNIX_EPOCH + timedelta(seconds=epoch)).date().isoformat()


@dataclass(slots=True, frozen=True)
class SearchKey:
    """One key a search derives EIDs from.

    Attributes:
        key: The identity key itself, or the key of one of its component
            series (``derive_component_key``).
        index: Position of the identity key among the keys the caller passed.
            A device can carry several candidate identity keys.
        component: The FMDN component series ``key`` belongs to, ``None`` for
            the identity key.
    """

    key: bytes = field(repr=False)
    index: int
    component: int | None = None


def build_search_keys(
    identity_keys: Sequence[bytes], *, components: Collection[int] = ()
) -> tuple[SearchKey, ...]:
    """Return the keys of a search: every identity key, then its series.

    ``components`` names the component series to add per identity key, as the
    resolver does for a device with several FMDN components
    (``MEASURED_COMPONENT_ROWS``); empty for an ordinary tracker.

    Raises:
        ValueError: If a key does not have the length of an identity key.
    """
    for key in identity_keys:
        if len(key) != EIK_LENGTH:
            raise ValueError(f"Ephemeral Identity Key must be {EIK_LENGTH} bytes")
    keys = [SearchKey(key=key, index=index) for index, key in enumerate(identity_keys)]
    keys.extend(
        SearchKey(
            key=derive_component_key(key, component), index=index, component=component
        )
        for index, key in enumerate(identity_keys)
        for component in sorted(components)
    )
    return tuple(keys)


@dataclass(slots=True, frozen=True)
class SearchCentre:
    """A counter the search starts at, besides the expected one.

    Attributes:
        counter: The counter, in seconds of the tracker's clock; aligned and
            clamped to the 32-bit range by the search.
        source: :data:`CENTRE_HINT` or :data:`CENTRE_ANCHOR`.
        reach: How far on either side of ``counter`` the search goes, in
            seconds of the tracker's clock. The stretch is clipped to the
            32-bit range only, not to the ``lower``/``upper`` bounds of
            :func:`search_clock_counter`, which bound the expectation alone.
    """

    counter: int
    source: str
    reach: int


@dataclass(slots=True, frozen=True)
class CentreReach:
    """How far the search got around one of its centres.

    Attributes:
        source: One of the ``CENTRE_*`` constants.
        counter: The aligned counter the walk around this centre began at.
        searched_lowest: Lowest counter tried there, ``None`` if none was.
        searched_highest: Highest counter tried there, ``None`` if none was.
    """

    source: str
    counter: int
    searched_lowest: int | None
    searched_highest: int | None

    def as_report(self) -> dict[str, Any]:
        """Return the reach as plain data for a response."""
        return {
            "source": self.source,
            "counter": self.counter,
            "searched_lowest": self.searched_lowest,
            "searched_highest": self.searched_highest,
        }


@dataclass(slots=True, frozen=True)
class ClockSearchResult:
    """Outcome of :func:`search_clock_counter`.

    ``matched_eid`` is the target that matched, as it was heard. It is needed
    to look up the sighting and must not reach a log or a response;
    :meth:`as_report` leaves it out.
    """

    result: str
    counters_checked: int
    duration_s: float
    search_centre: int | None
    searched_lowest: int | None
    searched_highest: int | None
    variants: int
    counter: int | None = None
    variant: EidVariant | None = None
    is_reversed: bool = False
    key_index: int | None = None
    component: int | None = None
    matched_eid: bytes | None = field(default=None, repr=False)
    centres: tuple[CentreReach, ...] = ()
    centre_source: str | None = None

    def as_cancelled(self) -> ClockSearchResult:
        """Return this outcome as cancelled, without what a match found.

        For a search whose stop flag was set while it ran: the thread reads
        the flag before each counter and may still return a match found on
        the counter it was deriving, which must then not be applied. How far it got stays.
        """
        return replace(
            self,
            result=RESULT_CANCELLED,
            counter=None,
            variant=None,
            is_reversed=False,
            key_index=None,
            component=None,
            matched_eid=None,
            centre_source=None,
        )

    def as_report(self) -> dict[str, Any]:
        """Return the fields that may be shown: no EID, no key material."""
        report: dict[str, Any] = {
            "result": self.result,
            "counters_checked": self.counters_checked,
            "search_centre": self.search_centre,
            "searched_lowest": self.searched_lowest,
            "searched_highest": self.searched_highest,
            "centres": [centre.as_report() for centre in self.centres],
            "variants": self.variants,
            "duration_s": self.duration_s,
        }
        if self.result == RESULT_MATCH and self.variant is not None:
            report["variant"] = self.variant.value
            report["reversed"] = self.is_reversed
            report["counter"] = self.counter
            report["identity_key_index"] = self.key_index
            report["component"] = self.component
            report["centre_source"] = self.centre_source
        return report


def _wanted_lookup(targets: Collection[bytes]) -> dict[bytes, tuple[bytes, bool]]:
    """Map every derivable byte string to ``(target as heard, reversed)``.

    Some trackers advertise the EID with its bytes reversed. A derived EID is
    therefore compared with each target as heard and with each target turned
    round; the forward reading wins if both exist.
    """
    wanted: dict[bytes, tuple[bytes, bool]] = {
        target: (target, False) for target in targets
    }
    for target in targets:
        wanted.setdefault(target[::-1], (target, True))
    return wanted


def _aligned(counter: int) -> int:
    """Clamp ``counter`` to the 32-bit range and align it to a rotation window."""
    clamped = min(max(counter, 0), FHNA_COUNTER_MASK)
    return clamped - clamped % ROTATION_PERIOD


def _nearest_first(centre: int, lowest: int, highest: int) -> Iterator[int]:
    """Yield the aligned counters of ``[lowest, highest]``, nearest to ``centre`` first.

    One window ahead, one behind, two ahead, two behind, and so on; when one
    side is used up the other continues alone. All three arguments are
    rotation-aligned and ``lowest <= centre <= highest``.
    """
    yield centre
    ahead = centre + ROTATION_PERIOD
    behind = centre - ROTATION_PERIOD
    while ahead <= highest or behind >= lowest:
        if ahead <= highest:
            yield ahead
            ahead += ROTATION_PERIOD
        if behind >= lowest:
            yield behind
            behind -= ROTATION_PERIOD


def _centre_cells(
    centres: Sequence[tuple[str, int]], lowest: int, highest: int
) -> dict[int, tuple[str, int, int]]:
    """Give every centre the part of ``[lowest, highest]`` nearest to it.

    Returns ``centre -> (source, cell_lowest, cell_highest)``. The cells do
    not overlap and together cover the range. ``centres`` holds aligned
    counters inside the range; of two centres on one counter the first is
    kept.
    """
    distinct: dict[int, str] = {}
    for source, counter in centres:
        distinct.setdefault(counter, source)
    ordered = sorted(distinct)
    cells: dict[int, tuple[str, int, int]] = {}
    cell_lowest = lowest
    for position, counter in enumerate(ordered):
        if position + 1 < len(ordered):
            # Half of the windows between two centres go to each; the
            # middle one of an odd number goes to the upper centre.
            windows_between = (ordered[position + 1] - counter) // ROTATION_PERIOD
            cell_highest = counter + (windows_between - 1) // 2 * ROTATION_PERIOD
        else:
            cell_highest = highest
        cells[counter] = (distinct[counter], cell_lowest, cell_highest)
        cell_lowest = cell_highest + ROTATION_PERIOD
    return cells


def _plan_cells(
    spans: Sequence[tuple[str, int, int, int]],
) -> list[tuple[str, int, int, int]]:
    """Turn the stretch wanted around each centre into cells to walk.

    ``spans`` holds ``(source, centre, lowest, highest)`` per centre, all
    aligned and with the centre inside its stretch. Stretches that touch or
    overlap are joined, and every joined stretch is divided among the
    centres inside it (:func:`_centre_cells`). The cells then cover exactly
    what the stretches cover, each counter once, so walking every cell from
    its centre outwards needs no record of what was tried.

    Returns ``(source, centre, cell_lowest, cell_highest)`` per distinct
    centre, in the order the centres were given.
    """
    joined: list[list[int]] = []
    for lowest, highest in sorted((span[2], span[3]) for span in spans):
        if joined and lowest <= joined[-1][1] + ROTATION_PERIOD:
            joined[-1][1] = max(joined[-1][1], highest)
        else:
            joined.append([lowest, highest])
    cells: dict[int, tuple[str, int, int]] = {}
    for lowest, highest in joined:
        cells.update(
            _centre_cells(
                [
                    (source, centre)
                    for source, centre, _low, _high in spans
                    if lowest <= centre <= highest
                ],
                lowest,
                highest,
            )
        )
    order = dict.fromkeys(centre for _source, centre, _low, _high in spans)
    return [
        (cells[centre][0], centre, cells[centre][1], cells[centre][2])
        for centre in order
    ]


def _round_robin(
    cells: Sequence[tuple[str, int, int, int]],
) -> Iterator[tuple[int, int]]:
    """Yield ``(cell index, counter)``, one counter per cell in turn.

    Every cell is walked from its centre outwards (:func:`_nearest_first`);
    a cell that is used up drops out and the others continue. A search cut
    short by its budget has then covered the same distance around every
    centre.
    """
    walks = [
        (index, _nearest_first(centre, cell_lowest, cell_highest))
        for index, (_source, centre, cell_lowest, cell_highest) in enumerate(cells)
    ]
    while walks:
        remaining: list[tuple[int, Iterator[int]]] = []
        for index, walk in walks:
            counter = next(walk, None)
            if counter is None:
                continue
            yield index, counter
            remaining.append((index, walk))
        walks = remaining


def _rest(seconds: float, stop: threading.Event | None) -> None:
    """Let other threads run for ``seconds``; see :data:`_PAUSE_AFTER_S`.

    Ends early once ``stop`` is set.
    """
    if stop is None:
        time.sleep(seconds)
    else:
        stop.wait(seconds)


def search_clock_counter(  # noqa: PLR0912, PLR0913, PLR0915 - one loop, keyword-only knobs
    keys: Sequence[SearchKey],
    targets: Collection[bytes],
    *,
    centre: int,
    upper: int,
    lower: int = 0,
    extra_centres: Sequence[SearchCentre] = (),
    stop: threading.Event | None = None,
    time_budget: float = SEARCH_TIME_BUDGET_S,
    now: Callable[[], float] = time.monotonic,
    pause: Callable[[float, threading.Event | None], None] | None = _rest,
) -> ClockSearchResult:
    """Find the rotation-aligned counter under which a key yields a target.

    Walks the counters between ``lower`` and ``upper`` in steps of one
    rotation period, nearest to ``centre`` first: the likely case is a clock
    that is hours or days off, and a search that is cut short by its budget
    has then covered the plausible part. Each of ``extra_centres`` adds the
    stretch of its ``reach`` on either side of its counter. Where stretches
    overlap they are divided among their centres, each getting the counters
    nearest to it, and the walks take turns (:func:`_round_robin`): a clock
    that is where a stored anchor or a caller's hint points is found within
    a few counters, wherever the expected one lies. Per counter and key the
    pseudorandom block is computed once and serialized for every form the
    resolver would try: an identity key in every variant that can produce a
    target of the lengths at hand, forward and reversed; a component series
    key as a forward legacy EID, the only form measured for it.

    Pure and synchronous: it reads no resolver state and is meant to run in
    an executor thread. ``stop`` ends it before the next counter when the
    caller is cancelled, and the budget is read before every counter too, so
    it is overrun by at most one counter's derivations and their rests. The
    budget is wall time, rests included (:data:`_PAUSE_AFTER_S`).

    Args:
        keys: The keys to derive from (:func:`build_search_keys`).
        targets: EIDs that were heard (20 or 32 bytes).
        centre: The expected counter, where the search starts; clamped
            into the range.
        upper: Highest counter to try; aligned down to a rotation boundary.
        lower: Lowest counter to try; the window containing it is included.
        extra_centres: More counters to start at, tried before ``centre`` in
            every round, each with its own reach.
        stop: Optional flag that cancels the search.
        time_budget: Wall-clock limit in seconds.
        now: Monotonic clock, injectable for tests.
        pause: Called with the length of the rest and ``stop`` after every
            stretch of work (:data:`_PAUSE_AFTER_S`) to let other threads
            run; ``None`` to run flat out.

    Returns:
        The outcome; ``result`` is one of the ``RESULT_*`` constants.

    Raises:
        ValueError: If ``keys`` is empty.
    """
    if not keys:
        raise ValueError("A beacon clock search needs at least one key")
    started = now()
    lengths = {len(target) for target in targets}
    want_20 = LEGACY_EID_LENGTH in lengths
    want_32 = MODERN_EID_LENGTH in lengths
    # Forms compared per identity key and counter, for the report: the legacy
    # EID and the three truncated P-256 forms are 20 bytes, the three P-256
    # x coordinates 32. A component series key yields the legacy EID only.
    per_identity_key = (4 if want_20 else 0) + (3 if want_32 else 0)
    variants = sum(
        per_identity_key if key.component is None else int(want_20) for key in keys
    )

    highest = _aligned(upper)
    lowest = _aligned(lower)

    if not (want_20 or want_32) or highest < lowest:
        return ClockSearchResult(
            result=RESULT_NO_MATCH if variants else RESULT_NO_TARGETS,
            counters_checked=0,
            duration_s=0.0,
            search_centre=None,
            searched_lowest=None,
            searched_highest=None,
            variants=variants,
        )

    start = min(max(_aligned(centre), lowest), highest)
    # The extra centres come first so that each round of the walk tries them
    # before the expectation; their stretches ignore ``lower`` and ``upper``.
    cells = _plan_cells(
        [
            *(
                (
                    extra.source,
                    _aligned(extra.counter),
                    _aligned(extra.counter - extra.reach),
                    _aligned(extra.counter + extra.reach),
                )
                for extra in extra_centres
            ),
            (CENTRE_EXPECTED, start, lowest, highest),
        ]
    )
    # Lowest and highest counter tried per cell, for the report.
    reach: list[list[int | None]] = [[None, None] for _cell in cells]
    wanted = _wanted_lookup(targets)
    # Component series keys are compared only with the targets as heard: the
    # resolver builds no reversed form for them either.
    forward = frozenset(targets)
    checked = 0
    # When the last rest ended: the current stretch of work began then.
    rested = started
    reached_low: int | None = None
    reached_high: int | None = None
    result = RESULT_NO_MATCH

    def _outcome(
        counter: int | None = None,
        variant: EidVariant | None = None,
        hit: tuple[bytes, bool] | None = None,
        key: SearchKey | None = None,
        cell: int | None = None,
    ) -> ClockSearchResult:
        return ClockSearchResult(
            result=RESULT_MATCH if hit is not None else result,
            counters_checked=checked,
            duration_s=round(now() - started, 1),
            search_centre=start,
            searched_lowest=reached_low,
            searched_highest=reached_high,
            variants=variants,
            counter=counter,
            variant=variant,
            is_reversed=hit[1] if hit is not None else False,
            key_index=key.index if key is not None else None,
            component=key.component if key is not None else None,
            matched_eid=hit[0] if hit is not None else None,
            centres=tuple(
                CentreReach(source, counter, low, high)
                for (source, counter, _low, _high), (low, high) in zip(
                    cells, reach, strict=True
                )
            ),
            centre_source=cells[cell][0] if cell is not None else None,
        )

    legacy = EidVariant.LEGACY_SECP160R1_X20_BE
    for cell, counter in _round_robin(cells):
        # Read before every counter, not every so many: one counter costs a
        # derivation per key series, so a fixed count would overrun the
        # budget by seconds for a device with many series on a slow CPU.
        if stop is not None and stop.is_set():
            result = RESULT_CANCELLED
            break
        moment = now()
        if moment - started > time_budget:
            result = RESULT_TIME_BUDGET_EXHAUSTED
            break
        checked += 1
        if reached_low is None or counter < reached_low:
            reached_low = counter
        if reached_high is None or counter > reached_high:
            reached_high = counter
        cell_low, cell_high = reach[cell]
        if cell_low is None or counter < cell_low:
            reach[cell][0] = counter
        if cell_high is None or counter > cell_high:
            reach[cell][1] = counter
        prf_input = build_table10_prf_input(counter)

        for key in keys:
            if key.component is not None and not want_20:
                continue
            if pause is not None:
                worked = now() - rested
                if worked >= _PAUSE_AFTER_S:
                    pause(min(worked, _PAUSE_MAX_S), stop)
                    rested = now()
            block = prf_aes_256_ecb(key.key, prf_input)
            if key.component is not None:
                eid = _serialize_variant(block, legacy)
                if eid in forward:
                    return _outcome(counter, legacy, (eid, False), key, cell)
                continue

            if want_20:
                hit = wanted.get(_serialize_variant(block, legacy))
                if hit is not None:
                    return _outcome(counter, legacy, hit, key, cell)
            for long_variant, short_variant in _P256_PAIRS:
                # Needed for either length: the short form is its prefix.
                x_coordinate = _serialize_variant(block, long_variant)
                if want_32:
                    hit = wanted.get(x_coordinate)
                    if hit is not None:
                        return _outcome(counter, long_variant, hit, key, cell)
                if want_20:
                    hit = wanted.get(x_coordinate[:LEGACY_EID_LENGTH])
                    if hit is not None:
                        return _outcome(counter, short_variant, hit, key, cell)

    return _outcome()
