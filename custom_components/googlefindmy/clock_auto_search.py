# custom_components/googlefindmy/clock_auto_search.py
"""A short beacon clock search after a new pairing, a full one on request.

The action ``googlefindmy.recover_beacon_clock`` finds the clock of a tracker
that is heard over Bluetooth but never matched (``eid_clock_recovery.py``).
Somebody has to notice the tracker and call it. This module does the cheap
part of that on its own and asks the user before the expensive part.

The one event is ``pair_date``: Google reports a pairing date for a device
that is later than the latest one this installation has seen for it and that
is recent. A tracker that was provisioned anew does not have to restart its
clock (``docs/FMDN.md`` S3.3.1). An earlier date never replaces the latest
one, so a date that goes back and forth (the sources of a pairing date can
disagree for a moment) raises nothing again. The anchor date the
coordinator puts in place of a missing pairing date
(``DeviceIdentity.pair_date_is_fallback``) is no date the device reported:
it is neither remembered nor an event. A
date is remembered only while the option is on for the device's config
entry: on the first start with the option, and after switching it on later,
every device with a pairing date from the last
``AUTO_SEARCH_PAIR_DATE_MAX_AGE_S`` raises an event. A tracker
that merely stops being matched raises nothing: a tracker that is at home but
out of reach of every scanner looks the same, and advertisements that match
no device are there whenever trackers of other accounts are in range, so
neither tells a shifted clock apart. A phone raises nothing either
(``_advertises_fmdn``): it is at home by its own reports but never heard as
an FMDN frame. A tracker shared between accounts is one device per account
under one identity key and runs one clock: each device has its own event,
so none is lost with the device that would hold it, and the anchor the first
search stores serves the others, whose regular lookup then settles theirs.
One short search and one repair issue, with it the full search, do for the
key: a device waits while another one under its key, whose config entry is
loaded, has searched or has the issue (``_key_held_by_other``), and takes
over once that one's event is gone.

An event is not a search yet. It waits, in this order:

1. for ``AUTO_SEARCH_GRACE_S`` after it was raised, so that the regular
   lookup can match the tracker first. A match at or after the pairing date
   settles the event without a search: the clock is where it is expected.
2. for advertisements that matched no device. Without them a search has
   nothing to compare.
3. for a running search to end. One search runs at a time, in the
   resolver: while it runs, the action reports ``busy``, and an automatic
   search waits for a search of the action.

Throughout, it waits while the config entry of its device is not loaded.

The short search does not wait for the device to be at home: it runs once,
costs ``AUTO_SEARCH_SHORT_BUDGET_S``, and a match is proof by the key, so it
needs no presence. Presence decides what its failure means.

A search that does not run (an error, no pairing date or key, no targets any
more) is tried again after ``AUTO_SEARCH_DEFER_BACKOFF_S``, doubled with each
further attempt up to ``AUTO_SEARCH_DEFER_BACKOFF_MAX_S``.

Then the short search runs: ``AUTO_SEARCH_SHORT_BUDGET_S`` seconds of wall
time, outwards from the expectation and from the clock anchors stored for any
device (the resolver takes the 8 learned last), so that it reaches a clock
near either of them; trackers provisioned
anew can lie close to the anchor of another one (``docs/FMDN.md`` S3.3.1).
If it finds nothing, that says nothing yet: the tracker may simply be out of
range. The module therefore raises no error but a request, the repair issue
``beacon_clock_not_found_<device id>`` with the text "place the tracker next
to a scanner and confirm", and only while the device is present at home: a
fresh own report whose position, less its accuracy, lies inside
``zone.home`` (Home Assistant's own zone test). A tracker that is not known
to be at home gets no request; its event waits, without a second search,
and the request is raised once it is reported at home
(``_request_when_present``).

Confirming (``async_request_retry``) requests the full search: the whole
counter (``AUTO_SEARCH_COUNTER_WINDOWS``), compared only with advertisements
heard at ``AUTO_SEARCH_NEAR_MIN_RSSI`` or stronger since the confirmation,
so that trackers in other rooms and what was heard before the tracker was
placed drop out. It starts ``AUTO_SEARCH_FULL_WAIT_S`` (one rotation and its
jitter) after the confirmation at the earliest, once such an advertisement
is heard, and waits for one for ``AUTO_SEARCH_WAIT_LIMIT_S``; one that
cannot start in time falls back to the request, with the issue still open.
While the requested search waits or runs, the issue says so (translation
key ``beacon_clock_searching``), and its fix flow stops it
(``async_cancel_request``): the issue goes back to what it was, a request or
a finding, and a new confirmation requests the search again. The action
``googlefindmy.stop_beacon_clock_search`` stops the full search that runs in
the same way (``async_stop_full_search``); one that still waits it leaves to
the fix flow, and a short one runs out. Which tracker
sent that advertisement is not known: another
tracker near the scanner starts the search as well. A full search that
covered the whole counter and found nothing is therefore a finding with a
caveat: the issue says that no clock fits the advertisements heard close to
a scanner, and that the key or the clock may not fit only if the tracker lay
there; its fix flow offers one more full search. One that ran out of time is
none: the issue stays as it was, a request or a finding. Nothing
repeats a search on its own.

The search needs local Bluetooth resolution (``local_eid_resolution.py``):
an instance exists only beside the resolver it calls. While no loaded
account has resolution on, the end of every setup deletes the issues
(``delete_clock_issues``) and keeps the events; the next instance raises
the issue again of each request or finding that still stands
(``_show_missing_issues``). A fix flow opened meanwhile names the option and
closes its issue (``local_resolution_off``).

How long a full search takes depends on the CPU and on the key series the
resolver derives per window: every candidate identity key and, for a device
with several components, the component series of each (``key_series``). It
is therefore estimated from the rate the short search of the same event
measured on this machine (``SearchEvent.rate``, ``full_search_seconds``);
both issue texts name the estimate in hours. The search may run twice the
estimate and at least ``AUTO_SEARCH_FULL_MIN_BUDGET_S``
(``full_search_budget``); it ends on its own once the counter is covered.
It holds the resolver's search lock meanwhile, so the action reports
``busy``. The
issues and both stores go with the last config entry
(``async_remove_clock_search_data``); an ignored entry does not count.

All times here (``created``, ``pair_date``, ``observed_at``, ``last_seen``)
are wall-clock Unix seconds; budgets and waits are seconds of wall time, not
CPU time.

No event waits for ever. A ``pair_date`` event waits for as long as its
pairing date would still raise it (``AUTO_SEARCH_PAIR_DATE_MAX_AGE_S`` after
that date) and is then dropped without a log record above DEBUG and without
a repair issue. A request lapses at the same time, with its repair issue: a
short search without a match is no finding, and the request should not
outlive the provisioning it was raised for. A finding stays until a match,
a new pairing date or the option switched off. A match, by a search or by
the regular lookup, closes the event and its issue; so does the device
leaving the registry, turning out to be a phone, or the option below
switched off. A search that runs for an
event that ends is cancelled, and so is one whose event a new pairing date
replaces. What is remembered per device, the latest pairing date seen and the
open event, is kept in a store of its own so that a restart neither repeats
nor loses an event.

The start of a search writes one INFO record (device id, short or full,
targets, expected duration, budget), a match one WARNING record, a search
without a match one INFO record, and so does a request raised once the
device is reported at home.

Limits, stated because they follow from what the module can know:

* Presence rests on the cloud position. With automatic location polling off
  for a device (the default) no fresh own report arrives unless something
  else locates the device: the short search still runs, but a failed one
  raises no request, and the event expires with its pairing date.
* The config entry option ``automatic_clock_search`` (off by default) switches
  the events of that entry's devices on; off, none is raised, open or failed
  ones are dropped with their repair issue, and the pairing dates of the
  entry's devices are forgotten (``_forget_switched_off_dates``), at the
  next look and for the devices its refresh lists: switched off and on
  again within one look is not seen. It is off by default
  because a short search without a match raises a repair issue for a
  tracker that may only have been out of range, which a user should opt
  into. The action is not affected.
* A device that reports no pairing date of its own gets no automatic search:
  the anchor date the coordinator uses in its place says nothing about a
  provisioning. The action still searches it.

Log records name a device by its Home Assistant device id only, never by its
name, an EID, an address or key material.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import math
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Final, Protocol, cast

from homeassistant.config_entries import ConfigEntryState
from homeassistant.core import CALLBACK_TYPE, HomeAssistant
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.event import async_track_time_interval
from homeassistant.helpers.storage import Store
from homeassistant.util.location import distance

from .const import (
    DEFAULT_AUTOMATIC_CLOCK_SEARCH,
    DOMAIN,
    ISSUE_BEACON_CLOCK_NEAR_SCANNER_KEY,
    ISSUE_BEACON_CLOCK_NOT_FOUND_KEY,
    ISSUE_BEACON_CLOCK_SEARCHING_KEY,
    OPT_AUTOMATIC_CLOCK_SEARCH,
)
from .eid_clock_recovery import (
    RESULT_MATCH,
    RESULT_NO_MATCH,
    RESULT_TIME_BUDGET_EXHAUSTED,
    SEARCH_AHEAD_MAX_DAYS,
    SEARCH_COUNTER_MAX,
)
from .FMDNCrypto.eid_generator import MEASURED_COMPONENT_ROWS, ROTATION_PERIOD
from .location_row_markers import geometry_seen
from .phone_identity import is_phone_id

if TYPE_CHECKING:
    from .coordinator.main import DeviceIdentity

_LOGGER = logging.getLogger(__name__)

AUTO_SEARCH_STORAGE_VERSION: Final = 1
AUTO_SEARCH_STORAGE_KEY: Final = f"{DOMAIN}_clock_auto_search"

# How often the open events are looked at. A look is a few dictionary reads.
AUTO_SEARCH_TICK_S: Final = 60

# A pairing date raises an event only while it is this recent. An older date
# that is new to this installation (a first start, a device whose key did not
# decrypt before) says nothing about a provisioning that just happened.
AUTO_SEARCH_PAIR_DATE_MAX_AGE_S: Final = 30 * 86400

# Time the regular lookup gets to match the tracker before a search starts.
AUTO_SEARCH_GRACE_S: Final = 30 * 60

# A requested full search that could not start for this long falls back to
# the request. A ``pair_date`` event waits for as long as its pairing date is
# recent instead (``AUTO_SEARCH_PAIR_DATE_MAX_AGE_S``).
AUTO_SEARCH_WAIT_LIMIT_S: Final = 48 * 3600

# The short search after a new pairing date, in seconds of wall time: a time,
# not a number of counters, so that it costs about the same on every machine.
# It reaches a clock near the expectation or near a stored anchor. The search
# rests as long as it works (``eid_clock_recovery._PAUSE_AFTER_S``), so half
# of this is work: as much as the 30 seconds took before the rests grew.
AUTO_SEARCH_SHORT_BUDGET_S: Final = 60.0

# The full search on request covers the whole counter: this many rotation
# windows. How long that takes depends on the CPU and on the number of key
# series the resolver searches per window (``key_series``), so it is not
# fixed in advance but estimated from the rate the short search of the same
# event measured on this machine (``SearchEvent.rate``). The search may run
# twice that estimate, and at least ``AUTO_SEARCH_FULL_MIN_BUDGET_S``: the
# limit is a safety net, since the search ends on its own once the counter
# is covered.
AUTO_SEARCH_COUNTER_WINDOWS: Final = (SEARCH_COUNTER_MAX + 1) // ROTATION_PERIOD
AUTO_SEARCH_FULL_MIN_BUDGET_S: Final = 24 * 3600.0
# Windows per second and key series where this machine's rate is not known
# (no search of the event reported one), for one small virtual machine with
# the rests the search takes now: derived, not measured there. That machine
# measured 1 140 with the shorter rests before, and the rests as long as the
# work leave 0.518 of the rate the shorter ones left where both were measured
# alternately with a busy event loop beside them (``docs/FMDN.md`` S3.3.1,
# "Cost"); 1 140 x 0.518, rounded down.
AUTO_SEARCH_REFERENCE_RATE: Final = 590.0
AUTO_SEARCH_AHEAD_DAYS: Final = SEARCH_AHEAD_MAX_DAYS

# A search that did not run (an error, no pairing date or key, no targets
# any more) is tried again after this long, doubled with every further
# attempt for the same event up to the cap, so that a cause that persists
# does not start a search on every look.
AUTO_SEARCH_DEFER_BACKOFF_S: Final = AUTO_SEARCH_TICK_S
AUTO_SEARCH_DEFER_BACKOFF_MAX_S: Final = 3600

# The full search compares only advertisements heard this strongly: the user
# was asked to place the tracker next to a scanner, so an advertisement of the
# tracker is strong, while trackers in other rooms are mostly weaker.
AUTO_SEARCH_NEAR_MIN_RSSI: Final = -70

# The full search compares only advertisements heard since the confirmation,
# and starts no earlier than one rotation period and its jitter after it: what
# was heard before the tracker was placed may not come from it, and by then
# the placed tracker has advertised under at least one EID of its own. A
# tracker rotates 1 to ``AUTO_SEARCH_ROTATION_JITTER_S`` after the calculated
# boundary (``docs/FMDN.md`` S3.2), so two rotations can lie up to one period
# and 203 s apart, less than this wait; one period alone would miss the
# tracker's next EID for about 3 % of confirmations. Home Assistant
# passes an unchanged advertisement on only once, so an EID is in general
# noted when it is first heard: the filter keeps the EIDs that appeared after
# the confirmation, and the EID the tracker sent at that moment does not
# count. The targets are read once, when the search starts.
AUTO_SEARCH_ROTATION_JITTER_S: Final = 204
AUTO_SEARCH_FULL_WAIT_S: Final = ROTATION_PERIOD + AUTO_SEARCH_ROTATION_JITTER_S


def _key_prints(identities: Sequence[DeviceIdentity]) -> frozenset[bytes]:
    """Return one-way prints of a device's identity keys, to compare devices.

    SHA3-256 over a domain prefix, not the key itself and not SHA-256 of it
    (that is the AES key of the device's own reports): what is kept in
    memory to tell devices under one key apart reveals nothing of the key.
    """
    return frozenset(
        hashlib.sha3_256(b"gfmy-clock-auto-search\x00" + key).digest()
        for key in _identity_keys(identities)
        if key
    )


def _key_bytes(value: object) -> bytes:
    """Return an identity key as bytes; the coordinator may give hex text."""
    if isinstance(value, (bytes, bytearray)):
        return bytes(value)
    if isinstance(value, str):
        try:
            return bytes.fromhex(value)
        except ValueError:
            return b""
    return b""


def _identity_keys(identities: Sequence[DeviceIdentity]) -> set[bytes]:
    """Return the distinct identity keys of a device's identities."""
    return {
        _key_bytes(getattr(identity, "identity_key", None)) for identity in identities
    }


def key_series(identities: Sequence[DeviceIdentity]) -> int:
    """Return how many key series a search derives per rotation window.

    The resolver searches every candidate identity key and, for a device with
    several components, the component series of each key
    (``MEASURED_COMPONENT_ROWS``, ``_async_recover_beacon_clock``); a device
    without a key counts as one.
    """
    components = any(
        (getattr(identity, "trackable_components", None) or 0) > 1
        for identity in identities
    )
    series = 1 + (len(MEASURED_COMPONENT_ROWS) if components else 0)
    return max(1, len(_identity_keys(identities))) * series


def full_search_seconds(
    identities: Sequence[DeviceIdentity], rate: float | None = None
) -> float:
    """Return how long a full search of a device is expected to take.

    ``rate`` is the number of rotation windows per second a search of this
    device measured on this machine, all its key series together. Without
    one the reference rate per key series stands in.
    """
    if rate is None or not rate > 0:
        rate = AUTO_SEARCH_REFERENCE_RATE / key_series(identities)
    return AUTO_SEARCH_COUNTER_WINDOWS / rate


def full_search_budget(
    identities: Sequence[DeviceIdentity], rate: float | None = None
) -> float:
    """Return the wall-time limit of a full search: twice the estimate, or more."""
    return max(AUTO_SEARCH_FULL_MIN_BUDGET_S, 2 * full_search_seconds(identities, rate))


def full_search_hours(
    identities: Sequence[DeviceIdentity], rate: float | None = None
) -> int:
    """Return the expected duration of a full search in whole hours, rounded up."""
    return math.ceil(full_search_seconds(identities, rate) / 3600)


def search_rate(report: Mapping[str, Any]) -> float | None:
    """Return the rotation windows per second a search report shows, if any."""
    checked = report.get("counters_checked")
    duration = report.get("duration_s")
    if isinstance(checked, bool) or isinstance(duration, bool):
        return None
    if not isinstance(checked, int) or not isinstance(duration, (int, float)):
        return None
    if checked <= 0 or not duration > 0:
        return None
    return round(checked / duration, 1)


# The own report that places a device at home may be this old.
AUTO_SEARCH_PRESENCE_MAX_AGE_S: Final = 3600

HOME_ZONE_ENTITY_ID: Final = "zone.home"

# ``SpotDeviceType.DEVICE_TYPE_PHONE`` (``DeviceUpdate.proto``), the value the
# coordinator classifies as a phone as well.
_DEVICE_TYPE_PHONE: Final = 20

TRIGGER_PAIR_DATE: Final = "pair_date"

STATE_PENDING: Final = "pending"
STATE_NOT_FOUND: Final = "not_found"

_TRIGGERS: Final = frozenset({TRIGGER_PAIR_DATE})
_STATES: Final = frozenset({STATE_PENDING, STATE_NOT_FOUND})

# What ``async_tick`` did with an event, for the tests and the DEBUG record.
OUTCOME_FOUND: Final = "found"
OUTCOME_NOT_FOUND: Final = "not_found"
OUTCOME_DEFERRED: Final = "deferred"

# A requested search that could not run in time: back to "not found".
_REASON_RETRY_EXPIRED: Final = "requested search waited too long"
_REASON_SWITCHED_OFF: Final = "switched off for the config entry"

# What ``async_request_retry`` did, for the fix flow of the repair issue.
RETRY_REQUESTED: Final = "requested"
RETRY_NOTHING_TO_REPAIR: Final = "nothing_to_repair"
RETRY_SWITCHED_OFF: Final = "switched_off"
RETRY_NOT_LOADED: Final = "not_loaded"

# What ``async_cancel_request`` did besides the results above.
CANCEL_STOPPED: Final = "stopped"
CANCEL_NOTHING_RUNNING: Final = "nothing_running"
# Only of ``async_stop_full_search``: the search that runs is a short one.
CANCEL_SHORT_SEARCH_RUNNING: Final = "short_search_running"


class _Sighting(Protocol):
    """The part of ``ConfirmedSighting`` this module reads."""

    @property
    def observed_at(self) -> int:
        """Return the wall-clock second of the sighting."""


class ClockSearchResolver(Protocol):
    """What the automatic search needs from ``GoogleFindMyEIDResolver``."""

    def clock_search_identities(self) -> dict[str, list[DeviceIdentity]]:
        """Return the identities of the last refresh, per registry id."""

    def clock_search_target_count(
        self, min_rssi: int | None = None, heard_since: float | None = None
    ) -> int:
        """Return how many heard EIDs matched no device, by the search's filters."""

    @property
    def clock_search_running(self) -> bool:
        """Return whether a clock search runs right now."""

    def last_confirmed_sighting(self, registry_id: str) -> _Sighting | None:
        """Return the last sighting a lookup match confirmed."""

    async def async_recover_beacon_clock(  # noqa: PLR0913 - keyword-only options
        self,
        identities: Sequence[DeviceIdentity],
        *,
        ahead_days: int = ...,
        time_budget_seconds: float = ...,
        min_rssi: int | None = ...,
        heard_since: float | None = ...,
        automatic: bool = ...,
    ) -> dict[str, Any]:
        """Search the beacon clock of one tracker."""


@dataclass(slots=True)
class SearchEvent:
    """One reason to search a device's clock.

    Attributes:
        trigger: What raised the event (``TRIGGER_PAIR_DATE``).
        created: Wall-clock second the event was raised.
        state: ``STATE_PENDING`` until a search ended; ``STATE_NOT_FOUND``
            after one that found nothing. A found clock removes the event.
        pair_date: Pairing date (Unix seconds) the device reported when the
            event was raised. A regular match at or after it settles the
            event, and the event expires relative to it.
        retry: The pending search is the full search the user requested
            through the repair issue. ``created`` is then the second of the
            request.
        full: The search that found nothing was the full one, so the issue
            reports a finding rather than a request.
        short_done: The short search ran and found nothing while the device
            was not known to be at home: the event stays pending without a
            repair issue, and the request is raised once the device is
            reported at home. No second short search runs for it.
        rate: Rotation windows per second the last search of the event
            measured, all key series together; the full search is estimated
            from it (``full_search_seconds``).
        targets: Advertisements the last search without a match compared;
            the finding names them, also when its issue is raised again
            after a requested search ended without a result.
    """

    trigger: str
    created: int
    state: str = STATE_PENDING
    pair_date: int | None = None
    retry: bool = False
    full: bool = False
    short_done: bool = False
    rate: float | None = None
    targets: int | None = None

    def as_dict(self) -> dict[str, Any]:
        """Return the stored form."""
        return {
            "trigger": self.trigger,
            "created": self.created,
            "state": self.state,
            "pair_date": self.pair_date,
            "retry": self.retry,
            "full": self.full,
            "short_done": self.short_done,
            "rate": self.rate,
            "targets": self.targets,
        }


@dataclass(slots=True)
class DeviceRecord:
    """What is remembered about one device.

    Attributes:
        pair_date: Latest pairing date seen for the device, ``None`` if it
            never reported one. An earlier date reported later does not
            replace it: the sources of a pairing date can disagree for a
            moment, and a date that went back and forth must not raise the
            event again. A fallback date is never remembered.
        event: The open or failed event, ``None`` if there is none.
    """

    pair_date: int | None = None
    event: SearchEvent | None = None

    def as_dict(self) -> dict[str, Any]:
        """Return the stored form."""
        return {
            "pair_date": self.pair_date,
            "event": self.event.as_dict() if self.event is not None else None,
        }


@dataclass(slots=True)
class _Deferral:
    """Searches of one event that did not run, kept in memory only.

    Attributes:
        event: The event the searches were for; a new event starts afresh.
        attempts: How many searches of it did not run in a row.
        not_before: Wall-clock second before which it is not tried again.
    """

    event: SearchEvent
    attempts: int
    not_before: int


def _positive_int(value: object) -> int | None:
    """Return ``value`` as a positive ``int``; ``None`` for anything else."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if value > 0 else None


def _positive_float(value: object) -> float | None:
    """Return ``value`` as a positive ``float``; ``None`` for anything else."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if value > 0 and math.isfinite(value) else None


def _event_from_stored(raw: object) -> SearchEvent | None:
    """Rebuild an event from its stored form; ``None`` if it is not one."""
    if not isinstance(raw, Mapping):
        return None
    trigger = raw.get("trigger")
    state = raw.get("state")
    created = _positive_int(raw.get("created"))
    if trigger not in _TRIGGERS or state not in _STATES or created is None:
        return None
    return SearchEvent(
        trigger=str(trigger),
        created=created,
        state=str(state),
        pair_date=_positive_int(raw.get("pair_date")),
        retry=raw.get("retry") is True,
        full=raw.get("full") is True,
        short_done=raw.get("short_done") is True,
        rate=_positive_float(raw.get("rate")),
        targets=_positive_int(raw.get("targets")),
    )


def _wait_over(event: SearchEvent, now_s: int) -> str | None:
    """Return why a pending event waited too long, ``None`` while it may wait.

    How long is too long depends on what waits. A ``pair_date`` event waits
    for advertisements to compare and, after a short search without a
    match, for its tracker to be reported at home, which may take weeks, so
    it stands for as long as its pairing date would still raise it. A
    requested full search was asked for by somebody who placed the tracker
    and is waiting; it gets ``AUTO_SEARCH_WAIT_LIMIT_S``.
    """
    if event.retry:
        if now_s - event.created > AUTO_SEARCH_WAIT_LIMIT_S:
            return _REASON_RETRY_EXPIRED
        return None
    if event.trigger == TRIGGER_PAIR_DATE and event.pair_date is not None:
        if now_s - event.pair_date > AUTO_SEARCH_PAIR_DATE_MAX_AGE_S:
            return "pairing date no longer recent"
        return None
    if now_s - event.created > AUTO_SEARCH_WAIT_LIMIT_S:
        return "waited too long"
    return None


def _google_id(identity: DeviceIdentity) -> str:
    """Return the id the coordinator keys a device by.

    That is the Google id without the account prefix a canonical id may
    carry.
    """
    return str(identity.canonical_id).rsplit(":", 1)[-1]


def beacon_clock_not_found_issue_id(registry_id: str) -> str:
    """Return the id of the repair issue for a device whose clock was not found."""
    return f"{ISSUE_BEACON_CLOCK_NOT_FOUND_KEY}_{registry_id}"


def delete_clock_issue(hass: HomeAssistant, registry_id: str) -> None:
    """Delete the repair issue of a device, if there is one."""
    try:
        ir.async_delete_issue(
            hass, DOMAIN, beacon_clock_not_found_issue_id(registry_id)
        )
    except Exception as err:  # noqa: BLE001 - nothing depends on the delete
        _LOGGER.debug(
            "Repair issue for device %s could not be deleted: %s",
            registry_id,
            type(err).__name__,
        )


def device_label(hass: HomeAssistant, registry_id: str) -> str:
    """Return the name the user knows a device by, for the repair issue.

    For the Repairs UI only: a log record names the device by its id.
    """
    try:
        device = dr.async_get(hass).async_get(registry_id)
    except (AttributeError, KeyError, TypeError):
        device = None
    name = getattr(device, "name_by_user", None) or getattr(device, "name", None)
    return name if isinstance(name, str) and name else registry_id


def records_from_stored(raw: object) -> dict[str, DeviceRecord]:
    """Rebuild the device records from the store; malformed parts are left out."""
    devices = raw.get("devices") if isinstance(raw, Mapping) else None
    if not isinstance(devices, Mapping):
        return {}
    records: dict[str, DeviceRecord] = {}
    for registry_id, stored in devices.items():
        if not isinstance(registry_id, str) or not isinstance(stored, Mapping):
            continue
        records[registry_id] = DeviceRecord(
            pair_date=_positive_int(stored.get("pair_date")),
            event=_event_from_stored(stored.get("event")),
        )
    return records


def pair_date_raises_event(
    known: DeviceRecord | None, pair_date: int | None, *, now: int
) -> bool:
    """Return whether a reported pairing date is a new provisioning to search for.

    True when the date is later than the one remembered for the device (a
    device that is not remembered counts as "none") and at most
    ``AUTO_SEARCH_PAIR_DATE_MAX_AGE_S`` old. A date that went back, stayed or
    lies in the future raises nothing: the sources of a pairing date are read
    cache first and may disagree for a moment, and only a later provisioning
    is one.
    """
    if pair_date is None or pair_date > now:
        return False
    previous = known.pair_date if known is not None else None
    if previous is not None and pair_date <= previous:
        return False
    return now - pair_date <= AUTO_SEARCH_PAIR_DATE_MAX_AGE_S


class BeaconClockAutoSearch:
    """Raises, waits for and runs the automatic beacon clock searches.

    One instance serves the domain, beside the resolver it reads from. All
    methods run on the event loop; the search itself runs in the resolver's
    worker thread.
    """

    def __init__(self, hass: HomeAssistant, resolver: ClockSearchResolver) -> None:
        """Bind the search to Home Assistant and to the resolver it calls."""
        self.hass = hass
        self._resolver = resolver
        self._store: Store[dict[str, Any]] = Store(
            hass, AUTO_SEARCH_STORAGE_VERSION, AUTO_SEARCH_STORAGE_KEY
        )
        self._records: dict[str, DeviceRecord] = {}
        self._loaded = False
        self._unsub: CALLBACK_TYPE | None = None
        self._search_task: asyncio.Task[str] | None = None
        # The search ``stop`` cancelled, until ``async_wait_stopped``.
        self._cancelled_task: asyncio.Task[str] | None = None
        # The device and the event the running search is for, so that the
        # search is cancelled when that event ends (``_cancel_search_of``).
        self._search_for: tuple[str, SearchEvent] | None = None
        # Per device: the searches of its event that did not run.
        self._deferrals: dict[str, _Deferral] = {}
        # Two config entries that set up at once start the same instance.
        self._start_lock = asyncio.Lock()
        # Set by ``stop``: a start that was still loading must not arm a
        # timer on an instance that was released meanwhile.
        self._stopped = False
        # Per device, from the last refresh that listed it, in memory only:
        # prints of its identity keys (``_key_held_by_other``) and its
        # config entry (``_entry_loaded``). A device absent from one refresh
        # keeps them.
        self._key_prints: dict[str, frozenset[bytes]] = {}
        self._entry_of: dict[str, str] = {}

    @property
    def resolver(self) -> ClockSearchResolver:
        """Return the resolver this instance calls."""
        return self._resolver

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def async_start(self) -> None:
        """Load what was remembered and start looking at the events."""
        async with self._start_lock:
            if not self._loaded:
                try:
                    stored = await self._store.async_load()
                except Exception as err:  # noqa: BLE001 - a broken store starts empty
                    _LOGGER.warning(
                        "Automatic clock search state could not be loaded (%s); "
                        "starting without it",
                        type(err).__name__,
                    )
                    stored = None
                self._records = records_from_stored(stored)
                for registry_id, record in self._records.items():
                    if record.event is not None and record.event.retry:
                        # A requested full search does not outlast this
                        # instance, which stops with the last config entry
                        # and on a restart: the request stands again, and a
                        # new confirmation starts it. Unloading one entry of
                        # several ends only a search that runs for one of its
                        # devices (``entry_unloaded``); a request that waits
                        # stays. Its issue comes back with
                        # ``_show_missing_issues`` below, unless it is gone
                        # for a reason that still holds.
                        self._end_request(registry_id, record.event, create=False)
                self._loaded = True
        if self._stopped:
            return
        self._show_missing_issues(
            self._resolver.clock_search_identities(), int(time.time())
        )
        if self._unsub is None:
            self._unsub = async_track_time_interval(
                self.hass, self._handle_tick, timedelta(seconds=AUTO_SEARCH_TICK_S)
            )

    def stop(self) -> None:
        """Stop looking at the events and cancel a running search for good.

        A stopped instance is not started again; the next setup creates a new
        one (``_async_ensure_shared_eid_resolver``). The event of a cancelled
        search stays pending in the store, so that instance runs it again.
        The cancelled search is awaited by :meth:`async_wait_stopped`.
        """
        self._stopped = True
        if self._unsub is not None:
            self._unsub()
            self._unsub = None
        # Nothing waits or runs any more: a requested search's issue says
        # again what it said before the request. The stored event keeps the
        # request; the next instance turns it back as well (``async_start``).
        for registry_id, record in self._records.items():
            if record.event is not None and record.event.retry:
                self._raise_issue(
                    registry_id,
                    full=record.event.full,
                    targets=record.event.targets,
                    event=record.event,
                )
        task = self._search_task
        if task is not None and not task.done():
            # Cancelled here, awaited later (AGENTS.md 11.3): ``stop`` is
            # synchronous, because the release of the shared singletons must
            # not yield before its last step.
            task.cancel()
            self._cancelled_task = task
        self._search_task = None

    async def async_wait_stopped(self) -> None:
        """Wait until the search cancelled by :meth:`stop` has finished.

        ``asyncio.wait`` neither raises the task's ``CancelledError`` nor
        swallows a cancellation of the caller.
        """
        task = self._cancelled_task
        self._cancelled_task = None
        if task is not None:
            await asyncio.wait([task])

    async def _handle_tick(self, _now: datetime) -> None:
        """Timer callback."""
        await self.async_tick()

    # ------------------------------------------------------------------
    # Reading
    # ------------------------------------------------------------------

    def event_for(self, registry_id: str) -> SearchEvent | None:
        """Return the open or failed event of a device, if any."""
        record = self._records.get(registry_id)
        return record.event if record is not None else None

    @property
    def search_task(self) -> asyncio.Task[str] | None:
        """Return the task of the running search, ``None`` if none runs."""
        task = self._search_task
        return task if task is not None and not task.done() else None

    def _searching(self, event: SearchEvent) -> bool:
        """Return whether the running search is the one for ``event``."""
        return (
            self.search_task is not None
            and self._search_for is not None
            and self._search_for[1] is event
        )

    def _cancel_search_of(self, registry_id: str) -> None:
        """Cancel the running search if it runs for ``registry_id``.

        Called when the event the search is for ends: the device was matched,
        left the registry, was switched off or provisioned anew. Cancelling
        the task cancels ``async_recover_beacon_clock``, which sets the stop
        flag its search thread reads, and releases the resolver's search
        lock.
        """
        task = self.search_task
        if task is None or self._search_for is None:
            return
        if self._search_for[0] != registry_id:
            return
        # Not awaited: this runs inside a look, which must not wait for the
        # search thread. Until the task is done, ``search_task`` still
        # returns it, so no look starts a second search meanwhile.
        task.cancel()
        _LOGGER.debug(
            "Automatic clock search for device %s cancelled: its event ended",
            registry_id,
        )

    # ------------------------------------------------------------------
    # One look at the events
    # ------------------------------------------------------------------

    async def async_tick(self, *, now: float | None = None) -> None:
        """Note what the devices report, settle events and start one search.

        Args:
            now: Wall-clock time, for tests; the current time otherwise.
        """
        if not self._loaded or self._stopped:
            return
        now_s = int(time.time() if now is None else now)
        identities = self._resolver.clock_search_identities()
        for registry_id, device_identities in identities.items():
            self._key_prints[registry_id] = _key_prints(device_identities)
            entry_id = getattr(device_identities[0], "config_entry_id", None)
            if entry_id:
                self._entry_of[registry_id] = entry_id
        # The order matters: an event raised by a new pairing date is settled
        # in the same look if the regular lookup matched the tracker already,
        # and the records are saved before a search starts, so that a restart
        # during a long search finds the event it was running for.
        changed = self._prune_records(identities)
        changed |= self._note_identities(identities, now_s)
        changed |= self._settle_events(identities, now_s)
        self._show_missing_issues(identities, now_s)
        changed |= self._forget_switched_off_dates(identities)
        changed |= self._request_when_present(identities, now_s)
        changed |= self._end_search_of_unloaded_entry()
        if changed:
            await self._async_save()
            if self._stopped:
                # Released during the write: start nothing on its resolver.
                return
        self._start_next_search(identities, now_s)

    def _entry_enabled(self, entry_id: str | None) -> bool:
        """Return whether the device's config entry allows automatic searches."""
        if not entry_id:
            return False
        entry = self.hass.config_entries.async_get_entry(entry_id)
        if entry is None:
            return False
        for source in (entry.options, entry.data):
            if OPT_AUTOMATIC_CLOCK_SEARCH in source:
                return bool(source[OPT_AUTOMATIC_CLOCK_SEARCH])
        return DEFAULT_AUTOMATIC_CLOCK_SEARCH

    def _note_identities(
        self, identities: Mapping[str, Sequence[DeviceIdentity]], now_s: int
    ) -> bool:
        """Remember each device's pairing date and raise the events it calls for."""
        changed = False
        for registry_id, device_identities in identities.items():
            # One identity per candidate identity key; the coordinator gives
            # them all the device's pairing date and config entry, so the
            # first stands for the device.
            identity = device_identities[0]
            pair_date = _positive_int(getattr(identity, "pair_date", None))
            if pair_date is None:
                # Missing for a moment is not a change (as for the anchor).
                continue
            if getattr(identity, "pair_date_is_fallback", False):
                # The coordinator's anchor date in place of a missing pairing
                # date (``DeviceIdentity.pair_date_is_fallback``): no date the
                # device reported, so neither remembered nor an event.
                continue
            if pair_date > now_s:
                # Not remembered: once it is no longer in the future, the
                # same date would otherwise count as already seen and never
                # raise its event (clock skew, or a bad value).
                continue
            if not self._entry_enabled(getattr(identity, "config_entry_id", None)):
                # Not remembered while the option is off: switched on later,
                # a recent pairing date counts as new, so that a user who
                # turns the option on for a tracker paired again gets its
                # search.
                continue
            record = self._records.get(registry_id)
            if (
                record is not None
                and record.pair_date is not None
                and pair_date <= record.pair_date
            ):
                # The same date, or an earlier one (``DeviceRecord``): only
                # the latest date seen is remembered.
                continue
            raises = pair_date_raises_event(record, pair_date, now=now_s)
            if record is None:
                record = self._records[registry_id] = DeviceRecord()
            record.pair_date = pair_date
            changed = True
            if not raises or not self._advertises_fmdn(identity):
                continue
            # A new provisioning replaces whatever was open for the old one,
            # and the search of the old one, if it runs.
            if record.event is not None:
                self._clear_issue(registry_id)
                self._cancel_search_of(registry_id)
            record.event = SearchEvent(
                trigger=TRIGGER_PAIR_DATE, created=now_s, pair_date=pair_date
            )
            _LOGGER.debug(
                "Automatic clock search: event %s raised for device %s",
                TRIGGER_PAIR_DATE,
                registry_id,
            )
        return changed

    def _entry_loaded(self, registry_id: str) -> bool:
        """Return whether the config entry last seen for a device is loaded.

        A device never listed with an entry has none: no entry has the id "".
        """
        entry = self.hass.config_entries.async_get_entry(
            self._entry_of.get(registry_id, "")
        )
        return entry is not None and entry.state == ConfigEntryState.LOADED

    def _key_held_by_other(
        self, registry_id: str, *, for_request: bool = False
    ) -> str | None:
        """Return another device under one of this device's keys that holds it.

        A tracker shared between accounts is one device per account under one
        key and runs one clock. Each device keeps an event of its own, so that
        none is lost with the device that would hold it (removed, switched
        off, its entry unloaded), and the anchor one search stores serves the
        others (``_valid_clock_anchor_epoch``), whose regular lookup then
        settles theirs. One short search and one repair issue, with it the
        full search, do for the key, so a device whose config entry is loaded
        holds it:

        * for a short search, while its event has had its short search or has
          the issue (a request, a requested full search, a finding);
        * for a request (``for_request``), only while its event has the
          issue. Of two devices that both searched and wait for presence, the
          first reported at home raises the request, and the other one waits
          from then on; neither waits for the other while none has it.

        The keys are those of the last refresh that listed each device.
        """
        prints = self._key_prints.get(registry_id)
        if not prints:
            return None
        for other_id, other in sorted(self._records.items()):
            event = other.event
            if (
                other_id != registry_id
                and event is not None
                and (
                    event.retry
                    or event.state != STATE_PENDING
                    or (event.short_done and not for_request)
                )
                and prints & self._key_prints.get(other_id, frozenset())
                and self._entry_loaded(other_id)
            ):
                return other_id
        return None

    def _settle_events(
        self, identities: Mapping[str, Sequence[DeviceIdentity]], now_s: int
    ) -> bool:
        """Drop the pending events that need no search any more."""
        changed = False
        for registry_id, record in self._records.items():
            event = record.event
            if event is None:
                continue
            reason = self._settle_reason(registry_id, event, identities, now_s)
            if reason is None:
                continue
            changed = True
            if reason == _REASON_RETRY_EXPIRED:
                # The requested search could not run: as before the request.
                self._end_request(registry_id, event)
                _LOGGER.debug(
                    "Automatic clock search: request for device %s lapsed (%s)",
                    registry_id,
                    reason,
                )
            else:
                self._drop_event(registry_id, reason)
        return changed

    def _forget_switched_off_dates(
        self, identities: Mapping[str, Sequence[DeviceIdentity]]
    ) -> bool:
        """Forget the pairing date of every device whose entry has the option off.

        Dates are remembered only while the option is on, so that switched on
        again, a recent pairing counts as new. Judged apart from the event and
        from what the refresh reports as the date: the event may be settled
        already or dropped by the fix flow, and a refresh may carry no date or
        a fallback one. Only a device listed by the refresh can be judged,
        since its config entry is known through it.
        """
        changed = False
        for registry_id, device_identities in identities.items():
            record = self._records.get(registry_id)
            if record is None or record.pair_date is None:
                continue
            if self._entry_enabled(
                getattr(device_identities[0], "config_entry_id", None)
            ):
                continue
            record.pair_date = None
            changed = True
        return changed

    def _request_when_present(
        self, identities: Mapping[str, Sequence[DeviceIdentity]], now_s: int
    ) -> bool:
        """Raise the request of each event whose short search waits for presence.

        The short search ran and found nothing while the device was not known
        to be at home (``SearchEvent.short_done``). Once it is reported at
        home, the request to place it next to a scanner makes sense: it was
        in range and still not matched. No search runs for it here.
        """
        changed = False
        for registry_id, record in self._records.items():
            event = record.event
            if (
                event is None
                or event.state != STATE_PENDING
                or event.retry
                or not event.short_done
            ):
                continue
            device_identities = identities.get(registry_id)
            if not device_identities or not self._present_at_home(
                device_identities[0], now_s
            ):
                continue
            if self._key_held_by_other(registry_id, for_request=True) is not None:
                continue
            event.state = STATE_NOT_FOUND
            self._raise_issue(registry_id, event=event)
            changed = True
            _LOGGER.info(
                "Automatic beacon clock search: device %s is reported at home "
                "and still not matched; asking for the tracker next to a scanner",
                registry_id,
            )
        return changed

    def _end_search_of_unloaded_entry(self) -> bool:
        """Cancel a running search whose device's config entry is not loaded.

        Another entry may keep the shared resolver, and with it the search,
        running for a device no loaded entry holds. Judged by the entry's
        state, not by the device missing from a refresh, which can be a
        moment's gap. A requested full search goes back to the request, with
        its issue as it was; a short one stays pending and runs again once the
        entry is loaded.
        """
        task = self.search_task
        if task is None or self._search_for is None:
            return False
        registry_id, event = self._search_for
        if self._entry_loaded(registry_id):
            return False
        task.cancel()
        if event.retry:
            self._end_request(registry_id, event)
        _LOGGER.debug(
            "Automatic clock search for device %s cancelled: its config entry "
            "is not loaded",
            registry_id,
        )
        return True

    def entry_unloaded(self, entry_id: str) -> None:
        """End the running search of a device of a config entry being unloaded.

        Called by the unload while another entry keeps this instance, so that
        a quick reload between two looks ends the search as well, as a reload
        of the last entry does (``stop``). The next look saves the request.
        """
        if self._search_for is not None and (
            self._entry_of.get(self._search_for[0]) == entry_id
        ):
            self._entry_of.pop(self._search_for[0])
            self._end_search_of_unloaded_entry()

    def _drop_event(self, registry_id: str, reason: str) -> None:
        """Drop a device's event with its repair issue and its running search."""
        record = self._records.get(registry_id)
        if record is None or record.event is None:
            return
        record.event = None
        self._deferrals.pop(registry_id, None)
        self._clear_issue(registry_id)
        self._cancel_search_of(registry_id)
        _LOGGER.debug(
            "Automatic clock search: event of device %s dropped (%s)",
            registry_id,
            reason,
        )

    def _settle_reason(
        self,
        registry_id: str,
        event: SearchEvent,
        identities: Mapping[str, Sequence[DeviceIdentity]],
        now_s: int,
    ) -> str | None:
        """Return why an event is over, ``None`` if it stands as it is.

        Any event ends when the device is matched, turns out to send no FMDN
        frames (``_advertises_fmdn``) or its config entry switches the
        automatic search off; a failed one with its repair issue, whose fix
        flow would otherwise request a search that never starts. A pending
        event also ends when it waited too long (``_wait_over``), and a
        request when its pairing date is no longer recent.
        """
        sighting = self._resolver.last_confirmed_sighting(registry_id)
        since = event.pair_date if event.pair_date is not None else event.created
        if sighting is not None and sighting.observed_at >= since:
            return "matched by the regular lookup"
        device_identities = identities.get(registry_id)
        if device_identities and not self._advertises_fmdn(device_identities[0]):
            return "the device sends no FMDN frames"
        if device_identities and not self._entry_enabled(
            getattr(device_identities[0], "config_entry_id", None)
        ):
            return _REASON_SWITCHED_OFF
        if event.state != STATE_PENDING:
            # A request (no finding) lapses with its provisioning, like a
            # pending event; a finding stays.
            if (
                not event.full
                and event.pair_date is not None
                and now_s - event.pair_date > AUTO_SEARCH_PAIR_DATE_MAX_AGE_S
            ):
                return "request lapsed with its pairing date"
            return None
        # A search that runs for the event is not cut off by the wait limit:
        # the limit is for an event that cannot start.
        return None if self._searching(event) else _wait_over(event, now_s)

    def _start_next_search(
        self, identities: Mapping[str, Sequence[DeviceIdentity]], now_s: int
    ) -> None:
        """Start the search of the oldest event that is ready, if none runs.

        A short search needs any advertisement that matched no device; the
        full one, one heard at ``AUTO_SEARCH_NEAR_MIN_RSSI`` or stronger,
        because the tracker should lie next to a scanner by then.

        The event of a device whose config entry is not loaded waits for the
        entry: the next look would cancel its search
        (``_end_search_of_unloaded_entry``), and a requested full one would
        fall back to the request.
        """
        if self.search_task is not None or self._resolver.clock_search_running:
            return
        # Oldest event first; the device id orders events of one second.
        ready = sorted(
            (
                (registry_id, record.event)
                for registry_id, record in self._records.items()
                if record.event is not None
                and record.event.state == STATE_PENDING
                and identities.get(registry_id)
                and self._entry_loaded(registry_id)
                and (record.event.retry or self._key_held_by_other(registry_id) is None)
                and not self._backing_off(registry_id, record.event, now_s)
                and self._event_ready(record.event, now_s)
            ),
            key=lambda item: (item[1].created, item[0]),
        )
        # Target counts per filter (signal floor and time of the request;
        # ``None`` for the short search), read once per look. An event
        # without targets under its filter is passed over, so that a full
        # search waiting for a near advertisement does not hold up a short
        # one behind it.
        counts: dict[tuple[int | None, int | None], int] = {}
        for registry_id, event in ready:
            full = event.retry
            filters = (
                (AUTO_SEARCH_NEAR_MIN_RSSI, event.created) if full else (None, None)
            )
            if filters not in counts:
                counts[filters] = self._resolver.clock_search_target_count(*filters)
            targets = counts[filters]
            if targets <= 0:
                # Nothing (near enough) was heard that matched no device.
                continue
            # INFO, like the end without a match: a full search keeps a CPU
            # core busy for hours.
            _LOGGER.info(
                "Automatic beacon clock search started for device %s "
                "(%s, trigger=%s, targets=%s, expected=%ss, budget=%ss)",
                registry_id,
                "full, requested" if full else "short",
                event.trigger,
                targets,
                int(
                    full_search_seconds(identities[registry_id], event.rate)
                    if full
                    else AUTO_SEARCH_SHORT_BUDGET_S
                ),
                int(
                    full_search_budget(identities[registry_id], event.rate)
                    if full
                    else AUTO_SEARCH_SHORT_BUDGET_S
                ),
            )
            # Not awaited: the tick returns at once and the task records its
            # own outcome. The next event waits for a later tick, because
            # ``search_task`` is set until this one is done.
            self._search_for = (registry_id, event)
            self._search_task = self.hass.async_create_background_task(
                self._async_search(
                    registry_id,
                    list(identities[registry_id]),
                    full=full,
                    searched=event,
                    started_at=now_s,
                ),
                name="googlefindmy_clock_auto_search",
            )
            return

    def _event_ready(self, event: SearchEvent, now_s: int) -> bool:
        """Return whether a pending event may be searched now.

        A requested full search is, ``AUTO_SEARCH_FULL_WAIT_S`` after the
        request: the user asked for it after placing the tracker next to a
        scanner, and by then the tracker has advertised under an EID of its
        own. The short search runs once, after the
        grace period, wherever the device is: it costs
        ``AUTO_SEARCH_SHORT_BUDGET_S`` and a match is proof by the key, so it
        needs no presence. Presence decides only whether its failure raises
        a request (``_request_when_present``).
        """
        if event.retry:
            return now_s - event.created >= AUTO_SEARCH_FULL_WAIT_S
        if event.short_done:
            return False
        return now_s - event.created >= AUTO_SEARCH_GRACE_S

    def _coordinator_method(
        self, identity: DeviceIdentity, name: str
    ) -> Callable[[str], Any] | None:
        """Return a method of the device's coordinator, ``None`` without one."""
        bucket = self.hass.data.get(DOMAIN)
        entries = bucket.get("entries") if isinstance(bucket, Mapping) else None
        if not isinstance(entries, Mapping):
            return None
        runtime = entries.get(getattr(identity, "config_entry_id", None))
        for holder in (runtime, getattr(runtime, "coordinator", None)):
            method = getattr(holder, name, None)
            if callable(method):
                return cast("Callable[[str], Any]", method)
        return None

    def _cloud_row(self, identity: DeviceIdentity) -> Mapping[str, Any] | None:
        """Return the cached cloud location row of a device, if there is one."""
        reader = self._coordinator_method(identity, "get_device_location_data")
        if reader is None:
            return None
        row = reader(_google_id(identity))
        return row if isinstance(row, Mapping) else None

    def _advertises_fmdn(self, identity: DeviceIdentity) -> bool:
        """Return whether the device may send the FMDN frames a search compares.

        A phone does not: it is located by its own reports, so it is at home
        by them while nothing of it is ever heard as an FMDN frame, and a
        search would end in a repair issue without a cause. A phone is what
        the coordinator takes for one: the phone device type, a phone row id,
        or a device on the phone route (the device list offers the phone
        locate action for it). Every other device may advertise; headphones
        and earbuds with a tracker do.
        """
        if getattr(identity, "device_type", None) == _DEVICE_TYPE_PHONE:
            return False
        google_id = _google_id(identity)
        if is_phone_id(google_id):
            return False
        on_phone_route = self._coordinator_method(identity, "is_on_phone_route")
        return not (on_phone_route is not None and on_phone_route(google_id))

    def _present_at_home(  # noqa: PLR0911 - fails closed, one reason per exit
        self, identity: DeviceIdentity, now_s: int
    ) -> bool:
        """Return whether a fresh own report places the device inside ``zone.home``.

        Inside means what Home Assistant's own zone test means
        (``homeassistant.components.zone.in_zone``): the distance less the
        report's accuracy is below the zone's radius, so that a report from
        a small home zone with a coarse position still counts. Fails closed:
        no row, a report of the network, an old report, no coordinates or no
        home zone all mean "not known to be at home". The position is
        compared, never logged.
        """
        row = self._cloud_row(identity)
        if row is None:
            return False
        if not row.get("is_own_report") or row.get("is_network_report"):
            return False
        # The age of the position, not of the row: an update that renews
        # only the place carries the old coordinates forward.
        seen = geometry_seen(row)
        if isinstance(seen, bool) or not isinstance(seen, (int, float)):
            return False
        if not 0 <= now_s - seen <= AUTO_SEARCH_PRESENCE_MAX_AGE_S:
            return False
        home = self.hass.states.get(HOME_ZONE_ENTITY_ID)
        attributes = getattr(home, "attributes", None)
        if not isinstance(attributes, Mapping):
            return False
        values = (
            row.get("latitude"),
            row.get("longitude"),
            attributes.get("latitude"),
            attributes.get("longitude"),
            attributes.get("radius"),
        )
        if any(
            isinstance(value, bool) or not isinstance(value, (int, float))
            for value in values
        ):
            return False
        latitude, longitude, home_latitude, home_longitude, radius = values
        away = distance(latitude, longitude, home_latitude, home_longitude)
        accuracy = row.get("accuracy")
        if (
            isinstance(accuracy, bool)
            or not isinstance(accuracy, (int, float))
            or not 0 < accuracy < math.inf
        ):
            accuracy = 0.0
        return away is not None and away - accuracy < radius

    # ------------------------------------------------------------------
    # The search
    # ------------------------------------------------------------------

    async def _async_search(
        self,
        registry_id: str,
        identities: Sequence[DeviceIdentity],
        *,
        full: bool = False,
        searched: SearchEvent | None = None,
        started_at: int | None = None,
    ) -> str:
        """Run one search for a device's event and record how it ended."""
        try:
            report = await self._resolver.async_recover_beacon_clock(
                identities,
                ahead_days=AUTO_SEARCH_AHEAD_DAYS,
                time_budget_seconds=(
                    full_search_budget(
                        identities, searched.rate if searched is not None else None
                    )
                    if full
                    else AUTO_SEARCH_SHORT_BUDGET_S
                ),
                min_rssi=AUTO_SEARCH_NEAR_MIN_RSSI if full else None,
                heard_since=(
                    searched.created if full and searched is not None else None
                ),
                automatic=True,
            )
        except asyncio.CancelledError:
            # ``stop``, shutdown, or the end of the event the search was for
            # (``_cancel_search_of``). The resolver ends its search thread
            # through the stop flag; after a ``stop`` the event stays pending
            # as stored.
            raise
        except Exception as err:  # noqa: BLE001 - the event stays open
            _LOGGER.debug(
                "Automatic clock search for device %s failed: %s",
                registry_id,
                type(err).__name__,
            )
            self._note_deferral(registry_id, searched, started_at)
            return OUTCOME_DEFERRED
        present = (
            full
            or not identities
            or started_at is None
            or self._present_at_home(identities[0], started_at)
        )
        outcome = await self._async_record_result(
            registry_id, report, full=full, searched=searched, present=present
        )
        if outcome == OUTCOME_DEFERRED:
            self._note_deferral(registry_id, searched, started_at)
        else:
            self._deferrals.pop(registry_id, None)
        return outcome

    def _note_deferral(
        self, registry_id: str, searched: SearchEvent | None, started_at: int | None
    ) -> None:
        """Hold back the next search of an event whose search did not run.

        Only for the event that still stands: one that was replaced, settled
        or forgotten meanwhile needs no backoff.
        """
        if (
            self._stopped
            or searched is None
            or started_at is None
            or self.event_for(registry_id) is not searched
        ):
            return
        known = self._deferrals.get(registry_id)
        attempts = known.attempts + 1 if known and known.event is searched else 1
        delay = min(
            AUTO_SEARCH_DEFER_BACKOFF_S * 2 ** (attempts - 1),
            AUTO_SEARCH_DEFER_BACKOFF_MAX_S,
        )
        self._deferrals[registry_id] = _Deferral(
            event=searched, attempts=attempts, not_before=started_at + delay
        )

    def _backing_off(self, registry_id: str, event: SearchEvent, now_s: int) -> bool:
        """Return whether the event's last searches did not run and it waits."""
        known = self._deferrals.get(registry_id)
        return known is not None and known.event is event and now_s < known.not_before

    async def _async_record_result(
        self,
        registry_id: str,
        report: Mapping[str, Any],
        *,
        full: bool = False,
        searched: SearchEvent | None = None,
        present: bool = True,
    ) -> str:
        """Close or keep the event according to the search report.

        ``searched`` is the event the search was started for. The report
        belongs to it alone: a new pairing date raised during the search
        replaces the event, and the new one waits for a search of its own.
        ``present`` says whether the device was at home when the search
        started; a short search without a match raises its request only then.
        """
        if self._stopped:
            return OUTCOME_DEFERRED
        # Looked up again: ticks ran during the search and may have settled
        # the event, replaced it or forgotten the device meanwhile.
        record = self._records.get(registry_id)
        event = record.event if record is not None else None
        if record is None or event is None:
            return OUTCOME_DEFERRED
        if searched is not None and event is not searched:
            return OUTCOME_DEFERRED
        result = report.get("result")
        if result == RESULT_MATCH:
            record.event = None
            self._clear_issue(registry_id)
            await self._async_save()
            # WARNING on purpose: the tracker was not attributed until now,
            # and this record is the only notice that it is again.
            _LOGGER.warning(
                "Automatic beacon clock search found the clock of device %s: "
                "offset=%ss (%s), counters_checked=%s, duration=%ss",
                registry_id,
                report.get("offset_seconds"),
                report.get("direction"),
                report.get("counters_checked"),
                report.get("duration_s"),
            )
            return OUTCOME_FOUND
        if result in (RESULT_NO_MATCH, RESULT_TIME_BUDGET_EXHAUSTED):
            await self._async_record_no_match(
                registry_id, event, report, full=full, present=present
            )
            return OUTCOME_NOT_FOUND
        # Nothing to search for, another search running, cancelled, or no
        # key or pairing date at the moment: the event waits on, and a later
        # tick starts it again once it is ready.
        _LOGGER.debug(
            "Automatic clock search for device %s deferred: %s", registry_id, result
        )
        return OUTCOME_DEFERRED

    async def _async_record_no_match(
        self,
        registry_id: str,
        event: SearchEvent,
        report: Mapping[str, Any],
        *,
        full: bool,
        present: bool,
    ) -> None:
        """Keep the event of a search without a match and raise its issue."""
        result = report.get("result")
        event.rate = search_rate(report) or event.rate
        holder = (
            None if full else self._key_held_by_other(registry_id, for_request=True)
        )
        if not present or holder is not None:
            # No request yet: the tracker may simply be away, or another
            # device under its key has the request. It is raised once the
            # device is reported at home and no other one has it
            # (``_request_when_present``).
            event.short_done = True
            await self._async_save()
            _LOGGER.info(
                "Automatic beacon clock search found no clock for device %s "
                "(short, %s, targets=%s, counters_checked=%s, duration=%ss); %s",
                registry_id,
                result,
                report.get("targets"),
                report.get("counters_checked"),
                report.get("duration_s"),
                "waiting for the tracker to be reported at home"
                if holder is None
                else f"device {holder} under the same key has the request",
            )
            return
        # Only a full search that covered the whole counter is a finding;
        # one that ran out of time is not, and the issue stays as it was.
        finding = full and (result == RESULT_NO_MATCH or event.full)
        event.state = STATE_NOT_FOUND
        event.retry = False
        if result == RESULT_NO_MATCH or event.targets is None:
            # The finding names what its own search compared; a search out
            # of time after a finding keeps the finding's number.
            event.targets = _positive_int(report.get("targets")) or 0
        event.full = finding
        self._raise_issue(registry_id, full=finding, targets=event.targets, event=event)
        await self._async_save()
        _LOGGER.info(
            "Automatic beacon clock search found no clock for device %s "
            "(%s, %s, targets=%s, counters_checked=%s, duration=%ss)%s",
            registry_id,
            "full" if full else "short",
            result,
            report.get("targets"),
            report.get("counters_checked"),
            report.get("duration_s"),
            "" if full else "; asking for the tracker next to a scanner",
        )

    # ------------------------------------------------------------------
    # The repair issue and the search it requests
    # ------------------------------------------------------------------

    async def async_request_retry(
        self, registry_id: str, *, now: float | None = None
    ) -> str:
        """Request the full search for a device whose clock was not found.

        Called by the fix flow of the repair issue, after the user placed the
        tracker next to a scanner. The event becomes pending again without a
        grace period and without the presence check; the full search starts
        ``AUTO_SEARCH_FULL_WAIT_S`` after the request at the earliest, once an
        advertisement that matched no device was heard at
        ``AUTO_SEARCH_NEAR_MIN_RSSI`` or stronger since the request and no
        search runs.

        Args:
            registry_id: Home Assistant device registry id of the device.
            now: Wall-clock time, for tests; the current time otherwise.

        Returns:
            ``RETRY_REQUESTED`` if a search is requested now or was already;
            ``RETRY_NOT_LOADED`` before the stored state is loaded or after
            ``stop``, when nothing can be requested and nothing is known;
            ``RETRY_SWITCHED_OFF`` if the device's config entry switches the
            automatic search off, so that no search would start (the event
            and its issue are dropped); ``RETRY_NOTHING_TO_REPAIR`` if the
            device has no failed event (any more).
        """
        if self._stopped or not self._loaded:
            return RETRY_NOT_LOADED
        event = self.event_for(registry_id)
        if event is None:
            return RETRY_NOTHING_TO_REPAIR
        device_identities = self._resolver.clock_search_identities().get(registry_id)
        if device_identities and not self._entry_enabled(
            getattr(device_identities[0], "config_entry_id", None)
        ):
            self._drop_event(registry_id, _REASON_SWITCHED_OFF)
            self._forget_switched_off_dates({registry_id: device_identities})
            await self._async_save()
            return RETRY_SWITCHED_OFF
        if event.state == STATE_NOT_FOUND:
            event.state = STATE_PENDING
            event.retry = True
            # ``AUTO_SEARCH_WAIT_LIMIT_S`` counts from the request.
            event.created = int(time.time() if now is None else now)
            # A backoff of an earlier search does not hold up this one.
            self._deferrals.pop(registry_id, None)
            # The issue says that the search waits or runs, and its fix flow
            # stops it (``async_cancel_request``).
            self._raise_issue(registry_id, searching=True, event=event)
            await self._async_save()
            _LOGGER.debug(
                "Automatic clock search: one more search requested for device %s",
                registry_id,
            )
        # Returns at once if ``stop`` ran meanwhile.
        await self.async_tick(now=now)
        if self._stopped:
            return RETRY_NOT_LOADED
        # The look may have settled the event: matched meanwhile, or a device
        # that sends no FMDN frames.
        if self.event_for(registry_id) is None:
            return RETRY_NOTHING_TO_REPAIR
        return RETRY_REQUESTED

    async def async_cancel_request(self, registry_id: str) -> str:
        """Stop the full search the user requested for a device.

        Called by the fix flow of the repair issue while the requested
        search waits or runs, and by :meth:`async_stop_full_search` while it
        runs. In this order: the event goes back to what it
        was before the request (a request or a finding, with its issue
        text), the running search is cancelled, and the state is saved.
        Setting the resolver's stop flag alone would not do: its
        ``cancelled`` report defers the event, and the search would start
        again after the backoff. A stop that lands while the resolver applies
        a match (``_async_apply_clock_match``, which awaits a refresh after
        storing the anchor) keeps the anchor, and the issue says what it
        said before the request until the regular lookup matches the
        tracker under that anchor and closes it.

        Returns:
            ``CANCEL_STOPPED`` if the request was ended;
            ``CANCEL_NOTHING_RUNNING`` if no requested search waits or runs
            (any more), and nothing changed; ``RETRY_NOT_LOADED``,
            ``RETRY_SWITCHED_OFF`` and ``RETRY_NOTHING_TO_REPAIR`` as for
            :meth:`async_request_retry`.
        """
        if self._stopped or not self._loaded:
            return RETRY_NOT_LOADED
        event = self.event_for(registry_id)
        if event is None:
            return RETRY_NOTHING_TO_REPAIR
        device_identities = self._resolver.clock_search_identities().get(registry_id)
        if device_identities and not self._entry_enabled(
            getattr(device_identities[0], "config_entry_id", None)
        ):
            # As the confirmation does: nothing would search, the event and
            # its issue go, and the date is forgotten.
            self._drop_event(registry_id, _REASON_SWITCHED_OFF)
            self._forget_switched_off_dates({registry_id: device_identities})
            await self._async_save()
            return RETRY_SWITCHED_OFF
        if not event.retry:
            return CANCEL_NOTHING_RUNNING
        self._end_request(registry_id, event)
        self._deferrals.pop(registry_id, None)
        self._cancel_search_of(registry_id)
        await self._async_save()
        if self._stopped:
            # Released during the write, as when local Bluetooth resolution
            # was switched off for the last account: the fix flow says so.
            return RETRY_NOT_LOADED
        _LOGGER.debug(
            "Automatic clock search: requested search of device %s stopped",
            registry_id,
        )
        return CANCEL_STOPPED

    async def async_stop_full_search(self) -> str:
        """Stop the full search that runs, whichever device it is for.

        Called by the action ``stop_beacon_clock_search``. The stop is the one
        of the fix flow (:meth:`async_cancel_request`), so the search does not
        start again on its own. A full search that still waits is left to the
        fix flow of its issue. Another search that waits may start with the
        next look, now that none runs.

        Returns:
            ``CANCEL_STOPPED`` if a full search was stopped;
            ``CANCEL_SHORT_SEARCH_RUNNING`` if a short search runs, which goes
            on for the rest of ``AUTO_SEARCH_SHORT_BUDGET_S``;
            ``CANCEL_NOTHING_RUNNING`` otherwise, also while the task of a
            search that has ended still writes its result.
        """
        if self._stopped or self.search_task is None or self._search_for is None:
            return CANCEL_NOTHING_RUNNING
        registry_id, event = self._search_for
        if self.event_for(registry_id) is not event:
            # Matched, replaced or forgotten meanwhile: the search ends already.
            return CANCEL_NOTHING_RUNNING
        if event.retry:
            # Whatever it returns, the search is cancelled: with the event if
            # its config entry has the option off by now.
            await self.async_cancel_request(registry_id)
            return CANCEL_STOPPED
        if event.state == STATE_NOT_FOUND or event.short_done:
            return CANCEL_NOTHING_RUNNING
        return CANCEL_SHORT_SEARCH_RUNNING

    def _issue_open(self, registry_id: str) -> bool:
        """Return whether the repair issue of a device exists, ignored or not."""
        try:
            issue = ir.async_get(self.hass).async_get_issue(
                DOMAIN, beacon_clock_not_found_issue_id(registry_id)
            )
        except Exception:  # noqa: BLE001 - a registry that cannot say raises nothing
            return True
        return issue is not None

    def _show_missing_issues(
        self, identities: Mapping[str, Sequence[DeviceIdentity]], now_s: int
    ) -> None:
        """Raise the issue again of each request or finding that has none.

        Switching local Bluetooth resolution off for every account deletes
        the issues of the clock searches and keeps their events
        (``delete_clock_issues``): nothing could search, and nothing could
        close them. Once resolution is back, the issue of an event that
        still stands shows again, with the text it had. Only for a device
        the resolver lists, and only if no reason ends the event
        (``_settle_reason``): those are dropped by the next look anyway.
        """
        for registry_id, record in self._records.items():
            event = record.event
            if event is None or not (event.retry or event.state == STATE_NOT_FOUND):
                continue
            if not identities.get(registry_id) or self._issue_open(registry_id):
                continue
            if self._settle_reason(registry_id, event, identities, now_s) is not None:
                continue
            self._raise_issue(
                registry_id,
                full=event.full,
                targets=event.targets,
                event=event,
                searching=event.retry,
            )

    def _end_request(
        self, registry_id: str, event: SearchEvent, *, create: bool = True
    ) -> None:
        """Turn a requested full search back into what it was before the request.

        The event is a request or a finding again, and so is its issue text,
        with the advertisements the finding compared. Used wherever a
        request ends without a result: stopped by the user, lapsed, its
        entry unloaded, a restart. With ``create`` false a missing issue
        stays missing: at the start, after local Bluetooth resolution was
        off, ``_show_missing_issues`` decides.
        """
        event.state = STATE_NOT_FOUND
        event.retry = False
        if not create and not self._issue_open(registry_id):
            return
        self._raise_issue(
            registry_id, full=event.full, targets=event.targets, event=event
        )

    def _raise_issue(
        self,
        registry_id: str,
        *,
        full: bool = False,
        targets: object = None,
        event: SearchEvent | None = None,
        searching: bool = False,
    ) -> None:
        """Create the repair issue of a device whose clock was not found.

        After the short search the issue is a request (place the tracker next
        to a scanner, then confirm), after the full one a finding, and while a
        requested full search waits or runs (``searching``) a notice that it
        can be stopped there. All use the same issue id and fix flow.
        ``targets`` is the number of
        advertisements the search compared; the finding names it, so that a
        reader can tell one stray advertisement from many. Both name the
        hours a full search is expected to take on this machine
        (``full_search_hours``), from the rate the event's last search
        measured.
        """
        identities = self._resolver.clock_search_identities().get(registry_id, [])
        hours = full_search_hours(identities, event.rate if event is not None else None)
        try:
            ir.async_create_issue(
                self.hass,
                DOMAIN,
                beacon_clock_not_found_issue_id(registry_id),
                is_fixable=True,
                # The failed event outlives a restart, so its issue does too.
                is_persistent=True,
                # The lowest severity there is, for the request as well.
                severity=ir.IssueSeverity.WARNING,
                translation_key=(
                    ISSUE_BEACON_CLOCK_SEARCHING_KEY
                    if searching
                    else ISSUE_BEACON_CLOCK_NOT_FOUND_KEY
                    if full
                    else ISSUE_BEACON_CLOCK_NEAR_SCANNER_KEY
                ),
                translation_placeholders={
                    "device": device_label(self.hass, registry_id),
                    "targets": str(_positive_int(targets) or 0),
                    "hours": str(hours),
                },
                data={"device_id": registry_id},
            )
        except Exception as err:  # noqa: BLE001 - the event state stands without it
            _LOGGER.debug(
                "Repair issue for device %s could not be created: %s",
                registry_id,
                type(err).__name__,
            )

    def _clear_issue(self, registry_id: str) -> None:
        """Delete the repair issue of a device, if there is one."""
        delete_clock_issue(self.hass, registry_id)

    def _prune_records(
        self, identities: Mapping[str, Sequence[DeviceIdentity]]
    ) -> bool:
        """Forget the devices that left the device registry, with their issue.

        A device that is merely absent from this refresh is kept: its config
        entry may be unloaded or its key may not decrypt for a moment.
        """
        absent = [
            registry_id
            for registry_id in self._records
            if registry_id not in identities
        ]
        if not absent:
            return False
        try:
            registry = dr.async_get(self.hass)
        except (AttributeError, KeyError, TypeError):
            # No device registry (shutdown, a test double): nothing is judged.
            return False
        changed = False
        for registry_id in absent:
            if registry.async_get(registry_id) is None:
                self._deferrals.pop(registry_id, None)
                self._key_prints.pop(registry_id, None)
                self._entry_of.pop(registry_id, None)
                if self._records.pop(registry_id).event is not None:
                    self._clear_issue(registry_id)
                    self._cancel_search_of(registry_id)
                changed = True
        return changed

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    async def _async_save(self) -> None:
        """Write the device records to the store; nothing once stopped.

        A stopped instance was released; the instance that replaces it loads
        the store and must not be overwritten by a late write of this one.
        """
        if self._stopped:
            return
        payload = {
            "devices": {
                registry_id: record.as_dict()
                for registry_id, record in self._records.items()
            }
        }
        try:
            await self._store.async_save(payload)
        except Exception as err:  # noqa: BLE001 - losing the write loses no search
            _LOGGER.debug(
                "Automatic clock search state could not be saved: %s",
                type(err).__name__,
            )


def delete_clock_issues(hass: HomeAssistant) -> None:
    """Delete every repair issue of the clock searches, ignored ones too.

    The stored events stay. Called when the last config entry is removed
    (``async_remove_clock_search_data``) and at the end of every setup while
    no counted entry has local Bluetooth resolution on: then no search runs
    and nothing could close them. The automatic search raises them again
    once resolution is back (``_show_missing_issues``).
    """
    prefix = f"{ISSUE_BEACON_CLOCK_NOT_FOUND_KEY}_"
    try:
        issue_ids = [
            issue_id
            for domain, issue_id in list(ir.async_get(hass).issues)
            if domain == DOMAIN and issue_id.startswith(prefix)
        ]
    except Exception as err:  # noqa: BLE001 - best effort
        _LOGGER.debug("Clock search issues could not be listed: %s", type(err).__name__)
        issue_ids = []
    for issue_id in issue_ids:
        ir.async_delete_issue(hass, DOMAIN, issue_id)


async def async_remove_clock_search_data(hass: HomeAssistant) -> None:
    """Delete what the clock searches keep, once the last config entry is gone.

    The repair issues are persistent and the stores outlive unloads on
    purpose; after the removal of the last entry nothing would close or
    read them again. Called by ``async_remove_entry`` only when no other
    entry of the domain remains, beside ``async_remove_clock_anchors``, which
    removes the anchors the searches stored.
    """
    delete_clock_issues(hass)
    store: Store[dict[str, Any]] = Store(
        hass, AUTO_SEARCH_STORAGE_VERSION, AUTO_SEARCH_STORAGE_KEY
    )
    try:
        await store.async_remove()
    except Exception as err:  # noqa: BLE001 - best effort during removal
        _LOGGER.debug("Clock search store could not be removed: %s", type(err).__name__)
