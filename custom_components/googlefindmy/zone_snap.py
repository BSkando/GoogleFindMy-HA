# custom_components/googlefindmy/zone_snap.py
"""Keep the shown point of a tracker in the zone Home Assistant puts it in.

Home Assistant assigns a tracker to a zone with the accuracy as tolerance: the
state can say "home" while the point lies outside the circle. This module picks a
point that fits both statements. It lies within the accuracy of the measurement
and within the circle of the active zone, and among those points it is the one
nearest to the point shown last (the anchor), so the marker moves only as far as
the new measurement demands.

Display only: callers publish the result, they never store it as a location. The
cache, the fusion and every protective check keep the measured position.

A point is moved only if Home Assistant would draw the same conclusions from it:
same active zone, same set of touched zones, passive ones included. In every
other case, and on any failure, the measured point is published.
"""

from __future__ import annotations

import logging
import math
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Any, cast

from homeassistant.components import zone as ha_zone
from homeassistant.components.zone.const import (
    ATTR_PASSIVE,
    ATTR_RADIUS,
)
from homeassistant.components.zone.const import (
    DOMAIN as ZONE_DOMAIN,
)
from homeassistant.const import (
    ATTR_LATITUDE,
    ATTR_LONGITUDE,
    STATE_UNAVAILABLE,
)
from homeassistant.core import HomeAssistant, State
from homeassistant.util.location import distance

from .const import (
    OPT_SEMANTIC_LOCATIONS,
    ZONE_SNAP_EDGE_TOLERANCE_M,
    ZONE_SNAP_EDGE_TOLERANCE_REL,
)

# Module access on purpose: the fusion constants are defined once and read at
# call time, a copied name would keep an old value.
from .coordinator import cache as _cache

_LOGGER = logging.getLogger(__name__)

# The probe distance for calibrating the local plane, in degrees (about 10 m).
_PLANE_PROBE_DEG = 1e-4
# Rounding allowance of the plane geometry, in metres.
_PLANE_EPSILON_M = 1e-6
# Allowance when a distance is compared in Home Assistant's own metric: relative
# error of the local plane plus rounding of the degree values.
_METRIC_TOLERANCE_REL = 1e-3
_METRIC_TOLERANCE_M = 0.05
_HALF_TURN_DEG = 180.0
# The only zone the Google Home filter puts a tracker on.
_HOME_ZONE = f"{ZONE_DOMAIN}.home"

_Point = tuple[float, float]


@dataclass(frozen=True, slots=True)
class ZoneMembership:
    """The zone a fix is in and every zone it touches, as entity ids."""

    active: str | None
    zones: frozenset[str]


@dataclass(frozen=True, slots=True)
class SnapAnchor:
    """The point shown last, the zone it was shown for and its measurement time."""

    zone_id: str
    latitude: float
    longitude: float
    seen: float | None


@dataclass(frozen=True, slots=True)
class SnapKey:
    """Everything a result depends on apart from the anchor."""

    latitude: float
    longitude: float
    accuracy: float
    zones: tuple[tuple[Any, ...], ...]


@dataclass(frozen=True, slots=True)
class SnapResult:
    """The point to publish; anchor and key live and end together."""

    latitude: float
    longitude: float
    snapped: bool
    anchor: SnapAnchor | None
    key: SnapKey | None


def zone_membership(
    hass: HomeAssistant, latitude: float, longitude: float, radius: float
) -> ZoneMembership:
    """Ask Home Assistant which zones a fix is in.

    The active zone is chosen by the installed release: ``async_in_zones`` where
    it exists, ``async_active_zone`` before that. The set of touched zones follows
    the same rule on both paths.
    """
    in_zones = getattr(ha_zone, "async_in_zones", None)
    if in_zones is not None:
        active, touched = in_zones(hass, latitude, longitude, radius)
    else:
        active = ha_zone.async_active_zone(hass, latitude, longitude, radius)
        touched = [
            state.entity_id
            for state in hass.states.async_all(ZONE_DOMAIN)
            if ha_zone.in_zone(state, latitude, longitude, radius)
        ]
    return ZoneMembership(
        active.entity_id if active is not None else None, frozenset(touched)
    )


def nearest_lens_point(
    a: _Point, p: _Point, acc: float, c: _Point, radius: float
) -> _Point | None:
    """Return the point nearest to ``a`` that lies in both discs, or None.

    The discs are the accuracy circle around ``p`` and the zone circle around
    ``c``. The nearest point is ``a`` itself, its projection on one of the discs,
    or a crossing of the two rims.
    """

    def project(centre: _Point, reach: float) -> _Point:
        gap = math.dist(a, centre)
        if gap <= reach:
            return a
        share = reach / gap
        return (
            centre[0] + share * (a[0] - centre[0]),
            centre[1] + share * (a[1] - centre[1]),
        )

    candidates = [a, project(p, acc), project(c, radius)]
    apart = math.dist(p, c)
    if apart > 0 and abs(acc - radius) < apart < acc + radius:
        along = (acc * acc - radius * radius + apart * apart) / (2 * apart)
        across = math.sqrt(max(acc * acc - along * along, 0.0))
        ux, uy = (c[0] - p[0]) / apart, (c[1] - p[1]) / apart
        mx, my = p[0] + along * ux, p[1] + along * uy
        candidates.append((mx - across * uy, my + across * ux))
        candidates.append((mx + across * uy, my - across * ux))
    allowed = [
        point
        for point in candidates
        if math.dist(point, p) <= acc + _PLANE_EPSILON_M
        and math.dist(point, c) <= radius + _PLANE_EPSILON_M
    ]
    return min(allowed, key=lambda point: math.dist(point, a), default=None)


def _distance_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Distance as Home Assistant measures it."""
    return cast(float, distance(lat1, lon1, lat2, lon2))


def _plane_scale(zone_latitude: float, zone_longitude: float) -> _Point:
    """Return metres per degree (north, east) at the zone.

    Measured with Home Assistant's own distance. Fixed constants are off by more
    than the tolerance at the rim of a large zone.
    """
    step = _PLANE_PROBE_DEG
    north = _distance_m(
        zone_latitude, zone_longitude, zone_latitude + step, zone_longitude
    )
    east = _distance_m(
        zone_latitude, zone_longitude, zone_latitude, zone_longitude + step
    )
    return north / step, east / step


def _zones_fingerprint(hass: HomeAssistant) -> tuple[tuple[Any, ...], ...]:
    """Describe every zone; any change may forbid or allow a moved point."""
    return tuple(
        (
            state.entity_id,
            state.attributes.get(ATTR_LATITUDE),
            state.attributes.get(ATTR_LONGITUDE),
            state.attributes.get(ATTR_RADIUS),
            bool(state.attributes.get(ATTR_PASSIVE)),
            state.state != STATE_UNAVAILABLE,
        )
        for state in sorted(
            hass.states.async_all(ZONE_DOMAIN), key=lambda item: item.entity_id
        )
    )


def _circle(zone: State) -> tuple[float, float, float]:
    """Return (latitude, longitude, radius) of a zone."""
    attributes = zone.attributes
    return (
        float(attributes[ATTR_LATITUDE]),
        float(attributes[ATTR_LONGITUDE]),
        float(attributes[ATTR_RADIUS]),
    )


def _lies_in_a_circle(
    hass: HomeAssistant, latitude: float, longitude: float, zones: frozenset[str]
) -> bool:
    """Return True if the point itself is inside a zone that is not passive.

    All touched zones count, not only the active one: the active zone can be a
    small neighbour of the zone the point lies in, and moving the point there
    would take it out of its circle.
    """
    for zone_id in zones:
        zone = cast(State, hass.states.get(zone_id))
        if zone.attributes.get(ATTR_PASSIVE):
            continue
        zone_lat, zone_lon, radius = _circle(zone)
        if _distance_m(latitude, longitude, zone_lat, zone_lon) < radius:
            return True
    return False


def _anchor_pulls(
    anchor: SnapAnchor, zone_id: str, seen: float | None, max_anchor_age: float
) -> bool:
    """Return True if the anchor belongs to this zone and is recent enough."""
    return (
        anchor.zone_id == zone_id
        and seen is not None
        and anchor.seen is not None
        and abs(seen - anchor.seen) <= max_anchor_age
    )


def snap_into_active_zone(  # noqa: PLR0913 - a fix and what was shown before it
    hass: HomeAssistant,
    latitude: float,
    longitude: float,
    accuracy: float,
    *,
    previous: SnapResult | None,
    seen: float | None,
    max_anchor_age: float,
) -> SnapResult:
    """Return the point to publish for a measured fix.

    ``previous`` is the result published last; with the same input it comes back
    unchanged, so a write without a new measurement changes no state. ``seen`` is
    the measurement time of the position, not of the report that repeated it.
    """
    measured = SnapResult(latitude, longitude, snapped=False, anchor=None, key=None)
    try:
        return _snap(hass, measured, accuracy, previous, seen, max_anchor_age)
    except Exception as err:  # noqa: BLE001 - fail-open by contract
        _LOGGER.debug(
            "Zone snapping failed, publishing the measured point: %s",
            type(err).__name__,
        )
        return measured


def _snap(  # noqa: PLR0911, PLR0913, PLR0917 - one exit per rule
    hass: HomeAssistant,
    measured: SnapResult,
    accuracy: float,
    previous: SnapResult | None,
    seen: float | None,
    max_anchor_age: float,
) -> SnapResult:
    """Apply the rules; may raise, the caller publishes the measured point then."""
    latitude, longitude = measured.latitude, measured.longitude
    if accuracy is None or not math.isfinite(accuracy) or accuracy <= 0:
        return measured

    key = SnapKey(latitude, longitude, accuracy, _zones_fingerprint(hass))
    anchor = previous.anchor if previous is not None else None
    if previous is not None and anchor is not None and previous.key == key:
        if seen is None:
            return previous
        return replace(previous, anchor=replace(anchor, seen=seen))

    membership = zone_membership(hass, latitude, longitude, accuracy)
    zone_id = membership.active
    if zone_id is None:
        return measured
    zone_lat, zone_lon, radius = _circle(cast(State, hass.states.get(zone_id)))
    if abs(longitude - zone_lon) > _HALF_TURN_DEG or not math.isfinite(radius):
        return measured
    # The plane differs from Home Assistant's metric by less than this margin.
    inner = radius - max(
        ZONE_SNAP_EDGE_TOLERANCE_M, ZONE_SNAP_EDGE_TOLERANCE_REL * radius
    )
    if inner <= 0:
        return measured

    unmoved = replace(
        measured, anchor=SnapAnchor(zone_id, latitude, longitude, seen), key=key
    )
    if _lies_in_a_circle(hass, latitude, longitude, membership.zones):
        return unmoved

    # The anchor chooses among the allowed points. If the point it chooses is not
    # allowed, the one nearest to the measurement still may be.
    starts = [(latitude, longitude)]
    if anchor is not None and _anchor_pulls(anchor, zone_id, seen, max_anchor_age):
        starts.insert(0, (anchor.latitude, anchor.longitude))
    north, east = _plane_scale(zone_lat, zone_lon)
    allowed_shift = accuracy * (1 + _METRIC_TOLERANCE_REL) + _METRIC_TOLERANCE_M
    for from_lat, from_lon in starts:
        nearest = nearest_lens_point(
            ((from_lon - zone_lon) * east, (from_lat - zone_lat) * north),
            ((longitude - zone_lon) * east, (latitude - zone_lat) * north),
            accuracy,
            (0.0, 0.0),
            inner,
        )
        if nearest is None:
            break
        new_lat = zone_lat + nearest[1] / north
        new_lon = zone_lon + nearest[0] / east
        if (
            _distance_m(new_lat, new_lon, zone_lat, zone_lon) < radius
            and _distance_m(latitude, longitude, new_lat, new_lon) <= allowed_shift
            and zone_membership(hass, new_lat, new_lon, accuracy) == membership
        ):
            return SnapResult(
                new_lat,
                new_lon,
                snapped=True,
                anchor=SnapAnchor(zone_id, new_lat, new_lon, seen),
                key=key,
            )
    return unmoved


def is_assigned_position(
    hass: HomeAssistant, row: Mapping[str, Any], config_entry: Any
) -> bool:
    """Return True if the row's point was set by a rule instead of measured.

    Two rules set points: the user's place mapping and the Google Home filter.
    Both are recognised by their source. The row's ``location_type`` is no
    substitute, it does not survive a restart. In doubt the answer is True, and
    the point is published as it is.
    """
    try:
        return _is_mapped_place(row, config_entry) or _is_filter_row(hass, row)
    except Exception as err:  # noqa: BLE001 - fail-open by contract
        _LOGGER.debug("Cannot tell the origin of a point: %s", type(err).__name__)
        return True


def _is_mapped_place(row: Mapping[str, Any], config_entry: Any) -> bool:
    """Return True if the point is one of the user's places.

    Same precedence as the coordinator's place mapping: a mapping in the options
    hides the one in the entry data, also when it is empty.
    """
    source = config_entry.options
    if OPT_SEMANTIC_LOCATIONS not in source:
        source = config_entry.data
    places = source.get(OPT_SEMANTIC_LOCATIONS)
    if not isinstance(places, Mapping):
        return False
    point = (row[ATTR_LATITUDE], row[ATTR_LONGITUDE])
    for place in places.values():
        try:
            mapped = (float(place[ATTR_LATITUDE]), float(place[ATTR_LONGITUDE]))
        except (KeyError, TypeError, ValueError):
            continue
        if mapped == point:
            return True
    return False


def _is_filter_row(hass: HomeAssistant, row: Mapping[str, Any]) -> bool:
    """Return True if the Google Home filter put the point on the home zone.

    The filter writes centre and radius of ``zone.home``. Fusion with an earlier
    overlapping measurement moves that centre by at most its shift limit and
    leaves the radius as it is, hence a distance instead of an equal pair.
    """
    home = hass.states.get(_HOME_ZONE)
    if (
        home is None
        or home.state == STATE_UNAVAILABLE
        or home.attributes.get(ATTR_PASSIVE)
    ):
        return False
    home_lat, home_lon, radius = _circle(home)
    return row.get("accuracy") == radius and (
        _distance_m(home_lat, home_lon, row[ATTR_LATITUDE], row[ATTR_LONGITUDE])
        <= _cache.FUSION_MAX_SHIFT_M + _METRIC_TOLERANCE_M
    )
