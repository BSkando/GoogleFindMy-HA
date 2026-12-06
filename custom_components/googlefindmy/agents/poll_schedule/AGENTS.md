# custom_components/googlefindmy/agents/poll_schedule/AGENTS.md

## Scope

The per-tracker poll interval (number entity `location_poll_interval`, option `tracker_poll_intervals`), the
schedule that computes with it, the request floor and the setup conversion of the stored account interval. The
poll cycle, the wake-up and the location request clock stay in the index
[`custom_components/googlefindmy/AGENTS.md`](../../AGENTS.md).

## Per-tracker poll interval and schedule

* Each tracker's automatic requests follow its own interval (`tracker_poll_intervals`, written by the number entity
  `location_poll_interval`), else the account option `location_poll_interval`, else `DEFAULT_LOCATION_POLL_INTERVAL`
  (7200 s); a phone row without a canonical ID defaults to `PHONE_DEFAULT_POLL_INTERVAL_S` (900 s) instead of the
  account value. The schedule computes only with `effective_tracker_poll_interval` (raised to `min_poll_interval`), and
  the number shows exactly that value, so what is shown and what is done cannot drift apart.
* The poll cycle asks the trackers the wake-up found due, but reads each tracker's schedule again at its turn: when
  the time its schedule allows (floor left out, the guarded request checks that) lies ahead and later than at the
  start of the cycle, because its interval was raised, a report moved its anchor or a report is now predicted, the
  tracker is skipped and its anchor stays. Pinned by
  `tests/test_coordinator_automatic_polling.py::test_interval_raised_during_the_cycle_skips_the_later_tracker` and
  `::test_report_during_the_cycle_skips_the_later_tracker`.
* Never lower `TRACKER_POLL_INTERVAL_MIN_S` (300 s). Away from the owner, new locations come only from finder reports,
  which Google hands out for a tracker at most every 5 or 10 minutes after an hour of continuous requests (Boettger et
  al., PoPETs 2025(4), section 4.3.4); a shorter interval only adds requests. Pinned by
  `tests/test_poll_interval_contract_claims.py` and
  `tests/test_number_poll_interval.py::test_number_bounds_match_floor`.
* Never derive a protection time or the presence TTL from a tracker's interval. A manual locate is blocked only by a
  request for the same tracker in flight, by the floor `tracker_request_floor_s()` after its last POST (the button may
  send earlier when the last report is older than that POST, `LOCATE_BUTTON_MIN_AFTER_SEND_S`), by the ignore list and by the
  push recovery cooldown; presence
  follows the device list. Pinned by `tests/test_coordinator_tracker_guard.py::test_floor_blocks_manual_after_auto_send`,
  `::test_manual_locate_not_blocked_by_other_tracker_cycle` and
  `tests/test_coordinator_per_tracker_interval.py::test_presence_ttl_ignores_tracker_interval`.
* The setup converts the stored account interval only while the marker `OPT_POLL_INTERVAL_EXACT` is missing, and
  writes value and marker in one update, so a second setup changes nothing. Pinned by
  `tests/test_poll_interval_migration.py::test_poll_interval_migration_is_idempotent`.
* Setting a tracker's interval writes the options copy-on-write and never reloads the entry. Pinned by
  `tests/test_number_poll_interval.py::test_set_value_does_not_reload_entry`.
