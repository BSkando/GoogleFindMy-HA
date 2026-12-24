# EID resolver refresh pipeline (deterministic, testable)

This note summarizes the refactored `_refresh_cache` pipeline inside `custom_components/googlefindmy/eid_resolver.py`. The goal is to make the resolver’s cache rebuild deterministic, observable, and testable without altering external behavior.

## Pipeline stages

1. **Collect identities** — `_collect_device_secrets` retrieves active `DeviceIdentity` objects. The new `_collect_work_items` wrapper normalizes each identity (canonical ID trimming, identity key bytes) and prepares an optional lock context.
2. **Lock hygiene** — `_prepare_work_item` validates stored locks:
   - Drops legacy/invalid locks (missing or non-integer rotation timestamps) and clears stale time-basis hints.
   - Updates stored canonical IDs when they diverge from the normalized identifier and schedules a persisted lock save.
3. **Time window computation** — `_compute_time_windows` derives rotation-aligned timestamps per strategy:
   - `lock_tracking` windows (±2 rotations from the persisted lock) when a valid rotation timestamp exists.
   - Relative (`pair_date`, `secrets_creation_date`) windows on every build, plus absolute (`unix`) windows when no lock windows exist; next to lock windows the relative ones are narrower (`LOCK_FALLBACK_RELATIVE_WINDOW_SIZE`) and serve as fallback discovery.
   - Relative `clock_anchor` windows for a device whose beacon clock was recovered: the counter is `now - ClockAnchor.epoch` instead of `now - pair_date`, with the same window size. The anchor comes from the action `googlefindmy.recover_beacon_clock`, is stored per device and applies to the work item of the identity key it was learned under. A refresh whose work items lack that key, or that reports an earlier or no pairing date, keeps it (the anchor date the coordinator puts in place of a missing one, `DeviceIdentity.pair_date_is_fallback`, counts as none); a later reported pairing date (a new provisioning) takes it out of the lookup but keeps it as a search centre, and the removal of the device drops it (`_valid_clock_anchor_epoch`, `_prune_clock_anchors`); of the anchors learned under one key, by any device sharing the tracker, the one learned last applies; see `docs/FMDN.md` S3.3.1. A lock on this basis normally builds its windows alone. While a substitute date leaves room for a restart (the date plus 5 rotation windows is not before the last sighting of the lock, `_restart_at_substitute_date_possible`), the `pair_date` windows are built beside them, and an EID whose counter fits a pairing or secrets date but not the anchor replaces the anchor and the lock (`_offset_to_learned_clock`). After the system clock was set by more than one rotation window, they are built for the clock before that step as well (`WorkItem.clock_step`), until a sighting fits the anchor on the present clock again (`_offset_to_clock_anchor`).
   - One fixed counter-0 window (`mcu_static`, `_compute_mcu_static_windows`) for DIY microcontroller trackers (`is_mcu_tracker`), with or without a lock. It is not an anchor basis. Whether the battery sighting of such a tracker stays fresh depends on the feeder (`docs/BLE_BATTERY_SENSOR.md`, section 4, "What keeps the sighting fresh").
   - Drift allowances are derived from device “age” with configurable window sizes via `RotationParams`.
   - Stale time-basis hints that no longer match supported bases are dropped to avoid empty strategy sets.
4. **Variant selection** — `_compute_variants` yields variant specifications for each window. Persisted locks constrain the variant; otherwise, all supported variants are considered.
5. **EID generation** — `_generate_eids_from_spec` calls `_generate_variant` once per specification and emits both forward and reversed EID bytes (when enabled) as `GeneratedEid` objects. Defensive debug logging is kept around failures.
   - On a miss of the per-resolver caches, one `DerivationMemo` per build shares the Table 10 PRF input and output and the curve point among the variants and flags masks of a key and window, and keeps one AES context per key. `_build_lookup_sync` creates it and clears it when the build ends, so it holds no key-derived material beyond the build.
6. **Registration** — `CacheBuilder.register_eid` enforces collision policy (lowest absolute semantic offset wins), merges `timestamp_bases`, and writes metadata only after the lookup entry, so lookup/metadata coherence holds by construction. In debug mode (no `-O`) it checks only the touched key, in O(1); the full key-set comparison runs once per build in `finalize`.
7. **Finalization** — `CacheBuilder.finalize` validates invariants (`lookup` keys == `metadata` keys), patches discrepancies defensively, and hands the finalized dictionaries back to the resolver.

### What a refresh builds again

- `_plan_build` runs stages 3 and 4 for every work item and folds the result into a signature. Offsets count whole rotation periods, so the signature changes only when a window rolls or when a key, lock, learned offset, anchor or identity field changes. With an unchanged signature the refresh keeps the published table.
- Otherwise stage 5 runs only for the work items whose own signature changed. `_BuildState` keeps what every work item registered; `_assemble_lookup` replays the registrations of all work items for the EIDs a changed or removed one has or had, and takes every other entry from the published table. The result equals a full build.
- A full replay happens without a previous state (`no_state`), when every work item changed (`all_changed`), when their order changed (`order_changed`) and when two have the same registry id, config entry and key (`duplicate_unit`).
- Published tables are never modified, also not by `stop()`, which binds new empty ones.

## Refresh passes and the setup wait

- `async_refresh()` without `wait` only requests another pass while one runs (`_pending_refresh`). A holder that called without `wait` drains every requested pass; a `wait=True` holder runs one pass and leaves the rest to the background task (below).
- `async_refresh(wait=True)` runs at most one pass of its own. It waits for the lock and runs one pass unless a pass that started after the call has completed meanwhile (run by a holder without `wait`, the background task or an earlier waiter). Passes requested during its pass are not run by the caller.
- Passes left over after a `wait=True` caller run in one background task (`_refresh_drain_task`, created after the lock is released). At most one such task runs. It takes the lock for one pass at a time, so a setup waiting for the lock queues behind at most one of its passes; it checks the request before and after taking the lock, and a failure in it is logged and leaves no request behind.
- `_REFRESH_WAIT_LIMIT_S` bounds only the wait for the lock, also in the moment the lock reads free while woken waiters still queue for it; a caller that gives up at the limit leaves its request to the holder or its task, and schedules the task itself when the lock was released in the same tick.
- `stop()` is final. It marks the resolver stopped first and cancels the task; the unload awaits it after the last shared release; a pass that starts afterwards builds nothing, a pass still in the executor does not refill the table, and a later `async_refresh()` drops a standing request.
- The BLE scanner is registered after the setup wait, and Home Assistant (checked on 2026.9.3) replays cached advertisements only on registration. Keys that arrive during the first pass therefore resolve from the next advertisement change.

## Core invariants

- `set(_lookup.keys()) == set(_lookup_metadata.keys())` after every refresh.
- Each `EIDMatch.time_offset` reflects the semantic offset recorded in the metadata entry.
- Collision policy is deterministic: the match with the smallest absolute offset replaces prior entries, and all observed timestamp bases are preserved.
- Generation never registers partial entries: a metadata record is created alongside every lookup record.

## Observability

- Debug-level markers trace refresh stages: start, work-item count, per-device window groups, finalize counts, and overall cache size. `build signature unchanged`, `partial build (x of y units, …)` or `full build (reason=…)` says what a refresh did.
- Lock persistence scheduling warns when no task is created, avoiding silent failures.
- EID generation errors are logged at debug level with variant, basis, and timestamp context.

## Bug fixes uncovered during refactor

- Stale or invalid time-basis hints are cleared when a persisted lock is dropped as legacy/invalid, preventing empty strategy sets on refresh.
- Lock persistence scheduling now warns when a task helper returns `None`, eliminating silent failures that previously left locks unsaved.
- Finalization enforces lookup/metadata parity, patching (and logging) any drift detected during registration.

## Testing focus

- **Determinism**: Fixed `now_unix` with stubbed generation produces stable caches across refreshes.
- **Invariants**: Lookup and metadata keys match after refresh and collision resolution.
- **Candidate extraction**: Framed payloads surface the correct slices; truncated payloads are tolerated without crashes.
- **Collision policy**: Smallest absolute semantic offset wins, with merged timestamp bases retained in metadata.
- **Lock updates**: Successful matches schedule lock persistence and retain meaningful time-basis metadata.
