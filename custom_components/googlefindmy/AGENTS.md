# custom_components/googlefindmy/AGENTS.md

This directory now exposes focused AGENT files grouped by topic so contributors can jump directly to the guidance they need.
Each linked file below applies to **every** module under `custom_components/googlefindmy/` unless a more specific AGENT in a
child directory overrides it.

## Topical index

| Topic | File |
| --- | --- |
| Config flows, reconfigure hooks, service validation, and service permission checks | [`agents/config_flow/AGENTS.md`](agents/config_flow/AGENTS.md) (permissions: section *Service permission checks*) |
| Runtime lifecycle patterns, platform forwarding, and subentry helpers (**entity lifecycle requirements live here**) | [`agents/runtime_patterns/AGENTS.md`](agents/runtime_patterns/AGENTS.md) |
| Typing reminders, stub imports, and strict mypy expectations | [`agents/typing_guidance/AGENTS.md`](agents/typing_guidance/AGENTS.md) |
| Per-tracker poll interval, its schedule, the floor and the stored anchors | [`agents/poll_schedule/AGENTS.md`](agents/poll_schedule/AGENTS.md) |

### FHNA frame slicing reminder

BLE FHNA service data places the frame type at octet 7 with the EID starting at octet 8. Resolver updates must keep these offsets authoritative and only fall back to the 1-byte header layout when the service-data pattern does not apply.

The frame byte does not carry the EID length. Per the [Find Hub Network Accessory Specification](https://developers.google.com/nearby/fast-pair/specifications/extensions/fmdn) (retrieved 2026-08-05) it tracks unwanted tracking protection mode: `0x41` while the mode is active, `0x40` otherwise. Field data in [`docs/UWT_FIELD_DATA.md`](../../docs/UWT_FIELD_DATA.md) show frame byte and hashed-flags bit 7 agreeing on every logged probe line (only 20-byte EIDs have been observed so far; no 32-byte EID observed), so never read the frame byte as a curve or length selector: a legacy beacon in tracking-protection mode and a modern beacon outside it are both conformant. Derive the slice length primarily from the payload length (`_framed_eid_lengths`, shared by both framed geometries), and probe the 32-byte reading first: the first 20 bytes of a 32-byte EID are a precomputed lookup entry of their own (`SPEC_P256_X20_TRUNC_BE`, `MODERN_P256_X20_TRUNC_*`), so the shorter reading otherwise matches first and puts the hashed-flags byte on EID material. The frame byte still decides exactly two documented asymmetries, both spelled out in that function's docstring; read it before changing a band.

"Does not apply" is decided by the lookup result, not by byte 7 alone: byte 7 of a raw-header payload is EID material and matches 0x40/0x41 once in 256 rotation windows. Probe both geometries and let the successful candidate define the geometry, including the position of the optional hashed-flags byte (`EidCandidate.offset + len(eid)`). Do not re-derive that position from the payload afterwards — the match already answered it, and re-deriving it guesses a second time. `EidCandidate.layout` is the discriminator for whether the position is known at all: `"framed"` and `"bare"` know it (for `"bare"` the answer is "there is no flags byte"), `"window"` does not, because a sliding-window offset is a find position rather than a parsed layout.

### Hashed-flags byte of static counter-0 EIDs (DIY firmware)

Stock GoogleFindMyTools firmware (`ESP32Firmware/main/main.c`, `ZephyrFirmware/app/src/main.c`, checked 2026-11-25) sends a fixed frame byte `0x41` and a fixed hashed-flags byte `0x00`. It never XORs that byte with the mask, so decoding it yields the mask itself: a battery level and a UWT bit that depend only on the key, not on the device.

* When the window metadata of a match carries `MCU_STATIC_TIME_BASIS` in `timestamp_bases` and the raw (undecoded) flags byte is `0x00`, record the flags as `FlagsOrigin` `"absent"`: no battery level, no UWT bit. Reason: a value derived from the key is not an observation, and a sensor showing it presents fiction as data.
* Check the set `timestamp_bases`, not the single `timestamp_basis`. Reason: the lock window built from the first counter-0 hit also lands on counter 0 and registers first, so for up to one rotation period the EID carries `timestamp_basis == "lock_tracking"` (pinned by `tests/test_eid_resolver_mcu_static.py::test_stock_zero_flags_byte_stays_unknown_while_lock_window_covers_counter_0`).
* Apply the rule to static counter-0 matches only. Reason: a spec-conformant rotating tracker legitimately encrypts to `0x00` in one of 256 states; reading it as absent would change what Google and vendor trackers report (pinned by `tests/test_eid_resolver_mcu_static.py::test_non_mcu_tracker_zero_flags_byte_still_decodes_from_mask`).
* The cost is accepted on purpose: for a static EID the mask is fixed too, so DIY firmware that implements hashed flags cannot report the one state whose encoded byte is `0x00` whenever its mask equals that state (about one key in 32). That state is not read as unknown: the resolver writes no new state, so the battery sensor keeps the last decoded level until that sighting is older than `BLE_BATTERY_RESTORE_MAX_AGE_S` (7 days), and the UWT binary sensor keeps its last value while the device stays present, but only until Home Assistant restarts or the integration unloads its last loaded config entry (a reload with one account does that): it restores nothing, so afterwards it shows unknown until a byte other than `0x00` arrives. A device that never sent another state gets neither sensor, because both are created with the first decoded state. Reason: a level observed earlier ages out like any held value, while a level decoded from `0x00` would be key material; turning the held value into unknown at once is a separate change to the freshness logic and is not part of this rule.
* The frame byte `0x41` keeps counting as the device's own statement that UWT mode is on, as for every other tracker. Reason: it is what the device asserts, not a value derived from key material; document it, do not override it.
* Every log line that prints a device's hashed flags writes `withheld` instead of the flags byte, the mask, the decoded byte and the battery level whenever the match is static, at any level (`FMDN_FLAGS_PROBE`, `FMDN_FLAGS_CONFLICT`, `FMDN_UWT_TRANSITION`, the DEBUG battery-change line, and the INFO line `BLE battery sensor created` in `sensor.py`). Route every new field of this kind through `_withhold_if_static`, which applies the same `timestamp_bases` check as above. Outside the resolver, read `BLEBatteryState.static_eid`, which the resolver sets from the same check. Reason: the frame type is clear text and the reserved bits are zero, so one capture of the advertisement already gives six of the eight mask bits; a static mask never changes, and log lines get pasted into public issues, so a line with any of these values would supply the two battery bits for good (pinned by `tests/test_eid_resolver_mcu_static.py::test_static_eid_keeps_flags_mask_out_of_info_log` and `tests/test_eid_resolver_mcu_static.py::test_battery_sensor_setup_line_follows_the_static_check`; rotating trackers keep their values, pinned by `tests/test_eid_resolver_mcu_static.py::test_rotating_tracker_flags_log_lines_unchanged`).
* Keep the line at its level; do not demote it to DEBUG instead. Reason: a one-time probe must stay visible at INFO (`docs/BLE_BATTERY_SENSOR.md`, section 6.2), and only an INFO line resets the suppression counter of `FMDN_UWT_TRANSITION`, so a demoted line would log a resync on every sighting.
* General form for any field: when a firmware is known to leave a field unfilled, record the field as absent instead of decoding it. Reason: decoding an unfilled field always produces a plausible-looking value, so the error is invisible downstream.

For firmware authors: a real battery level reaches this integration only as `flags XOR mask`, where `mask` is the least significant (last) byte of the SHA-256 digest of `r` for the counter-0 EID. Counter 0 means the same counter as the EID itself, not the rotation slot of the current time; the static window computes its mask from timestamp 0 (pinned by `tests/test_eid_resolver_mcu_static.py::test_static_eid_flags_decode_with_counter_0_mask_long_after_pairing`). For a static EID the mask is static too, so the registration tool can print it next to the advertisement key and the firmware needs no cryptography. An unencrypted flags byte does not work here, because the decoder XORs every byte it reads with the mask. A firmware without battery data can instead omit the flags byte (frame `0x40`, 21 bytes of service data): the integration then records the flags as absent.

### SPOT/gRPC client reminder

When reusing the shared grpclib transport (`SpotGrpcTransport`), keep SSL context creation lazy and ensure ALPN includes `h2`. The transport helper already sets the protocol list and should be closed on unload so new channels negotiate HTTP/2 cleanly. Its `Channel` subclass overrides grpclib's private `_create_connection` to add Happy Eyeballs; `tests/test_spot_grpc_happy_eyeballs.py` fails when the upstream method body changes, and a change belongs in both the subclass and that test's literal.

### Unset protobuf fields reminder

`proto3_defaults.py` defines "unset" for anchor dates, the owner-key version and key blobs (proto3 reads an unset int32 as 0 and an unset bytes field as `b""`). New or changed checks in producers (`decoder.py`, `decrypt_locations.py`) and in the location cache go through this module, not through a local `is not None` or `> 0` test. Older local `> 0` checks predate the module and treat these fields the same way: in `decoder.py` for the pair date, the creation date and the owner-key version of the candidate union, and `_is_version` in `SpotApi/GetEidInfoForE2eeDevices/get_owner_key.py` for the version Spot serves.

## Cross-reference index

* [`tests/AGENTS.md`](../../tests/AGENTS.md) — Discovery and reconfigure test stubs, including the lightweight `ConfigEntry` doubles referenced across the topical guides above.
  * Tests often monkeypatch `hass.async_create_task` and `hass.async_create_background_task` (or the config-entry variant) with lightweight stand-ins; the expected background-task signature is in the runtime-patterns guide (*Background-task stub signatures*). When authoring platform code, either guard direct calls (for example, verify the attribute exists before invoking it) or update the runtime-patterns guide with the expected stub signature so regressions like the coordinator listener crash do not resurface.
  * Keep the coordinator stub in `tests/conftest.py` aligned with new runtime helpers (for example, visibility-wait utilities) to avoid missing-attribute regressions during setup.
  * The `_async_create_task` helper in `custom_components/googlefindmy/__init__.py` intentionally delegates directly to `hass.async_create_task` with the optional `name` argument. Avoid reintroducing alternate scheduling paths that enqueue coroutines multiple times; update tests instead if new task semantics are required.
* [`docs/CONFIG_SUBENTRIES_HANDBOOK.md`](../../docs/CONFIG_SUBENTRIES_HANDBOOK.md) — Canonical reference for config subentry setup/unload flows.
* [`docs/AI_DEPRECATIONS_GUIDE.md`](../../docs/AI_DEPRECATIONS_GUIDE.md), section VI — Single reference for device-registry ownership from Core 2026.8 on: one config entry and one config subentry per device, why `add_config_entry_id` no longer attaches anything and `remove_config_entry_id` can delete, and which replacement API exists at which core version. Read it before changing any `async_update_device` or device-lookup call; the topical guides point here instead of repeating the reasoning. The short form, so that this file states the rule and not only where to find it: express the intent with `new_config_entry_id` and/or `new_config_subentry_id`, or remove the device with `async_remove_device`. Never combine those with the legacy `add_`/`remove_` quadruple; on Core 2026.8+ that raises. And never split the legacy pair: below 2026.8 `add_` plus `remove_` together are a working move, a lone `remove_config_entry_id` on the owning entry deletes the device, and a lone `add_config_entry_id` attaches nothing on 2026.8+.
  * When changing config entry or subentry behavior (flows, platform forwarding, `runtime_data` layout), cross-check the handbook and cite the relevant sections in PR descriptions or code comments that rely on guarantees such as data-only `ConfigSubentry` objects or the absence of `config_subentry_id` in `async_forward_entry_setups`.

When adding new guidance, prefer creating another `agents/<topic>/AGENTS.md` file instead of expanding this index. This keeps
updates like the subentry unload reminder easy to place without scrolling through unrelated instructions.

### Version bump touches three files (manifest.json + const.py + pyproject.toml)

The integration version lives in **three** places that MUST be bumped together on every release:
`manifest.json` `"version"`, `const.py` `INTEGRATION_VERSION` (the latter feeds diagnostics,
device `sw_version`, and logs), and `pyproject.toml` `[tool.poetry] version` (the distribution
version). `semantic-release` now rewrites **all three** automatically on any release line
(`main` and every `X.Y` maintenance branch, e.g. `1.7`) via `[tool.semantic_release] version_toml`
(pyproject) plus `version_variables` (`const.py` + `manifest.json`); a manual three-file bump is
only a fallback for out-of-band edits. Historically, before `version_variables` was wired up,
`pyproject.toml` silently drifted to `1.7.1` while the integration shipped `1.7.4`. `manifest.json`
is strict JSON validated by hassfest, so it cannot carry an inline cross-reference comment or an
extra key; this note is the canonical anchor for the manifest side. `const.py` and `pyproject.toml`
carry reciprocal cross-reference comments naming the other two files. Note: `const.py`'s
`INTEGRATION_VERSION` deliberately has **no** `: str` annotation, because the `version_variables`
regex matches `NAME = "x"` but not `NAME: str = "x"`; do not re-add the annotation.
A release that bumps only some files ships an inconsistent version string.
Before tagging a release, grep all three:
`git grep -nE '"version"|INTEGRATION_VERSION|^version = ' custom_components/googlefindmy/manifest.json custom_components/googlefindmy/const.py pyproject.toml`.

### `INTEGRATION_SOURCE_REPOSITORY` stays empty in the repository

`const.py` `INTEGRATION_SOURCE_REPOSITORY` names the repository a HACS installation came from, so the credential dialogs link
the sign-in app of the same repository. Never commit a value: a sync between the fork and upstream would carry it into the
other repository. `release-stamp.yml` writes it (`script/stamp_version.py --source-repository`) into the HACS ZIP only, after
the stamp commit. Code that reads it must handle the empty value (a copy made by hand).
`tests/test_stamp_version.py` checks the empty value and the order of the workflow steps.

### Quick-start reminder: a new tracker is an entity, not a discovery

A tracker that appears in the account is added silently: no discovery flow, no card, no user click. There is no cloud
discovery trigger in `device_tracker.py` any more, and no "X devices found" notification for trackers. Discovery is reserved
for a new account and for refreshed credentials of an existing one. The registry check **after** entities are scheduled is
still there, but it serves a different purpose: it is the input to a single self-healing reload for what is missing **and**
the moment the trackers that did register are re-derived into the polling set, and it is only judged once a
grace period has passed, because scheduling an entity and registering it are not the same instant. Cross-link:
[`agents/runtime_patterns/AGENTS.md`](agents/runtime_patterns/AGENTS.md#tracker-registry-gating)
carries the canonical contract; that file wins if the two ever drift.

### Async test execution contract

Within `tests/`, **never** call `asyncio.run()` to drive coroutines. Home Assistant’s
test harness already provides a managed event loop via `pytest-asyncio`; starting a
new loop inside a test causes fixture clashes and resource leaks. Mark coroutine tests
with `@pytest.mark.asyncio` (or set `pytestmark = pytest.mark.asyncio` in the module)
and `await` the coroutine directly. Conversely, no synchronous test may sit under such a
marker; `tests/AGENTS.md` (Async tests) names the guard.

### Watched bundles and discovery cards

* A `secrets.json` bundle found on a watched path raises a discovery card. Each account keeps at most one unanswered discovery card: a newer bundle closes the account's unanswered card, and a card the user has answered (`dismiss_protected`) is never taken away, so it can stay open next to the new one.
* Once a card is answered (credentials replaced, kept, or a new entry created), every other card of the account closes with one INFO line that carries the number, and `DiscoveryManager.rearm_account` lets the watcher offer a younger bundle on disk again as exactly one new card.
* Confirming a card imports the newest bundle of the account on disk (same ordering as `discovery.scan_secrets_bundles`, except on an exact mtime tie with a copy of the card's content still on disk: then the confirmed content is kept). If that newer bundle fails its check, the confirmation ends with `cannot_connect` and the older content is not imported.
* "Newer" is measured against files, not the clock where avoidable: a bundle is newer when it was written strictly after the newest on-disk copy of the card's content. Once that content has left the disk, the boundary is the modification time of the file the watcher read it from, carried in the payload as `discovery_bundle_mtime`, and a bundle written at or after it counts (only payloads without that field fall back to the moment the discovery step began). A swap moves the boundary to the swapped-in bundle.
* `hass.data[DOMAIN]["answered_discovery_bundles"]` remembers, in memory only, which bundle each account was answered with and when, so a card the watcher raises for that same bundle within `ANSWERED_DISCOVERY_BUNDLE_GRACE` seconds of the answer is dropped. A later re-drop of the same bundle raises a card again; after a restart the record is empty.
* Every import of a watched bundle (from a card: new entry, accepted overwrite, credential update; or from the setup preview of a found bundle) records the imported bundle state in `entry.data`: `discovery_imported_digest` (digest of the imported content) and `discovery_imported_mtime` (mtime of the newest on-disk copy of that content, else the payload's `discovery_bundle_mtime`, capped at the wall clock of the import). A later card with different content whose bundle time is not newer than the recorded time aborts with `bundle_older_than_imported` before it can close another card; that reason is in `discovery._TERMINAL_ABORT_REASONS`, so the watcher does not retry the bundle. A card with the imported content itself is still offered (after a restart it redeems the delete ticket), and a card without a bundle time is offered with an INFO line. A recorded time later than the clock (only a clock set back since the import produces one) decides nothing either. The record survives restarts; an entry created before the record existed, or from pasted secrets or manual tokens, has none and keeps the old behaviour. Diagnostics redact the digest (`TO_REDACT`) and keep the time. The delete-after-import hook still deletes, besides the copies of the imported content, only bundles older than every such copy (`min`); its INFO lines name the reason a bundle stays and leave the card to the recorded state. A tie with the recorded time counts as not newer, also when the time is the payload's fallback: a rewrite stamped in the same tick cannot be told from an older file, and keeping the imported credentials loses nothing.
* The delete-after-import warning names the `entry_id` and tells the user to delete the file by hand.

### Nova API cache provider registration

When decrypting FCM background location payloads, **always** register the active entry cache with
`nova_request.register_cache_provider` immediately before calling the Nova async decryptor and **always**
unregister it in a `finally` block. The decryptor resolves credentials via this provider, so skipping registration or
running decryption in an executor without the surrounding context will cause multi-account setups to fail silently.
Handle `StaleOwnerKeyError` from the decryptor by logging and skipping the update instead of crashing the pipeline so key
rotation can proceed without interrupting other accounts.

### EID curve lookup for the decryption path

The EID resolver registers `locked_curve_name` with `FOREIGN_READING_TRACKER.set_curve_provider` in `__post_init__` and
removes it with `clear_curve_provider` in `stop()`. This is a deliberate exception to "avoid module-global singletons":
the decryption path has no public route to `hass`, exactly as for the Nova cache provider above. Keep the lookup
read-only on the current locks, keep `stop()` unregistering it, and let `FOREIGN_READING_TRACKER.reset()` drop it so
tests stay isolated. Any failure of the lookup must fall back to `None`, which restores the behaviour without a lock.

Normalize FCM canonic IDs before validation (for example, compare `response_canonic_id.lower()` to
`canonic_device_id.lower()` and store the lowercase string on decrypted payloads) so tracker updates are not discarded due
to server-provided hex casing differences.

### Semantic-only responses and coarse fixes

Two situations look alike in the poll loop and must not be merged.

*Semantic-only responses* (no coordinates, but a `semantic_name`) preserve the previous coordinates and accuracy via
`should_preserve_previous_coordinates` and `carry_reused_accuracy`, and they do commit the new `last_seen`. This keeps map pins
stable while reflecting that the device recently reported. Because the reused value is indistinguishable from a fresh one
downstream, `count_accuracy_class` must run BEFORE this and before every other accuracy substitution (`_apply_semantic_mapping`,
the Google-Home filter on both the poll and the push path); its distribution answers "what do incoming fixes report", and a
response reporting no accuracy of its own does not belong in it. All **three** entry points count for themselves and set
`_accuracy_counted`; `update_device_cache` counts only when that marker is absent and pops it, so it never reaches entity state.
The marker is deliberately not derived from `_fusion_preapplied`: on the push path the accuracy is substituted in
`FcmReceiverHA._prepare_coordinator_payload`, i.e. before the coordinator is entered at all, so "was fused" and "was counted" are
not the same question. Order pinned by
`tests/test_cache_accuracy_gate.py::test_the_tally_runs_before_any_accuracy_substitution`.

Every site that counts claims first, through `claim_report_for_tally`, which counts a
report once and then recognises its retries. What makes a report a retry is the ring of
identities this coordinator has actually tallied - not the published row and not the
retained coarse fix. Both were surrogates: a semantic-only response commits its timestamp
after copying the previous coordinates and accuracy, so a cache row proves a timestamp was
seen, not that a bucket was counted for it, and the same report arriving later with its
real accuracy was suppressed. The ring is bounded (`_TALLY_MEMORY`) because two reports
that both fail to reach either cache can be delivered alternately and would otherwise
overwrite each other's claim; the bound is a number that can be raised, where "one slot"
was a shape that could not. Cost of that choice, stated: on the first start after this
change a report counted before it can be counted once more, since the ring starts empty
while the caches do not. It claims only what would actually be
tallied: a semantic-only response carries a timestamp but no usable accuracy, and a claim
recorded for it would later suppress the same report arriving with its accuracy through
another path - silencing a measurement that was never taken. The predicate is read from
the same helpers the tally uses, so the two cannot drift apart. That is four sites, not three: besides the
entry points, the `update_device_cache` fallback counts a device-list seed that nobody
upstream has counted, and it was found one review round after the others. The set is
therefore derived from the sources rather than listed here, by
`tests/test_cache_accuracy_gate.py::test_every_counting_site_claims_the_report_first`, so
a fifth site arrives red instead of arriving silently.

The claim is persisted inside the histogram record it protects: one cache key
(`integration_stats`), one write, with the claims under the reserved sub-key
`_tally_claims`. They are two halves of one fact, and two writes would have two failure
modes - a claim without its increment silences a measurement that was never recorded, an
increment without its claim counts one twice on the next delivery. The loader copies only
known counters into `stats`, so the sub-key cannot become a phantom counter. A missing
sub-key is the state before this existed and is not an error; an entry the loader cannot
read is dropped rather than half-trusted.

That load is scheduled rather than awaited, so it can land after a push has already
counted something. The live counter is not a newer total but the increments since the
read began, so the two are ADDED rather than one being chosen; and a restored ring is
merged in FRONT of the live one, because the ring keeps its tail and a live claim must
not be trimmed away by a full stored ring:
otherwise an increment would be discarded while its claim survived, which is the one
state the pair must never reach. A purge writes immediately rather than on the debounce,
because a reload or shutdown inside that window cancels the pending write without
flushing it.

Because the claim and the histogram are two halves of one fact, they also END together. The Reset Statistics
button calls `begin_new_stats_epoch()`, which zeroes the counters, clears the claims and
bumps the generation counter, so that by the time the debounced writer runs, every half is
reset. ONE call doing all three, not a rationale attached to two: an earlier version left
the zeroing at the caller and still called itself one call, which was safe only as long as
no `await` appeared between the two sites - an invariant nobody had written down. It
returns whether a usable `stats` mapping was found, so the caller can log that case the way
it did before; the epoch and the claims are reset either way, because a broken counter
mapping is no reason to let a discarded generation come back. Zeroing the counters alone would store a record that
says nothing was counted and at the same time refuses to count some of the reports that
would refill it: a delivery whose identity is still in a ring reads as a replay. The size
of that hole is bounded and worth stating so it is not over-diagnosed later - at most
`_TALLY_MEMORY` already-claimed re-deliveries per device, since a report with a new
identity was never suppressed.

What is NOT required is a source order against `_schedule_stats_persist()`. That call
cancels any pending writer and schedules a task whose first statement is a sleep of
`_stats_debounce_seconds` (5 s today), and `_async_save_stats` reads `self.stats` and
`_last_tallied_report_id` live at write time. `async_press` has no `await` between the two
calls at all, so the loop cannot interleave and swapping them persists a byte-identical
record. The invariant is about the state the WRITER sees, and it
is pinned that way, by
`tests/test_cache_accuracy_gate.py::test_the_reset_button_leaves_the_writer_nothing_to_carry_over`:
it drives the real button and then the real writer and reads the record handed to the
cache. Any future operation that empties the histogram carries the same obligation.

A reset starts a new epoch; it does not draw a wall-clock boundary. A report counted into
the previous histogram and delivered again afterwards is counted into the new one - which
is the point, because it is exactly the report the cleared claim was protecting.

The epoch is not decoration; it is what makes a reset survive the load. `_async_load_stats`
is created as a task during setup and can resume long after the button was pressed, and it
ADDS the stored counters onto the live ones and MERGES the stored claim rings back in.
Without a generation to compare against, a reset inside that window is undone in both
halves and the debounced write then makes the discarded generation durable again. So the
loader reads the epoch BEFORE its await and drops the whole record if it changed. Dropping
rather than partially merging is the only outcome that keeps the pair consistent: there is
nothing to merge a discarded generation into. Both directions are pinned -
`::test_a_load_that_predates_a_reset_is_discarded` and, as the counter-test that a guard
must not swallow the ordinary path, `::test_an_undisturbed_load_still_adds_and_merges`.

A PURGE inside the same window needs the opposite treatment, which is why the epoch cannot
carry it: a reset discards a whole generation, a purge removes one device from a generation
that stays valid. So `purge_device` remembers the id in `_purged_before_stats_load` until
the load finishes and `_restore_tally_claims` skips it. Remembered UNCONDITIONALLY, not
only when the in-memory pop found something: the claim may not have been loaded yet, which
is exactly the case the pop cannot see. The set is cleared in the load's `finally`, so a
failed read closes the window too, and from there on the purge's own pop is the whole
mechanism. Inside the window the durable half has to be corrected too - the pop finds
nothing there by definition, while the stored record still lists the device - but NOT by
writing on the spot. `_async_save_stats` serialises the WHOLE record from live state, and
live state is missing everything the load has not merged yet, so a write inside the window
would replace the persisted totals and every sibling ring with pre-load values. The
correction is therefore deferred to the load's `finally`, where live state finally carries
the merged record, and it holds even when the pop DID find a live claim, which a push can
create before the load resumes (`::test_a_live_claim_inside_the_window_still_defers_the_write`). Pinned by `::test_a_purge_during_the_load_survives_the_merge` (which also
asserts that a sibling device's ring is NOT dropped) and
`::test_a_purge_after_the_load_is_carried_by_the_pop_alone`.

That rule is not the purge's private business, and it no longer lives at the call site.
`_async_save_stats` reads the window itself: while `_stats_loaded` is False it records
`_save_after_stats_load` and returns without writing. Of its four callers only the
purge had learned the rule; the load's own `finally` is outside the window by
construction, but the debounced writer (reached from `increment_stat`, from
`_refresh_canonicless_drop_stats` and from the reset button) and the flush in
`async_shutdown` used to reach it with nothing to stop them, and either one
replaced the stored totals and every ring with pre-load values. A rule that one of its
callers knows is not a rule. `_stats_loaded` is read with a default of True, so an object
built without it writes as before - the opposite default would silence every such
writer instead, which is why the counter-case is pinned too.

Deferral needs somewhere to write later, and the unload is the one caller that has no
later: `async_unload_entry` closes the entry-scoped cache immediately after
`async_shutdown` returns, and a write arriving afterwards raises and is swallowed. So
the unload does not defer, it CLOSES the window: `async_shutdown` waits for the load
task - kept on `_stats_load_task` for that purpose, waited without cancelling and
bounded by `_STATS_LOAD_SHUTDOWN_WAIT_S` - and only then flushes, at which point live
state carries the merged record. If the bound is hit the flush defers as any other
writer would and the stored record simply stays as it was, which is the safe direction.
The whole probe sits inside a `try`, `done()` included, because an unload must not raise
and the wait is only an optimisation of WHEN the flush writes
(`::test_an_unusable_load_handle_does_not_break_the_unload`); the same holds for the
scheduling of the deferred write in the load's `finally`, which must not abort the
sound-UUID load that follows it
(`::test_a_load_that_cannot_schedule_its_deferred_write_still_finishes`).
Pinned by `::test_a_write_inside_the_load_window_leaves_the_stored_record_alone` and
`::test_the_deferred_write_reaches_the_store_after_the_merge`; the counter-cases that
keep the guard from swallowing the ordinary path are
`::test_a_write_after_the_load_still_writes` and
`::test_a_coordinator_without_the_load_marker_writes_as_before`. The unload arm is
pinned by `::test_an_unload_inside_the_load_window_writes_the_merged_record` (waits,
then writes the merged record) and `::test_an_unload_whose_load_never_finishes_leaves_the_record_alone`
(bound expires, defers, leaves the store untouched); that the wait has a handle to read
at all is pinned by `::test_the_constructor_hands_the_load_task_to_the_unload`, because
every other test installs the handle by hand and would stay green without it. The
reset-inside-the-window chain is pinned by
`::test_a_reset_inside_the_load_window_stays_durable`.

Two properties of the persisted claim identity are load-bearing. The identity of a report with no
timestamp is a **digest** of its position and radius, never the values themselves: this
record is durable, and a position in durable state is the one thing this feature is
careful not to keep. And the claim is dropped in `purge_device` along with the other
device-keyed caches, with a persist scheduled - otherwise a deleted device keeps an
entry indefinitely, and one re-added under the same id has its first matching
measurement suppressed by a claim from its previous life. That write is immediate rather
than debounced, but it is a task nobody awaits, so `async_shutdown` also writes the stats
record on the way out. It does so without asking whether a debounced task is pending, and
that independence is the whole point:
gating the write on a pending debounced task skipped exactly the case it exists for,
because the purge writes through a task `_stats_save_task` never holds. A condition that
cannot see the more important of the two writers is not a condition. Two things ride on
the write: the increments the debounce window was still coalescing, and the purge itself,
whose own task an unload can outrun. The failure would surface much later, when the id
came back. Pinned by
`tests/test_cache_accuracy_gate.py::test_shutdown_writes_the_pending_stats_instead_of_dropping_them`,
which uses a real pending task because a stub that only counts `cancel` calls stays green
with the flush deleted, and by `::test_shutdown_writes_even_when_no_debounced_task_is_pending`,
which is the one that discriminates the debounce-independent form from the gated one. The
flush does hold back on a second, unrelated axis - the stats load window - and rather than
letting that shorten it, `async_shutdown` waits the window out first; see the paragraph on
`_stats_loaded` above.

A retained coarse fix is read for publication through `get_fresh_coarse_fix`, never
through `get_coarse_fix`. Nothing removes a retained fix when time merely passes - the
store is pruned when a newer fix commits - so a rejection never followed by a better fix
stays in the store indefinitely. `get_coarse_fix` is the raw window that producers and
tests need; the freshness rule (same `stale_threshold`, negative age counts as corrupt)
lives in the reader. The main device tracker keeps its own check as a second line (the `_last_location` tracker reads no
coarse fix); the coarse-fix sensor relies on the accessor alone, because it never publishes the fix as a position. Identity is the report timestamp where there is one; a
payload with no parseable `last_seen` is keyed on its position and radius instead, because
such a report is rejected by the gate, retained nowhere and therefore delivered again on
every poll - counting it each time would make the persisted distribution measure retry
frequency rather than incoming fixes. What holds the claim is a bounded RING per device,
`cache.py::_TALLY_MEMORY` identities long (8 today), not a single slot: a single slot was
overwritten by the next unrecognised report, so two of them delivered alternately were
counted on every delivery. Two bounded and deliberate limits remain: a device that sees
more than `_TALLY_MEMORY` distinct unretained reports before one repeats loses the oldest
claim and counts that report again, and two stampless reports agreeing on position and
radius are indistinguishable by construction. The first limit is now a number one can
raise rather than a shape one could not. Pinned by
`tests/test_cache_accuracy_gate.py::test_a_stampless_report_is_counted_once_however_often_it_arrives`
and, for the ring itself, by `::test_the_ring_limit_is_the_same_number_on_both_sides` and
`::test_a_full_stored_ring_does_not_evict_the_claim_made_during_the_load`.

*Coarse fixes* are decided by the accuracy gate, `coordinator/cache.py::_accuracy_gate_rejects` (#216). It fires only on a
report that would replace the row rather than be averaged with it: in the clear-jump branch a report that misses the reference
fix as well (`guard_dist > radius_sum`), and one that overlaps only the reference fix but is not averaged by the fusion (see
below); where the fusion averages, it decides. It rejects only when all of these hold: the option is on, the incoming accuracy
is a real measurement, it is at least `ACCURACY_GATE_MIN_M` (an absolute floor, so a merely relative degradation is never enough),
it is at least `ACCURACY_GATE_RATIO` times worse than the cached one, and the cached fix is reliable and younger than
`stale_threshold`. There are **two** call sites and they must stay in step: the ordinary clear-jump branch, and the
trusted-anchor branch for a fix that does not overlap the anchor. The second one matters most - a trusted semantic anchor is the
best reference the integration has, so exempting it would exempt exactly the case the gate exists for. The placement rationale F3
that keeps the *speed* gate out of the trusted branch does not transfer: it rests on a semantic anchor having no kinematics, and
this gate compares radii, not motion.

On a rejection all three callers (poll loop, manual locate, `update_device_cache`) abort, so **the location row is not committed -
not even its new `last_seen`** (side effects already applied before the fusion, such as anchor metadata, do persist). That is
deliberate and load-bearing: the age of the cached row is the gate's release condition, so committing a fresh timestamp behind the
gate would keep the cached fix permanently fresh and the gate would never release. Do not "fix" an aging row that way. Boundary
pinned by `tests/test_cache_accuracy_gate.py::test_gate_stops_rejecting_once_the_cached_fix_goes_stale`.

**A refusal is not silence.** The refused fix is retained as side information and published live by the coarse-fix sensor
(unique_id suffix `_coarse_fix`); the main tracker holds its `coarse_*` attributes with the observation and takes a new coarse fix only with
the next observation, and the `_last_location` tracker carries none. So every one of the three callers has to notify the listeners
even when nothing was committed - and all three already
do, from a place far enough from the rejection that a reader looking only at the branch will miss it. The poll cycle calls
`async_update_listeners()` as the first statement of the `finally` that closes each tracker's turn (and publishes
`end_snapshot` at the end of the cycle); `async_locate_device` calls `async_update_listeners()`
from the outer `finally` that closes its whole body after the device lock is released, roughly 350 lines below the `return {}`
(it does not use `async_set_updated_data`, which would move the refresh tick); and the push fan-out reaches
`_notify_coordinator` because `_write_coordinator_payload` reports success whenever `update_device_cache` was callable, which it
was, refusal or not. In Home Assistant `async_set_updated_data` ends in `async_update_listeners`; every branch of the
tracker's `_handle_coordinator_update` ends in one `async_write_ha_state`, and the coarse-fix sensor writes on every update after
re-reading `get_fresh_coarse_fix`.

So do NOT add a notification next to the rejection: it would fire a second, identical entity update, and at a worse moment, since
the device is still in `_locate_inflight` there and the locate button would be written unavailable and available one statement
apart. What the distance does justify is a pin, and there was none: removing the `finally` line left every suite that drives a
locate green. `tests/test_coordinator_locate_basics.py::TestAsyncLocateDeviceGating::test_a_refused_fix_still_notifies_the_listeners`
now asserts the ORDER (notify, refuse, notify) rather than a count, because the entry-side notification cannot carry a coarse fix
that has not been fetched yet.

The release condition is the age of the *row*, not of the *measurement*, and two existing paths refresh that age while reusing the
previous coordinates: the semantic-only preserve above, and the trusted-anchor snap-back (`status = "Stationary (at Anchor)"`,
which only happens on an overlap). While either keeps firing, the gate keeps rejecting. That is intended rather than the
predecessor's failure mode: in both cases the cached position is a trusted or genuinely measured one that the integration has
decided to hold, so a fix an order of magnitude coarser must not displace it. The predecessor (`min_accuracy_threshold`, removed
upstream in September 2025) froze trackers for the opposite reason - it discarded on the incoming radius alone, with no cached
reference at all. Both refresh paths stop as soon as the device really leaves, because neither fires without an overlap; the
anchor then ages out and the coarse fix wins.
That sentence describes a row without a reference fix. After an overlap fusion the gate reads the reference fix instead (FUSION-INV-15): its radius is unaged, and it stops applying
once the measurement itself is older than `stale_threshold` or the row lies more than `FUSION_REFERENCE_RELEASE_K` of its radii plus `FUSION_MAX_SHIFT_M` away (FUSION-INV-17);
it applies again once the row returns within that distance, and a chain of fusions no longer keeps an old fix alive past `stale_threshold`.

The drop path taken when `_normalize_coords` fails (no usable coordinate pair and nothing cached to preserve) strips
`_report_hint` before returning; mirror that hint-stripping step in any new helpers that short-circuit low-quality updates so
internal metadata never leaks into entity state.

**Duplicate reports are not fused again.** The fusion averages an incoming fix with the cached position, and the cached
position already contains the report that was last committed. The same report delivered again (the next poll returns it
unchanged, a manual locate gets it once more, the push channel brings what a poll already brought) would be averaged in a
second time and move the published position towards the raw fix without a new location, each step a new state write that
`person` reads as a fresh tracker. `coordinator/cache.py::_fusion_report_identity` is the SSOT of what makes two deliveries the
same report: the normalised `last_seen`, the raw latitude and longitude, the accuracy if it is valid, whether that accuracy is only the fallback estimate and whether the
report arrives as a trusted anchor (a semantic mapping writes the configured geometry, so an ordinary stampless report can match it), as an 8-byte digest. It
is not `_tally_identity`, which keys on the timestamp alone and would merge two different reports of one second. The identity is
formed at the entry of `_fuse_and_gate` (the fusion body, which `_apply_weighted_location_fusion` calls before the outlier hold), before any branch rewrites the coordinates, travels as the transient
marker `_fusion_report_id` (popped in `update_device_cache` before sanitize, stripped by prefix in the fallbacks) and is booked
into a per-device ring of `_FUSED_REPORT_MEMORY` identities only AFTER the row is committed - for every committed row, fused or
taken over as a clear jump, and only when it is not in the ring yet, so the repeats of one report cannot evict another report of
the same second. A delivery whose identity is in the ring keeps the cached geometry (`_DUPLICATE_GEOMETRY_KEYS`), returns `True`
and commits the rest of the report (battery, height, metadata), except that against a trusted anchor it keeps the anchor's
height as the snap-back did; it sets no `_fused_applied`, so `fused_updates` does not count it.
The check sits before the trusted and gate branches, because a remembered report has passed them already, and a report the gate
rejects is never committed, so it is never remembered and stays rejected on every repeat. Shared devices remember the identity
of the row they adopt in `_propagate_location_to_shared_devices`; `purge_device` forgets the ring,
and so does `prime_device_location_cache` when it replaces the geometry (a restored state can overwrite a row committed by
the first refresh after a restart; the remembered reports are then no longer contained in it). A clear jump or a trusted
takeover replaces the geometry with a newer report but keeps the ring: an older report in it is then refused instead of being
used again, so a repeat of a report without a timestamp cannot pull the position back to where it was before the jump, as long
as that report is still among the last `_FUSED_REPORT_MEMORY` remembered ones and no restart or priming came in between (priming
forgets the ring because a restored state can be older than the reports in it). The functions that write `_device_location_data`
or a row taken out of it, in the forms `tests/test_cache_fusion_duplicate_paths.py::test_every_cache_row_writer_handles_the_fused_report_ring`
detects, are listed with what they do to the ring in `_ROW_WRITERS` there; a new writer is added with its reason. Its docstring
lists the forms measured as undetected; that list is not exhaustive, so a writer in another form is still a review question. The ring is not persisted:
after a restart the first repeat of a report is fused once per device, then the rule holds again. Pinned by
`tests/test_coordinator_significance.py` (the `same_report`, `two_reports`, `repeated_report`, `same_position`, `new_accuracy`,
`gate_rejected` and `duplicate_*` cases), `tests/test_cache_fusion_duplicate_paths.py` (the three real entry points, a clear jump,
a trusted takeover, markers, purge, priming, shared devices) and `tests/test_device_tracker_tick_writes.py::test_redelivered_report_is_reported_not_changed`
(the repeat is a `state_reported`, not a `state_changed`, through the real state machine).

**Overlap fusion ages the cached radius.** Inverse-square weighting assumes that both fixes describe the same moment; the
cached one does not. `coordinator/cache.py::_aged_fusion` therefore grows the cached radius by `FUSION_AGING_SPEED_MPS` per second
of the gap between the two `last_seen` stamps (normalised to whole seconds by `_normalize_epoch_seconds`; a negative gap counts as
0, a missing stamp on either side means no aging): `sigma_aged = sigma_cached + FUSION_AGING_SPEED_MPS * max(0, dt)`. The weights
are `1/sigma_aged**2` and `1/sigma_new**2`; the input with the smaller radius after aging dominates, the incoming report on a tie.
The fused point lies on the segment from the dominant input towards the weighted mean, at most `FUSION_MAX_SHIFT_M` from the
dominant input (the caller rescales once along the haversine distance, so the bound holds beyond first order). The published
radius is `max(fused, min(sigma_aged, sigma_new), MIN_FUSED_ACCURACY_M)`, so after a long silence the tracker shows the new
report with its own radius instead of the old, precise place. `FUSION_AGING_SPEED_MPS`, `FUSION_MAX_SHIFT_M` and
`FUSION_REFERENCE_RELEASE_K` are module constants read at call time, not options: a tracker can carry anything, one value has to
fit all of them, and an aging speed of 0 would bring back the stale-average bug. Guardrails, each pinned by a test:
`FUSION_AGING_SPEED_MPS` above about 0.32 m/s (school run: 15 minutes after a precise fix at home the shown point lies more than
the 32 m of `zone.home` away) and at most 2.30 m/s (an 11 m fix a minute old still carries at least 1 % of the weight against a 15 m report, so close
reports of a resting tracker are still smoothed; the margin is that geometry, not every pair of radii); `FUSION_MAX_SHIFT_M` in (0, 15]. The honesty bound: the published radius is never
smaller than `min_i(sigma_i + FUSION_AGING_SPEED_MPS * (t_new - t_i))` over the reports of a sequence, in whole seconds. A side
without a real radius never takes the place of a measurement: a report without one (missing, or the error code 0.0) that
dominates the aged fix passes unaveraged and is marked estimated downstream, and a measured report against a row marked
`accuracy_estimated` passes unaveraged with `accuracy_estimated` set to `False`. Where the aged fix still dominates, a report
without a radius is averaged with the fallback radius and so moves the point at most `FUSION_MAX_SHIFT_M`; a cached row with an
invalid radius but without the flag is averaged as before this rule.

The protective checks do not judge against the aged row. The outlier hold and the accuracy gate (#216) compare a new report
against the measurement behind the row (`_reference_view`): position, raw radius and `last_seen` of the best raw fix; the
entry into the clear-jump branch takes only its raw radius (`radius_sum`), while the distance there (`dist`), the speed gate's
time base and the reliability of the predecessor stay those of the row. The accuracy gate then measures in the frame of the fix
alone: radius `radius_sum` against `guard_dist`, the distance to the fix position, and its log line shows that distance. A report
that misses the row frame but overlaps the fix (a fusion moved the row away from it) is no displacement of the fix. Once the speed
gate has passed or skipped it, it is fused only where the fusion really averages it: it reaches the aged row circle,
`dist <= _aged_radius(row radius, gap) + new radius`, because the fusion weighs against exactly that circle, and none of the
fusion's unaveraged exits applies (`_fusion_case`, the one statement of them that the fusion shares: unconfirmed row, no weight,
estimated row against a measured report, a dominating report without a radius). Both marks of an accepted jump are then dropped,
because no jump was accepted: the return anchor the speed gate marked and the supersede mark of an own clear jump, which would
otherwise clear the anchor of the earlier jump (F-2 on #1531). Any other such report displaces the row: like an accepted jump it
first meets the accuracy gate against the reference fix (row distance in the log line) and, if it passes, is taken unaveraged,
both marks included, so a fusion that moved the row cannot hold it far from the tracker (F-1 on #1531) and a coarse report cannot
replace the reference fix unchecked, not past an unconfirmed row either. Past an estimated row it can: there the row judges
(FUSION-INV-22). Such a report without a radius of its own
leaves the reference fix alone, as the fusion would (FUSION-INV-16); a radiusless jump that misses the reference fix as well clears
it, as before. The other direction (the row moved towards the report, the fix lies
further away) stays an overlap of the row and is fused, because the row frame decides the entry. The fix is kept per device in `_device_reference_fix` (RAM only, set after the commit by
`_advance_reference_fix`; a reliable unaveraged row replaces it and any other clears it, an averaged row keeps the better raw
fix, a repeat, a pass-through without a radius that overlaps the fix, or a report whose geometry the merge discards (FUSION-INV-20) leaves it alone, and so does a row that carries older geometry under a new stamp (FUSION-INV-21); the FIX #155 shortcut and a radiusless
jump beyond the fix follow the general rule). Without one the row judges, as before, by the age of its geometry (`position_seen`, FUSION-INV-21): after a restart, on the first fix, once the fix is older than
`stale_threshold`, for a trusted row (which clears it), behind an estimated row (FUSION-INV-22), after `prime_device_location_cache`, after `purge_device` and after a dropped push for an id the account does not know (`_forget_device_positions`). Shared
devices that adopt a row adopt its reference fix (`_copy_reference_fix`). Release (`_reference_released`): while the published
row lies more than `FUSION_REFERENCE_RELEASE_K` times the raw radius of the fix plus `FUSION_MAX_SHIFT_M` away from it, the row
judges, because the aged fusion has followed the tracker away and judging against the old fix would hold back the very reports it
followed. 8 sits in the window measured for it (about 5 to 23.4): a teleport after a coarse fusion is
still judged against the precise fix below it, the school run lets go above it. Released is not
discarded: the fix rests and judges again once the row returns within that distance, while it is younger than `stale_threshold`.
The oracle `tests/helpers/fusion_oracle.py` carries its own floor of 5.0 m next to `MIN_FUSED_ACCURACY_M`. Invariants, each named
in the docstring of its tests (`tests/test_fusion_invariant_contract.py` compares both sets):
- `FUSION-INV-1`: after a long silence the shown position is the new report, at most `FUSION_MAX_SHIFT_M` from it (`tests/test_cache_fusion_aging.py`).
- `FUSION-INV-2`: a chain of coarse reports within `stale_threshold` never shows the error signature of a precise old place (`tests/test_cache_fusion_aging.py`).
- `FUSION-INV-3`: the honesty bound holds over report sequences (`tests/test_cache_fusion_aging.py`).
- `FUSION-INV-4`: every fusion step lies at most `FUSION_MAX_SHIFT_M` from the dominant input (`tests/test_cache_fusion_aging.py`).
- `FUSION-INV-5`: close reports of a resting tracker are still smoothed (`tests/test_cache_fusion_aging.py`).
- `FUSION-INV-6`: a longer gap never moves the point back towards the old one (`tests/test_cache_fusion_aging.py`).
- `FUSION-INV-7`: a day-old fix has practically no weight (`tests/test_cache_fusion_aging.py`).
- `FUSION-INV-8`: `FUSION_AGING_SPEED_MPS` and `FUSION_MAX_SHIFT_M` are single module constants, no option (`tests/test_cache_fusion_aging.py`).
- `FUSION-INV-9`: guardrail of `FUSION_AGING_SPEED_MPS` (school run below, smoothing above) (`tests/test_cache_fusion_aging.py`).
- `FUSION-INV-10`: guardrail of `FUSION_MAX_SHIFT_M`, in (0, 15] (`tests/test_cache_fusion_aging.py`).
- `FUSION-INV-11`: a row published unconfirmed is never averaged with, and the outlier hold judges the fused row (`tests/test_cache_fusion_aging.py`, `tests/test_cache_fusion_reference.py`, `tests/test_cache_outlier_hold.py`).
- `FUSION-INV-12`: a coarse fix overlapping the row frame is never refused by #216, and one overlapping only the reference fix is not refused where the fusion averages it (`tests/test_cache_fusion_aging.py`, `tests/test_cache_accuracy_gate.py`, `tests/test_cache_fusion_reference.py`).
- `FUSION-INV-13`: a report already in the cache is fused once, aged or not (`tests/test_cache_fusion_duplicate_paths.py`).
- `FUSION-INV-14`: edge cases: older report, missing stamp, error-code radius, overflowing radius, trusted anchor (`tests/test_cache_fusion_aging.py`, `tests/test_cache_update_branches.py`).
- `FUSION-INV-15`: hold, #216 and the speed gate's overlap test judge against the unaged reference fix; apart from the deliberately mixed entry into the clear-jump branch, each check measures in one frame; a report that misses the row frame and overlaps the reference fix is fused only where the fusion averages it, and is otherwise a displacement (accuracy gate, both jump marks) (`tests/test_cache_fusion_reference.py`).
- `FUSION-INV-16`: a dominating report without a real radius, and a measured report against an estimated row, pass unaveraged; a report without a radius of its own leaves the reference fix alone, in the fusion and where it overlaps the reference fix but takes the clear-jump path, as long as that fix is fresh; an expired one gives way (FUSION-INV-15) (`tests/test_cache_fusion_aging.py`, `tests/test_cache_fusion_duplicate_paths.py`, `tests/test_cache_fusion_reference.py`).
- `FUSION-INV-17`: the reference fix does not judge while the row lies more than `FUSION_REFERENCE_RELEASE_K` raw radii plus `FUSION_MAX_SHIFT_M` from it, and judges again once the row returns (`tests/test_cache_fusion_reference.py`).
- `FUSION-INV-18`: the FIX #155 shortcut, which takes a report over unaveraged before the speed gate, fires only for two radii nobody measured: a side counts as fallback when its raw radius is missing, not finite or the error code, or its producer flagged it `accuracy_estimated`, never by the value `DEFAULT_ACCURACY_FALLBACK_M`; a measured 200 m radius, also one an aged fusion publishes, keeps the speed gate (`tests/test_cache_accuracy_estimated.py`, `tests/test_cache_fusion_reference.py`).
- `FUSION-INV-19`: an update without a complete finite position of its own (semantic or metadata only, with or without a radius) is no measurement: the reference fix is neither replaced by the merged row nor cleared, so the accuracy gate still judges the next report against it (unless the row shows an estimate, FUSION-INV-22). A single coordinate, `NaN`, infinity or a value out of range is no position: `update_device_cache` drops the pair together with its radius, height and type (`_drop_incomplete_position`, counted as `invalid_coords`), and the semantic-only preserve of the poll and of the manual locate assigns both cached coordinates, so half a position does not mix with the cached other half. The kept position keeps its own radius and `accuracy_estimated`, also where the update names a radius (`merge_cache_row`, `carry_reused_accuracy`): neither the fallback nor the radius of a place measures it. A row without any radius takes the one of the update (`tests/test_cache_fusion_reference.py`, `tests/test_cache_reference_reused_position.py`, `tests/test_cache_incomplete_position.py`).
- `FUSION-INV-20`: the reference fix moves only on a report whose position the merge adopts; a report the merge discards (same stamp and a higher-ranked row, or, for a report without a stamp of its own, a shift below the significance threshold), fused or taken over unaveraged, leaves the reference fix as it was (`tests/test_cache_fusion_reference.py`).
- `FUSION-INV-21`: a committed row that carries older geometry under a new stamp is no measurement: a place-only poll or locate answer into which the entry path copied the cached position (`carry_reused_accuracy` marks it with `POSITION_REUSED_KEY`, the fusion consumes the marker), and an update without a position of its own (FUSION-INV-19). The row keeps the stamp of the measurement behind its geometry in `position_seen` (`POSITION_SEEN_KEY`, read through `geometry_seen`): set by `carry_reused_accuracy` and by `merge_cache_row` where it fills in the existing coordinates, kept with a kept row (`LOCATION_FIELDS`), dropped where it equals `last_seen`, and published and restored with the row (`_as_ha_attributes`, the tracker restore), so a restart keeps it; `prime_device_location_cache` drops it for a position of its own. Every check that judges the geometry reads that age, not `last_seen`: the accuracy gate, the outlier hold, `_reference_view`, the freshness of the reference fix and of a stand-in (`_fix_of` dates a fix by it), and the aged radius (`_seen_gap_s`). Deliberate exceptions keep `last_seen`: the speed gate, which divides the distance by the time between the row's `last_seen` and the report's (after a place-only answer that span is short, so a real far report can be refused; a known limit, not a guarantee), and the staleness of the published state (the tracker's stale check and the status sensor), which ask when the tracker last answered at all. A copied or missing position is never held by the outlier hold and resolves no pending hold; a pending hold knows a copy by the marker, not by its coordinates: a report at the very point of the predecessor still resolves it when its stamp is later than that measurement, and is the predecessor delivered again when it is not; at any other point a report whose stamp is not later than the measurement the row shows resolves nothing either, because behind an averaged row a repeat after a restart is recognised only by it. The reference fix keeps its position, radius and stamp; with none held, a previous row that is a non-trusted reference candidate is stored as it is, and it judges only while its measurement is fresh. Every statement block that copies a cached coordinate calls the helper (`tests/test_cache_reference_reused_position.py`, `tests/test_cache_outlier_hold.py`, `tests/test_reused_position_sites_guard.py`).
- `FUSION-INV-22`: while the row shows an estimated position (a report without a radius of its own that replaced the measured one), the reference fix does not judge: `_reference_view` returns the row, so neither the accuracy gate nor the outlier hold refuses a measured report in favour of a position nobody measured. The measured report is published and becomes the reference fix. Accepted consequence: a coarse report that the replaced fix would have refused is published there, and a later, coarser one is judged only against it (`tests/test_cache_fusion_reference.py`, `tests/test_cache_incomplete_position.py`).
- `FUSION-INV-23`: `location_type` belongs to a position. Where a report is merged into an existing row, the merged row takes the label from the row whose position it carries, from either one when both carry it, and has none when neither matches or the merged row has no position (`settle_location_type`, called by `merge_cache_row` and `prime_device_location_cache`; a first row is stored as it arrives). A measurement that moves the row off a trusted anchor is therefore no anchor, and a place report whose position is discarded does not label a kept fix at another point (`tests/test_cache_location_type_provenance.py`).

**Outlier hold.** A single crowd-sourced report that every gate of the fusion has accepted can still be held instead of published:
`coordinator/cache.py::_outlier_hold_intercepts` holds it when `coordinator/helpers/geo.py::outlier_hold_criteria_met` is met
(coarser than `OUTLIER_HOLD_MIN_ACCURACY_M`, much less accurate than the reliable, fresh predecessor, at most
`OUTLIER_HOLD_MAX_DISTANCE_FACTOR` radii away) and the row the fusion would publish takes the tracker out of the zone the
predecessor is in. That row, not the raw report, is judged: where the circles overlap, the weighting can keep a coarse report
inside the zone, and holding it then would publish an exit at the timeout that the fusion never made. The raw report must
also be out of the zone by its own radius, because the timeout publishes it: a narrower fused radius alone would hold a report
that, released, still lies inside and is marked unconfirmed without any exit. The device's own reports, trusted rows and
substituted radii are never held. The next report of the device with a position of its own (not a copied one, and not one stamped no later than the
measurement the row shows, FUSION-INV-21) resolves the hold after it has committed (`_settle_outlier_hold`): outside the zone as well confirms the departure, back inside discards the held report,
again judged by the row that report publishes.
The predecessor it is judged against is the reference fix, not the aged row (FUSION-INV-15), while the row lies near it
(FUSION-INV-17: the fix rests while the row is more than `FUSION_REFERENCE_RELEASE_K` of its radii plus `FUSION_MAX_SHIFT_M` away and judges again once it returns);
after a long gap the published row itself lies close to the raw report, because the fusion ages the cached radius (FUSION-INV-11).
Without a further report, `_release_due_outlier_holds` (first step of every tick in `polling.py`) publishes the held report as it arrived after
`OUTLIER_HOLD_TIMEOUT_S`, unfused and marked unconfirmed, so the next overlapping report is not averaged with it. Shared devices
that adopt such a row in `_propagate_location_to_shared_devices` take over the source's note through `_mirror_unconfirmed_note`
(the timeout is counted once, on the source). The counters `outlier_holds`, `outlier_hold_confirms`, `outlier_hold_discards` and
`outlier_hold_timeouts` add up within one run only: the counters are persisted, `_device_outlier_hold` is not. Lifecycle: the store
starts empty in `GoogleFindMyCoordinator.__init__` and is never saved, so a restart or reload drops a held report without
publishing it; `purge_device` and `prime_device_location_cache` drop the device's entry as well, and none of these drops counts as
a discard. The option `outlier_hold_enabled` (default on) is read live by `_outlier_hold_enabled` and only stops new holds. A
change in the settings step asks for a reload through `_schedule_claimed_reload`, so turning it off (or changing any other setting)
drops a held report once the reload runs, and a reload another owner has already scheduled normally drops it as well. Where no
reload runs at all (the core has no usable lever, scheduling it raises, the entry is in a state that is not reloaded, or a reload
latch was left set), and where a scheduled reload still ends without reloading (`_schedule_claimed_reload` does not follow the
reload it scheduled; Home Assistant's `async_unload` can raise `OperationNotAllowed` for the entry's state by the time it runs), a
pending hold is resolved or released as usual. The
functions allowed to name the store are pinned in `_HOLD_STORE_INVENTORY` of `tests/test_cache_outlier_hold.py`; a new one is
added there with its reason.

**Zone snapping.** `zone_snap.py` moves the *published* point of a tracker into its active zone when Home Assistant assigns it to a
zone by tolerance while the point lies in no circle of a zone that is not passive. It is display only: `_zone_snapped_position` in
`device_tracker.py` is the one caller, and the cache, the fusion and every gate keep the measured position
(`test_cache_rows_are_identical_with_snapping_on_and_off`, `test_restart_differential_matches_with_option_on_and_off`).
A moved point keeps the active zone **and** the whole set of touched zones, passive ones included, lies within the accuracy of the
measurement, and is published with the measured accuracy; otherwise the measured point is published
(`test_moved_point_keeps_the_active_zone_and_every_membership`, `test_shift_never_exceeds_the_accuracy`). An anchor that points
to a refused place is set aside once, then the zone point nearest to the measurement is tried (`test_anchor_that_pulls_into_another_zone_is_set_aside`). `zone_membership` asks
Home Assistant and holds no rule of its own, in parity with `_zone_verdict` in `coordinator/cache.py`
(`test_membership_matches_the_cache_zone_verdict`). Three rules guard the anchor, the point shown last:

- Origin before value: an estimated radius, a user-assigned place and the Google Home filter's row are never moved and end the anchor.
  They are recognised by their source (`is_reliable_fix`, `is_assigned_position`), never by the number 200 or by `location_type`,
  which does not survive a restart. A row without a whole position leaves the anchor alone.
- The anchor is as old as its measurement: it carries `geometry_seen(row)`, never `last_seen`, and stops pulling past the stale
  threshold (`test_a_copied_position_does_not_renew_the_anchor`).
- Only what was shown moves the anchor: an unavailable entity computes but remembers nothing. The anchor lives in memory only.

Whoever reads a published position back as a location uses `recorded_position` (`coordinator/helpers/geo.py`), which returns one
whole pair from one source and the measured one first. Its readers are the tracker's restore, the history and the current-state
fallback in `coordinator/main.py`, and `location_recorder.py`. The map view shows published points on purpose. Reading `latitude`
from a tracker state anywhere else would let a moved point into the cache. The `plus_code` attribute stays the code of the
measurement, equal to the Plus Code sensor, so it can name another place than the moved point next to it. Where the fusion
invariants above say "shown position", they mean the cached row, before snapping.

### Authentication failure propagation

When a location decrypt/FCM callback encounters `SpotApiEmptyResponseError`, store the exception on the callback context and
re-raise it after the waiter resumes so the coordinator can translate it into `ConfigEntryAuthFailed`. This keeps invalid
sessions flowing into Home Assistant's reauthentication UI instead of being swallowed in background threads.

Classify an auth rejection by the HTTP **status**, never by the exception type. `NovaAuthError` is raised for every
non-retryable 4xx (`nova_request.py` raises it for 400, 404, 405, 409, 422 as well; `HTTP_RETRY_ELIGIBLE` holds no 4xx
besides 408 and 429), so a type check reads "device not found" as "your sign-in expired". A 401 that survived the full refresh
sequence arrives flagged `is_permanent=True`. The phone path caps the resends (`max_auth_resends=PHONE_MAX_AUTH_RESENDS`)
and its 401 arrives WITHOUT the flag, because the cap ended the attempt, not a refresh shown to fail; so a handler sees
two plain credential rejections, 403 and the capped 401, and must read both by status, never by `is_permanent` alone.
`nova_request.is_credential_rejection` is the shared predicate: permanent first, then 401/403, an unreadable status keeps
the conservative verdict, everything else is a server-side rejection. `api._classify_nova_auth_error` is its sound-path
adapter and must not re-derive the status test -- a second copy is how the handlers drifted apart in the first place.
Extent today, stated so it is not mistaken for coverage: six call sites in four files read it (`api.py` three times,
`coordinator/polling.py`, `coordinator/locate.py`, `location_request.py`), and they serve seven handlers, because the two
sound handlers share the `_classify_nova_auth_error` adapter. In order: the two sound handlers via
`_classify_nova_auth_error`; the device-list handler (`api.py`, `except NovaAuthError` before `NovaProtobufDecodeError`),
which now raises `UpdateFailed` for a non-credential rejection; the location handler, which passes the error on to its
callers instead of returning `{}` -- and which, unlike the device-list handler, also passes on a plain
NON-permanent credential rejection (a 403) rather than converting it to `ConfigEntryAuthFailed`, because
`polling.py` counts consecutive transient auth failures and escalates at its own threshold instead of
prompting on the first one; only a PERMANENT auth failure (or an HTTP 401/403 `NovaHTTPError`) converts
there. Both cases therefore leave that handler as `NovaAuthError`, which is precisely why a caller must ask
the predicate and not the type; `coordinator/polling.py`, whose `except NovaAuthError` branch leaves the
transient-auth counter alone in both directions AND does not record the rejection as the cycle's `last_exception`;
and `coordinator/locate.py`, whose branch does not flip the account-wide auth state. `location_request.py` names the status in its log records instead of calling every 4xx an
authentication error, but still only re-raises -- it does not classify.
Why the location handler raises rather than returning `{}`, since the empty return looks like the gentler option. The
original reason no longer holds and is kept here as history: both callers used to treat ANY non-raising return as
positive proof that the credentials work, running their "Success path" reset BEFORE the `if not location` guard, so an
empty return for a rejected device would have RESET the transient-auth counter and cleared the auth state -- and
permanently, because a 5xx clears up while a device deleted from the account does not. That reset now sits BEHIND the
empty guard on both paths (`PLAN_GFMY_AUTH_RESET_POSITIVE_PROOF`), so raising is no longer the thing that keeps a
rejection out of it. Raising is still right, for the reason that outlives the defect: a client rejection is a failure
and belongs in failure handling. An empty dict would flatten it into the shape of a healthy idle tag -- no
`cycle_failed`, no `failed` in `last_poll_result`, nothing for the post-loop guard to count -- and no caller can tell
those two apart from the outside, which is why the outcome has to cross the boundary as an exception and not as an
empty collection.
Why the poll branch records the rejection without failing the coordinator UPDATE (it does fail the cycle): in the
cycle's `finally` block `cycle_failed` and `last_exception` drive two different things. `cycle_failed` only writes
the `last_poll_result` diagnostic attribute that `binary_sensor.py` exposes; `last_exception` drives
`async_set_update_error`, and `GoogleFindMyEntity.available` follows the coordinator's `last_update_success`.
Recording a per-device client rejection as `last_exception` therefore marked EVERY tracker entity unavailable, and
because a tracker deleted from the account never recovers the way a 5xx does, the outage repeated on every poll for
as long as that tracker stayed in the cached device list -- trading a spurious re-auth prompt for a permanent
availability outage. The branch keeps `cycle_failed` and leaves `last_exception` to the failures that are actually
about the account. It is the ONLY branch in that loop which sets one without the other, and that is deliberate, not
an oversight: every other branch there reports a condition that says something about the account, this one does not.
(The `OwnerKeyLookupTransientError` branch is close in spirit -- also an ordinary per-device skip -- but sets
neither flag, so it is not the same shape.) A side effect worth naming: while the client branch held the
`last_exception` slot, a rejected tracker polled BEFORE a genuinely expired one made the coordinator report the
harmless 404 and hide the 401.
The CREDENTIAL rejection branch is the other half of that split and does set both, because a rejected credential does
say something about the account. It is withdrawn again, once and only where the cycle already has proof to the
contrary: the mixed-cycle branch after the loop drops `last_exception` when a sibling answered WITH content, which is
the same proof that branch accepts for the counter. Accepting content as proof for the streak and rejecting it for
availability would be two verdicts out of one cycle, and the second one took every tracker offline next to the device
that had just answered. `cycle_failed` is deliberately kept, so `last_poll_result` still says the cycle did not poll
every device. The withdrawal is bound to the IDENTITY of that cycle's rejection: a timeout or a stale owner key that
reached the slot first stays, because one device answering refutes neither. (An account-wide decrypt failure cannot
reach the slot before the withdrawal at all: `_finalize_cycle_decrypt_state` runs AFTER it and fills whatever the
withdrawal left empty. It does not have to defend its place.)
That is only half the rule, and the other half lives in the failure branches: `last_exception` is a first-come slot,
so a rejection booked FIRST would make a later timeout drop its own report -- and the withdrawal would then empty the
slot. The coordinator update then reports SUCCESS and every tracker stays available, although `last_poll_result` says
failed and a device never answered at all.
Overwriting the rejection instead would be wrong the other way round, because whether the withdrawal fires is only
known AFTER the loop (`cycle_content_proofs`), and in a cycle without content the rejection is the more specific
diagnosis and the cause of the running escalation. So a rejection holds the slot only PROVISIONALLY and the timeout,
stale-owner-key and generic branches put their own report in a SECOND slot (`independent_error`); the withdrawal HANDS
THE PLACE OVER instead of emptying it. The rejection's own slot deliberately carries none of this, because a rejection
must not displace anything. Do NOT collapse this back to "first failure wins", and do NOT turn the second slot into a
plain overwrite: the two halves are one rule seen from both ends.
Pinned by `test_the_reauth_verdict_does_not_depend_on_device_order`,
`test_content_withdraws_only_the_rejection_not_a_timeout` (timeout first),
`test_a_later_failure_survives_the_rejection_it_had_to_queue_behind` (rejection first, over all
three slots), `test_without_content_the_rejection_keeps_the_report_it_booked` (no withdrawal, so the
rejection stays) and `test_only_the_provisional_rejection_gives_way_not_an_earlier_diagnosis`.
The all-rejected case is handled after the loop, not in the branch: whether a rejection is per-device or
account-wide is only knowable once every device has been tried, the same reasoning by which
`_finalize_cycle_decrypt_state` defers the decrypt verdict. A wake-up asks only the trackers due then, often one, so
"every device" is not the cycle: `_book_latest_poll_verdicts` books the latest answer of each asked tracker
(`rejected`, `not_accepted`, `decrypted`; any other outcome removes the entry) and judges every tracker that may be
asked automatically (the stored candidates still switched on and not ignored, plus the ones this cycle asked). If
the cycle refused at least one tracker and every eligible tracker, not only the ones this cycle asked, was refused at
its latest request, with none of them unaccepted, every device was refused, which is account-wide on the rejections' own terms, and the cycle surfaces an
`UpdateFailed`. One refused tracker among healthy siblings that were not due stays a per-device skip
(`tests/test_poll_account_verdict_across_wakeups.py`); a tracker that has not answered yet has no entry, so the
verdict waits for it. A tracker switched off, even mid-cycle, leaves the judged set, so it can neither hide the
verdict nor hold it up (`test_switched_off_mid_cycle_does_not_hide_the_cycle_verdict`). Both guards require the cycle
itself to have refused one: when every tracker is switched off mid-cycle, nothing surfaces. The decrypt verdict reads
the same booking: a sibling whose latest request decrypted refutes the device-local own-report failure as it did in
the same cycle (`sibling_decrypted`), and nothing else. The price is latency, named rather than discovered: the
booked answers have no age limit, so a genuine account-wide outage surfaces only once every eligible tracker has been
asked again, up to one tracker interval later (at most `TRACKER_POLL_INTERVAL_MAX_S`), and a sibling's old
`decrypted` keeps refuting a device-local own-report failure until that sibling is asked again. Manual locates book
nothing. Do NOT
replace that check with "the device list would have caught it one layer up": `async_get_basic_device_list` is a
different RPC (`nbe_list_devices`) from the per-device location request, and it runs on its own clock:
`DEVICE_LIST_POLL_INTERVAL` is a fixed 300s (`const.py`), checked on the coordinator tick, while the location poll
interval of each tracker is set between `TRACKER_POLL_INTERVAL_MIN_S` (300 s) and `TRACKER_POLL_INTERVAL_MAX_S`
(86400 s), default `DEFAULT_LOCATION_POLL_INTERVAL` (7200 s). A cycle starts at the wake-up of a due tracker, not on
the list's clock, so most cycles reuse the cached list. Either way the first reason stands on its own. That claim was written here once and
was wrong.
Read the check for exactly what it tests, and no more. It does NOT say that a cycle failing the guard had a sibling
success. It is one of TWO post-loop guards, and the other one is what closed the gap this paragraph used to describe as
open. `cycle_unaccepted_devices` counts the devices whose locate request was never accepted, and the not-accepted guard
(every tracker refused at its latest request, at least one of them unaccepted) surfaces the state in which no device's
latest request got through. The two are kept apart so the reported message names the condition: a deleted tracker is a configuration
change, a cycle in which no request was accepted is an outage.
That difference is NOT flow position, and writing it that way would be measurably wrong. `location_request.py`
re-raises the non-credential 4xx from the same `try` that produces the 5xx and the 429, all of them BEFORE the
`Location request accepted` line, so neither kind reached the accept point. The difference is what the outcome
says: a rejection carries the SERVER'S answer ABOUT THAT DEVICE -- it was asked, and it answered -- while a
non-accepted request carries no answer FROM THE SERVER about that device. (That is not the forbidden "about the
device versus not about the device" compression below: it is about who spoke, not about whom the failure concerns.)
Say it that way and nothing more.
Three compressions are wrong and all three have been written here before. NOT "the question never arrived": for the
429 and the 5xx it did arrive and the server did answer, only about ITSELF -- one refusing to serve, the other
reporting its own failure -- while `no_fcm_token` and the failed registration never left this integration. What the
seven stages share is the ACCEPT POINT, not the wire: none of them got past `Location request accepted`, which is why
the class is named for acceptance and not for delivery. Writing it as "never reached the server" invites a later
handler to assume pre-dispatch semantics that two of the stages do not have.
NOT "permanent versus transient": a later paragraph measures where that breaks (`no_fcm_token`), and an earlier
revision of THIS sentence asserted the compression while that paragraph already forbade it. NOT "about the device versus not about the device" either: `no_fcm_token` is
non-acceptance and IS device-specific, it is just not the server saying so. What the two share is only that this device
contributed no evidence.
What an empty sibling proves is narrower than it looks, and the guard is built so that it never has to prove much. The
transport failures that used to flatten into `{}` -- the 5xx, the 429, the `aiohttp.ClientError`, the generic Nova
failure -- now raise `LocationRequestNotAcceptedError`. FOUR pre-accept failures still arrive as an empty dict,
because they are raised BEFORE the outer handler that would convert them: an unregistered FCM receiver provider
(`RuntimeError`), a provider that returns `None` (`RuntimeError`), a missing token cache
(`MissingTokenCacheError`), and a failure while binding the lazily imported decrypt / eid-info modules (`ImportError` /
`AttributeError`), whose binding sits ABOVE the outer `try` even though the same import inside the FCM callback is
guarded. Count the FAILURE MODES above that `try`, not the clauses of this sentence and not the `raise` statements
either: an earlier revision grouped the two provider failures into one clause, wrote "three", and then said "all four"
two lines later. Three of the four are an explicit `raise` (the two provider guards and the token cache); the fourth is
implicit, raised by the module bindings themselves. A fourth explicit `raise` does sit above that `try` -- the `Cache
accessors could not be initialized` guard -- and is deliberately NOT one of the four: both branches preceding it
assign the accessors when they are unset, so it is defensive and constructively unreachable. Counting `raise`
statements therefore yields four with the WRONG membership, which is why the unit of the count is named here. This
number is prose only: unlike the extent counts guarded by
`tests/test_nova_request.py::TestTheDocumentedExtentStaysTrue`, no AST test derives it, so it is on whoever adds a
pre-accept failure to come back here and to the enumeration at the post-loop guard in `coordinator/polling.py` that
this paragraph restates. `api.py` flattens all four, and for the first it does so deliberately, as a
documented cold-boot race that retries on the next cycle. An empty dict is therefore WEAK
evidence of acceptance, never proof, and the sum guard is conservative for exactly that reason: an unrecognised failure
makes it stay silent, never fire wrongly.
Do not sharpen the rejection/non-acceptance distinction into "permanent versus transient" either. It holds for the
common cases and breaks on the `no_fcm_token` stage, whose source returns `None` for a canonic id the receiver does not
know -- device-specific and not transient. What the two counts share is only "this device contributed no evidence".
This is a regression against the pre-change behaviour, named here rather than left to be discovered: before the
status-based classification the mixed cycle DID surface, because the 4xx took the transient-auth branch and set
`last_exception` there -- the same branch that fed the counter behind the false sign-in prompt. The signal was a
side effect of the misclassification, not a contract, and it cannot be kept without keeping the defect. Buying it
back by gating the guard on positive success does not work at this layer either, and the reason is mechanical rather
than a forecast about accounts. The only positive marker on the REQUEST path is `_any_device_got_data`; the
neighbouring `cycle_had_successful_decrypt` is a positive proof as well, but about the shared key, and both are False
for either kind of empty result. `_any_device_got_data` records that a device COMMITTED data, not that its request
was accepted. Gating on it turns `test_a_rejected_device_does_not_make_every_tracker_unavailable` red, because
the sibling in that test returns exactly `{}` -- the stricter guard withdraws the very fix that test was written for.
One rejection plus one empty sibling would have to stay silent for that test and surface for the mixed-failure one,
from the same observable state. That is not a judgement call to be argued either way; it is an ambiguity, and only the
layer that produced the empty result can resolve it.
What the earlier wording got right must not be thrown out with its wrong quantifier: an account with one deleted
tracker and otherwise idle BLE tags WOULD go unavailable on every cycle under a stricter gate. That was never true of
"every healthy BLE-only account" -- the guard is conjunctive with a rejection, so an account without one is untouched
-- but it is exactly true of that one shape, and it is the concrete price of tightening here.
Where the resolution belongs was measured before it was built, and the measurement still governs how it may be
changed. `location_request.py` logs `Location request accepted` once the RPC is through, and the `return []` paths
reachable only BEFORE that log (no FCM token, FCM registration failure, 429, 5xx, `aiohttp.ClientError`, the generic
guard around the Nova request) are failures. They now raise `LocationRequestNotAcceptedError` instead. The split is
read off the `request_accepted` flag set AT the log line, NEVER off a position in the file, and that is not a style
preference: the outer surfacing handler wraps the WHOLE body, so its own `return []` sits after the log while the
exceptions it catches come from either side of it. Not every empty result after the log is benign either -- the
unexpected-device branch logs a WARNING and returns empty -- and those were deliberately left alone, because the line
drawn here is `accepted` against `not accepted`, not `succeeded` against `failed`.
Note where the empty dict actually comes from, and note what is NOT in that list. `location_request` catches the 5xx
and the 429 itself, so `api.py`'s handlers for those never run on the locate path. The protobuf decode failure and the
Nova logic error do not belong in the same sentence, measured: WITHIN `location_request.py`, the only call of
`parse_device_update_protobuf` sits in the FCM callback, whose own `except Exception` sets `ctx.data = []` after the
accept line, and no `NovaLogicError` is raised anywhere in the tree. The scope matters and was wrong here once: that
decoder has further callers in `Auth/fcm_receiver_ha.py` and a `__main__` self-check in `decrypt_locations.py`, none
of them on the locate request, so the unscoped claim reads as a tree-wide statement and is false as one. On the
locate path the dict is produced by the no-location fallthrough instead, which is why an intervention confined to
`api.py` would have been inert: the outcome had to be carried ACROSS the `location_request.py` boundary, not
reconstructed downstream once the empty collection had flattened it.
Note what the mixed cycle is NOT: silent everywhere. The rejection still sets `cycle_failed`, so `last_poll_result`
reports `failed` and the diagnostic binary sensor shows it; only entity availability is left alone.
Eight tests pin this: `test_a_rejected_device_does_not_make_every_tracker_unavailable`,
`test_a_rejected_device_still_marks_the_poll_result_failed`,
`test_a_rejected_device_does_not_hide_a_later_credential_failure`,
`test_a_cycle_where_every_device_is_rejected_still_reports_an_error`,
`test_a_cycle_of_only_empty_results_still_reports_success`,
`test_a_mixed_cycle_of_rejection_and_empty_siblings_stays_silent`,
`test_a_cycle_where_no_request_was_accepted_reports_an_error` and
`test_a_mixed_cycle_of_rejection_and_unaccepted_siblings_now_surfaces`.
What that success path does NOW, because this paragraph used to say it was still broken and must not be read that way
any more: the reset is bound to a positive proof instead of to the absence of an exception
(`PLAN_GFMY_AUTH_RESET_POSITIVE_PROOF`). The proof differs per path and each one is named: in the poll cycle a location
WITH content, in the manual locate a record that survives the empty guard, and for the transient-auth counter a
a poll cycle that rejected nothing while at least one request was accepted. A successful
`async_get_basic_device_list` proves the ACCOUNT token -- it is the strongest source in the tree, because it has no
non-throwing error exit and an expired login raises before it can reach the reset -- and it clears the account auth
state, but it deliberately does NOT clear the counter; the paragraph after next says why. On the poll path a location
WITH content clears the counter at its own site as well, so the end-of-cycle rule is the everyday source, not the only
one. An empty result clears nothing at all any
more AT THE DEVICE SITE: not the idle BLE tag, not the four pre-accept failures named above. Read that as the narrow
statement it is. A cycle in which nothing was rejected AND at least one request was not refused clears the count itself, cycle-wide
(an empty answer counts only for a tracker of the open round, because a cycle asks only the trackers due at its wake-up),
so an idle tag can no longer wipe the rejection a sibling booked in the same pass. The price was measured and accepted with the change, and it is bounded:
an auth error already on screen is now cleared by the next device-list refresh instead of by the next poll of any
kind. `DEVICE_LIST_POLL_INTERVAL` is a fixed 300 seconds and no tracker is asked automatically more often than every
`TRACKER_POLL_INTERVAL_MIN_S` (300 s), so the wait is at most one list interval, 300 s, whatever the poll intervals.
Why the counter is NOT reset from the device-list refresh, written down because two earlier revisions did reset it
there and each produced its own failure. Revision one cleared it unconditionally: the refresh runs inside the same
`_async_update_data` and BEFORE the poll cycle is scheduled, so at the default cadence the count was zeroed
immediately before every attempt, a tracker whose action RPC kept rejecting could only ever climb back to 1, and
`_MAX_TRANSIENT_AUTH_FAILURES` was never reached. Revision two guarded that with a pending marker released by a clean
poll cycle. That removed the dependency on how the two cadences line up, but it left the COUNT on the foreign clock
and the remaining error merely changed sign: with a 60 s poll interval up to five cycles run without a refresh, so
three rejections at minutes 0, 2 and 4 -- each separated by a clean cycle -- accumulated to the threshold although they
were never consecutive. Both revisions share one root cause: the counter was incremented on one clock and zeroed on
another, and the two are independently configurable, so every ratio yields one of the two errors.
The verdict is a CYCLE verdict, and both halves of that word are load-bearing. The streak is raised at most once per
cycle, after every device has been asked, and only when the cycle held no location WITH content. Two measured reasons:
incrementing per device made two broken trackers worth two cycles, so the threshold fell after two failing cycles
instead of three and the number in the user-facing message was not a cycle count; and judging inside the loop returned
from the cycle immediately, so a sibling that would have answered with content was never asked and the same responses
gave opposite verdicts depending on device order. Both are pinned:
`test_two_rejecting_devices_count_as_one_failing_cycle` and
`test_the_reauth_verdict_does_not_depend_on_device_order`.
Since each wake-up asks only the trackers due at that moment, a cycle is often a single tracker, so the streak counts
ROUNDS (`_extend_transient_auth_round`): a round ends when a tracker that was already rejected in it is rejected again,
and a cycle whose rejected trackers are all new to the round only joins it. For one tracker, or for trackers asked in
the same cycle, a round is a cycle. Without rounds, three trackers refused one after the other escalated an expired
login after about 200 s instead of at the third request of one tracker, the per-device fault above in a new form.
Pinned by `tests/test_coordinator_per_tracker_interval.py::test_staggered_rejections_escalate_after_three_rounds`.
The reset therefore sits where the counting happens, and it asks for two things. A poll cycle zeroes the count and
the stored cause when it booked NO rejection and at least one of its requests was not refused -- a location with
content, or an empty result, which is the FCM wait returning without raising. The second half is not decoration: a
cycle in which every device timed out, hit a 5xx or was told the request was not accepted carries no information at
all, and clearing a rejection budget on that would be the same fault one layer along, absence of evidence used as
evidence. A pass that finds no pollable device does the same, but only while the account HAS devices, none of them
is enabled and no poll cycle is still in flight, measured on the pre-cooldown list: without that clearing, a budget
would stand for as long as every tracker stays disabled and a tracker re-enabled weeks later would inherit it into a
premature reauth. The in-flight condition is a deferral and not a suppression: the poll cycle is fire-and-forget, so a
refresh can reach this branch while an earlier cycle is still asking its devices, and clearing there would turn a
standing 2 into a 1 the moment that cycle books its rejection -- with no further cycle able to run, that stale 1 would
outlive the outage it came from. The next refresh after the cycle retires clears the final count instead. Pinned by
`test_a_running_cycle_blocks_the_no_pollable_device_reset`. An EMPTY device
list is expressly not that case -- the two-pass quorum lets a backend hiccup through as an accepted empty list, and an
outage clears nothing. What the list refresh proves is the ACCOUNT token, and
only that; it says nothing about the action RPC accepting the same token again, which is what the counter counts.
A one-off hiccup still heals on the next clean cycle. Suppressing every reset was rejected for the reason the
device-list reset was introduced in the first place: it would strand any counter a single hiccup ever raised. A
genuinely expired sign-in does not depend on the counter anyway -- `async_get_basic_device_list` raises
`ConfigEntryAuthFailed` and the reauth flow starts from there.
The limit, measured rather than reasoned about, in both directions. A PERSISTENT rejection escalates: with a broken
tracker next to an idle one the threshold is reached on cycle three, because every cycle books. An INTERMITTENT
rejection does not escalate when the cycles in between carried information -- 403, empty, 403, empty, 403 measures
1, 0, 1, 0, 1 and raises no reauth, at any cadence, because the clean cycle zeroes the count on the same clock that
raised it. It DOES still escalate when the cycles in between carried none: on a single-device account 403, timeout,
403, timeout, 403 measures 1, 1, 2, 2, 3 and does reauth, because a cycle of pure outage neither books nor breaks.
"Consecutive" is therefore counted over cycles that carried information, and that reading is a deliberate trade: the
alternative lets an outage clear a budget, which is the very fault this whole sequence of changes removes. The alternative -- hanging the reset on a positive proof, a location WITH content --
was rejected: such a location already clears the counter outright at its own site, so the rule would add nothing there
and would leave a single hiccup standing indefinitely in an all-BLE fleet.
`test_the_production_order_still_reaches_the_reauth_threshold` drives the real `_async_update_data` ->
`_async_start_poll_cycle` sequence for three cycles and pins the escalation.
`test_a_clean_cycle_between_rejections_breaks_the_streak` pins the opposite case over five cycles without a single
refresh, `test_a_cycle_with_no_pollable_device_clears_the_stale_count` pins the stranded-budget case,
`test_an_empty_device_list_does_not_clear_the_count` pins that an outage is not that case,
`test_two_refreshes_between_two_polls_do_not_clear_the_counter` pins that no number of refreshes clears the count, and
`test_a_clean_cycle_clears_the_counter_without_any_refresh` pins that the cycle alone suffices, so the fix cannot be
tightened into a sticky suppression.
The withdrawal reaches a THIRD field, and naming it apart from the other two is the point: the count, the stored
cause and the ACCOUNT-WIDE report are three things, not one. The rejection branch parks its error in
`last_exception`, the cycle's `finally` hands that to `async_set_update_error`, and `GoogleFindMyEntity.available`
follows the coordinator's `last_update_success` -- so a mixed cycle marked EVERY tracker unavailable next to the
sibling that had just answered WITH content. Accepting that content as proof for the counter and rejecting it for
availability would be two verdicts out of one cycle. The report is therefore withdrawn as well, bound to the
IDENTITY of the rejection this cycle booked: a timeout or a stale owner key that reached the slot first stays,
because one device answering says nothing about a device that never answered at all. A failure that arrives LATER
survives too, but by a different route: it never reaches `last_exception` at all, because the rejection is sitting
there, so it goes into the second slot `independent_error` and the withdrawal hands the place over to it. Both
directions are one rule, and neither is "first failure wins" -- see the fuller statement further up in this file.
`test_the_reauth_verdict_does_not_depend_on_device_order` asserts the withdrawal,
`test_content_withdraws_only_the_rejection_not_a_timeout` and
`test_a_later_failure_survives_the_rejection_it_had_to_queue_behind` assert its two limits, and
`test_without_content_the_rejection_keeps_the_report_it_booked` pins that the handover happens only when the
withdrawal really fires. `cycle_failed` is kept, because the
cycle really did fail to poll every device and the diagnostic attribute has to say so -- the same split the
non-credential 4xx branch already states for its own case.
What this does NOT change, named because the reasoning above invites the opposite reading: `_set_auth_state(failed=
False)` on that same success path stays UNCONDITIONAL. The account token is exactly what that state reports, and the
list proves it. The consequence is real and accepted: after an escalation raised from the action RPC, the next refresh
clears the repairs issue while the reauth flow it started stays open in the UI. Two channels, one of which is
account-scoped and now correct; binding the auth state to the marker as well would delay every legitimate recovery by a
poll cycle for a display-only gain. Three tests pin the new state so it cannot drift back:
`test_an_empty_return_proves_nothing_about_the_credentials` carries the inverted assertion together with the history of
the characterisation it replaces, `test_an_unaccepted_request_no_longer_clears_the_counter` is its contract pair for the
requests that no longer reach the path at all, and `test_a_non_credential_4xx_location_is_passed_through` pins the seam
that keeps a rejection out of it.
What is NOT fixed, stated so the rule is not mistaken for a solved problem: `nova_request.py` still raises a type named
"auth" for all of them, so a new handler that reads the type repeats the defect, and this paragraph is the only thing
standing in its way. Giving the non-credential case its own exception class is the open follow-up; it needs an
exhaustiveness test over `NovaError.__subclasses__()` first. Measured over the AST: eleven `try` blocks catch
`NovaAuthError`. Eight carry a broad `except Exception` in the same block and would swallow a new class under a name that
hides the status; the two sound-request handlers catch it in a tuple with no broad handler, so a new class would
propagate uncaught there. The phone locate sender (`NovaApi/ExecuteAction/LocatePhone/phone_locate.py`) re-raises it
ahead of a narrow `except NovaError`, which would map a new sibling class to the stage `phone_request_failed` and drop
its status (pinned by `tests/test_phone_locate_flow.py::test_acceptance_contract_maps_each_failure_to_its_own_stage`):
the first failure mode without a broad handler. Two opposite failure modes in one change. Narrowing a handler is a behaviour change that needs its own regression test, not a
drive-by edit; do not assume a green suite proves the rest of the tree already follows this rule.
Every count in the two paragraphs above (six call sites in four files, eleven `try` blocks, eight of them with a broad
handler) is enforced by `tests/test_nova_request.py::TestTheDocumentedExtentStaysTrue`, which derives them from the AST
rather than from grep, following the rule `tests/AGENTS.md` states for shared tuples. Prose that carries a number and
calls itself "the only thing standing in its way" must not be the only copy of that number: change the extent and this
paragraph in the same commit, and let the test tell you when one of them went stale.
That class has since been given two further duties, because the same shape kept recurring. It derives the guard count
stated in `LocationRequestNotAcceptedError`'s docstring, and it resolves the test names cited in every `AGENTS.md`
under this component against the test tree, class names included. The name half is only PART new, and saying otherwise
would repeat the defect: `TestTheDocumentedRejectionGuardStaysTrue` has always read the "Eight tests pin this:"
sentence above and checked both its number and its names. What was loose until now is the rest -- the second list
("Three tests pin the current state"), one-off citations outside any list, the class names this file leans on, and the
other contracts under this component. A name may therefore not be written into any of them before the test exists.
Citations of a FILE (`tests/foo.py`) stay unchecked by design, so renaming a test module still dangles silently.

### Location request clock (`poll_age_s`)

Every site that awaits `api.async_get_device_location` for a locate wraps the await in `stamp_on_dispatch`
(`coordinator/helpers/locate_clock.py`). The stamp is written by the transport, not by the send site:
`NovaApi/nova_request.py` calls the observer of the current context immediately before each `session.post`. A new
send site that skips the wrapper leaves its requests out of `poll_age_s`. Never stamp before the await: a reader
logs the value at once, so a stamp for an attempt that later stops in its push or token phase cannot be taken back.
`test_dispatch_observer_fires_once_per_post` counts observer calls against POSTs, and
`test_reader_sees_no_stamp_while_the_attempt_is_in_its_push_phase` pins the second rule.
Inside Home Assistant, location requests leave through exactly two send sites, the poll cycle
(`coordinator/polling.py`) and the manual locate (`coordinator/locate.py`); the synchronous `api.py` wrappers and the
CLI serve callers outside Home Assistant and are not send sites of the integration.
`test_location_requests_leave_only_through_two_send_sites` reads every integration module outside `api.py` with
`ast` and pins the number of calls of `async_get_device_location` per module: one in `polling.py`, one in `locate.py`.
A third call fails it, wherever it stands, and so does an alias of the method or a string that names it (`getattr`).
Each site passes `counts=self._locate_request_counts` and its `kind` (`"auto"` for the poll cycle, `"manual"` for the manual
locate) to `stamp_on_dispatch`, so the per-tracker request counters see every POST. An automatic send site checks
`is_automatic_polling_enabled(dev_id)` at the device's turn, not only when the cycle is planned, and again after the
pause between two devices, with no await between that check and the request; it skips a switched-off tracker without
sending (pinned by `tests/test_coordinator_automatic_polling.py::test_switch_off_during_the_pause_skips_the_next_tracker`); the manual locate does NOT check the switch, because the switch stops only
automatic requests. A new send site therefore needs the switch check (if it is automatic), both arguments, and an
update of that test; one that skips them bypasses the switch or drops out of the counters.

Read the effective state of the switch through `is_automatic_polling_enabled`, never the raw option lists
`automatic_polling_enabled` and `automatic_polling_disabled`: a tracker without a stored choice is off, and an id in
both lists is off. The candidate list of the poll cycle, the poll prediction and the diagnostics rows all go through
that method. Setup code that runs before the coordinator exists reads it through `automatic_polling_enabled_ids` in
`const.py`, which `tests/test_poll_interval_migration.py::test_enabled_ids_match_the_coordinator_switch` holds to the
same answer as the method.

### Phones without a canonical ID (phone actions 1, 4, 5)

Google lists some phones without a canonical ID; the integration addresses them by their Android ID (row id
`aphone-…`, `phone_identity.py`). For these phones the code sends only the phone actions 1 (ring), 4 (locate) and
5 (stop ring), in the form seen on one phone (1 and 4 measured, 5 observed). Every other number, including 2, 6, 7, 13, 14 and 30, 31, 32, is
never sent to a phone, not even as a probe; tests may build such payloads only offline against a replaced transport.
Two checks hold this at run time, the builder (`LocatePhone/phone_action_request.py`, which accepts 1, 4 and 5) and,
authoritative, the payload lock in `async_nova_request` (`LocatePhone/phone_payload_guard.py`, which reads the bytes and
passes exactly one of the three in its fixed form). `tests/test_guard_phone_action_numbers.py` is a tripwire on names in
code, not a third lock: it cannot read an action built as a number or as bytes (`fields_by_number`, `MergeFromString`),
names these blind spots in its docstring and pins them by test, together with the lock refusing what they produce. Keep
these rules:

- The phone path lives in `api.py`: locate in `_async_get_phone_location`, ring and stop as branches of
  `async_play_sound` and `async_stop_sound`. It is not a third send site in `polling.py` or `locate.py`; the poll cycle
  and the manual locate still reach it only through `async_get_device_location`.
- Before any of the three actions is built, `_async_prepare_phone_request` checks the target, the entry, the receiver
  and the readiness gate of the entry's push channel (`async_ensure_phone_channel`, see `Auth/AGENTS.md`). A refusal
  sends nothing: locate raises `LocationRequestNotAcceptedError` with its stage, ring and stop return `NOT_SENT`.
- No retries for 408, 429, 5xx or network failures (`max_retries=0`), and a bounded 401 sequence
  (`max_auth_resends=PHONE_MAX_AUTH_RESENDS`, which is 1): one token refresh, 6 s, one resend. A further 401 ends as a
  transient `NovaAuthError` (not `is_permanent`). The transport does not wait longer than 9 s for a refresh that
  another request runs, neither before the first send nor after a 401. A request refused with 401 never reached the
  phone; the bound exists so that a phone never rings or reports its location minutes after the trigger, as the full
  tracker sequence (up to about 9.5 min) would allow. Never pass the phone actions without both arguments. The sound
  outcomes go through the same classification as the tracker ring.
- Automatic locate requests to such a phone follow its own location poll interval; without one it uses the class
  default `PHONE_DEFAULT_POLL_INTERVAL_S` (900 s, `const.py`) instead of the account interval, with the same floor as
  every tracker (`TRACKER_POLL_INTERVAL_MIN_S`, 300 s, measured from the POST stamp in `_locate_requested_mono`). The
  default is 900 s because
  action 4 showed a notification on the phone in every measured request: from the owner's account and from an account
  the phone is shared into (one phone, n = 3, 2026-11-18). A manual "Locate now" follows the same 300 s floor and writes the same stamp. The
  schedule of the phone is kept across a restart or reload like that of every tracker.
- Capabilities come from the row, never from optimism: the sound actions are read from `supportedActions` of the
  latest list (`sound_pair.py`, `api._sound_path`). Sound buttons exist only as a pair: actions 1 and 5 (phone path) or 31 and 32 (tracker path); when both pairs are reported, the phone path wins.
  A phone without a target in the phone list falls back to the tracker path when 31 and 32 are reported.
  `can_play_sound` and `can_stop_sound` return `False` for a row without a complete pair.
  The actions are known as soon as a fetched list is not empty, and they stay known while the next fetch runs; a
  failed fetch or an empty answer makes them unknown. An entry without a usable ID never makes the actions of the
  other devices unknown; such a list only does not count towards the removal of sound buttons.
- The stop is device-scoped: action 5 carries a fresh request UUID and no cancel key, and an accepted stop is
  `CANCELLED`. The tracker stop (`stopSound`, action 32) now works the same way: every stop carries a fresh request
  UUID generated by the coordinator, never the play UUID, and every accepted tracker stop is `CANCELLED`, because
  Google matches a stop to the device, not to a request ID (`docs/PLAY_SOUND_ARCHITECTURE.md`,
  IRR-CA-STOP-FRESH-REQUEST-UUID; `tests/test_stop_sound_fresh_request_uuid.py`). What differs for the phone: the
  ring-start hold (IRR-CA-STOP-WAITS-FOR-RING-START) does not apply, and a phone row has no ring sessions and no
  **Ring** event entity (`event.py` skips `is_phone_id` rows).
- Each action handed to the transport writes one DEBUG line `Phone action=<n> trigger=<auto|manual> entry=<entry_id>` and counts in
  `phone_action_<n>_<trigger>`. Logs carry the entry id, the row id, the action number or a stage, never the Android ID,
  a token, a key or a payload.
- Battery level (field 32.1) and Wi-Fi name (field 30.1) of the push that answers action 4 are read only in
  `LocatePhone/phone_status.py`, through `PhoneRequestRegistry.read_status` (the same Android ID check as the
  decryption). `locate_phone` hands them to the status sink (`set_phone_status_sink`, bound by the coordinator)
  before it decrypts the location, so a push without a usable location still updates them. They live in the
  coordinator's `_phone_status` store, read through `get_phone_status`; never put them into the location row (the
  cache drops a row with an older fix) or into an attribute. A newer push replaces the whole status: no Wi-Fi name
  means the phone is not on Wi-Fi. A battery level outside 0 to 100 is dropped; proto3 does not carry a level of 0.
- The Wi-Fi name is personal data. It is the state of `GoogleFindMyPhoneWifiSensor` and nothing else: never logged,
  never an attribute, not restored after a restart, redacted in diagnostics (`phone_wifi_ssid`, `wifi_ssid`, `ssid`).
  The SIM record (field 31) is not read at all. Like any text sensor, its state goes to the recorder and the
  logbook; Home Assistant has no per-entity switch against that. This is accepted (the Companion app records the same
  name); users who do not want it in their history exclude the entity in `recorder:`. Say so in user-facing docs.

- A second class of phone takes the phone path for a manual locate only: a row with a canonical ID whose
  `supportedActions` offer action 4 and whose Android ID comes from the entry's own device list
  (`owned_phone_target`). The API keeps the canonical ID to Android ID map in `_phone_targets` (filled only from a
  list with a real account cache, never logged, read through `has_phone_target`) and routes on
  `is_phone_id(device_id) or (device_id in self._phone_targets and nova_request.current_dispatch_kind() == "manual")`.
  The label comes from the send site: `coordinator/locate.py` stamps `"manual"` ("Locate now" and every service call,
  also from an automation the user built), `coordinator/polling.py` stamps `"auto"`. An automatic request and a
  request without a label take the tracker path (a task created inside a `"manual"` block inherits that
  label, because the label is a context variable), because action 4 showed a notification on the phone in every
  measured request. Such a row
  carries no `locate_route` mark, so the phone floor does not apply to it and it follows the account interval.
  A new send site may stamp `"manual"` only when a person or an automation built by the user triggers it. The table
  carries the targets of the phone action for the button, the services and the sensors.
  Ring and stop of such a phone take the tracker path when the list reports 31 and 32 without 1 and 5.
  The ring-start hold asks the route (`api.sound_takes_phone_route`), not the kind of ID: a stop that takes the phone route when it is requested is not held.
  It carries the request UUID the coordinator registered, so an acknowledgement would be recognised.
  The switch, the open-request lock and the rule that an
  older fix never replaces a newer one apply unchanged. A list without action 4 puts the phone back on the tracker path for every request. Its battery
  and Wi-Fi sensors are created through `coordinator.is_on_phone_route`, so they follow the table, not a stored fix;
  they get values only from a manual request, and after a restart they come back only once the list offers action 4
  again.
- The answer to action 4 is matched by its request UUID before the canonical ID of the push is read
  (`_deliver_phone_push` in `Auth/fcm_receiver_ha.py`), so a push with a canonical ID that answers an open phone
  request reaches the phone registry; any other push takes the tracker path unchanged.
- `PhoneRequestRegistry.read_status` parses the push synchronously on the event loop, unlike the tracker
  decryption in the executor. This is deliberate: about 1.7 µs per parse (synthetic push of 208 bytes with a
  canonical ID and fields 30, 32 and 36, 20 000 runs, upb backend, 2026-11-16), far below 1 ms. Measure again
  before moving it.

Regression tests: `tests/test_phone_ring_paths.py`, `tests/test_phone_locate_flow.py`,
`tests/test_phone_action_builder.py`, `tests/test_phone_status_sensors.py`, `tests/test_phone_diagnostics_redaction.py`,
`tests/test_phone_owned_canonic_route.py`.

### Map View reminders

* The rule whether Map View is on lives in `map_access.is_map_view_enabled(options, data)`. Code that holds an entry calls `_is_map_view_enabled_for_entry` (in `map_view.py`; `__init__.py` reaches it lazily through `_is_map_view_enabled_for_entry_fn`), which delegates to it; `map_access.py` and the button call the rule directly. Do not read the option anywhere else. Registration, the device-URL refresh, the refresh service, the WebSocket commands and every view must agree on the option and its default. Code that handles the stored options as data reads and writes the value without deciding anything: the flows in `config_flow.py` (prefill, carry over and save their forms), the options migrations and `_effective_config` in `__init__.py`, which go through `OPTION_KEYS`, and the diagnostics export. That is not a decision about Map View.
* Values that arrive through a public route (`requires_auth = False`, for example a device id from the URL) go into log messages with `%r`, never `%s`, so a CR, LF, U+2028 or NEL in the value cannot start a forged log line (CWE-117).
* `map_access.py` is the only module that derives, issues or checks a share token. A share link comes only from `public_link_path`, for a record of `map_links.py`, and only the administrator commands in `map_websocket.py` call it. Views call `resolve_public_access`, refuse a device the result does not `allow`, and then check that Map View is on. The `configuration_url` of a device is `device_page_url`: it points to the panel and never carries a token, because every user can read the device registry. Call both through the module (`map_access.…`), so a test can replace them in one place.
* Share tokens are compared only through `_token_matches`, which runs `hmac.compare_digest` on UTF-8 bytes against every accepted token; `resolve_public_access` likewise compares against every entry and every link before it returns. Never compare a token with `==`, `in` or an early `return`.
* `GoogleFindMyMapView` answers two kinds of request. With `entry` in the query and a sign-in in the `Authorization` header, the read permission of the user for the tracker entity decides; everything else needs a share token. The header is required, and `authSig` in the query rules this way out, because a signed URL would be a link without a login that nobody can revoke. The redirect and tile-token views accept a share token only. Requests with a share token never see a point older than `_HISTORY_WINDOW`: the limit applies to the query range and to the time of each point (`tests/test_map_view_access_gate.py`).
* The panel (`frontend/googlefindmy-map-panel.js`) shows the page in a sandboxed `srcdoc` frame without `allow-same-origin`, so the page cannot reach the Home Assistant session. Do not add that flag. Such a frame never sends a referrer, and OpenStreetMap refuses tiles without one, so on a Core without `map_tiles` the panel fetches the tiles for it. The two talk by `postMessage`; the panel takes a message only from its own frame, with the nonce of the current page, and drops the nonce when the frame loads anything else (`tests/test_map_panel_bridge.mjs`).
* A refusal looks the same whatever its reason, separately for share tokens (401), signed-in users (404) and the tile-token endpoint. `tests/test_map_view_token_gate.py` runs every case against all three views; a new view belongs into its `_VIEWS`.
* A store that cannot be read, or holds something unexpected, is never overwritten: a new secret revokes every link. Share links are refused instead. Only when Home Assistant reports an empty store, which includes a file with broken JSON that it moved aside, is a secret created, and it counts only once it reads back from disk (`tests/test_map_secret_store.py`).
* `map_links.py` is the only module that reads or writes the public links. A record names one device by the id `_resolve_tracker` returns, never by the spelling a client sent, because the views compare it exactly. A write counts only once it reads back with the same content; a revoked link is refused from the first moment and stays in `unsaved_links` until then (`tests/test_map_links_store.py`). Token, name, link id and address never go into a log line or the diagnostics.
* A link gets its lifetime when it is created, and seven days are preselected. An administrator may choose "until I revoke it" on purpose; that is the one exception to short-lived tokens, and it is allowed because every link can be seen and revoked on its own.
* Links from before the records (*older links*) share one token per entry, derived from `map_link_generation`. Never draw a new generation, and never remove one except to revoke: setup and updates leave these links and `map_view_token_expiration` as they are. `DEFAULT_MAP_VIEW_TOKEN_EXPIRATION` stays `False` for the same reason.
* A flow that saves `map_view_enabled` passes its new options through `async_apply_map_view_switch`, which revokes the public links unless Map View was on and stays on (`tests/test_map_link_generation.py`).
* The share dialog lives in the panel, not in the page inside the frame: the page must never learn the address of a public link. The dialog puts names into the DOM as text only. Its labels are `SHARE_LABELS` in `map_i18n.py` (`tests/test_map_panel_share.mjs`).

### Local EID resolution reminders

* Decide whether local EID resolution is on only through `local_eid_resolution.py`: `_is_local_eid_resolution_enabled_for_entry` reads the option of one entry, `_local_eid_resolution_active` answers for the whole instance. Code that handles the stored options as data (flows, migrations) reads and writes the value without deciding anything.
* Only an entry with the option on creates the shared resolver and the BLE callback (`_ble_singletons_wanted` in `__init__.py`). Setup end and unload match both to the options; the global timers never depend on them.
* Every reader of `hass.data[DOMAIN][DATA_EID_RESOLVER]` must accept a missing resolver.

### Unused token file reminders

* `orphaned_token_files.py` is, apart from the purge in `async_remove_entry`, the only code that deletes a token file without its entry. A file counts as unused only if no entry returned by `hass.config_entries.async_entries()` owns it: no domain argument, no `include_disabled=False` or `include_ignore=False`, and never `async_loaded_entries`. The file of a disabled account is its sign-in.
* List the directory first and read the entries afterwards, and compare again right before each deletion is handed to the executor, with no other `await` in between: an entry exists before its file does.
* `async_remove_entry` holds the entry (`async_hold_removed_entry`) before its first `await`; the scan it schedules at the end, also after an error, ends the hold under the lock. Home Assistant drops the entry from the list earlier, and a scan in between would replace the issue and lose "ignore".
* Delete only what the dialog showed and what is still unused. `.corrupt` copies are counted, never deleted.
* Issue, dialog and log carry numbers, dates and exception types, never a file name, an entry id or an account.
* The issue id follows the set of files, so "ignore" lasts until the set changes. Do not delete the issue on unload; that would forget the choice at every reload.

### Import deferral reminder

Heavyweight runtime dependencies (for example, browser drivers such as `undetected_chromedriver`) must be imported lazily inside
the helpers that use them. Avoid module-level imports that execute expensive discovery logic during Home Assistant startup—wrap
the import in a small getter and call it only from the executor-backed runtime path.

When adding a lazy import helper, **keep the corresponding `import_module` (or other loader) imported in the module** so static
analysis tools like `ruff` retain full visibility into the call site. Dropping the import and relying solely on dynamic
resolution causes undefined-name lint failures the next time the file is checked.

### Network Status Codes & Privacy Mapping

Use the proto/network label mapping below when interpreting report provenance or introducing new UI strings so contributor
privacy semantics remain aligned with Google's contribution settings.

| Proto Enum | Integration Label | Real-world Meaning |
| --- | --- | --- |
| `Status.CROWDSOURCED = 2` | `'crowdsourced'` | Location report from a finder contributing with network in **all areas** ("Contribution Settings: With network in all areas"). |
| `Status.AGGREGATED = 3` | `'aggregated'` | Location report from a finder contributing with network in **high-traffic areas only** ("Contribution Settings: With network in high-traffic areas only"). |
| `is_own_report` after `WrappedLocation` (`NovaApi/ExecuteAction/LocateTracker/decrypted_location.py`) | `'owner'` | Owner-sourced location report from the device itself. The server flag `EncryptedReport.isOwnReport` alone is not trusted: the constructor clears it for a network report (non-empty `publicKeyRandom`) and for `Status.AGGREGATED`, which Google re-encrypts with the owner key and may still flag as own. `row_source_label` checks this flag first; a `Status.LAST_KNOWN` row without it falls through to `'semantic/unknown'`. |
