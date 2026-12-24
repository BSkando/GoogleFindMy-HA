# FMDN / Find Hub — Technical Reference for Implementers (RAG-friendly)

Version: **2025-12-19** • Status: **Implementation Verified / Production Reference** (public docs + peer-reviewed research + integration logs from the working resolver)

Anchors: every section carries a stable token `⟦…⟧` for RAG retrieval.
IDs: section IDs like `S0`, `S3.2` are stable for internal linking.

---

## Table of Contents (RAG Index)

* S0. Overview & Roles — `⟦OVERVIEW⟧`
* S1. Cryptographic Primitives & Key Taxonomy — `⟦CRYPTO_PRIMITIVES⟧`
* S2. Provisioning (Fast Pair + EIK lifecycle) — `⟦PROV_FLOW⟧`
* S3. BLE Advertising & EID (timebase, jitter, curves, S3.4.1 multi-component devices) — `⟦BLE_EID⟧`
* S4. Finder Device Behavior (scan, upload, throttling) — `⟦FINDER_BEHAV⟧`
* S5. Server-side Behavior (aggregation & modes) — `⟦SERVER_BEHAV⟧`
* S6. Owner App / Client (fetch, unwrap, decrypt, aggregate) — `⟦OWNER_BEHAV⟧`
* S7. Unwanted-Tracking Protections (UT / DULT) — `⟦UT_PROTECTION⟧`
* S8. Message Formats & Fields — `⟦DATA_FORMATS⟧`
* S9. State Machines & Failure Models — `⟦STATE_MACHINES⟧`
* S10. Security Notes & Best Practices — `⟦SECURITY_NOTES⟧`
* S11. Open Points / Not Publicly Specified — `⟦OPEN_POINTS⟧`
* S12. Operational Behavior & Logs — `⟦OP_LOGS⟧`
* S13. On-demand Beacon Actions Diagnostic — `⟦BEACON_DIAGNOSTIC⟧`
* S14. Key Material Check — `⟦KEY_CHECK⟧`
* Appendix A. Evidence-anchored Pseudocode — `⟦APPX_PSEUDOCODE⟧`
* References (URLs)

---

## S0. Overview & Roles `⟦OVERVIEW⟧`

**Roles.** *Provider* (tracker/headphones), *Seeker* (owner’s phone during setup), *Finder* (any participating Android device), *Backend* (Google services), *Owner Client* (Find Hub / Find My Device UI or compatible client).

**Network model.** The Find Hub / FMDN system is an **offline finding network**: Providers broadcast BLE beacons; Finders upload *end-to-end encrypted* location reports; only the Owner Client can decrypt and interpret those reports. (Böttger et al., 2025). ([Pet Symposium][1])

**Evidence note.** The public ecosystem contains both (a) **official partner documentation** (partly summarized publicly) and (b) **peer-reviewed measurements** of deployed behavior. When these differ, this document marks: **Specified** (official), **Measured** (peer-reviewed), **Observed in implementation logs** (your integration), and **Hypothesis** (reasonable but not publicly confirmed).

---

## S1. Cryptographic Primitives & Key Taxonomy `⟦CRYPTO_PRIMITIVES⟧`

### S1.1 Master secret: EIK / EIDK (32 B)

**EIK (Ephemeral Identity Key, 32 bytes).** Generated on the Seeker (phone) and provisioned to the Provider; used as the root secret for rotating identities. (Böttger et al., 2025; Google, n.d.). ([Pet Symposium][1])

> Terminology: some materials use “EIDK”. This document uses **EIK** for the 32-byte root secret.

### S1.2 Purpose-scoped derived keys (short keys)

**Specified (public partner summary):** the Find Hub accessory documentation describes multiple **8-byte keys** derived from the EIK for distinct purposes (e.g., e2ee, recovery, ring). The exact derivation method is not always fully described in public summaries; treat “domain separation” as required design intent. (Google, n.d.). ([Google for Developers][2])

**Implementation guidance:** keep a strict separation between:

* **EIK (32 B)** — root secret for identity/cryptography
* **Derived short keys (8 B)** — purpose-bound keys
* **Wrapped/transport forms** — encrypted containers that must be unwrapped before use
* **Per-component keys `K_c` (32 B)** — derived from the EIK for one EID series (S3.4.1); key material, computed in memory only, never logged or persisted

### S1.3 Curves and AEADs (Measured vs. Specified)

**Measured (peer-reviewed):**

* EID / E2EE key agreement uses **NIST P-160R1** (i.e., *secp160r1*) by default in all tested trackers. (Böttger et al., 2025). ([Pet Symposium][1])
* **P-256 EIDs** exist but were observed as rare and device-specific (e.g., Sony WH-1000XM5 in the study). (Böttger et al., 2025). ([Pet Symposium][1]) This integration decrypts crowdsourced reports from P-256 trackers with provisional readings; see "Foreign-report readings" in [`docs/CRYPTOGRAPHY.md`](CRYPTOGRAPHY.md#foreign-report-readings).
* Finder → Owner E2EE location encryption in the measured design uses **HKDF-SHA-256** and **AES-EAX-256** (as described by the paper’s reconstruction). (Böttger et al., 2025). ([Pet Symposium][1])

**Observed in your integration context:**

* Your logs show an **encryptedIdentityKey wrapper of 60 bytes** being **unwrapped to 32 bytes** before EID generation, and your note indicates **AES-GCM** is involved in that unwrapping path. (Observed in your logs + code path).
* Treat that wrapper as *not* the EIK; it is a **transport/container** that must be unwrapped.

---

## S2. Provisioning (Fast Pair + EIK lifecycle) `⟦PROV_FLOW⟧`

### S2.1 Setup flow (Evidence)

**Measured:** The Seeker generates the **EIK** and **sends it to the tracker** during setup; the tracker then uses that EIK for EID rotation. (Böttger et al., 2025). ([Pet Symposium][1])

**Specified (public partner summary):** Find Hub accessories extend Fast Pair with additional characteristics/procedures for Find Hub network participation. (Google, n.d.). ([Google for Developers][2])

### S2.2 Clear separation: EIK vs. account keys vs. wrappers

**Do not conflate:**

* **Account Key** (Fast Pair pairing secret; used to authenticate/protect provisioning operations)
* **EIK (32 B)** (root secret for rotating identity and related crypto)
* **encryptedIdentityKey (wrapper)** (cloud/API transport blob; must be unwrapped to obtain the 32-byte EIK in your integration)

### S2.3 Hypothesis: why a 60-byte wrapper exists

**Hypothesis (integration-driven):** Some backend/API responses deliver *wrapped* secrets (e.g., `encryptedUserSecrets.encryptedIdentityKey`) that embed an EIK encrypted under a device-/account-bound key and authenticated (e.g., AES-GCM). This enables cloud sync without exposing the EIK in clear to the backend.
This is consistent with the general principle that the EIK remains within the owner trust boundary, but the exact wrapper format is not publicly specified in the sources cited here.

---

## S3. BLE Advertising & EID `⟦BLE_EID⟧`

### S3.1 Advertising payload (Implementation verified)

**Verified in production + measured:** Standard BLE advertising includes:

* **Frame Type / UT byte** (`0x40` in normal operation; `0x41` while unwanted tracking protection mode is active, independent of EID length and curve; see S7)
* **EID (20 bytes)** in standard advertising (legacy, secp160r1 x-coordinate width)
* **Hashed flags** (status bits, obfuscated)
  (Böttger et al., 2025; confirmed by `eid_resolver.py` logs using 0x40 frames). ([Pet Symposium][1])

### S3.2 Rotation cadence, jitter, and resolver offsets (Implementation verified)

**Rotation base:** EIDs rotate on a cadence of **2^K seconds**, commonly **K = 10 → 1024 seconds**. (Böttger et al., 2025). ([Pet Symposium][1])

**Jitter (important):** The rotation time is **randomized**: the next rotation time is a multiple of the rotation period **plus a random offset (measured recommendation: 1–204 seconds)**; the study reports all tested trackers implement this. (Böttger et al., 2025). ([Pet Symposium][1])

**Resolver requirement:** any resolver that precomputes expected EIDs must keep **previous / current / next** windows (“rolling window”) to tolerate overlap caused by jitter. The resolver reports an **offset** per hit: `offset = matched_window_start - expected_window_start`, a whole number of rotation periods in seconds. A negative offset means the beacon still sends an earlier window (its clock is behind, or the rotation is delayed by jitter); a positive offset means it is already in a later one. Rolling-window lookups stay tolerant of these offsets by accepting matches in adjacent windows and recording the offset for diagnostics.

### S3.3 Timebase: “seconds since setup”, not Unix epoch (Measured)

**Measured:** EID derivation uses a **time counter since tracker setup/provisioning** (not wall-clock time). (Böttger et al., 2025). ([Pet Symposium][1])

**Measured (operational detail):** Backend results may include a time value aligned to the **last multiple of 1024 seconds since setup** (rounded down). (Böttger et al., 2025). ([Pet Symposium][1])

### S3.3.1 The clock after a power loss, and recovering it (Specified; recovery implemented and measured on three trackers of one make)

**Specified:** the counter is the tracker's own clock, and the specification gives it no way to be set from outside; "Read beacon parameters" only reads it. For a power loss it says: "It is recommend that the Provider writes its current clock value to nonvolatile memory at least once per day, and that at boot time the Provider checks the NVM to see if there's a value present from which to initialize", and it puts the consequence on the other side: "Resolvers of the ephemeral identifier would implement resolution over a time window sufficient to allow for both reasonable clock drift and this type of power loss recovery." (Find Hub Network Accessory Specification, "Recovery from power loss"). ([Google for Developers][2])

**Inferred, not stated in the specification:** a tracker that lost power keeps the shifted clock for good. A conforming one resumes at the last value it saved, so its counter is behind by the time without power plus up to a day; one that saved nothing restarts at 0. Both lie between 0 and the time since provisioning.

**Measured, cause open:** a clock can also lie *above* `now - pair_date`; three trackers of one make were found decades ahead of it ("Further places to start" below). Why is not known. The specification ties the clock to provisioning but does not say that a new provisioning restarts it; a tracker that keeps counting across one, or starts its clock in the factory, would run ahead of its pairing date by the age of its clock. That is a hypothesis, not measured, and it does not explain counters decades ahead. The search below reaches three years ahead by default for that case and starts at further counters for the other.

**Resolver consequence:** the relative windows reach about 85 minutes around `now - pair_date` (`_compute_relative_windows`), and a learned offset of more than five rotations is discarded as implausible. A tracker whose clock lies further away than that, in either direction, is heard and never matched, and since a lock only comes from a first match, nothing in the regular path recovers it.

**Recovery (`eid_clock_recovery.py`, action `googlefindmy.recover_beacon_clock`):** the resolver keeps the EIDs that matched no device, in memory only (at most 512, at most 45 minutes old: an older one is no target, is swept out on every read and, while advertisements keep arriving, within a minute, and one that arrives older is not kept), each with the time, the strongest signal and the payload length it was heard with, and without its address. The action compares them with the EIDs of one tracker, rotation window by rotation window, starting at `now - pair_date` and moving away from it in both directions: one window ahead, one behind, two ahead, and so on, down to 0 and up to `ahead_days` past the expectation (default 1095, three years; 49711 days reach the end of the 32-bit counter). A search that runs out of its time budget has therefore covered the clocks nearest to the expectation. A match gives the *clock anchor*: the wall-clock second at which the tracker's counter was 0. It is stored, only for an advertisement that matched no device and a clock more than one rotation period from the expectation, per device (`googlefindmy_eid_clock_anchors`) and serves as one more time basis, `clock_anchor`, beside `pair_date` and `secrets_creation_date`, with the same window around it. From the next advertisement on the tracker resolves through the regular path, which creates its lock; the anchor outlives the lock and a restart. Its windows are built only for the identity key it was learned under. It no longer applies when the device reports a pairing date later than the sighting it was learned from, which is a new provisioning (the anchor date the coordinator puts in place of a missing pairing date, `DeviceIdentity.pair_date_is_fallback`, is none: it can change without a new provisioning), but it is kept as a place where the next search starts, since a clock may keep counting across a new provisioning (see "Further places to start"); it is dropped when the device leaves the registry and no device of the refresh carries its key any more (a shared tracker whose learning account was removed, or a device the registry rebuild gave a new id, keeps it), and a later search that finds another counter replaces it. A provisioning before that sighting is part of the clock seen there, so a refresh that lacks its key or reports an earlier pairing date, a later one that still lies before the sighting, or none keeps it: the coordinator merges several sources for a device's keys and pairing date, which can disagree for a while (after a restart, for example), and the key or date may be back with the next refresh. An anchor whose key never returns stays, one per device, until the device is removed or searched again. A tracker shared between accounts is one device per account under the same identity key and runs one clock: of the anchors learned under a key, the device's own or another device's, the one learned last applies (the device's own on equal times), unless the device's own pairing date lies after that anchor's sighting, so a clock that moved again and was found through another account serves every account; a recovery clears the lock of every device under the key. A substitute date may still come from a new provisioning, and the lock on the anchor would hide the restarted clock until it expires (90 minutes without a confirmation). The windows around that date are therefore built beside those of the anchor until the lock saw the known clock more than their reach (5 rotation windows) after the date. If an EID matches whose counter lies more than 5 rotation windows from the anchor but fits a clock that started within about that distance of a date of the device, the clock restarted near that date: the sighting replaces the anchor and clears the locks under the key, like a match of the search (`_offset_to_learned_clock`), so it also serves the other accounts of a shared tracker. Such a tracker is matched again at its first sighting after the next build of the lookup. That was simulated with synthetic keys, not measured on a tracker. The anchor is a second of the wall clock, so it is wrong as soon as the system clock is set by more than the reach of its windows. The resolver therefore keeps, in memory, how far the wall clock was ahead of the monotonic clock when a sighting last fitted the anchor on the wall clock (`_offset_to_clock_anchor`). While that lead differs from the present one by more than one rotation window, the windows of the anchor are built for both readings (`_clock_step_since`), and a counter that fits either of them is no restart. The anchor itself is not moved: the lead also changes when the host was suspended, and an old advertisement delivered again after that fits the monotonic clock, so one sighting proves no step. The lead is lost with the process and is unknown until the first sighting that fits the anchor on the wall clock. The anchor is then only as good as the present wall clock: after a step before that sighting, one still in force when Home Assistant restarts, or one that corrected the clock the anchor was learned on, the tracker needs the clock of the anchor back or a new search. The same holds when a step and a suspended host come together, because neither reading fits then. A tracker that runs almost five rotations beside its anchor, the reach of the windows, can also be missed for a while after a step. This was simulated as well. Stopping the resolver during a search ends it (unloading the last loaded config entry, or reloading it; with several accounts, reloading one entry keeps the resolver and the search as long as another loaded entry has the option `local_eid_resolution_enabled` on; switching that option off for the last such entry ends both), and so does Home Assistant stopping, also while the action still waits for `listen_seconds`, in which case the call returns within a second (the wait runs in steps of `CLOCK_RECOVERY_LISTEN_STEP_S`) and searches nothing; the action `googlefindmy.stop_beacon_clock_search` ends it the same way (below) while the resolver goes on; a call made while Home Assistant is stopping searches nothing; a match the search thread still returns then is reported as `cancelled` and stored nowhere.

**Further places to start:** the expectation is not the only place a clock can be. Three trackers of one make, each provisioned anew shortly before, were found with their counters between 2.44 and 2.46 billion, about 28 300 days (77 to 78 years) ahead of `now - pair_date` (2026-12-08, n=3; the first by a search of the whole counter, the other two after 19 and 27 167 counters from the anchor of the first). Why their counters stand there is not known. The search therefore starts at further counters as well: at `counter_hint`, if the call gives one, and at the counter each stored clock anchor yields for now (`now - epoch`; the 8 anchors learned last, whichever device they belong to). Each of these centres is searched `ahead_days` to either side, clipped to the counter; the expectation keeps its stretch from 0 to `ahead_days` past it. Stretches that touch or overlap are joined and divided among the centres inside them, so that each centre gets the counters nearest to it and no counter is tried twice. The walks take turns, one rotation window each: the hint first, then the anchors from the newest on, then the expectation, each moving away from its centre in both directions. A search that runs out of its time budget has therefore covered the same width around every centre. A hint need not be carried forward to now: a counter taken from a match a day earlier lies 84 windows from where that clock stands today. Whether trackers of one model or one provisioning share such a counter is not measured; the anchor centres make the next search cheap if they do and cost a bounded stretch if they do not.

**What is compared** is what the resolver would build for the device, so that a miss of the search means the same as a miss of the resolver:

| Key | Forms per rotation window |
|---|---|
| Every candidate identity key of the device (the coordinator reports one identity per candidate) | all seven EID variants, of which four yield a 20-byte and three a 32-byte EID; each forward and with its bytes reversed |
| For a device with `trackableComponents > 1`: the key of each series in `MEASURED_COMPONENT_ROWS` (S3.4.1), per candidate identity key | the forward legacy EID |

Only the forms of the lengths that were heard are computed. Not compared, because the resolver does not build them for a tracker either: the rotation periods 900 s and 3600 s of the phone heuristic.

**Options of the action:** `listen_seconds` waits before the search, so that advertisements heard meanwhile count. `ahead_days` and `time_budget_seconds` set reach and duration. `counter_hint` (0 to 4294967295, the `counter` of an earlier match) names one more counter to start at. `min_rssi` leaves out everything heard below that signal strength (and everything heard without one), for a tracker held next to a scanner. `include_matched` adds the advertisements the resolver did match: a cross-check of the search, because a tracker that resolves normally must then be found with an offset near zero; such a match stores nothing, whichever device the advertisement was attributed to, and neither does a match at the expected clock (`direction` `as_expected`) on an advertisement that matched no device. The call returns when the search ends, after up to `listen_seconds` plus `time_budget_seconds` (at the maximum 600 s and 24 h, about 24 h 10 min), so a caller that waits for the response waits that long.

The action sends nothing to the tracker and runs only when called (administrators only). The only request it can cause goes to Google through the resolver's regular key path: the owner key lookup, for a device whose identity key is held encrypted and an owner key that is not cached; the search itself sends nothing. Its response carries `result` (`match`, `no_match`, `no_targets`, `time_budget_exhausted`, `cancelled`; a `cancelled` means a search that ran and was stopped), the options, `targets` (EIDs searched for), `heard_total`, `heard` (up to 20 heard advertisements, strongest first, each with `rssi`, `age_s`, `frame_length`, `source` and `target`), `identity_keys`, `component_series`, `expected_basis`, `expected_counter` and `expected_zero_date` (the UTC date of the provisioning the expectation rests on); a search adds `counters_checked`, `search_centre` (the expectation), `searched_lowest` and `searched_highest` (over all centres), `centres` (per centre its `source`, which is `hint`, `anchor` or `expected`, its `counter` and the lowest and highest counter tried from it), `variants` and `duration_s`; a match adds `centre_source` (the centre whose walk found it), `variant`, `reversed`, `counter`, `identity_key_index`, `component`, `offset_seconds`, `offset_rotations`, `offset_days`, `direction` (`behind`, `ahead`, `as_expected`), `counter_zero_date` (the UTC date on which the found clock showed 0, to compare with `expected_zero_date`), `sighting_age_s`, `target_source`, `target_rssi`, `anchor_stored` (applied; it outlasts a restart unless the anchor file could not be read at start, which a WARNING record states) and `resolvable_now` (the regular path reaches the matched EID: it was or is attributed to the device, or the windows the resolver builds for the device's key at the time of the sighting contain its counter; the second part keeps it true after a long search, when the windows around now have moved past an EID heard up to 45 minutes before the call). `no_targets` means nothing was left to search for; `heard` then shows what was heard and why it did not count. The response never carries an EID, an address or key material. Where nothing was searched the action fails with a translated error instead of a response: no usable key (`beacon_keys_unavailable`), no pairing date in the past to search from (`beacon_clock_no_pair_date`), another search running (`beacon_clock_recovery_busy`), and Home Assistant or the resolver stopping, or the action `googlefindmy.stop_beacon_clock_search`, before the search began (`beacon_clock_recovery_cancelled`). A match on another device's advertisement would need a 160-bit collision, so the targets need no filter by sender; `min_rssi` exists to tell what was heard, not to prevent a wrong match.

**Stopping a search (action `googlefindmy.stop_beacon_clock_search`, administrators only, no fields):** one search runs at a time, so the action names no device. For a search started by `recover_beacon_clock` it sets the resolver's stop flag (`stop_requested_clock_search`): the wait of `listen_seconds` ends within a second, the search thread before its next counter, and the stopped call returns `cancelled`, or the error `beacon_clock_recovery_cancelled` if nothing was searched yet. The flag alone would not end an automatic search: its event would be deferred and the search would start again. The full search therefore ends as its fix flow ends it (`async_stop_full_search`, `async_cancel_request`): the issue goes back to what it was, and only a new confirmation requests the search again. The optional response holds `result`: `stopped`, `nothing_running`, or `short_search_running` for a short automatic search, which runs out. Nothing to stop is no error, also while local Bluetooth resolution is off. Limits: a requested full search that still waits is no running search, its fix flow stops it; a call of `recover_beacon_clock` that is still looking up the key (at most 45 seconds) has not begun its search and goes on; another automatic search that waits, also one for the same device, can start with the next look, within a minute; a match that is being applied at that moment stays applied.

**Automatic search (`clock_auto_search.py`, config entry option `automatic_clock_search`, off by default, because a short search without a match raises a repair issue for a tracker that may only have been out of range):** one event raises it, `pair_date`: Google reports a pairing date for the device that is later than the latest one this installation has seen for it and at most 30 days old. An earlier date never replaces the latest one, so a date that goes back and forth (the sources of a pairing date can disagree for a moment) raises nothing again. The anchor date the coordinator puts in place of a missing pairing date is no date the device reported (`DeviceIdentity.pair_date_is_fallback`): it is neither remembered nor an event. Pairing dates are remembered only while the option is on for the device's config entry, so on the first start with the option, and after switching it on later, every device with a pairing date from the last 30 days raises an event; each is searched briefly once, and one without a match gets a repair issue once it is reported at home. Phones are left out (phone device type, phone row id, or a device on the phone route): a phone is at home by its own reports but never heard as an FMDN frame, so a search would compare nothing of it; headphones and earbuds stay in. A tracker shared between accounts is one device per account under one identity key and runs one clock: each device has its own event, so none is lost with the device that would hold it (removed, switched off, its entry unloaded), and the anchor the first search stores serves the others, whose regular lookup then settles theirs; one short search and one repair issue, with it the full search, do for the key: a device does not search while another one under its key, whose config entry is loaded, has searched or has the issue, raises no request while another one has the issue (of two that wait for presence, the first reported at home raises it), and takes over once that one's event is gone. Switching the option off forgets the pairing dates of the entry's devices, whether or not an event is open, so switching it on again counts a recent pairing as new, also for a tracker whose clock was found; this happens at the next look (every minute) and for the devices the refresh lists, so switching off and on again within one minute is not seen. The event first waits 30 minutes for the regular lookup, and a match at or after the pairing date settles it without a search. Then it is searched once, briefly, as soon as advertisements that matched no device were heard and no other search runs, wherever the device is: the short search is cheap, and a match is proof by the key. Where the device is decides what a search without a match means (below). The automatic search is short: 60 seconds of wall time, half of them rests (see "Cost"), outwards from the expectation and from the clock anchors stored for any device (the 8 learned last), so it reaches a clock near either (see "Further places to start"). If it finds nothing, that is no finding: advertisements that match no device are heard whenever trackers of other accounts are in range, while the tracker of the event may be out of reach of every scanner. The module therefore raises the repair issue `beacon_clock_not_found_<device id>` as a request (translation key `beacon_clock_near_scanner`), place the tracker next to a scanner and confirm, and only while the cloud places the device inside `zone.home` by an own report at most 1 hour old (its distance less its accuracy below the zone radius, Home Assistant's own zone test). A device that is not known to be at home gets no request: its event waits without a second search, the request is raised once it is reported at home, and the event expires without notice when its pairing date is more than 30 days old. Confirming requests the full search: the whole counter, compared only with advertisements heard at -70 dBm or stronger since the confirmation, so that trackers in other rooms and what was heard before the tracker was placed mostly drop out. It starts one rotation and its jitter (1024 + 204 seconds, about 20 minutes) after the confirmation at the earliest, so that the placed tracker has advertised under an EID of its own by then, whatever its jitter; the targets are read once, when it starts. Home Assistant passes an unchanged advertisement on only once, so an EID is in general noted when it is first heard: the filter keeps the EIDs that appeared after the confirmation, and the EID the tracker sent at that moment does not count, which is one more reason for the wait. An EID heard strongly before the confirmation and weakly after it still counts as near, because the buffer keeps the strongest signal and the newest time of each EID; that happens only when an EID is noted twice (the history replayed when an entry loads, another caller of `resolve_eid`). Its duration depends on the CPU and on the key series the resolver derives per window (every candidate identity key and, for a device with several components, six series per key), so it is estimated from the rate the short search of the same event measured on this machine; both issue texts name the estimate in hours, and the search may run twice that estimate, at least 24 hours and on a slow CPU with several key series more than a day, and ends on its own once the counter is covered. It starts only once such an advertisement is heard and waits 48 hours for one, then falls back to the request. While the requested search waits or runs, the issue says so (translation key `beacon_clock_searching`) and its fix flow stops it (`async_cancel_request`), as the action `googlefindmy.stop_beacon_clock_search` does once it runs: the issue goes back to what it was, a request or a finding, and a new confirmation requests the search again. A stop while a match is being applied keeps the stored anchor; the issue then closes once the regular lookup matches the tracker under it. A search holds the resolver's search lock while it runs, the full one for up to its whole budget, so the action `googlefindmy.recover_beacon_clock` returns `busy` meanwhile. Switching the option off ends it, and so does unloading the config entry of its device; a requested full search then goes back to the request. A search does not outlast a reload or restart: a short search runs again from the start, and a requested full search goes back to the request, which a new confirmation starts again; the confirmation's message says so. Unloading one config entry while another stays loaded ends only a search that runs for a device of that entry; a request that still waits stays. A search that did not run (an error, no pairing date or key, no targets any more) is tried again after 60 seconds, doubled with each further attempt up to one hour. Which tracker sent the advertisement that starts the full search is not known; another tracker near the scanner starts it as well. A full search that covered the whole counter and found nothing therefore turns the issue into a finding with that caveat (translation key `beacon_clock_not_found`: no clock fits the advertisements heard close to the scanner; only if the tracker lay there may key or clock not fit), whose fix flow offers one more full search; one that ran out of time leaves the issue as it was, a request or a finding. A request lapses with its issue once its pairing date is more than 30 days old, as a pending event does; a finding stays. Nothing repeats a search on its own. A match writes one WARNING record (Home Assistant device id, offset, duration) and stores the anchor; the start of a search and a search without a match write one INFO record each. The issue closes when the clock is found, by a search or by the regular lookup; it also closes when the device leaves the registry or turns out to be a phone, and when the option is switched off for its config entry (a fix flow confirmed meanwhile says so and requests nothing). A search that runs for an event that ends this way, or whose event a new pairing date replaces, is cancelled. A fix flow confirmed while the integration is not loaded or still starting keeps the issue. The search needs local Bluetooth resolution (option `local_eid_resolution_enabled`): it compares what the resolver hears, through the resolver, and the search instance lives and dies with the resolver. While no loaded account has that option on, no search runs, and the end of every setup deletes the issues, ignored ones too; the events stay. Once it is on again, the search raises the issue again of each request or finding that still stands, for a device the resolver lists, and a requested full search shows as the request or finding it was. A fix flow opened meanwhile says that the option is off and closes its issue (abort reason `local_resolution_off`); that covers the one case a setup does not see, the last account with the option on disabled or deleted while one with it off stays loaded, since an unload is not told whether a reload follows. A tracker that merely stops being matched raises nothing: a tracker at home but out of reach of every scanner looks the same, and searching it costs hours of one core and ends in an issue without a cause. What is remembered per device (the latest pairing date seen, the open event) lives in the store `googlefindmy_clock_auto_search`; it, the anchor store `googlefindmy_eid_clock_anchors` and the issues are removed with the last config entry; an ignored entry does not count. Limits: presence rests on the cloud position, so for a device that gets no fresh own report (automatic location polling off, the default, and nothing else locating it) the short search still runs, but a failed one raises no request, and the event expires. The automatic search covers re-pairing only: a clock that fell behind after a power loss keeps the pairing date and raises no event, so that case needs the action. A device that reports no pairing date of its own gets no automatic search either, since the anchor date used in its place says nothing about a provisioning; the action still searches it.

**Cost:** one search runs at a time, in a worker thread, and after every stretch of work rests as long as the stretch took, in wall time, so that it takes at most about half of one CPU core on every machine and for every device, and on a busy host, where a stretch takes longer, the rest grows with it. A stretch is at least 2 ms, read before every key derivation, so a device with many key series rests within one counter; a rest is at most one second, and it ends when the search is cancelled. Before 2026-12-19 the search rested only 0.2 ms after every 2 ms of work, read once per counter, which left a slow CPU with many keys a far smaller share. Measured on a desktop CPU (2026-12-19, five pairs of 60-second runs, alternating, one identity key, a 20-byte target without a match): median 3 986 rotation windows per second with the short rests and 2 081 with the rests as long as the work (ranges 3 968 to 3 995 and 2 064 to 2 143), a ratio of 0.522 (0.519 to 0.536); with a loop that wakes every 2 ms running beside it 3 858 and 1 987, a ratio of 0.518 (0.509 to 0.535), and the loop's median delay per wake-up fell from 0.40 ms to 0.12 ms. Earlier, on another machine, a loop that wakes every 2 ms was delayed by a median of 5.2 ms without any rests. One Home Assistant installation, a small virtual machine, measured 2 397 058 windows in 2 104 s with the short rests (2026-12-08, n=1), about 1 140 per second; with the rests as long as the work that is about 590 per second (derived, 1 140 x 0.518, the ratio measured with the loop beside it, not measured there), the reference rate the automatic search assumes where it has measured none. The default reach of three years ahead is about 92 000 windows, about two and a half minutes per identity key at 590 per second, and a search for a clock that fell behind walks as many windows ahead as behind before it finds it. Both fit the default budget of fifteen minutes, which is wall time with the rests and so reaches about half as far as before; it leaves room for a CPU about three times slower (a single-board computer; not measured, the derivation runs in Python). The whole counter (4 194 304 windows) takes about two hours at 590 per second, which is why reach and budget are options, and the maximum budget of 24 hours leaves room to cover it on a slower CPU and for several keys. Each hint or anchor centre that lies apart from the others adds up to twice the reach to a search that finds nothing, about 185 000 windows at the default; with the expectation and one such centre that is about eight minutes at 590 per second, and with several more centres the default budget ends the search before the stretches are covered. All rates in this paragraph were measured before 2026-12-23, when EIDs on secp160r1 moved to a table of precomputed points (`FMDNCrypto/fixed_base.py`); on a desktop CPU, without rests, the search loop has since tried about 1.8 times as many windows per second with one key series and about 2.4 times as many with six (best of four alternating runs; not measured on a Raspberry Pi), so the times above are upper estimates.

**Limits:** which clock a given tracker model keeps across a battery change or a new provisioning is not measured here. A learned epoch is a computed value and may lie before 1970 (a counter above the Unix time); it is used as it is, without the checks for dates a device reports.

### S3.4 EID derivation (Measured; Table-10 PRF pattern)

**Measured algorithm (core idea):**

1. Compute `ts = seconds_since_setup`
2. Mask lower `K` bits to align to the rotation window
3. Build a **32-byte block** with fixed padding + `K` + masked timestamp repeated
4. Compute `seed = AES-ECB(EIK, block)`
5. Interpret `seed` as integer, reduce/modulo the curve order, compute `R = r·G`
6. **EID = x(R)**
   (Böttger et al., 2025). ([Pet Symposium][1])

**Curve selection (Measured):**

* Standard advertising corresponds to **20-byte EID** on **P-160R1 / secp160r1** (x-coordinate width).
* **32-byte EID** on **P-256** is possible but measured as rare/device-specific.
  (Böttger et al., 2025). ([Pet Symposium][1])

### S3.4.1 Multi-component devices (Measured; one device; not published by Google)

Devices with several FMDN components do not advertise the EIDs of the EIK alone. Measured on one Pixel Buds Pro 2 pair (firmware 6.144, 2026-11-06), the steps above run with a per-component key instead of the EIK:

```text
K_c = SHA-256(EIK || 0x04 || c)        c = trackableComponent, one byte
r   = AES-256-ECB(K_c, Table 10) mod n
EID = x(r * G) on secp160r1            counter = timestamp - pairDate
```

The specification defines the labels `0x01` to `0x03` for the short keys of S1.2; the label `0x04` is measured.

**Evidence:**

| Check | Result |
|---|---|
| Google's `ListEidsForBleDevices` for this pair, per series | 88 of 88 for each of 5 series, 440 of 440 |
| Received EIDs of this pair in three listening sessions, full 20 bytes | all matched |
| Wrong label or wrong component | 0 of 15 per variant |
| Plain Table 10 with the EIK on this pair | 0 of 440 |
| Control: two `moto tag`, plain Table 10 | 88 of 88 each |

**Series:** the measured set is `MEASURED_COMPONENT_ROWS` = 0, 1, 2, 254, 255. Which part each series stands for is not measured, and it does not fit Spot's enum (right 1, left 2, case 3). Different series appeared depending on where the earbuds were: with the earbuds in the closed case 255, with the earbuds outside 2 and 254. Which part sent which series is not known.

**How the integration uses it:**

* The gate is `DeviceCapabilities.trackableComponents > 1` (Pro 2: 3, `moto tag`: 1). `capableComponents` does not separate them: a `moto tag` has 3.
* The resolver adds one forward legacy EID per series and window next to the EIK series. The set is fixed rather than read from Google at runtime, which would need a further request for every user.
* The key fingerprint stays that of the EIK. `EIDMatch.component` and `ConfirmedSighting.component` name the series.
* Hashed flags of a series use the mask from `K_c`. They appear in the diagnostics block `fmdn_component_flags` as raw values and fill no sensor, because a case value must not appear as the battery of the device. All measured values decoded to `0x02`, whose meaning is unchecked.
* The finder reports the EID of the series it received. The mode in such a report comes from the frame type, not from the flags bit, because the meaning of the flags of a series is unchecked. All frames of a series measured so far had type `0x40`; whether a series sends `0x41` is not measured. Whether Google accepts reports on these EIDs is not measured.
* The first hit of each series per process logs `FMDN_COMPONENT_HIT device=... canonical=... component=... frame=...` at INFO, so a log shows which series a device sends.
* The owner side tries `K_c` for foreign reports without promoting it to an identity key. It reads the count from the registration in the report; that `DeviceUpdate` responses carry it is not measured.
* All series run as one device in Bermuda.

**Limits:** one device and one firmware. Another model can use other series or another derivation; the EIK series stays for it, and `compare_eid` and the derivation search of S13 test both.

### S3.5 MAC rotation vs. UT mode (Measured)

**Measured:** During normal operation, the BLE MAC address rotates **with the EID** (~1024 s). If **UT mode** is enabled, MAC rotation is **reduced to one rotation per 24 hours**, while EID rotation remains unchanged. (Böttger et al., 2025). ([Pet Symposium][1])

---

## S4. Finder Device Behavior (scan, upload, throttling) `⟦FINDER_BEHAV⟧`

### S4.1 Scanning and match inputs (Measured)

**Measured:** Finder devices scan for these BLE beacons and can upload reports keyed by a **truncated EID (10 bytes)** (used as an index/selector in the protocol reconstruction). (Böttger et al., 2025). ([Pet Symposium][1])

### S4.2 Upload gating / throttling (Measured where stated; otherwise hypothesis)

**Measured (qualitative):** The paper describes client-side behaviors that reduce noise and abuse risk (e.g., delays and throttling considerations). (Böttger et al., 2025). ([Pet Symposium][1])

**Hypothesis (implementation pattern):** distance/accuracy/time heuristics and battery/screen-off backoffs can be expected in production clients, but exact thresholds may vary by OS release.

### S4.3 Double encryption and integrity (Measured)

**Measured:** Location reports are end-to-end encrypted for the owner, and additionally protected for transport with further encryption/signing mechanisms involving Google keys (e.g., P-256 + AES-GCM in the measured reconstruction), plus platform integrity mechanisms. (Böttger et al., 2025). ([Pet Symposium][1])

---

## S5. Server-side Behavior (aggregation & modes) `⟦SERVER_BEHAV⟧`

### S5.1 High-Traffic mode (Measured)

**Measured:** The backend only delivers “High Traffic” location reports to the owner client if **at least two reports from at least two distinct finder devices** are available; older locations may be purged and caching may keep only a limited number of recent points. (Böttger et al., 2025). ([Pet Symposium][1])

### S5.2 “In All Areas” mode (Measured)

**Measured:** “In All Areas” enables less-aggregated reporting behavior compared to High-Traffic, subject to policy and platform constraints. (Böttger et al., 2025). ([Pet Symposium][1])

---

## S6. Owner App / Client (fetch, unwrap, decrypt, aggregate) `⟦OWNER_BEHAV⟧`

### S6.1 Fetch + decrypt pipeline (Measured)

**Measured:** The owner device performs aggregation locally because the server cannot aggregate E2EE ciphertext. (Böttger et al., 2025). ([Pet Symposium][1])

### S6.2 Critical implementer rule: **unwrap before EID** (Implementation verified)

**Verified (code + resolver logs):**

* `encryptedUserSecrets.encryptedIdentityKey` is **60 bytes** and is an **AES-GCM-wrapped container**.
* `key_derivation.py` unwraps it to the **32-byte EIK**, and resolver logs confirm successful unwraps before EID computation.

**Normative requirement for this codebase:**

> **EID derivation MUST consume the 32-byte raw EIK, never the 60-byte wrapper.** The unwrap step (AES-GCM → 32-byte EIK) is mandatory for every resolver path.

**Documentation requirement:**

* Treat the wrapper as **`EIK_WRAPPED` (60 bytes)** and the output as **`EIK` (32 bytes)**.
* Keep the unwrap function a first-class step in the Owner Client pipeline (before EID generation and any derived short keys).
* Layout note: the container follows the AES-GCM structure `{nonce | ciphertext | tag}`; continue to document nonce/tag sizing as additional test vectors are captured.

### S6.3 Owner-device encryption (Measured; separate from tracker E2EE)

**Measured:** In the paper’s reconstruction, owner-device location report encryption uses **SHA-256(EIK)** to derive a 32-byte key and then **AES-GCM** with a 12-byte IV and 128-bit tag (for owner location reporting). (Böttger et al., 2025). ([Pet Symposium][1])

### S6.4 Rotated identity keys (Implemented; observed on two trackers)

**Observed (two trackers of one account, 2026-12-12):** the own reports of a tracker stopped decrypting with the identity key in `encryptedUserSecrets`, while fresh own reports kept arriving and every other tracker of the account decrypted. For both, `DeviceRegistration.keyRotationInformation` (field 29, S8.4) listed one rotated encrypted identity key (60 bytes), created on the day the reports stopped; its rotation request date lay a month earlier. `encryptedUserSecrets` still held the key from pairing, and the derived keys stored in the registration (S1.2) did not belong to it, as a read of the device list showed. Neither tracker had been reset or paired again. Why the rotation was requested is not known.

**Scheme (implemented as in leonboe1/Spot, `LocalFindMyDevice.swift`):** a rotated key is encrypted with AES-GCM like the key from pairing (12-byte IV, 32-byte key, 16-byte tag: 60 bytes), but under `SHA-256(previous EIK)` instead of the owner key. Rotations form a chain starting at the key from pairing, so every holder of the previous key (the owner and each account the tracker is shared with) can follow it. Spot walks the entries in `creationDate` order and then writes the newest key back to Google (`setEncryptedUserSecrets`); this integration never writes to Google.

**Following the chain (`rotated_identity_keys`):** only entries of the 60-byte GCM form are tried, and only with AES-GCM. `decrypt_eik` would read a 48-byte blob as AES-CBC without a tag, which yields 32 bytes under any key, so such an entry would add noise as a key. The chain does not rely on the listing order or the dates: starting from the identity key candidates, every entry not yet opened is tried under `SHA-256` of each key opened in the round before, until a round opens nothing new. An entry that opens under no key costs only itself, and an entry without `creationDate` or with the same date as another is still found. The keys come back oldest first by their number of steps from a candidate (a key opens only under the key before it, so this order is proven), then by `creationDate`, then by listing order. A registration that lists more than 32 entries with an encrypted key (`_MAX_ROTATED_EIKS`; empty entries are dropped before counting) is not followed at all, because a shortened chain could name an older key as the newest one and every later change of the identity key resets the Bluetooth matching (*Why a fixed order* below); a tracker that already runs on a rotated key then behaves as before the chain was followed, and its reports do not open under the key from pairing. Every entry is tried as delivered and then bitwise inverted (`flip_bits`), as the key from pairing is in `async_retrieve_identity_key`; AES-GCM authenticates, so an inversion that does not belong opens nothing. That a tracker stores rotation entries inverted has not been observed.

**Implemented:** the location path follows the chain from each identity key candidate (`rotated_identity_keys` in `decrypt_locations.py`, pure computation without requests, in a worker thread and only for a registration that lists rotations) and places the rotated keys among the candidates in an order fixed by the registration alone (`with_rotated_identity_keys`): the newest rotated key goes first, as Spot adopts it, unless the registration stores a derived key (S1.2) of the derived length that this key does not yield (`stored_derived_keys_contradict`); the candidates from `encryptedUserSecrets` follow, then the older rotated keys. If the stored derived keys contradict the newest key, the first key they do not contradict leads, the candidates searched before the rotated keys, and the others keep their order; stored, they match at most one key, so a rotated key in the middle of the chain leads when they belong to it. The key from pairing stays a candidate either way, so a report sealed with it still opens, one attempt later.

*Why a fixed order:* the first candidate is the identity key of a response that carries no decryptable report (a sound action acknowledgement, a metadata-only push), and the coordinator treats every change of `identity_key` as a new identity: an INFO record, a reset of the resolver's offset and a resolver refresh (`coordinator/cache.py`). An order that followed the report that decrypted made a rotated tracker's identity key alternate between the rotated key and the key from pairing from one response to the next. *Why the derived keys as the only evidence:* they are what Google stores for the tracker; measured, they belonged to the rotated key (below). A missing field, or one of another length, says nothing, so a registration without them follows Spot. The rule does not need a report to decrypt, so it gives the same answer for every response of the device. *Within one response:* a response can hold reports sealed with different keys (a recent report under the rotated key beside an older one under the key from pairing). Once rotated keys joined the candidates, a report that opens under another candidate only moves it up in the order the remaining reports are tried in (`_try_first`); the identity key and the candidate list keep the registration's order, so such a response names the same identity key as one without a report. Without rotations the report loop still promotes the candidate that opened a report (`_promote_identity_key`), as before. The same holds when the stored derived keys contradict the newest rotated key: the pairing candidate they confirm leads and stays the identity key (or, when they confirm no candidate, the rotated key they confirm), and a report sealed with a rotated key opens without changing it. *Remaining case:* a tracker that still runs on the key from pairing while nothing contradicts the rotated key keeps the rotated key as its identity key; its reports open one attempt later, and both keys stay candidates for the Bluetooth matching. Not observed.

Every candidate reaches the coordinator's record, from which the resolver builds one identity per candidate, so the Bluetooth matching derives EIDs from the rotated key too. A chain that does not decrypt yields nothing, and a failure there does not touch the paired key's path.

**Measured (2026-12-12, both trackers above):** the chain from the key from pairing decrypted each rotated key, and a read of the device list showed all three stored derived keys matching the rotated key. After the next poll both trackers' own reports decrypted with the rotated key, the warning `All own-report decryptions failed` stopped, and the resolver held both keys. The rotation list is transient: about a week after the rotated key was created, the device list carried the rotated key as the regular encrypted identity key in `encryptedUserSecrets` and `keyRotationInformation` was empty again, so the regular path decrypts it from then on; this handling covers the time in between. This integration did not write that change, as it never writes to Google. A Bluetooth sighting resolved through the rotated key is not yet observed.

---

## S7. Unwanted-Tracking Protections (UT / DULT) `⟦UT_PROTECTION⟧`

**Public product/security communications:** Google describes unwanted-tracking protections and cross-platform alerting concepts (with ecosystem coordination). (Google, 2024). ([Google Online Security Blog][3])

**User-facing behavior:** Android provides functionality to detect unknown trackers and take actions (scan, alerts, etc.). (Google, n.d.). ([Pet Symposium][4])

**Measured (protocol behavior):** UT mode affects MAC rotation as described in S3.5. (Böttger et al., 2025). ([Pet Symposium][1])

**Resolved (specification, retrieved 2026-08-05):** the frame type is set to `0x41` while unwanted tracking protection mode is active and back to `0x40` when it is deactivated; hashed-flags spec bit 7 carries the same state redundantly. The specification also fixes the remaining bits of that byte (bits 0-4 reserved and zero, bits 5-6 battery level) and permits omitting the byte entirely only when the beacon does not support battery level indication *and* is not currently in unwanted tracking protection mode (a capability and a state, not two capabilities). ([Find Hub Network Accessory Specification][fhna-spec])

**Field measurement (2026-10-11):** an older reading in this repository tied `0x41` to 32-byte P-256 EIDs regardless of tracking state. It goes back at least to `588b0e02` (the resolver API doc listed `0x41` as the 256-bit frame); `ed340df5` and `f26d6cd4` carried it into the battery decoder docs. None of these commits records an observation behind that tie; `f26d6cd4` even notes `0x41` frames carrying 20-byte legacy EIDs. The specification has tied the frame type to the mode since v1.1 (changelog: "Added a cleartext indication of unwanted tracking protection mode."). Logging both signals side by side on real installations showed frame type and bit 7 agreeing on every probe line, with no `FMDN_FLAGS_CONFLICT` entry ([`docs/UWT_FIELD_DATA.md`](UWT_FIELD_DATA.md)). Coverage limit: only 20-byte EIDs have been observed so far; no 32-byte EID observed; for 32-byte EIDs the equivalence rests on the specification. `FMDN_FLAGS_CONFLICT` log entries remain the evidence channel for a disagreement; `FMDN_FLAGS_PROBE ... CANNOT_DECODE` covers the complementary case of a `0x41` frame arriving without a decodable flags byte, which the specification permits only while a beacon is not in unwanted tracking protection mode -- so a `0x41` frame arriving without one is either a beacon breaking that rule or a payload shape sliced wrongly.

[fhna-spec]: https://developers.google.com/nearby/fast-pair/specifications/extensions/fmdn

---

## S8. Message Formats & Fields `⟦DATA_FORMATS⟧`

### S8.1 BLE advert (Measured; conceptual layout)

```text
Service: Fast Pair / Find Hub extension (UUID + service data)
Payload (standard advertising, typical):
  UT_byte (1) | EID_x (20) | hashed_flags (0..1)

Notes:
- EID_x is x-coordinate of R = r·G on secp160r1 (measured default).
- Rotation ~1024s with additional jitter in rotation timing.
- UT mode affects MAC rotation (measured: 24h MAC rotation).
```

### S8.2 Finder upload (Measured elements; some fields remain open)

```text
Indexing:
- truncatedEID (10 bytes) used as selector/index (measured)

Crypto (measured reconstruction):
- ECDH on P-160R1 with keys derived from EID rotation
- HKDF-SHA-256
- AES-EAX-256 for E2EE payload
- additional transport protection using Google keys (e.g., P-256 + AES-GCM)
```

### S8.3 Owner secrets container (Observed in your integration; not a public spec)

```text
encryptedUserSecrets.encryptedIdentityKey:
- observed length: 60 bytes (Moto Tag example)
- MUST be unwrapped to 32 bytes before EID derivation
- unwrapping observed to involve AES-GCM in your codebase
```

### S8.4 Spot schema inventory (reverse-engineered; not confirmed by Google)

`ProtoDecoders/DeviceUpdate.proto` and `Common.proto` declare every message and field of [leonboe1/Spot](https://github.com/leonboe1/Spot) (`Spot/DataProcessing/Protos/DeviceUpdate.proto`, commit `55f87f62302fae24150188124e8e07d5285568d8`, GPL-3.0), marked `Spot@55f87f62`. That includes actions the integration does not use, so the wire format does not have to be guessed later: invitations and sharing (`UpdateBleDeviceSharingSettingsRequest`, `InvitationToken`, `SharingKeys`), web login (`WebloginAuthResponse`), key rotation (`RotateBleDeviceKeysRequest`), scan upload (`UploadScansRequest`, `UploadScansResponse`), Fast Pair data, `ListEidsForBleDevicesResponse`, `GetBleDeviceRequest`, `GetBleDeviceResponse` and `DeleteBleDeviceRequest`.

**Type rule on the parse path (`DevicesList`, `DeviceUpdate`):** a new length-delimited field is `bytes`, without exception. A declared `string` or message with foreign content raises `DecodeError`, and that would fail the whole device list. The intended shape stays available as a message, and the field comment names it:

| Message | Field (number) | Declared | Spot shape |
|---|---|---|---|
| `DeviceMetadata` | `supportedActions` (2), `phoneInformation` (3) | `bytes` | `DeviceMetadata.SupportedActions`, `DeviceMetadata.PhoneInformation` |
| `DeviceRegistration` | `canonicId` (1), `capabilities` (11) | `bytes` | `CanonicId`, `DeviceCapabilities` |
| `DeviceRegistration` | `ringKey` (25), `recoveryKey` (26), `unwantedTrackingKey` (31) | `bytes`, key material | |
| `DeviceRegistration` | `keyRotationInformation` (29), `lostModeInformation` (32), `firstSecretsCreationDate` (33) | `bytes` | nested messages, `Time` |
| `DeviceTypeInformation` | `userDefinedName` (1), `deviceComponentsInformation` (9), `contactInfo` (12) | `bytes` | string, `DeviceComponentInformation`, `ContactInfo` |
| `DeviceTypeInformation` | `componentDetails` (15) | `bytes` | not in Spot; measured wire shape `DeviceComponentDetail` |
| `ImageInformation` | `componentImages` (3) | `bytes` | `ImageInformation.ComponentImage` |
| `AccessInformation` | `sharingKeys` (7) | `bytes` | `SharingKeys` |
| `EncryptedUserSecrets` | `sharingKeys` (6), `previousEikDate` (9) | `bytes` | `SharingKeys`, `Time` |
| `SemanticLocation` | `semanticLocationIdentifier` (7) | `bytes` | nested message |
| `DeviceMetadata` | `fastPairInformation` (10), `metadataField11` (11), `fetchTime` (12), `metadataField13` (13) | `bytes` | not in Spot; observed 2026-11-10: `DeviceMetadata.FastPairInformation`, text, `Time`, text |
| `DeviceRegistration` | `registrationField15` (15), `registrationField38` (38), `registrationField40` (40) | `bytes` | not in Spot; observed 2026-11-10: text, text, `Time` |
| `IdentitfierInformation` | `fastPairInformation` (5) | `bytes` | not in Spot; observed 2026-11-10: `FastPairInformation` |

`ProtoDecoders/decoder.py` hides key material and personal data from developer output (`_SECRET_PROTO_FIELDS`, scalar fields by name). Fields observed on 2026-11-10 that are not in Spot are declared under neutral names (`metadataField<N>`, `registrationField<N>`, `typeInformationField14`, `reportsField5`, `recentField8`/`recentField11`, `eidResponseField3`/`eidResponseField5`), and so are fields of the phone record observed on 2026-11-11 and 2026-11-12 (`phoneInformationField1`, `phoneInformationField<N>`); their meaning is unknown. `firstRegistrationDate`, `fetchTime`, `fastPairInformation` and `IDENTIFIER_FASTPAIR` are named after an observation (S8.6). The text, identifier-like and blob fields among them are in `_SECRET_PROTO_FIELDS`. S8.5 lists every field declared under a neutral name. `DeviceMetadata.SupportedActions` keeps the Spot form: `type` is an `ExecuteActionType` whose set field number names the action (30, 31, 32 on trackers; 1, 2, 4, 5, 6, 7, 13, 14 on phones, declared as empty `ExecuteActionPhoneAction` messages), and field 2 is `supportedActionsField2` (`uint32`), because the wire carried 1 and 2. Unknown fields that remain are reported at DEBUG as `AGENTS.md` describes under **Schema-drift diagnostics**.

### S8.5 Observed fields, meaning unknown

Fields seen on the wire that Spot does not name are declared under neutral names. Nothing here states a meaning. Text and identifier-like values are never shown, only their shape.

| Path (number) | Wire type | Observed values | Circumstance | First seen |
|---|---|---|---|---|
| `DeviceMetadata.metadataField8` (8) | varint | 6, 7, 11; 2026-11-12: 7 on moto tag, Trackcard and Insta360 entries, 6 on one moto tag 2, 11 on both Pixel Buds; does not match Spot's `SpotDeviceType` | device list | 2026-11-10 |
| `DeviceMetadata.metadataField11` (11) | length-delimited | text, 19 or 44 characters; 2026-11-12: on the phone a 19-digit decimal equal to `phoneInformationField1`, on trackers 44 characters of URL-safe Base64 (32 bytes), distinct per device | device list | 2026-11-10 |
| `DeviceMetadata.metadataField13` (13) | length-delimited | text, 32 characters; 2026-11-12: 32 hex characters, distinct per device, unchanged over one off/on cycle of the locate setting on the phone (n=1) | device list | 2026-11-10 |
| `DeviceMetadata.SupportedActions.supportedActionsField2` (2) | varint | 1, 2 | device list | 2026-11-10 |
| `DeviceRegistration.registrationField15` (15) | length-delimited | text, 36 characters | device list | 2026-11-10 |
| `DeviceRegistration.registrationField22` (22) | varint | 1 | device list | 2026-11-10 |
| `DeviceRegistration.registrationField38` (38) | length-delimited | text, 7 or 11 characters | device list | 2026-11-10 |
| `DeviceRegistration.registrationField40` (40) | length-delimited | `Time` form | device list | 2026-11-10 |
| `DeviceTypeInformation.typeInformationField14` (14) | varint | 2 | device list | 2026-11-10 |
| `LocationInformation.locationInformationField1` (1) | length-delimited | form `LocationInformationActionStatus`; inner #1 (length 2) in the push that accepts a Play Sound, inner #3 (length 3) in the push that reports it executed by the tracker; read only by `sound_action_feedback_of` | sound acknowledgement pushes after Play Sound, n=2 models, 3 rings | 2026-11-30 |
| `LocationInformation.locationInformationField2` (2) | length-delimited | form `LocationInformationActionStatus`; inner #1 (length 2) in the push that accepts a Stop Sound, inner #3 (length 0) in the push that reports it reached the tracker; also after a Play Sound that did not ring: outer length 6, inner #2 (length 4), one model; read only by `sound_action_feedback_of` | sound acknowledgement pushes after Stop Sound, and after a failed Play Sound, n=2 models | 2026-12-01 |
| `LocationsAndTimestampsWrapper.reportsField5` (5) | varint | 1 | location reports | 2026-11-10 |
| `RecentLocationAndNetworkLocations.recentField7` (7) | varint | 4 | only on aggregated reports (2 cases) | 2026-11-11 |
| `RecentLocationAndNetworkLocations.recentField8` (8) | repeated varint | 1, 2, 3 (one per component on earbuds) | location reports | 2026-11-10 |
| `RecentLocationAndNetworkLocations.recentField11` (11) | repeated varint | 2, 3, 4, 8, paired with `recentField8` | does not follow the charge state shown in the app (three measurements) | 2026-11-10 |
| `GetEidInfoForE2eeDevicesResponse.eidResponseField3` (3) | length-delimited | 1 byte | account-wide EID response | 2026-11-10 |
| `GetEidInfoForE2eeDevicesResponse.eidResponseField5` (5) | length-delimited | 4 bytes | account-wide EID response | 2026-11-10 |
| `ExecuteActionType.phoneActionField1` (1) | length-delimited | empty message | phones only, inside `supportedActions` | 2026-11-10 |
| `ExecuteActionType.phoneActionField2` (2) | length-delimited | empty message | phones only, inside `supportedActions` | 2026-11-10 |
| `ExecuteActionType.phoneActionField4` (4) | length-delimited | empty message | phones only, inside `supportedActions` | 2026-11-10 |
| `ExecuteActionType.phoneActionField5` (5) | length-delimited | empty message | phones only, inside `supportedActions` | 2026-11-10 |
| `ExecuteActionType.phoneActionField6` (6) | length-delimited | empty message | phones only, inside `supportedActions` | 2026-11-10 |
| `ExecuteActionType.phoneActionField7` (7) | length-delimited | empty message | phones only, inside `supportedActions` | 2026-11-10 |
| `ExecuteActionType.phoneActionField13` (13) | length-delimited | empty message | phones only, inside `supportedActions` | 2026-11-10 |
| `ExecuteActionType.phoneActionField14` (14) | length-delimited | empty message | phones only, inside `supportedActions` | 2026-11-10 |
| `PhoneInformation.phoneInformationField1` (1) | varint | above 255 (value not logged); 2026-11-12 (n=1 phone): 19-digit decimal (62 bit), shape of the GSF Android ID, not confirmed; equal to `metadataField11` on the phone | phones, once per account | 2026-11-11 |
| `DeviceMetadata.PhoneInformation.phoneInformationField10` (10) | length-delimited | changes on every fetch, time-like (value not logged) | phone record, n=1 phone | 2026-11-12 |
| `DeviceMetadata.PhoneInformation.phoneInformationField20` (20) | varint | numbers (value not logged) | phone record, n=1 phone | 2026-11-12 |
| `DeviceMetadata.PhoneInformation.phoneInformationField21` (21) | varint | numbers (value not logged) | phone record, n=1 phone | 2026-11-12 |
| `DeviceMetadata.PhoneInformation.phoneInformationField23` (23) | length-delimited | text, 32 hex characters, stability not measured (value not logged) | phone record, n=1 phone | 2026-11-12 |
| `DeviceMetadata.PhoneInformation.phoneInformationField36` (36) | length-delimited | the phone's location, encrypted with the key of the request, form `PhoneLocationEnvelope` (value not logged); see S8.6 | only in the push answering phone action 4, n=1 phone | 2026-11-14 |
| `PhoneLocationEnvelope.phoneLocationEnvelopeField3` (3) | varint | 1 | n=1 phone, 7 pushes | 2026-11-14 |
| `PhoneWifiInformation.phoneWifiInformationField2` (2) | varint | small numbers (value not logged) | n=1 phone | 2026-11-14 |
| `PhoneSimInformation.phoneSimInformationField2` (2) | varint | small numbers (value not logged); absent on 2026-11-14 | n=1 phone | 2026-11-15 |
| `ExecuteActionPhoneLocate.phoneLocateField1` (1) | length-delimited | 16 random bytes, new for each request; the AES-128-CBC key of the answer (value not logged) | sent with phone action 4, n=1 phone | 2026-11-14 |

### S8.6 Phone and tracker records in the device list (measured 2026-11-12)

Measured on one account with one phone and several trackers, and on a second account that lists the same phone. No value of a personal field is shown here. "Personal data" means the field is hidden from developer output and never logged: by name in `_SECRET_PROTO_FIELDS`, or, for `information` (26), because the enclosing `DeviceMetadata.phoneInformation` is hidden as a whole.

**Phone record** (`DeviceMetadata.phoneInformation`, form `DeviceMetadata.PhoneInformation`):

| Field (number) | Declared name | Observation | n, date | Personal data |
|---|---|---|---|---|
| `DeviceMetadata.PhoneInformation` (2) | `firstRegistrationDate` | equals the first-registration date the Find Hub app shows; read in the lists of two accounts; predates every canonical ID of that phone | n=1 phone, 2026-11-12 | yes |
| `DeviceMetadata.PhoneInformation` (3 to 6) | `modelNumber`, `manufacturer`, `codename`, `carrier` | Spot names, observed and confirmed | n=1 phone, 2026-11-12 | no |
| `DeviceMetadata.PhoneInformation` (7) | `imei` | matches the IMEI shown on the device; length-delimited on the wire in 22 of 22 records, so declared `bytes` (Spot: `int32`) | n=1 phone, 2026-11-12 | yes |
| `DeviceMetadata.PhoneInformation` (10) | `phoneInformationField10` | changes on every fetch, time-like | n=1 phone, 2026-11-12 | hidden, meaning unknown |
| `DeviceMetadata.PhoneInformation` (20, 21) | `phoneInformationField20`, `phoneInformationField21` | numbers | n=1 phone, 2026-11-12 | hidden, meaning unknown |
| `DeviceMetadata.PhoneInformation` (23) | `phoneInformationField23` | text, 32 hex characters, stability not measured | n=1 phone, 2026-11-12 | hidden, meaning unknown |
| `DeviceMetadata.PhoneInformation` (26) | `information` | a copy of the account's device entry (canonical ID, name, secrets creation time, account e-mail address) | n=1 phone, 2026-11-12 | yes |
| `PhoneInformation` (1) | `phoneInformationField1` | 19-digit decimal (62 bit), shape of the GSF Android ID, not confirmed; unchanged before, during and after one off/on cycle; equal in the lists of two accounts | n=1 phone, 2026-11-12 | yes |
| `DeviceMetadata` (11) | `metadataField11` | 19-digit decimal equal to `phoneInformationField1` | n=1 phone, 2026-11-12 | hidden, meaning unknown |
| `DeviceMetadata` (12) | `fetchTime` | equal to the request time | n=1 phone, 2026-11-12 | no |
| `DeviceMetadata` (13) | `metadataField13` | 32 hex characters, unchanged over one off/on cycle | n=1 phone, 2026-11-12 | hidden, meaning unknown |

**Answer to a locate request** (phone action 4, one phone, one push on 2026-11-14 and six on 2026-11-15). A phone without a canonical ID is reached through `ExecuteActionScope.phone` (field 1, `phoneInformationField1` set) with type `ANDROID_DEVICE`; action 4 carries 16 random bytes (`ExecuteActionPhoneLocate.phoneLocateField1`). The phone answers with a push to the requesting client whose phone record carries these fields:

| Field (number) | Declared name | Observation | n, date | Personal data |
|---|---|---|---|---|
| `DeviceMetadata.PhoneInformation` (30) | `wifiInformation`, form `PhoneWifiInformation` | field 1 (`ssid`) equals the name of the Wi-Fi network the phone is connected to, in double quotes; field 2 small numbers, meaning unknown; shown as the phone's Wi-Fi network sensor, without the quotes | n=1 phone, 7 pushes, 2026-11-14/15 | yes |
| `DeviceMetadata.PhoneInformation` (31) | `simInformation`, form `PhoneSimInformation` | field 1 (`simDisplayName`) equals the user-defined name of SIM 1; several SIMs not measured; not read by the integration | n=1 phone, 3 pushes, 2026-11-15 | yes |
| `DeviceMetadata.PhoneInformation` (32) | `batteryInformation`, form `PhoneBatteryInformation` | field 1 (`batteryLevel`) equals the battery level in percent shown by the phone (5 of 5 pushes with a reference value, three distinct values); shown as the phone's battery sensor; a level of 0 is not on the wire (proto3 default) | n=1 phone, 2026-11-15 | no |
| `DeviceMetadata.PhoneInformation` (36) | `phoneInformationField36`, form `PhoneLocationEnvelope` | `{2: {1: ciphertext, 32 bytes; 2: IV, 16 bytes}, 3: 1, 4: Time}`; AES-128-CBC with the key of the request, PKCS7 padding; the time is the location fix, 16 s to 146 s before the push | n=1 phone, 7 pushes, 2026-11-14/15 | yes |
| `PhoneLocationPlaintext` (1, 2) | `position` (`latitude`, `longitude` as `double`), `accuracyMeters` (`float`) | 25 bytes; `accuracyMeters` equal to the accuracy the phone reported for the same fix (2 fixes) | n=1 phone, 2026-11-14/15 | yes (position) |

**Phone with a canonical ID in its owner's account** (2026-11-16). Addressed through `ExecuteActionScope.phone` with the Android ID from the owner's own device list and action 4, a phone that Google lists with a canonical ID answers with the same fields 30, 32 and 36 as above (n=1 phone). The answer to the tracker locate request for the same phone carries an empty `phoneInformation` (n=2 requests), so the battery level and the Wi-Fi name come only through action 4. Values are not recorded here.

**Tracker entries:**

| Field (number) | Declared name | Observation | n, date | Personal data |
|---|---|---|---|---|
| `DeviceMetadata` (8) | `metadataField8` | 7 (moto tag, Trackcard, Insta360), 6 (one moto tag 2), 11 (both Pixel Buds); does not match Spot's `SpotDeviceType` | n=1 account, 2026-11-12 | no |
| `DeviceMetadata` (10) | `fastPairInformation`, form `DeviceMetadata.FastPairInformation` | only on one Fast Pair entry (Pixel Buds Pro), about 800 bytes; its only sub-field is 11 in the shape of `DeviceInformation`: 10.11.1 (registration with name, image, key material and field 2 = 26, Spot `DEVICE_TYPE_EARBUDS`) and 10.11.3 (access); 10.11.2 (location) not observed | n=1 device, 2026-11-12 and 2026-11-17 | hidden, key material |
| `DeviceMetadata` (11) | `metadataField11` | 44 characters of URL-safe Base64 (32 bytes), distinct per device | n=1 account, 2026-11-12 | hidden, meaning unknown |
| `DeviceMetadata` (12) | `fetchTime` | equal to the request time | n=1 account, 2026-11-12 | no |
| `DeviceMetadata` (13) | `metadataField13` | 32 hex characters, distinct per device | n=1 account, 2026-11-12 | hidden, meaning unknown |
| `identifierInformation.type` | `IDENTIFIER_FASTPAIR` (5) | on one Pixel Buds Pro entry; number and name follow Spot's `DeviceType.FASTPAIR_DEVICE = 5` | n=1 device, 2026-11-12 | no |

**Effect of the locate setting** (one phone, three off/on cycles, 2026-11-12). While the Find Hub setting that allows the device to be located (German UI: "Standortermittlung für Gerät zulassen"; English label not verified) is off, the device list keeps the phone's entry without a canonical ID, so the integration does not locate it (three cycles). When the setting is turned back on, Google returns a new canonical ID (three cycles, three new IDs). On the one cycle measured before and after, the identity key (EIK) and the ring key changed. `firstSecretsCreationDate` (33) and `registrationField40` (40) carried the minute the setting was turned back on (two cycles). `phoneInformationField1`, `metadataField11` and `metadataField13` kept their values before, during and after one cycle and were equal in the lists of two accounts. `firstRegistrationDate` was read after the third cycle, in the lists of both accounts; it equals the first-registration date the Find Hub app shows, which predates every canonical ID of that phone, so no cycle re-created it (inferred from the date). The first own location report after a cycle decrypted with the new key; the cycle alone did not produce `InvalidTag` (n=1). Today the integration creates a new device for the new canonical ID and removes the old one after two consecutive complete device lists no longer show it (root `AGENTS.md`, stale devices).

**Fast Pair identifier path** (one device, 2026-11-12). One earbud entry (Pixel Buds Pro) carried `identifierInformation.type = 5`, declared as `IDENTIFIER_FASTPAIR` after Spot's `DeviceType.FASTPAIR_DEVICE = 5`. Its canonical ID sits at `identifierInformation` field 5 -> 2 -> 1 -> 1 (`fastPairInformation`, form `FastPairInformation`, shaped like `PhoneInformation` without field 1), not in field 1 (phones) or field 3 (trackers). Whether the entry also carries field 3 was not measured. The integration reads the canonical ID from field 5 (`decoder.py`). `IdentitfierInformation` field 5 and `DeviceMetadata` field 10 share one name, so fastPairInformation (both fields) is withheld from developer output by name.

---

## S9. State Machines & Failure Models `⟦STATE_MACHINES⟧`

**Provisioning (conceptual):**

```text
Unpaired → FastPair(AccountKey) → Provisionable → SetEIK → Beaconing(EID rotation)
Failure classes:
- wrong wrapper vs. raw EIK (integration error)
- missing setup_epoch / wrong timebase anchor
- clock skew handling if using wall time instead of "seconds since setup"
```

**Finder upload path (conceptual):**

```text
Scan → Observe advert(UT,EID,flags) → Compute truncatedEID → Gate/Throttle → Encrypt → Upload → Retry
```

**Owner retrieval path (conceptual):**

```text
Fetch secrets → Unwrap EIK (if wrapped) → Precompute rolling EIDs → Fetch ciphertext → Decrypt → Aggregate → Display
```

---

## S10. Security Notes & Best Practices `⟦SECURITY_NOTES⟧`

* **Key hygiene:** treat EIK as a root secret; isolate derived keys by purpose; never reuse AEAD nonces across domains. (Google, n.d.; Böttger et al., 2025). ([Google for Developers][2])
* **Implementation pitfall (observed):** do not log raw keys/wrappers outside diagnostics; when diagnosing, prefer *lengths, hashes, and offsets* over full hex dumps.
* **Timebase correctness:** implement “seconds since setup” as the authoritative counter for EID derivation; treat Unix epoch only as an outer reference. (Böttger et al., 2025). ([Pet Symposium][1])
* **Resolver robustness:** rolling window (prev/current/next) is mandatory due to jittered rotations. (Böttger et al., 2025). ([Pet Symposium][1])

---

## S11. Open Points / Not Publicly Specified `⟦OPEN_POINTS⟧`

* Exact semantics and cryptographic definition of **UT byte** and **hashed flags** across accessory generations (unless you hold the applicable partner spec revision).
* Exact format of **60-byte EIK wrapper** (nonce/tag sizing, AAD rules, versioning) beyond the confirmed AES-GCM structure; capture detailed layout once more test vectors are recorded.
* Precise REST endpoints, headers, attestation details, and server retention policies (subject to change).
* Multi-component devices (S3.4.1): what the series 0, 1, 2, 254, 255 stand for and why they differ from Spot's enum; the meaning of the decoded flags value `0x02`; whether Google accepts finder reports on these EIDs; whether other models and firmware use the same derivation and series.

---

## S12. Operational Behavior & Logs `⟦OP_LOGS⟧`

**Purpose:** Provide anonymized, real-world resolver traces showing the rolling-window logic, offset interpretation, and `0x40` frame format.

### S12.1 Anonymized hit sequence (0x40 legacy frame)

```text
2025-12-21 13:16:32.531 INFO (MainThread) [custom_components.googlefindmy.eid_resolver] HIT: device=device_id_1 canonical=canonical_id_1:beacon_guid_1 reversed=False offset=-1759955231 eid_prefix=561cb584
2025-12-21 13:16:32.532 WARNING (MainThread) [custom_components.bermuda] FMDN RAW SPY: Scanner BT Scanner 6 Lab -> AA:BB:CC:DD:EE:FF | Data: 40a1b2c3d4e5f60718293a4b5c6d7e8090a1b2c3d4e5
2025-12-21 13:16:32.533 INFO (MainThread) [custom_components.googlefindmy.eid_resolver] HIT: device=device_id_2 canonical=canonical_id_1:beacon_guid_2 reversed=False offset=-1748949279 eid_prefix=a1b2c3d4
2025-12-21 13:16:32.533 WARNING (MainThread) [custom_components.bermuda] FMDN RAW SPY: Scanner BT Scanner 6 Lab -> 11:22:33:44:55:66 | Data: 40c03146443e20a49e2a2a6711a6c87641b8e8a68bdc
```

### S12.2 Interpretation

* `Data: 40…` — `0x40` is the **Frame Type / UT byte** for the legacy 160-bit advert. The following **20 bytes** encode the EID, and the final **1 byte** carries hashed/flag bits, for a total of 22 bytes in the service data payload.
* `HIT` — the resolver found the broadcast EID in the **precomputed rolling window (previous/current/next)** derived from the unwrapped 32-byte EIK.
* `offset` — `matched_window_start - expected_window_start`, a whole number of rotation periods in seconds. Captures from versions before this definition also carry the seconds since the window began. Negative values show an earlier window (beacon clock behind or rotation delayed by jitter); positive values a later one. The resolver records the offset for diagnostics while accepting matches in adjacent windows so jitter and clock skew do not cause false negatives.
* **Anonymization:** Device IDs, canonical IDs, MAC addresses, and EID payloads above are redacted into realistic placeholders while preserving structure (0x40 prefix, 20-byte EID body, 1-byte flag) to illustrate the frame format without exposing production data.

---

## S13. On-demand Beacon Actions Diagnostic `⟦BEACON_DIAGNOSTIC⟧`

`googlefindmy.read_beacon_state` (administrators only, always returns a response) asks a tracker directly what it holds. Nothing runs unless it is called: no timer, no listener, no entity, and the module logs at DEBUG only.

**Operations.** The set is closed in code (`beacon_actions.DataId`): `0x00` read beacon parameters, `0x01` read provisioning state, `0x06` read ringing state. Setting or clearing the EIK, ringing, reading the EIK and unwanted-tracking commands are rejected before any GATT access (`beacon_actions._BeaconSession.run`). Each operation reads a fresh nonce, writes the request, waits for the notification and verifies its authentication segment.

**Finding the tracker.** Connectable `0xFE2C` advertisements whose account key filter holds the device's account key; the newest sighting wins, RSSI only breaks ties, because the cache keeps a tracker's previous address and its older RSSI can be the stronger one. If a connection fails, the selection repeats and the next address gets its turn, up to three tries within `timeout`. Untried addresses share the time, each try is capped at 25 s, and up to 10 s stay reserved for the reads; `connection_attempts` lists the tries with masked addresses. An address, also a lone one, is tried again only when no untried one is left. The filter is probabilistic: another device can match by chance (roughly 1 in 40 000 per frame for a filter holding one key, more for fuller filters), and it would then see a nonce answered with an HMAC, nothing it could derive a key from. A completely full filter never matches. The spec does not promise such frames for every provisioned tracker (a locator tag may stop them after reading the beacon parameters following a power loss), so `address` can name the target; `filter_checked` is then `false`.

**Reading the result.**

| `eik_set` | `eik_matches` | `is_owner` | Meaning |
|---|---|---|---|
| `true` | `true` | any | The tracker holds this EIK. With `eid_check.result: match` the derivation is known; with `no_match` it differs |
| `true` | `false` | `false` | Another EIK and this account key is not the owner key: the tracker likely belongs to another setup |
| `true` | `false` | `true` | Another EIK although this key is the owner: the integration likely reads the wrong key |
| `false` | `false` | any | Not provisioned; the unauthenticated error says nothing about the key here |
| `null` | `true` | `null` | The tracker holds this EIK, but `0x01` was not verified: the account key is missing or not accepted, see `operations` |
| `null` | `null` | `null` | `0x01` was not verified and `0x06` decided nothing, see `operations`. Not a verdict on the EIK |
| any | `null` | any | Undecided (timeout, transport error, malformed or skipped operation), see `operations`. Never read this as a foreign key |

`eid_check` also tries the measured component series (S3.4.1): `component` names the series of a match, and is `null` for the EIK series and for no match; `components_checked` counts these comparisons apart from `variants_checked`. The derivation search has a key family `sha256_eik_label_<s>_component_<c>`, so another label or series shows up by name without a code change.

`connection` says how far the run got: `no_matching_frame`, `no_account_key_for_search`, `device_not_connectable`, `timeout`, `connection_failed`, `gatt_setup_failed` (the fields above are then absent) or `connected`.

`eik_matches` is `false` only after a `0x06` write was rejected with `0x80` on a link where `0x01` verified. The spec also returns `0x80` for an unprovisioned Provider, and over an ESP32 proxy the same number can be the local `ESP_GATT_NO_RESOURCES`; a verified `0x01` on the same link makes that less likely but cannot exclude it, so repeat a `false` before acting on it. `eid_check` compares the reported EID with every variant for the windows around the tracker's clock, because rotation happens 1 to 204 s after the calculated boundary.

**Responses the parser does not know.** If `0x01` fails the format check, `operations.read_provisioning_state.response` gives `stage` (`nonce`, `frame`, `length`, `auth`), `frame_length`, `data_length_field`, `additional_length` and `auth_valid`; an authenticated frame adds `flags_byte` and the first five data bytes. `eid_check` then also tries the 20 and 32 bytes after the first byte, or the whole data if it is exactly that long, and carries `inferred_form: true`: the specification does not define that form, so a match proves the EID, not the layout. `include_raw_response: true` adds the whole frame as `raw_frame`, which holds the full current EID.

**Searching the counter.** The specification clears the low 10 bits of the clock, and `eid_check` follows it. With `search_seconds` above 0 the action looks second by second around the clock, with the low bits left in place, for the counter that yields the reported EID, the EID the chosen address advertises, or `search_eid`. `eid_search` gives `result` (`match`, `no_match`, `time_budget_exhausted`, `no_eik`, `no_clock`, `no_target`) and on a match `source`, `variant`, `counter_offset` and `counter_low_bits`. `counter_low_bits: 0` is what the specification prescribes, anything else is a tracker departing from it. The search runs after the link has closed, so it holds no proxy slot, and in an executor, so the event loop keeps running; it loads the CPU, stops after 5 minutes at the latest and keeps the action busy until then. If a calling script stops or Home Assistant shuts down, the search ends within a moment; closing the browser or losing an API connection does not stop it. Measured in a container: 400 to 2 400 counters per second for a 20-byte EID, depending on load, and less when a 20-byte and a 32-byte EID are searched together, so a day on each side takes from about 72 s to the whole budget (measured before the table of precomputed points, see "Cost" in S3.3.1; it is faster since). A result of `time_budget_exhausted` says the window was not covered, see `counters_checked`.

**Two identities.** Earbuds can run two identities under rotating addresses, both with a Fast Pair frame that matches the account key. Measured on Pixel Buds Pro 2 (firmware 6.144, case open and powered): the `locator` sends the FMDN frame and answers `0x01` with a placeholder (`00ff` and zeros), and the `audio` device announces Common Audio (`0x1853`), sends no FMDN frame and answers `0x01` with a rotating value that was not seen on air. On such a device the table above holds only for the identity whose `0x01` and `0x06` behaviour is known: `eid_check.result: no_match` at `audio` says nothing about the derivation, because that value is not the advertised EID, so compare `advertised_eid_check` at the `locator` instead. The response gives `identity_form` (`locator`, `audio`, `other`) and `advertised_tx_power` of the chosen address (`identity_form` is absent when no address was chosen and `null` without a sighting; `other` includes an FMDN service with a different frame type; both service data layouts of the resolver count, the frame type first or behind seven header bytes), and for a locator with an EID `advertised_eid_prefix` and, after a verified clock, `advertised_eid_check`. Home Assistant merges service data per address, so these can stem from an earlier advertisement of the same address. The input `identity_form` restricts the search to one of them and has no effect on a named address; `frames_other_form` counts the matches it skipped.

**The response form with one more byte.** The same earbuds answer `0x01` with 22 bytes instead of the specified 21: flags, 20 bytes, and one byte the authentication covers but the specification does not define. The parser takes that form (also 34 bytes), sets `eik_set` and `is_owner`, gives the byte as `trailing_byte`, and `eid_check` carries `inferred_form: true` when an EID was compared. A placeholder is reported as `eid_placeholder: true` and is neither compared nor searched for, also when it is advertised or supplied as `search_eid`. Only the 22-byte form with a 20-byte placeholder is measured, the 32-byte forms are inferred. `protocol_version` is the version the tracker gave with its nonce.

**Searching derivations.** With `derivation_windows` above 0 the action tries other key, block and scalar forms on secp160r1 at the rotation boundaries around the clock, nearest first, against the reported EID, the advertised EID and `search_eid` (a value both reported and advertised has `source: reported`). These are guesses, the specification names only the EIK and Table 10. 32-byte targets are skipped, so a lone one gives `no_target`. `derivation_search` gives `result` (`match`, `no_match`, `time_budget_exhausted`, `no_key`, `no_clock`, `no_target`), the counts `windows`, `keys`, `blocks`, `scalars`, `targets`, `combinations_checked` and on a match the names `source`, `key`, `block`, `scalar` and `window_offset`, never key bytes. `no_match` says only that none of these guesses holds, and `time_budget_exhausted` that the outer windows were not reached (measured in a test container before the table of precomputed points, see "Cost" in S3.3.1: about 1600 combinations per second, so some 64 of the at most 256 windows per side fit). It runs after the connection has closed, for at most 5 minutes, and after a counter search if one was asked for, so a call can take 10 minutes more than one without searches; other beacon diagnostics are refused as busy meanwhile.

**Owner account key.** The spec says: "The Provider chooses one of the existing account keys as the owner account key the first time a Seeker accesses the Beacon Actions characteristic. The chosen owner account key can't be changed until the Provider is factory reset." Use the diagnostic on trackers that are already set up.

**Privacy.** Keys never appear in logs, responses or errors. The response carries the masked address and the first four bytes of the EID, unless `include_raw_response` asks for the whole frame. `search_eid` is never echoed, and an EID the chosen address advertises only by its first four bytes.

## S14. Key Material Check `⟦KEY_CHECK⟧`

`googlefindmy.check_device_keys` (administrators only; returns a response, or a translated error for a device without a coordinator) compares the key material the integration holds for one tracker with itself and, on request, with what Google lists. It answers one question for a tracker that is heard over Bluetooth but never matched: is the identity key the resolver derives EIDs from the one Google stores for the device? Nothing runs unless it is called, and the module (`key_check.py`) writes no log record.

**Sources.** The resolver gets a device's keys from the coordinator (`IdentityOperations.get_active_device_identities`), which reads three places in a fixed order and takes the first that has a value. That order holds for the plaintext identity key, the encrypted identity key and the pairing date alike. The check reads each place on its own:

| Source | What it is | Survives a restart |
|---|---|---|
| `cache` | The coordinator's record per device, written by the decrypt path. Its plaintext key is the one the newest decrypted location response carried | No. After a restart the tracker entity primes the record with its last position only; the key fields are empty until the next location response |
| `live` | The device's row in the current coordinator data | No |
| `last` | The device's row in the last device list | No |
| `fresh` | With `refresh: true`: the registration in a device list fetched for this call | Not kept at all |

For every source that carries an encrypted identity key the check decrypts it in the forms the location path tries (owner key and shared key, both bit-flip states, the envelope form bound to the Google id), so for the 60-byte form, which AES-GCM authenticates, `decrypts_to` is what a location response with that encrypted key would yield. A 48-byte blob (AES-CBC without authentication) "decrypts" under any key, so for it `decrypts_to` lists every form's result, while the location path keeps one result per bit-flip state, the one under the owner key; the extra keys are noise, and a `matches: true` reached through one of them is not a key the integration uses. It does not run that path (`async_retrieve_identity_key`), because its failure path may clear the cached owner and shared keys, request EID information, take the poll cycle's owner key refresh claim, record owner key version gaps and log an ERROR. The check's own decryption (`ReadOnlyKeyDecryptor` in `key_check.py`) reads the owner key and the shared key from the entry's token cache once per call and does none of that; each distinct encrypted key is decrypted once, in a worker thread. A key the cache does not hold is not fetched. For an owner key version newer than the one the cached owner key carries, the check reads the vault as the resolver does (`_resolve_owner_key`): the entry of that version in the token cache's bundle field `owner_key_versions`, unwrapped with the cached shared key, takes the place of the cached owner key. The field is read, not fetched, and the owner key is not refreshed: without a vault entry that opens, such a key does not decrypt here, and `owner_key_version` shows which version it needs.

**Response.**

* `resolver`: `identity_keys` (fingerprints of the keys the resolver would use, in the order it gets them), `pair_date`, `secrets_creation_date`. An identity that carries a plaintext key counts as it is; for one that carries only an encrypted key the check decrypts it as the resolver does (with the owner key version the identity needs, through the vault above for a newer one, the inverted blob first for an MCU tracker, the envelope bound to the Home Assistant device id, the first key that opens), but with its own decryption above instead of the resolver's owner key lookup, which can fetch or refresh the owner key (`async_resolver_identities`). Without a resolver the list is empty; `local_eid_resolution_active: false` then says that the option `local_eid_resolution_enabled` is off for every loaded entry. `error` is the class name of what that step raised (a time-out, for example), else `null`: an empty list with an `error` says the step failed, not that the resolver holds no key. `not_decrypted` lists, in the order of the identities, the class name of what each identity with an encrypted key that did not decrypt raised (the classes of `decrypt_error` below); an identity without an encrypted key is not listed. It is `[]` when none was left out and when `error` is set. Every `resolver_key_found` is `null` while the list is empty. The list holds the keys the coordinator hands the resolver now (`get_active_device_identities`); the resolver rebuilds its identities on its own refresh interval, so right after a location response it may briefly still use the previous ones.
* `sources.<name>`: `present`; `identity_keys` (fingerprints of the plaintext keys the record carries); `encrypted_identity_key` and `encrypted_account_key` (`length`, `fingerprint`); `owner_key_version`; `decrypts_to` (fingerprints); `decrypt_error` (the class name of what the decryption raised); `pair_date`; `secrets_creation_date`; `resolver_key_found`; `plaintext_matches_encrypted`. The cache adds `newest_report` (`own_report`, `date`).
* `consistent`: `identity_key` (one key is common to the resolver and every source that yields one), `encrypted_identity_key`, `encrypted_account_key`, `pair_date`, `secrets_creation_date` (the sources that hold a value all hold the same).
* With `refresh`: `fresh_error` (`null`, `device_not_listed`, `no_registration` or the class name of what the fetch raised) and `registration`:
  * `derived_keys.recovery_key`, `.ring_key`, `.unwanted_tracking_key`: `stored_length` and `matches`. The specification derives the three from the identity key (`SHA256(EIK || 0x01)`, `|| 0x02`, `|| 0x03`, first 8 bytes, S1.2) and has them stored in the backend; `matches` says whether the stored value is the one the decrypted identity key yields.
  * `key_rotation`: `present`, `length`, `parsed`, `rotation_needed`, `encrypted_entries`, `chain_limit`, `chain_followed`, `chain_error` and `rotated_keys` (per entry `encrypted_key_length`, `creation_date`, `rotation_request_date`, and from the action also `decrypted`, `chain_position`, `fingerprint`, `derived_keys` and `resolver_key_found`), read from `DeviceRegistration.keyRotationInformation` (field 29). The action decrypts each rotated key with the location path's own chain (`rotated_identity_keys`, S6.4); `chain_position` is the entry's place in the chain, oldest first, which decides which key is the newest (not the listing order and not the dates alone); `derived_keys` compares the stored derived keys with those of that rotated key alone; `resolver_key_found` says whether the resolver holds it. `encrypted_entries`, `chain_limit` and `chain_followed` are `null` when the field is absent or does not parse. With more than `chain_limit` entries that carry an encrypted key, `chain_followed` is `false`: the location path does not follow such a chain, so the check does not either. `decrypted` is `null` where the chain was not tried (over the limit, the encrypted identity key decrypted to nothing to start from, or the chain raised, whose class name `chain_error` then holds) and for an entry without an encrypted key; `false` only for an entry that opened under no key of the chain.
  * `identity_order` (from the action): `leading_key` (fingerprint of the key the location path puts first for this registration, computed with its own rule, `with_rotated_identity_keys`; once rotated keys joined the candidates it is the identity key of every location response, without them that of a response without a decryptable report, S6.4), `rotated_key_leads` (that key is a rotated one), `newest_rotated_key_leads` (it is the newest rotated key) and `resolver_key_found` (the resolver holds it); all `null` when no key leads. The chain and the order start from the keys `decrypts_to` lists for the fresh source; for a 48-byte encrypted identity key that can include keys the location path never holds (see the 48-byte note above), so there they describe what those keys would yield, not necessarily what a location response names.
  * `is_shared`, `encrypted_with_shared_secret`, `previous_key_date`, `first_secrets_creation_date`.

Every truth value is `null` where there is nothing to compare: fewer than two holders, no key on one side, nothing stored, or a stored value of another length. `null` is not `false`.

**Reading the result.**

| Finding | Meaning |
|---|---|
| `sources.cache.plaintext_matches_encrypted: false` | The record carries a plaintext key that its own encrypted key does not decrypt to: a key left over from an earlier registration. A record keeps its plaintext key when a newer payload brings none (`_METADATA_KEYS` in `coordinator/cache.py`), and the resolver reads the cache first, so it derives EIDs from that key. A fault of the integration |
| `consistent.identity_key: false` with `consistent.encrypted_identity_key: false` | The sources hold different registrations, for example a device list that changed and a record that did not follow. With `refresh`, `sources.fresh.resolver_key_found: false` then says the resolver does not use Google's current key |
| `consistent.pair_date: false` | The pairing date differs between the sources; `resolver.pair_date` shows which one the resolver computes the tracker's counter from (S3.3) |
| `registration.derived_keys.*.matches: true` for all three | Google's record agrees with itself: the decrypted identity key is the one the stored ring, recovery and unwanted tracking protection keys were derived from. If the tracker is still not matched and rejects the ring key (`read_beacon_state`, S13: `eik_matches: false`), the tracker runs on another identity key than Google stores |
| `registration.derived_keys.*.matches: false` | The integration decrypts another key than the one Google derived the stored keys from: a wrong bit-flip state or a key that was rotated |
| `matches: null` with `stored_length: 0` | The device list does not carry the derived keys for this device; the comparison cannot be made |
| `registration.key_rotation.rotated_keys` not empty | Google lists rotated identity keys for the device. The location path puts the newest one first unless the stored derived keys contradict it; then the first key they do not contradict leads, the candidates from pairing searched before the rotated keys. The key from pairing stays a candidate (S6.4). `registration.identity_order.leading_key` names the key that leads |
| `registration.identity_order.resolver_key_found: false` | The resolver does not hold the key a location response of this registration names, for example after a restart, before the next location response refilled the record with the rotated key. EIDs from that key are not matched until it does |
| `registration.key_rotation.chain_followed: false` | The registration lists more rotation entries than the location path follows (S6.4); none of them is used, and their `decrypted: null` says nothing about the entries themselves |
| `rotated_keys[].derived_keys.*.matches: true` for all three | The stored derived keys belong to that rotated key, not to the key in `encryptedUserSecrets` |
| `decrypt_error` set | The encrypted key could not be decrypted with the keys the entry's token cache holds now: `OwnerKeyNotCachedError` (no usable owner key cached, and the shared key did not open it either) or the class of what reading the owner key entry raised, `OwnerKeyVersionGapError` (no form opened it, the record's `owner_key_version` is above the version the cached owner key carries, and no vault entry for that version opened: a gap the regular path then resolves through a refresh) or `IdentityKeyNotDecryptedError` (no form opened it otherwise). A regular location response may still decrypt it |

`resolver.not_decrypted`, `sources.*.decrypt_error` and `resolver.error` are findings of the check, not an interface for error handling in scripts: they hold class names, which can change with the code, and no numeric codes.

**Limits.** The field names and forms of `keyRotationInformation`, `previousEikDate` and `firstSecretsCreationDate` are taken from a reverse-engineered schema (the open-source Spot app); the form of `keyRotationInformation` is confirmed by the observation in S6.4, the meaning of the other two by no observation; a blob that does not parse is reported as `parsed: false`, and a date is the field read as a `Time`, not a confirmed meaning. Whether the device list returns the three derived keys for a given tracker is not measured. The check cannot see what the tracker itself holds; that is S13.

**What it touches.** Nothing is sent to the tracker. Without `refresh` nothing is sent at all: the decryption reads the account name, the owner key, the shared key and, for a version gap, the bundle field `owner_key_versions` from the entry's token cache and writes nothing there, and neither the resolver's key path nor the owner key refresh throttle and version register are used. With `refresh` the device list request a regular update sends goes out, with the same account name, token cache accessors and namespace, so it reads and writes the same token cache keys; like any update, the transport can obtain or renew the access token and send the request again. It runs as long as the poll's request would, including the transport's retries and wait after an authentication failure: a time limit there would leave the transport's retry deadline in the token cache. Reading the resolver's identities goes through the coordinator's own reader (`get_active_device_identities`), which, for every caller alike, logs a WARNING and adds a diagnostics warning when a stored identity key fails to decrypt in an unexpected way. The list it returns is parsed for the response and handed to nobody: not to the coordinator, its records or the schema-drift comparison (root `AGENTS.md`, section 5). Decrypted keys stay in the memory of the call and are dropped with it, also from the decrypt path's key memory, which the check does not fill; no record or row is written. `tests/test_key_check.py::test_the_read_only_decryption_reads_the_cache_once_and_writes_nothing` pins this for a key that decrypts and one that decrypts under nothing.

**Privacy.** The response holds truth values, counts, lengths, UTC calendar dates, owner key versions, class names and fingerprints. It holds no key, no EID, no address, no identifier and no name. A fingerprint is the first four hexadecimal characters of `SHA-256("googlefindmy.check_device_keys" || 0x00 || value)`: 16 bits, enough to tell the few keys of one device apart (two different keys share a fingerprint once in 65 536) and of no use for finding a 256-bit key. The label keeps it from being a prefix of a value used elsewhere, because `SHA-256(EIK)` without a label is the key of own location reports (S6). Equal values give equal fingerprints across sources and calls, which is what the comparison needs. `tests/test_key_check.py::test_the_report_carries_no_key_and_is_plain_data` asserts the limits; change one only together with it.

## Appendix A — Evidence-anchored Pseudocode `⟦APPX_PSEUDOCODE⟧`

### A1. EID derivation (Measured pattern; secp160r1 default)

```text
input:
  EIK (32B), K (e.g., 10), t = seconds_since_setup

1  ts_u32   = t mod 2^32
2  ts_mask  = ts_u32 & ~((1<<K)-1)           # clear lower K bits
3  B        = 0xFF*11 || byte(K) || u32be(ts_mask) || 0x00*11 || byte(K) || u32be(ts_mask)   # 32 bytes
4  seed     = AES-ECB-256(key=EIK, plaintext=B)     # 32 bytes
5  r        = int_be(seed) mod n_curve
6  if r == 0: r = 1
7  R        = r * G
8  EID      = x(R) encoded big-endian, width = 20 bytes (secp160r1) or 32 bytes (p256)
```

### A2. Rolling-window resolver (Measured necessity due to jitter)

```text
for each device:
  for window in {prev, current, next}:
     t_rel = seconds_since_setup_at(window_anchor)
     eid   = EID(EIK, t_rel)
     cache[eid] = device_id
```

### A3. Unwrap before EID (Observed in your integration)

```text
input:
  encryptedIdentityKey (len observed: 60 bytes)
output:
  EIK (32 bytes)

1  EIK = AES-GCM-Unwrap(owner/account-bound key material, encryptedIdentityKey, aad?, nonce?, tag?)
2  assert len(EIK) == 32
3  proceed with A1
```

---

## References (URLs)

```text
Peer-reviewed research:
- Böttger et al. (2025). PoPETs 2025 paper (PETS): https://petsymposium.org/popets/2025/popets-2025-0147.pdf

Official / product communications:
- Google Security Blog (2024). Unwanted tracker alerts / protections: https://security.googleblog.com/2024/05/multi-layered-user-protections-from-unwanted-tracker-alerts.html
- Android Help (n.d.). Find unknown trackers: https://support.google.com/android/answer/13658562?hl=en

Developer documentation (public summaries / partner docs landing):
- Google Developers (n.d.). Find Hub / Fast Pair extensions (Find Hub network specs): https://developers.google.com/nearby/fast-pair/specifications
- Google Developers (n.d.). Find Hub landing page: https://developers.google.com/nearby/fast-pair/landing-page-find-hub

Standards context:
- IETF DULT WG: https://datatracker.ietf.org/group/dult/

Marketing context:
- Android Find Hub overview: https://www.android.com/learn-find-hub/
```

[1]: https://petsymposium.org/popets/2025/popets-2025-0147.pdf "Okay Google, Where’s My Tracker? Security, Privacy, and Performance Evaluation of Google's Find My Device Network"
[2]: https://developers.google.com/nearby/fast-pair/specifications/extensions/fmdn "Find Hub Network Accessory Specification  |  Fast Pair  |  Google for Developers"
[3]: https://security.googleblog.com/2024/04/find-my-device-network-security-privacy-protections.html "
Google Online Security Blog: How we built the new Find Hub network with user security and privacy in mind
"
[4]: https://petsymposium.org/2025/paperlist.php "Privacy Enhancing Technologies Symposium 2025"
