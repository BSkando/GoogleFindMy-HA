# Google Find My Device – Ephemeral Identifier Resolver API

This document describes the **Ephemeral Identifier (EID) Resolver API** exposed by the `googlefindmy` Home Assistant integration. It is intended for developers of other integrations – for example, a local BLE scanner such as **Bermuda** – that want to map **Find My Device Network** (FMDN) ephemeral identifiers to specific Home Assistant devices.

---

## Stable device identifier (state API)

Third-party consumers must anchor on the `google_device_id` state attribute when they want to correlate Google Find My trackers with external data sources.

* **Why?** BLE MAC addresses and other transport identifiers rotate for privacy and are intentionally omitted from state. Relying on them causes duplicate devices whenever a tracker reboots or rotates.
* **What to use instead?** `google_device_id` is the stable, obfuscated identifier already used in the Home Assistant device registry. It does not change across reboots or rotation cycles.
* **Availability.** Every tracker entity publishes `google_device_id` in its state attributes alongside diagnostic metadata.

### Example: template usage

Use `google_device_id` as the join key when correlating Google Find My Device trackers with other data sources:

```jinja
{% set tracker_id = state_attr("device_tracker.find_my_keys", "google_device_id") %}
{% if tracker_id %}
  {{ "Found stable tracker ID: " ~ tracker_id }}
{% else %}
  {{ "Tracker not yet initialized" }}
{% endif %}
```

When deduplicating devices or wiring interoperability (for example, a Bermuda BLE scanner that resolves EIDs to trackers), prefer `google_device_id` over `mac`, `source_type`, or any other rotating attribute.

---

## Overview

Some Google Find My–compatible devices periodically broadcast **rotating BLE identifiers** (EIDs). These identifiers:

* Change on a fixed rotation period with device-chosen jitter.
* Are derived from a per-device secret key (EIK).
* Are not directly stable device identifiers.

The `googlefindmy` integration already knows:

* Which Find My devices exist.
* Their identity keys (wrapped or raw).
* Which devices are enabled and not ignored in Home Assistant.

The **EID Resolver API** exposes this knowledge to other integrations so that, given a raw EID from a BLE scan, you can efficiently resolve it to:

* A **Home Assistant device registry ID** (`device_id`).
* The owning **config entry** (`config_entry_id`).
* The device’s **canonical integration ID** (`canonical_id`).

The resolver precomputes EIDs for sliding windows around the current rotation (past, present, and future) to absorb rotation jitter and clock drift, then stores them in an in-memory lookup table. DIY microcontroller trackers (`is_mcu_tracker`) additionally get one fixed window at counter 0 (`mcu_static`), because their firmware advertises a constant EID. Resolution is a constant-time map lookup and never performs cryptographic work on the hot path.

---

## Python API Usage

### Accessing the resolver from Home Assistant

```python
from custom_components.googlefindmy.const import DATA_EID_RESOLVER, DOMAIN
from custom_components.googlefindmy.eid_resolver import EIDMatch, GoogleFindMyEIDResolver

bucket = hass.data.get(DOMAIN)
resolver: GoogleFindMyEIDResolver | None = None
if isinstance(bucket, dict):
    candidate = bucket.get(DATA_EID_RESOLVER)
    if isinstance(candidate, GoogleFindMyEIDResolver):
        resolver = candidate
```

The resolver is also missing when the user switched off local Bluetooth resolution (option `local_eid_resolution_enabled`) for every account, and switching the option or reloading an entry can replace the instance. Look it up again for each use and treat `None` as "no match available".

### Resolving an EID

```python
if resolver:
    # eid_bytes is the raw BLE payload slice, e.g., bytes.fromhex("ab…")
    match: EIDMatch | None = resolver.resolve_eid(eid_bytes)
    if match:
        _LOGGER.debug(
            "Matched EID to device_id=%s (entry=%s, canonical=%s, offset=%ss, reversed=%s)",
            match.device_id,
            match.config_entry_id,
            match.canonical_id,
            match.time_offset,
            match.is_reversed,
        )
```

### Return value

`resolve_eid(eid_bytes: bytes, *, ble_address: str | None = None, observed_at: float | None = None, rssi: int | None = None) -> EIDMatch | None`

The keyword arguments are optional and backward-compatible:

* `ble_address` — BLE MAC address of the advertising device; when given, it is stored for a future direct GATT connection (`get_ble_scan_info`).
* `observed_at` — advertisement time on the `time.monotonic()` clock (what Home Assistant hands over as `BluetoothServiceInfoBleak.time`). When given, every observation timestamp the resolver records for the match (battery state, scan info, lock confirmation) is the advertisement time; when omitted, the observation is dated at the moment of the call; a value ahead of `time.monotonic()` is clamped to the moment of the call on both clocks. This matters because Home Assistant replays the last advertisement of every known address when a callback is registered (up to 15 minutes old for non-connectable sources) and restores that history across restarts: without `observed_at`, a replayed sighting would count as seen *now*. Observations need not arrive in order (Home Assistant before 2026.8 replays the history in dict order, and a rotating tracker can have several addresses in it): a sighting older than the one already on record for the device is ignored by all three writers, so the recorded state does not move backwards. Battery state, scan info and the lock's drift/`last_seen_at` guard order sightings on the monotonic clock, so a wall-clock correction backwards while Home Assistant runs does not make live sightings look older (the lock confirmation that feeds the lock TTL stays on wall seconds, as does the TTL). One limit remains on the lock: its persisted stamps are whole seconds on the wall clock and the monotonic clock does not survive a restart, so after a restart every sighting up to the first accepted one is compared on the persisted second, and a sighting in the same second as the persisted one is applied in delivery order.
* `rssi` — signal strength of the advertisement in dBm. Resolution does not depend on it. The resolver keeps it in memory with the heard EID, for at most 45 minutes (an older entry is swept out on the next read of the buffer or, while advertisements keep arriving, within a minute), and shows it without the EID in the response of `googlefindmy.recover_beacon_clock`, where it tells whether a tracker held next to a scanner was heard (`docs/FMDN.md` S3.3.1). A caller that omits it is unaffected; its advertisements then count as heard without a strength.

The returned `EIDMatch` carries:

* `device_id` — Home Assistant device registry identifier.
* `config_entry_id` — Config entry owning the device.
* `canonical_id` — Stable device identifier within the integration.
* `time_offset` — Distance of the matched rotation window from the window the resolver expected when it built the table, in seconds and always a whole number of rotation periods (`0` for the expected window, negative for past windows, positive for future/precomputed windows). It does not tell how old the window is within its period.
* `is_reversed` — `True` when the advertisement used reversed byte order; the resolver stores both forward and reversed variants.
* `component` — The FMDN component series the EID belongs to, `None` for the EIK series.
* `static_eid` — `True` when the hit came from the fixed counter-0 window of a DIY microcontroller tracker (`mcu_static` in the lookup metadata's `timestamp_bases`). Neither its EID nor its BLE MAC rotates, so a caller that logs either must withhold the EID and mask the MAC (root `AGENTS.md`, section 5, "Static EIDs are not class (a)"). Set on the returned match only; defaults to `False`.

### Example usage inside another integration (Bermuda)

```python
# custom_components/bermuda/ble_scanner.py
from __future__ import annotations

from typing import Any

from custom_components.googlefindmy.const import DATA_EID_RESOLVER, DOMAIN
from custom_components.googlefindmy.eid_resolver import GoogleFindMyEIDResolver

async def async_process_eid(hass, eid_bytes: bytes) -> dict[str, Any] | None:
    bucket = hass.data.get(DOMAIN)
    if not isinstance(bucket, dict):
        return None

    resolver = bucket.get(DATA_EID_RESOLVER)
    if not isinstance(resolver, GoogleFindMyEIDResolver):
        return None

    match = resolver.resolve_eid(eid_bytes)
    if match is None:
        return None

    return {
        "device_id": match.device_id,
        "config_entry_id": match.config_entry_id,
        "canonical_id": match.canonical_id,
    }
```

---

## BLE Battery State API

When a BLE advertisement contains the optional **hashed-flags byte**
(the byte immediately after the 20-byte EID), the resolver automatically
decodes the battery level and stores it.  External integrations do not
need to decode flags themselves.

### Reading battery state

```python
from custom_components.googlefindmy.eid_resolver import BLEBatteryState

if resolver:
    # IMPORTANT: device_id must be the canonical_id (Google API device ID),
    # i.e. device["id"] from the coordinator snapshot.
    # This is NOT the HA device registry ID (match.device_id).
    state: BLEBatteryState | None = resolver.get_ble_battery_state(canonical_id)
    if state:
        _LOGGER.info(
            "Battery: %d%% (raw=%d, uwt=%s, observed=%.0f)",
            state.battery_pct,
            state.battery_level,
            state.uwt_mode,
            state.observed_at_wall,
        )
```

### `BLEBatteryState` fields

| Field | Type | Description |
|-------|------|-------------|
| `battery_level` | `int` | Raw FMDN 2-bit value: 0=UNSUPPORTED, 1=NORMAL, 2=LOW, 3=CRITICALLY_LOW |
| `battery_pct` | `int \| None` | Mapped percentage: 100, 25, 5, or None (unsupported) |
| `uwt_mode` | `bool` | `True` if Unwanted Tracking protection is active |
| `decoded_flags` | `int` | Fully decoded flags byte (after XOR) |
| `observed_at_wall` | `float` | Wall-clock time of the BLE observation: of the advertisement when the caller passes `observed_at` to `resolve_eid` (on a history replay this is the original sighting), otherwise of the call; Bermuda passes no `observed_at`, so there it is the processing time |
| `observed_at_monotonic` | `float` | The same observation on the `time.monotonic()` clock; the ordering key by which the writer keeps the newest sighting (default `-inf` for states built elsewhere) |

### Identity model — which ID to use

The resolver stores battery state keyed by **`canonical_id`** (the Google
API device identifier, e.g. `01KBBxxx:aaaaaaaa-…-bbbbbbbb`).  This is
the same value as `device["id"]` in the coordinator snapshot.

**Do not** use `EIDMatch.device_id` (the HA device registry ID) as the
lookup key — it is a different identifier and the lookup will return
`None`.

See `docs/BLE_BATTERY_SENSOR.md` for a detailed architecture description
and lessons learned.

### Payload requirements for battery decoding

For battery decoding to work, the BLE scanner must pass the **full raw
payload** (including the hashed-flags byte) to `resolve_eid()`.  If only
the bare 20-byte EID is passed, EID resolution will succeed but the
battery state will not be decoded.

Bermuda's `extract_raw_fmdn_payloads()` already preserves the full
payload.  Other scanners should ensure they do not strip trailing bytes.

---

## Technical Specification

This section details the cryptographic construction and frame layout of the EIDs handled by the resolver. This information is critical for BLE scanner implementations to correctly extract the payload before calling the resolver.

### Supported EID Formats

The resolver supports the **Find Hub Network Accessory (FHNA)** specification and handles various payload formats transparently, including explicit `EidVariant` profiles from `custom_components/googlefindmy/FMDNCrypto/eid_generator.py`.

#### 1. Frame Types

The Frame Type (Packet Prefix) is located at **Octet 7** of the Service Data.

* **0x40**: normal operation (unwanted tracking protection mode off).
* **0x41**: unwanted tracking protection mode active; hashed-flags bit 7 carries the same state.

The frame type is not a curve or length selector. The [Find Hub Network Accessory Specification](https://developers.google.com/nearby/fast-pair/specifications/extensions/fmdn) (retrieved 2026-10-11) ties it to the mode: "The frame type should be set to 0x41. The state is also reflected in the hashed flags section." and, on leaving the mode, "The frame type should be set back to 0x40." The EID length is derived primarily from the payload length (`_framed_eid_lengths` in `eid_resolver.py`); the frame type only decides whether the 20-byte reading is offered: always for `0x40`; for `0x41` only when the payload ends right after a 20-byte EID and an optional flags byte, so a longer `0x41` payload is sliced only as a 32-byte EID, or not at all when it is too short for one (the function's docstring states both asymmetries); the constant names `FMDN_FRAME_TYPE` (`0x40`) and `MODERN_FRAME_TYPE` (`0x41`) are historical. Field data: [`docs/UWT_FIELD_DATA.md`](UWT_FIELD_DATA.md); only 20-byte EIDs have been observed so far; no 32-byte EID observed.

#### 2. EID Lengths & Structure

* **160-bit Variant (BLE 4.x Legacy):**
  * **EID (20 bytes):** Octets 8–27.
  * **Hashed Flags (1 byte, optional):** Octet 28.
  * *Curve used:* SECP160R1.

* **256-bit Variant (BLE 5 Extended):**
  * **EID (32 bytes):** Octets 8–39.
  * **Hashed Flags (1 byte, optional):** Octet 40.
  * *Curve used:* SECP256R1 (NIST P-256).

#### 3. EID Variants (explicit)

The resolver iterates all supported formats unless a per-device lock is present:

* `LEGACY_SECP160R1_X20_BE` — 20-byte legacy EID, big-endian scalar on secp160r1.
* `SPEC_P256_X32_BE` — 32-byte EID on P-256 as the specification derives it (`r' mod n`, big-endian `r'`).
* `SPEC_P256_X20_TRUNC_BE` — 20-byte truncated x-coordinate of `SPEC_P256_X32_BE`.
* `MODERN_P256_X32_BE` — 32-byte modern EID, big-endian scalar on P-256.
* `MODERN_P256_X20_TRUNC_BE` — 20-byte truncated x-coordinate derived from P-256 (big-endian scalar).
* `MODERN_P256_X32_LE_SCALAR` — 32-byte EID with little-endian scalar input on P-256.
* `MODERN_P256_X20_TRUNC_LE` — 20-byte truncated x-coordinate derived from P-256 with little-endian scalar input.

The specification variants come first, then the `MODERN_P256_*` variants.

The scalar derivation of each variant is listed in `VARIANT_DERIVATIONS`
(`FMDNCrypto/eid_generator.py`); see "Scalar Derivation" in
[`docs/CRYPTOGRAPHY.md`](CRYPTOGRAPHY.md#scalar-derivation).

**Evidence for the little-endian variants.** No measured source reads the PRF
output `r'` little-endian: the specification, Nordic's `fp_crypto` and
Atmosic's `gfp_crypto` (which reverses the bytes before reducing) all read it
big-endian. The little-endian derivation came in with `f9bd9ece` ("Some tracker
firmware interprets the PRF output as a little-endian integer") without a
source. The variants stay because removing them would stop matching any tracker
that does advertise this way; a stored lock naming an unknown variant is
discarded, not reinterpreted.

**Binding to foreign-report readings.** A 32-byte variant is only useful if its
trackers' crowdsourced reports can also be decrypted, so each derivation used
by `SPEC_P256_X32_BE`, `MODERN_P256_X32_BE` and `MODERN_P256_X32_LE_SCALAR` is
also a reading in `P256_FOREIGN_READINGS` (`SPEC_P256_X32_BE` matches readings
1 and 2, `p256/mod_n/nonce8` and `p256/mod_n/nonce10`;
`MODERN_P256_X32_LE_SCALAR` matches readings 5 and 6,
`p256/plus1_le/nonce8` and `p256/plus1_le/nonce10`).
`TestReadingsBoundToVariants` in `tests/test_foreign_tracker_cryptor_p256.py`
enforces this.

**Truncated variants do not enable P-256 foreign reports.** A finder cannot run
P-256 ECDH from 20 of the 32 x-coordinate bytes; a report for a
`SPEC_P256_X20_TRUNC_BE` or `MODERN_P256_X20_TRUNC_*` match carries a 20-byte
`Sx`, is routed to SECP160r1 by `curve_for_coord_len(20)` and cannot be
decrypted. This integration's own finder is not such a finder: it holds the
EIK and encrypts for the full-length variant with the same curve and scalar
derivation (`_encryptable_eid` in `fmdn_finder/bermuda_listener.py`), so its
reports carry a 32-byte `Sx`. The binding test names
these variants as its exclusions, and
`test_truncated_p256_variant_reports_are_undecryptable` pins that such a
report never decrypts. Because no key can authenticate it, the decryption path
counts a 20-byte `Sx` report of a device the resolver has locked to any P-256
variant as key-neutral, not as an authentication failure, so it cannot
invalidate the cached identity key on its own. The path asks
`GoogleFindMyEIDResolver.locked_curve_name` through
`FOREIGN_READING_TRACKER.locked_curve`; the resolver registers that lookup when
it starts and removes it in `stop()`. Without a lock, or when the lookup fails,
such a report still counts as an authentication failure.

For the FMDN finder the resolver keeps, in memory only, the last sighting each
lookup match confirmed: `GoogleFindMyEIDResolver.last_confirmed_sighting(registry_id)`
returns a `ConfirmedSighting` with the variant and the window counter of the
EID the device advertised (aligned to the 1024 s rotation window) and the
wall-clock second of the sighting, or `None`. It is an observation, not a
prediction: the finder encrypts its report to that EID and sends the sighting
time, and the owner resolves the counter over the recent past and near future.
The sighting also carries the unwanted tracking protection mode the device
advertised: `uwt_mode` (`True`, `False` or `None`) and `uwt_source`
(`flags_bit`, `frame_type`, `conflict` or `unknown`). `_effective_uwt_mode()`
takes the hashed-flags bit when the flags byte was read at a known position,
otherwise the frame type (`0x41` on, `0x40` off), otherwise unknown; a flags
byte found only by guessing its position never counts. When that bit and a
`0x40`/`0x41` frame type disagree, the mode is `None` with source `conflict`.
Each sighting carries only the mode it showed itself, also within the same
rotation window: the mode can change within a window, so nothing is taken over
from an earlier sighting, and a later frame-type reading decides for itself
also after a `conflict`. The finder
sends that mode, and sends nothing without a recent sighting
or while that mode is unknown, because the upload field cannot express
"unknown". Field data behind the frame/bit reading:
`docs/UWT_FIELD_DATA.md`.
A late advertisement of an older window does not replace a newer window seen
at most one period earlier. If the older window arrives with a wall time earlier
than the newer sighting (the wall clock stepped back), the recorded sighting is
dropped, because such a late window cannot be told apart from a device that
restarted its counter; nothing is reported until the next match.
Each sighting is bound to the identity key it was matched under:
`key_fingerprint` holds a 32-byte SHA3-256 digest of a domain prefix and the
normalized key bytes (`identity_key_fingerprint()`; never the key itself and
never its SHA-256, which is the key of the device's own reports). Of the
candidate identity keys the coordinator holds for the device, the finder uses
the one with that fingerprint, and sends nothing when none has it or when the
sighting has none: the window counter belongs to the key it was matched
under, and an EID computed from another key with that counter was never
advertised. A sighting under another key replaces the recorded one whatever
its counter, because the counter starts anew after the device is paired again.
Matches of the heuristic phone path record no sighting. The method is not part of
`GoogleFindMyEIDResolverProtocol`.

The resolver also records both forward and reversed advertisements so scanners do not need to normalize byte order.

#### 4. EID Derivation Algorithm

The EID is mathematically defined as the **x-coordinate ($R_x$)** of an Elliptic Curve point $R$.

1. **PRF Input (Table 10):** A 32-byte buffer is constructed containing the Timestamp ($TS$) and the constant $K=10$ (rotation period).
   * `bytes[0..10] = 0xFF`
   * `byte[11] = 0x0A` (K=10)
   * `bytes[12..15] = TS` (Big-Endian `u32`, with the lowest 10 bits cleared)
   * `bytes[16..26] = 0x00`
   * `byte[27] = 0x0A` (K=10)
   * `bytes[28..31] = TS` (Same $TS$)

2. **Encryption:** This buffer is encrypted using **AES-ECB-256** with the ephemeral identity key. The result is a 256-bit scalar $r'$.

3. **Reduction:** $r = r' \pmod n$ (where $n$ is the order of the chosen curve), with projection rules that match each `EidVariant`.

4. **Multiplication:** Calculate the point $R = r \cdot G$ (where $G$ is the curve's generator point).

5. **Result:** The advertised EID is the x-coordinate of $R$ ($R_x$).
   * For SECP160R1: 20 bytes.
   * For SECP256R1: 32 bytes (truncated to 20 bytes for the `*_X20_*` variants).

### Key material handling (wrapped vs. raw EIKs)

Cloud responses may deliver **wrapped identity keys** (for example, 60-byte envelopes) instead of the 32-byte raw EIK required for cryptography. The resolver automatically:

* Fetches owner and shared wrapping keys.
* Tries Fast Pair MCU bit-flip handling when appropriate.
* Unwraps AES-GCM envelopes to the 32-byte raw EIK before EID generation.

Callers of `resolve_eid` do **not** need to distinguish between wrapped and raw EIK inputs; the resolver normalizes them internally.

### Robustness and rotation windows

To tolerate real-world behavior (rotation jitter, clock drift, and timebase differences between devices that track Unix time vs. “seconds since provisioning”), the resolver:

* Precomputes **previous, current, and future** rotation windows around each anchor (Unix, `pair_date`, `secrets_creation_date`).
* Adds the same windows around a learned beacon clock (`clock_anchor`) for a tracker whose clock was recovered after it left the range of its pairing date, behind it (a battery change) or ahead of it (`docs/FMDN.md` S3.3.1).
* Adds one fixed counter-0 window (`mcu_static`) for DIY microcontroller trackers, whose firmware advertises a constant EID; it is not an anchor and does not move with the clock.
* Expands the window count based on device age (drift) and configurable safety nets. Only the absolute Unix windows, off by default, also add the timezone offset.
* Needs no allowance for daylight saving time: reported dates and the current time are Unix seconds (UTC), which do not jump when local time changes.
* Caches both forward and reversed advertisements for each variant.

This sliding-window approach makes `resolve_eid` resilient to sub-minute jitter and larger offsets without requiring callers to schedule their own precomputation.

---

## Before you begin

### Requirements

To use this API, your integration must run in the same Home Assistant instance as `googlefindmy` and meet these requirements:

* `googlefindmy` integration version **1.7.0-3 or later** (EID resolution support).
* The user has set up at least one Google Find My account and devices.
* You are able to obtain the **raw EID as bytes** from your BLE stack (or convert from a hex string).

### Recommended Home Assistant manifest settings (for Bermuda)

If your integration wants to use EID resolution when available, but remain optional, declare an **ordering dependency** on `googlefindmy`:

```jsonc
// custom_components/bermuda/manifest.json
{
  "domain": "bermuda",
  "name": "Bermuda BLE Scanner",
  // Ensure googlefindmy (if installed) is initialized before you access hass.data["googlefindmy"]
  "after_dependencies": ["googlefindmy"],
  // Do NOT list it in "dependencies" unless you want to hard-require it.
  "dependencies": []
}
```
