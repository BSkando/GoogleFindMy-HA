# AGENTS.md — Authentication helpers (gpsoauth integration)

> **Scope:** `custom_components/googlefindmy/Auth/**`
>
> Applies to synchronous and asynchronous token retrieval helpers, cache utilities, and any additional gpsoauth wrappers added under this folder.

## gpsoauth stub expectations

* `gpsoauth.perform_oauth` requires the third positional argument (`android_id`) to be an **integer**. Helpers must resolve or convert IDs into the numeric representation (for example, `int(hex_value, 16)` for cached values stored as hexadecimal strings) before invoking the API. Regression tests (for example, `tests/test_adm_token_retrieval.py::test_async_request_token_uses_cached_android_id`) assert this behavior. When editing `gpsoauth.pyi`, update the stub signature to `perform_oauth(email: str, aas_token: str, android_id: int, *, service: str, app: str, client_sig: str) -> dict[str, Any]` so type checkers reflect the runtime and test contract.
* `gpsoauth.perform_master_login` mirrors the same positional types (`email: str`, `password: str`, `android_id: int`). Provide the integer form of the identifier directly—do **not** stringify the value. Stored `"0x"`-prefixed IDs must be normalized into their integer value ahead of time so downstream helpers stay consistent, and mirror the signature change in the stub when updating it.
* Both functions return a `dict[str, Any]` containing response keys like `"Token"`, `"Auth"`, and `"Error"`. Persist this annotation so mypy strict remains satisfied when parsing the response payload.

When the upstream stubs change, update this file and adjust the affected call sites so that future type-checking runs remain stable.

## Classifying selenium failures in the login flow

`auth_flow._describe_lost_session` decides whether a `WebDriverException` means
"the user closed the window" (no defect: `LoginWindowClosed`, a subclass of
`LoginAborted`) or "the driver broke" (a defect, own type and traceback). Two rules hold it
together. The first lives in `_describe_lost_session`, the second in
`request_oauth_account_token_flow`; keep both when editing either. Everything
stated below about selenium was measured against selenium 4.40.

The verdict also decides whether the window comes back. `restart_on_closed_window`
answers a `LoginWindowClosed` by opening the same sign-in window again, at most
`max_restarts` (2) times per sign-in, each time with an `[AuthFlow] … opening it
again (n of 2)` line; only the close after that propagates, and the CLI ends the
run with the cancellation message and status 130. Every other loss is not that
type and ends the run at once: a crash, an expired wait, and a window the
program closes itself after a finished sign-in. A crash taken for a closed
window would therefore be reopened twice before the user learns of the defect,
which is why `_describe_lost_session` reads the crash markers first and returns
`None` for them, so the caller re-raises the driver error instead of raising
`LoginWindowClosed`. Sign-in 2 of 2 (`KeyBackup/shared_key_flow.py`) uses the
same classifier through `lost_session_reason`. Tests:
`tests/test_login_window_restart.py`, among them
`test_a_closed_first_window_is_reopened_twice_then_aborts`,
`test_a_crash_is_not_restarted`, `test_an_expired_wait_is_not_restarted` and
`test_the_program_closing_the_window_never_restarts`.

* **A `TimeoutException` is never classified by its text; the open windows
  decide.** A window closed while a page navigates mostly arrives as `timeout`
  ("aborted by navigation", "target frame detached"): 10 of 12 closes, measured
  2026-12-10 with Chromium 154. A crashed tab sends the same code (7 of 8), so
  `_describe_lost_session` returns `None` for the type before any phrase
  matching, and `lost_session_reason(err, driver)` asks `window_handles`
  instead: empty or a lost session means closed, while a crashed tab stayed
  listed (8 of 8). The list lags behind the close (4 of 36 timeouts, up to
  0.7 s), so the helper asks again for `_WINDOW_LIST_SETTLE_S` before it calls
  the timeout a driver fault. The handlers that end a sign-in or the vault
  fetch call `lost_session_reason`; `_register_key_receiver` does not need it,
  because the navigation right after it reports a closed window. Any other
  answer leaves the timeout a driver fault with a traceback, which is the cheap
  direction of being wrong. An expired wait must never reach the helper, or a
  window closed right after the deadline would be opened again: both sign-ins
  tell it apart by identity (next rule). Known limit: a browser killed as a
  whole (SIGKILL) counts as closed. Without the type check
  running first, the navigation, the poll and the cookie read can each sell a
  stalled driver to the user as a cancellation they never made. (The e-mail
  extraction cannot: it swallows its own failures and returns `None`. Nor can
  the page wait right before it: its failures are suppressed, because the token
  is already there and must not be lost to a slow page or a closed window.) The check
  uses `isinstance`, so a future selenium subclass of `TimeoutException` is
  covered; no test pins that, because no such subclass exists today.
* **The wait's own deadline and a driver timeout raised by the predicate share
  one type,** so `request_oauth_account_token_flow` and, for sign-in 2 of 2,
  `shared_key_flow._wait_until` record the predicate's
  exception and compare by object identity. `WebDriverWait.until` lets a
  predicate's exception propagate unchanged and builds a *new* one for the
  deadline, which is what makes identity exact rather than a heuristic. A
  weaker test ("a failure was recorded") passes today and stops being correct
  the moment `ignored_exceptions` is widened.

## Linting reminder

Keep `TYPE_CHECKING` aliases only when the alias is referenced in the module. Remove stale aliases during cleanups so linting runs stay predictable and reviewers can confirm no runtime imports are hidden behind unused guards.

## Shared helper preference

When multiple modules need the same small utility (for example, `_mask_email_for_logs`), define it once in a shared helper module and import it at module scope rather than re-importing inside functions. Centralizing helpers avoids circular-import traps and prevents Ruff from flagging inline imports.

### FCM activity health helper

The FCM supervisor uses a shared activity-health helper (freshness window + snapshot structure) to decide when a client is healthy, stale, or needs a restart. Reuse the existing helper and timestamp fields (`last_activity_monotonic`, freshness window constants, snapshot shape) rather than introducing new window values or parallel health calculations so diagnostics and coordinator state remain consistent across entries.

### FCM client stop contract

The supervisor in `fcm_receiver_ha.py` calls `FcmPushClient.stop()` before every restart and drops the client afterwards, so `stop()` must leave nothing running. Keep these guarantees when changing `firebase_messaging/fcmpushclient.py`:

- When `stop()` returns, no task of the client is running, also when the listener already ended on its own (`STOPPING`/`STOPPED`), and also for a concurrent call: it waits for the `stop()` that holds `stopping_lock` instead of returning at once, then reaps whatever that call left running (it may have been cancelled midway). A leftover heartbeat task keeps the whole client and its TLS connection alive (upstream #238).
- In that case `stop()` awaits the listener instead of cancelling it, for at most `writer_close_timeout + 1` seconds; after that it cancels the listener and awaits its end. Never `await` a cancelled task directly there: the `CancelledError` would escape `stop()`, and the supervisor only catches `Exception`.
- Cancelling `stop()` itself does not cancel the listener (`asyncio.wait`, not `asyncio.gather`).
- Every listener exit arm that ends the listener on its own (not cancellation), the generic `except Exception` arm included, sets `do_listen = False`.

Regression tests: `tests/test_fcmpushclient_stop_task_cleanup.py`.

### Dead push token detector

Google can answer a locate request with HTTP 200 and still never deliver a push to the token named in that request. Measured on 2026-11-14 (issue 224 follow-up, two accounts in one Home Assistant): one account got no push at all over three restarts while every request was accepted; one `async_reregister_fcm` issued a new token (same Android id, about 4 s) and the next requests were answered by push within a second. On the healthy account 10 of 10 accepted requests were answered by push, also for a tracker with no location to report. Before upstream V1.7 all accounts shared one receiver and one token, so a dead token of one account could not show.

`FcmReceiverHA` keeps the detector; keep these rules when changing it:

- Only accepted requests count: the timeout branch of `get_location_data_for_device` calls `note_accepted_without_push(entry_id)` after `LOCATION_REQUEST_TIMEOUT_S` and still returns `[]`. A request that was not accepted (`LocationRequestNotAcceptedError`) never counts. The call is best effort (`getattr`, errors at DEBUG); the method is not part of `FcmReceiverProtocol`.
- Every push on the entry's channel resets the count, matching a request or not, with or without an FMD payload. The reset is the first statement of `_handle_notification_async`, ahead of every early return. A timeout counts only if no push arrived on the channel since its request started: the request captures `dead_token_push_generation(entry_id)` when its token is ready and hands it back with the timeout, so a push during overlapping requests is not undone by their later timeouts.
- At `FCM_DEAD_TOKEN_TIMEOUT_THRESHOLD` (3) the entry gets one re-registration through the throttled `Auth/token_refresh.async_regenerate_fcm_token` as its own tracked task, never inline in the locate path and never under `_refresh_lock` there. Its cooldown stays in force; the entry is then locked out for `FCM_DEAD_TOKEN_REREGISTER_LOCKOUT_S` (4 h, a setting). A refused re-registration (`False`) logs INFO and keeps the lockout.
- Logging: one WARNING per trigger with `entry_id` and the count, never a token, e-mail address or device name; the running count only at DEBUG (root `AGENTS.md` section 5).
- Count and lockout are in-memory and dropped in `_purge_entry_tokens`; a restart starts from zero.
- It is not the data-starvation watchdog (`_is_data_starved`, `FCM_DATA_STARVATION_S`): after 900 s without data it stops the client and lets the supervisor rebuild it from the stored credentials, which normally keeps the token (a rebuild only re-registers when the stored registration is unusable), so it does not heal a token Google no longer delivers to. Do not merge the two.

Regression tests: `tests/test_fcm_dead_token_detector.py`.

### Phone channel readiness gate

Phones that Google lists without a canonical ID are reached through phone actions 1 (ring), 4 (locate) and 5 (stop ring), addressed by their Android ID. A phone listed with a canonical ID whose entry offers action 4 uses action 4 for a manual locate only, through the same gate. Before any of the three is built, the API asks `FcmReceiverHA.async_ensure_phone_channel(entry_id, cache)`; `False` means nothing is sent. Keep these rules when changing it:

- One set of readiness steps. `_async_ensure_entry_listening` (client, supervisor, token, the wait for `STARTED` within `_max_ready_wait_s()`, the one first-locate reconnect) is shared by the tracker registration `async_register_for_location_updates` and the phone gate. Change the steps there, never in a copy.
- The phone gate never writes `_entry_last_locate_sent_monotonic` and registers no locate callback, and a phone timeout never calls `note_accepted_without_push`: a silent or switched-off phone says nothing about the push token, so it must feed neither the data-starvation watchdog nor the dead token detector. Only the tracker registration writes the stamp, ahead of the shared steps. Do not route the phone path through `async_register_for_location_updates`.
- Readiness also requires the entry's own token (`get_entry_fcm_token`, no fallback to another entry). The phone path sends only that token.
- Logging: entry id and the stage `phone_fcm_not_ready`, never a token or an Android ID (root `AGENTS.md` section 5).

Regression tests: `tests/test_phone_ring_paths.py` (gate, stamp, the shared steps on the tracker side) and `tests/test_phone_locate_flow.py`.

### Sound acknowledgement feed (ring events)

Google answers every Play Sound and Stop Sound of this instance with three pushes that carry the request UUID in `fcmMetadata.requestUuid`; push 3 reports a start executed by the tracker or a stop that reached it (`docs/PLAY_SOUND_ARCHITECTURE.md`, Path B). `FcmReceiverHA` hands these pushes to the coordinator's ring sessions, which turn push 3 of an own request into the `ring_start_confirmed` or `stop_reached_tracker` event of the tracker's **Ring** entity. Keep these rules when changing it:

- Order in `_handle_notification_async`: the dead-token reset stays the first statement (see above). After the canonical ID and the target entries are resolved, the locate callback `cb` is read from `location_update_callbacks`, then `await self._feed_sound_feedback(entry_id, canonic_id, hex_string)` runs, and only then the unchanged `if cb:` branch. The feed runs ahead of the callback branch, so a push 3 reaches the ring sessions while a locate for the same tracker is running, and the locate keeps running: the callback still gets the same push. `cb` is read before the `await`, so a locate that unregisters during the feed does not move its push to another branch.
- Account scope: `_feed_sound_feedback` asks only `self._coordinators_for_entries({entry_id})`, the coordinators of the entry whose channel delivered the push, never every coordinator that knows `canonic_id`. Another account never sees this account's pushes.
- Cost: it asks each of them `expects_sound_feedback(canonic_id)`, a read-only method of the coordinator mixin `LocateOperations` (`coordinator/locate.py`) that never raises, and keeps only those that answer exactly `True` (a `MagicMock` or partial coordinator does not count). Without one, nothing else happens: no executor job, no second parse. Otherwise it parses the push a second time in the executor (`decoder_module.parse_device_update_protobuf`), reads `decoder_module.sound_action_feedback_of` and the `requestUuid`, returns on `None` or an empty ID, and calls `coordinator.note_sound_feedback(canonic_id, request_uuid, feedback)` for each of them.
- Errors stay local: the whole feed runs in one `try`/`except Exception` (`# noqa: BLE001 - never break the push path`). A failure logs one DEBUG line with the first eight characters of the canonical ID, the entry ID (a registry identifier, root `AGENTS.md` section 5 (b)) and `describe_exception(err)`, never the payload or a token (root `AGENTS.md` section 5); the request ID is not part of the record, and the push then takes its path of before (locate callback or background update).
- Not fed: pushes that `_deliver_phone_push` takes and pushes without a canonical ID; phone rows have no ring sessions.

Regression tests: `tests/test_sound_feedback_push_routing.py` (feed with and without a locate callback, read order of `cb`, entry scope, errors, the second parse only with an open window, `expects_sound_feedback`) and `tests/test_sound_acknowledgement_push.py`.

## Token lifecycle & standalone persistence

### Token hierarchy

The integration uses a three-tier token chain derived from Google Play Services authentication:

```
Chrome Cookie (oauth2_4/***, single-use, consumed after first exchange)
  → gpsoauth.exchange_token()
  → AAS / Master Token (aas_et/***, quasi-permanent)
    → gpsoauth.perform_oauth(service=...) — repeatable indefinitely
    → ADM / Scoped Token (ya29.***, ~1 hour TTL)
      → Nova API requests
```

* **Chrome OAuth cookie:** Obtained once via `accounts.google.com/EmbeddedSetup` (see `auth_flow.py`). It is **single-use** — after `exchange_token()` consumes it, the cookie is worthless. Never overwrite `CONF_OAUTH_TOKEN` with an AAS token; `adm_token_retrieval.py:450-454` guards the OAuth-fallback path with `not startswith("aas_et/")`.
* **AAS master token:** Long-lived. Only invalidated by password change, manual revocation in Google account settings, or Google security heuristics. Can generate unlimited scoped ADM tokens via `perform_oauth()`.
* **ADM scoped token:** Short-lived (~1 hour, measured adaptively by `TTLPolicy` in `nova_request.py`). Regenerated automatically from the AAS token on expiry.

### Architecture note: OAuth fallback lives in the ADM layer

When `gpsoauth.perform_oauth()` rejects the AAS token (`InvalidAasTokenError`), the retry logic in `adm_token_retrieval.py:449-482` attempts an **OAuth fallback**: it reads `CONF_OAUTH_TOKEN`, switches `DATA_AUTH_METHOD` to `"individual_tokens"`, and retries — which causes the next iteration to call `async_get_aas_token()` → `_generate_aas_token()` → `gpsoauth.exchange_token(oauth_cookie)` to produce a fresh AAS token from the Chrome cookie.

This is architecturally an **AAS regeneration** triggered from the ADM layer. It works for HA where the Chrome cookie may still be fresh (e.g., during initial config validation), but is ineffective in standalone mode where the cookie is already consumed. A future refactor could move this fallback into `aas_token_retrieval.py` where it logically belongs; for now it is documented here so contributors understand the cross-layer dependency.

### HA vs standalone persistence

| Layer | HA mode | Standalone CLI (`main.py`) |
|-------|---------|----------------------------|
| **Volatile** | `TokenCache` (in-memory dict) | `_FileCache._data` (in-memory dict) |
| **Persistent** | `entry.data` (HA database) — survives `cache.set(key, None)` and is re-seeded on every restart (credential seed in `__init__.async_setup_entry`) | `secrets.json` — **only store**; a naive `set(key, None)` would permanently delete the value |

The seed runs in one direction only, and deliberately so: `entry.data` is the
source of truth, the cache is its mirror. A credential key the entry *lacks* is
therefore not recovered from the cache but dropped from it, because credentials
that replace older ones express "this account has no bundle / no AAS token any
more" by leaving the key out (`const.OPTIONAL_CREDENTIAL_KEYS`, written by
`config_flow._merge_credential_updates`). The one exception is an entry that
carries no credentials at all: that is the migration gap the seed exists for, and
there the cache is read back in full, with one exception. A bundle field the
runtime renews in place (`_RUNTIME_REFRESHED_BUNDLE_FIELDS` in `__init__.py`,
today only `fcm_credentials`) keeps its non-empty top-level value in the cache
instead of being replaced by the copy inside the cached bundle. Reason: that copy
predates every renewal since the bundle was stored, and the receiver's entry
write never reaches an entry without a bundle, so the older registration would
come back on every setup. An empty top-level value is still filled from the
bundle, so a cold start keeps its registration (Issue #152). Enforced by
`tests/test_credential_seed_cache_branch.py`.

The legacy migration in `async_setup_entry` relies on that exception: when it
moves the bundle into the cache, it removes **every** credential key from the
entry (`DATA_SECRET_BUNDLE`, `scanned_data`, `CONF_OAUTH_TOKEN` and
`DATA_AAS_TOKEN`), so the seed that runs right after it sees an entry without
credentials and reads the cache back. Leaving one of them behind turns the
migrated entry into "the user replaced the bundle", and the seed would drop the
bundle the migration just stored, together with the key material derived from
it. Enforced by `tests/test_legacy_migration_aas_token.py` (behaviour and an AST
guard over the migration's `pop` calls).

### Credential ownership across receiver, cache and entry

* **One place for the FCM registration in the entry.** The registration lives
  in the secrets bundle (`entry.data["secrets_data"]["fcm_credentials"]`) and
  in the token cache, never as a top-level key of `entry.data`. Earlier config
  flows stored a second copy there; nothing read it, it went stale after every
  renewal, and it kept one more exemplar of the device credential in the
  entry. No flow writes it any more, and a setup-time repair
  (`_async_strip_entry_fcm_credentials_copy` in `__init__.py`, no version
  bump, run before the legacy migration) removes a copy an older version
  stored.
  Enforced by `tests/test_fcm_credentials_entry_copy.py`, including an AST
  guard that lets `config_flow.py` name the key only to read it.

* **Detached copies.** A credential value that crosses between the FCM
  receiver, the `TokenCache` and `entry.data` is handed over as a deep copy,
  and `TokenCache` stores and returns a copy of every value that is not an
  immutable scalar, in `all()` and the module-level sync facades as well.
  Reason: the receiver edits its registration and the nested `gcm` block in
  place (`_invalidate_fcm_tokens`); a shared container would rewrite
  `entry.data` without `async_update_entry`, so neither the store nor the
  update listener would see the change. Enforced by
  `tests/test_guard_credential_entry_writes.py` (every `fcm_credentials` write
  in `fcm_receiver_ha.py` is a `copy.deepcopy` written once, and every other
  read of it only hashes it or goes through the token cache),
  `tests/test_fcm_registration_entry_sync.py` and
  `tests/test_token_cache_value_isolation.py`.
* **The entry is the durable store for a renewed registration.** The receiver
  writes only the member it owns, `fcm_credentials` in the secrets bundle,
  after leaving a
  self-write receipt (`entry_self_write`, see
  `agents/runtime_patterns/AGENTS.md`, "One owner per entry reload"). When the
  bundle holds a registration the receiver neither registered nor wrote
  itself, it leaves the entry as it is; an entry that had no bundle when the
  receiver registered counts as holding no registration. Reason: that value
  comes from a user change, usually an imported `secrets.json`, whose reload
  is already on its way; overwriting it would undo the import. An
  invalidation is written to the entry as well, before the cache. Reason: an
  entry with a bundle re-seeds the cache from it on every setup, so a
  cache-only invalidation would bring the stale tokens back on the next
  start. A failing entry write is logged as a warning and never stops the
  cache write. Enforced by `tests/test_fcm_entry_self_write_receipt.py` and
  `tests/test_fcm_registration_entry_sync.py`.

### Soft invalidation (standalone)

To bridge the architectural gap, `_FileCache` applies **soft invalidation** for the `aas_token` key (see `_SOFT_INVALIDATE_KEYS`). When `cache.set("aas_token", None)` is called during a runtime 401 recovery:

1. The key is added to `_soft_invalidated` (in-memory set).
2. `get("aas_token")` returns `None` for the remainder of the process — the runtime sees the token as invalidated and can attempt regeneration or fail fast.
3. `_save()` is **not** called — `secrets.json` still contains the AAS token.
4. On the next process start, `_soft_invalidated` is empty, so `get("aas_token")` returns the value from the file, effectively recovering the token.

This mirrors HA's two-layer model where `entry.data` preserves the AAS token even after the volatile `TokenCache` is cleared.

### When re-authentication is required

If Google genuinely revokes the AAS master token (password change, security event), no cached value can recover it. The standalone CLI logs an explicit error:

```
AAS token exchange failed with a likely-expired OAuth cookie.
The Chrome OAuth cookie is single-use and cannot be reused.
Please re-authenticate: python -m custom_components.googlefindmy --reauth
```

In HA mode, the equivalent path raises `ConfigEntryAuthFailed`, which triggers the reconfiguration UI.

## Cache key conventions

Android IDs and related identifiers stored in `TokenCache` must follow predictable, per-user keys so helpers avoid collisions between accounts:

* **AAS/FCM Android IDs:** `android_id_<username>` — always the normalized username string (entry-scoped) as the suffix.
* **FCM credential bundle:** `fcm_credentials` — contains the `gcm.android_id` value that downstream helpers normalize and cache under the key above.
* **AAS token:** `aas_token` (`DATA_AAS_TOKEN`) — the master token. In standalone mode this key is **soft-invalidated** (hidden in memory but preserved in `secrets.json`). Do not add it to hard-delete flows.
* **OAuth token:** `oauth_token` (`CONF_OAUTH_TOKEN`) — the original Chrome cookie. Must remain as-is after initial storage; never overwrite with an AAS token value.
* **Shared key:** `shared_key` — the 32-byte vault-backed key used to decrypt the owner key. In HA mode, pre-populated from the secrets bundle as `shared_key_<email>` and migrated to `shared_key` on first access. In standalone CLI mode, obtained via the interactive browser flow on first run.
* **Owner key:** `owner_key_<username>` — the decrypted owner key (hex string). Cleared during `--reauth` and during blind-refresh retries when EIK decryption fails.

When adding new cache-backed helpers under this directory, reuse these patterns (prefix + username suffix) so multi-account setups remain isolated and future helpers can retrieve existing values without guessing.

## Cookie handling

When reading cookies from external authentication flows (for example, Selenium-managed sessions), always validate both the presence and the expected type of each field before use. In particular, confirm that the `"value"` entry resolves to a `str` and raise a descriptive exception if validation fails so helpers consuming the data can rely on strict return contracts.

## Logging guardrails

* Do not attach a traceback in this package: no `exc_info=` value other than `False` or `None` (a name, `True`, an alias bound outside the handler, a tuple, `sys.exc_info()`) and no `logger.exception(...)`. The last rendered line of a traceback is `str(err)`, which for `gpsoauth`, `requests` or `aiohttp` may echo a token or a response body, and an exception this package raises `from` a foreign one renders the chained cause as well. Log `describe_exception(err)` and, for the location, `exception_origin(err)` instead.
* When referencing account identifiers in logs, always mask them via `_mask_email_for_logs` (available from `aas_token_retrieval`) instead of embedding raw usernames or email addresses.
* Every `error`, `warning` and `exception` line in `aas_token_retrieval.py`, `adm_token_retrieval.py` and `token_retrieval.py` starts with its own literal `"entry_id=%s: "` and takes `entry_label_for_log(cache)` (from `log_safety`) as the first argument; a cache without an entry logs `-`. Keep the prefix as a separate literal on the first line of the format string, so the credential-wording rule keeps passing. Pass the cache down to helpers that log; do not look it up globally. `tests/test_auth_log_entry_id.py` checks this statically.
* The in-memory validation cache (`api._EphemeralCache`) declares `ephemeral = True`; `log_safety.is_ephemeral_cache` reads it. An `android_id` generated against such a cache is logged at debug level, because nothing is stored.

### Preferred logger pattern

Use structured extras plus `describe_exception` to keep tokens and raw error text out of records:

```python
_LOGGER.debug(
    "Token probe failed; mapped error key (%s at %s).",
    describe_exception(err),
    exception_origin(err),
    extra={
        "token_source": _probe_source_label(source),
        "error_key": key,
    },
)
```

**Quick template for reviewers/authors:**

```python
_LOGGER.info(
    "<short summary without secrets>: %s at %s",
    describe_exception(err),  # type plus error_kind, errno or withheld length
    exception_origin(err),  # innermost frame, no text; omit when the location adds nothing
    extra={
        "user": _mask_email_for_logs(username),
        "context_key": context_value,
    },
)
```

Keep sensitive strings (tokens, response bodies, raw exception text) out of the
message itself and prefer short context keys in `extra` so log processing stays
consistent and Semgrep does not flag credential leaks.

The first template carries no account address on purpose: in the token probe of
`config_flow.py` the address can be read from the secrets bundle, so CodeQL reported
it even masked, and Home Assistant's log format does not print `extra` fields,
so the address never reached `home-assistant.log` or a downloaded debug log.
Add an account to `extra` only where a reader needs it, and never from a value
read through the bundle (root `AGENTS.md`, "Log hygiene for scanners").

The classified gpsoauth error code (`classify_gpsoauth_error`) stays out of
`extra` in `_exchange_oauth_for_aas` for the same reason: the kind is already on
the raised error (the `error_kind` attribute and `kind=` in its message), and
`async_get_aas_token` logs it from there via `describe_exception`. CodeQL
reported the copy in `extra` as sensitive data, although Home Assistant's log
format does not print it. The literal kinds `auth_error` and `exchange_error` in
the other two warnings of that function stay in `extra`; CodeQL reports no flow
for them.

Inside an `except` handler whose types are not all defined in this package
(`except Exception as exc`, `except (OSError, ssl.SSLError) as err`, ...), pass
the exception through `Auth.log_safety.describe_exception(exc)` instead of
`exc`, `str(exc)` or `_clip(exc)`: it prints the type plus `error_kind` or
`errno` when present, the message of exceptions raised by this package, the bare
type name for an empty message, `(unprintable)` when `str()`, a metadata
property (`error_kind`, `errno`) or the class's own name or module itself
fails, whatever it raises (`<unnamed>` when the class name is not a plain
`str`), and otherwise the withheld character count. A class whose
`__module__` is not an exact `str` counts as foreign rather than as this
package's own, so its message stays withheld. `exception_origin(exc)` names the innermost frame when a location
is needed. The same applies to a parameter annotated with such a type
(`def _classify(entry_id: str, err: BaseException)`): the callee logs an
exception it did not catch, and the name is bound for the whole function;
so is a name assigned from `task.exception()` in a done callback, and so is
a name the same function derives from one of those in the forms the guard
follows (an alias, attribute or subscript target, `detail = err`,
`self.last = err`; its text or a derivation of it, `shown = str(err)`,
`msg += str(err)`, `"x %s" % err`, `str(err) or ""`, `str(err).lower()`,
`err.strerror`, `getattr(err, "msg")`, a container display, element or
built-in copy such as `list(errors)`, a container mutated by `append`; a
tuple or starred unpacking by position, or as a whole from `err.args`; a
`for` target whose iterable mentions the name, `for i, err in
enumerate(errors)`; a `match` capture such as `case ClientError() as err`
or `case ClientError(args=[first])`). It makes no difference whether the
annotation names the type outright or reaches it
`through a local type alias defined in the same module`
(`type X = ClientError`, `X: TypeAlias = ClientError`, or a plain
`X = ClientError`): the alias name carries no information about the type, so
the guard resolves it before it classifies. Inside a handler the same holds for
the handler name (`except OSError as exc: text = str(exc)` binds `text`
there). Which further forms the guard follows and which it does not is
listed in one place only, the module docstring of
`tests/test_guard_logging_payloads.py`; this file does not repeat that
list. A form the docstring names as not followed remains a review matter,
not a guard one.
`tests/test_guard_logging_payloads.py` (shape (I)) fails the suite
on a bare exception in such a record under `Auth/`, on an own exception
constructed from one (`raise OwnError(str(err)) from err`: its message is
logged one hop later), and on any `exc_info=`
value other than `False`/`None` or any `logger.exception(...)` under `Auth/`,
whatever the handler. A record whose value only looks like exception text
(the key of a `KeyError` raised by a literal lookup on the package's own
dict, `fcm_refresh_install_token`) is pinned in the guard's `_REVIEWED`
set with its reason; a pin names one call by path, leaf and format-string
prefix and fails the suite when the call is copied or disappears.
