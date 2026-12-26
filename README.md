# Google FindMy Device (Find Hub) - Home Assistant Integration <img src="https://github.com/BSkando/GoogleFindMy-HA/blob/main/icon.png" width="30">

>[!CAUTION]
> ## **V1.7 Semi-Breaking Change**
>
> After installing this update, you must delete your existing configuration and re-add the integration.  This is due to major architectural changes. Location history should not be affected.

---

A comprehensive Home Assistant custom integration for Google's FindMy Device network, enabling real-time(ish) tracking and control of FindMy devices directly within Home Assistant!

>[!TIP]
>**Check out my companion Lovelace card, designed to work perfectly with this integration!**
>
>**[Google FindMy Card!](https://github.com/BSkando/GoogleFindMy-Card)**

## Come join our Discord for real time help and chat!

[Google FindMy Discord Server](https://discord.gg/U3MkcbGzhc)

---
<img src="https://github.com/BSkando/GoogleFindMy-HA/blob/main/icon.png" width="30"> [![GitHub Repo stars](https://img.shields.io/github/stars/BSkando/GoogleFindMy-HA?style=for-the-badge&logo=github)](https://github.com/BSkando/GoogleFindMy-HA) [![Home Assistant Community Forum](https://img.shields.io/badge/Home%20Assistant-Community%20Forum-blue?style=for-the-badge&logo=home-assistant)](https://community.home-assistant.io/t/google-findmy-find-hub-integration/931136) [![Continuous integration status](https://github.com/BSkando/GoogleFindMy-HA/actions/workflows/ci.yml/badge.svg)](https://github.com/BSkando/GoogleFindMy-HA/actions/workflows/ci.yml) [![Buy me a coffee](https://img.shields.io/badge/Coffee-Addiction!-yellow?style=for-the-badge&logo=buy-me-a-coffee)](https://www.buymeacoffee.com/bskando) <img src="https://github.com/BSkando/GoogleFindMy-HA/blob/main/icon.png" width="30">

>[!TIP]
>**Home Assistant Core 2025.10 or newer is recommended.** The functional minimum is **2025.9.1** (enforced in `hacs.json` and `pyproject.toml`), the empirically determined floor at which all bundled integration dependencies resolve (verified with `script/check_ha_compatibility.py --find-minimum`). The config subentry flow maturity and the `async_added_to_hass` behavior the tracker/service subentries depend on landed earlier, in 2025.8, and the Core-managed config subentry model itself has been available since the 2025.3 cycle. Running 2025.10 or newer is recommended for the bug fixes and stability improvements made since 2025.9.1, not because of a hard API requirement.

### Continuous integration checks

Our GitHub Actions pipeline now validates manifests with hassfest, runs the HACS integration checker, and executes Ruff, Codespell, Bandit, `mypy --strict`, and `pytest -q --cov` on Python 3.14 to protect code quality before merges. Python 3.14 is the axis Home Assistant Core itself requires from 2026.3.0 onwards. Python 3.13 stays covered by a second test job without Poetry on the floor declared in `hacs.json` (2025.9.1); it pins that release exactly, fails if a different one gets installed and takes only Ruff, Codespell and Bandit in the versions of `poetry.lock`. CI therefore tests the two ends of the supported range, the floor and the release in `poetry.lock`; releases in between are not tested on their own. Dependabot raises the `poetry.lock` release once a week, after a seven-day cooldown, together with `pytest-homeassistant`, Home Assistant's own test harness, which requires exactly that release; the floor job keeps the retired `pytest-homeassistant-custom-component`. The floor job runs on pull requests only: after a merge, the push run on `main` tests the `poetry.lock` release alone, so a break on the floor that only two merged pull requests cause together shows up in the next pull request. The language level the code is written against remains 3.13 (`ruff target-version = "py313"`, `mypy python_version = "3.13"`).

On pull requests, the `CI` workflow first runs the job `CI approval gate`, bound to the environment `home-assistant-tests`. Where that environment has a required reviewer (as in `jleinenbach/GoogleFindMy-HA`), the remaining jobs only start once the reviewer approves the run; until then `CI Success` does not pass, and a rejected or expired run fails it. Where it has no protection rules (GitHub creates a missing environment without rules on the first run that references it), the gate passes without waiting for approval. Pushes to `main` run without the gate. The gate saves runner load; it is not a security boundary, because a pull request that edits `ci.yml` can remove it. Details and the guard tests are listed in [AGENTS.md](AGENTS.md) under "Actual coverage today".

For the quickest way to bootstrap Home Assistant test stubs before running `pytest -q`, see the Environment verification bullets in [AGENTS.md](AGENTS.md#environment-verification).

#### Quickstart checks

- **Clean caches**: Run `make clean` (or the equivalent `find … '__pycache__' -prune` command from [AGENTS.md](AGENTS.md#environment-verification)) after test runs to avoid stale bytecode interfering with CI results.
- **Connectivity probe**: Capture a quick HTTP/HTTPS check (for example, `python -m pip install --dry-run --no-deps pip`) before longer installs so summaries document network status.
- **Home Assistant stubs**: Run `make install-dev` to install Poetry dev/test dependencies (including `homeassistant` and `pytest-homeassistant`) before running `pytest -q`.

#### Local verification commands

- `mypy --strict` — run the full strict type-checker locally to mirror CI expectations before opening a pull request.
- `make lint` — invoke `ruff check . --fix` across the entire repository (auto-fixes safe issues). CI runs the same check without `--fix`.
- `make test-unload` — run the focused parent-unload rollback regression (`tests/test_unload_subentry_cleanup.py`) so you can confirm the recovery guardrails without executing the entire suite.
- `make test-ha` — execute the targeted regression smoke tests (`tests/test_entity_recovery_manager.py`, `tests/test_homeassistant_callback_stub_helper.py`) and then run `pytest -q --cov` for the full suite while teeing detailed output to `pytest_output.log`. Append flags such as `--maxfail=1 -k recovery` with `make test-ha PYTEST_ARGS="…"` when you need custom pytest options, or override the coverage summary with `make test-ha PYTEST_COV_FLAGS="--cov-report=term"` for slimmer output.
- `make test-cov` — run `pytest -q --cov` with coverage reporting (output teed to `pytest_output.log`).
- `make test-single TEST=<path>` — run a single test file with optional `PYTEST_ARGS`.
- `make preflight` — run the full local preflight S1 to S8 before opening a pull request (format, lint, types, spelling, suite plus project coverage, patch coverage) and print every stage as `OK`, `FAILED`, `NOTE` or `NOT CHECKED` with a reason. Name one interpreter per Home Assistant track with `make preflight PREFLIGHT_PYTHONS="/track-a/bin/python /track-b/bin/python"`; the paths are machine-local, so the variable is empty by default. Details in `script/AGENTS.md`.
- `make translation-check` — check for missing translation keys across all locale files.
- `make check-ha-compat` — check dependency compatibility with Home Assistant.
- `script/bootstrap_ssot_cached.sh` — stage the Home Assistant Single Source of Truth (SSoT) wheels in `.wheelhouse/ssot` and install them from the local cache. Pass `SKIP_WHEELHOUSE_REFRESH=1` to reuse the cached artifacts on subsequent bootstrap runs or `PYTHON=python3.12` to target an alternate interpreter. The helper also validates `.wheelhouse/ssot` against `script/ssot_wheel_manifest.txt` (override with `SSOT_MANIFEST=…`) so repeated runs can confirm the primary wheels are cached without re-listing the full directory.
- `python script/list_wheelhouse.py` — print a grouped index of cached wheels (optionally against `--manifest script/ssot_wheel_manifest.txt`) before running lengthy installs so you can confirm the cache satisfies the manifest without scrolling through pip logs. Pass `--allow-missing` to preview the formatter when `.wheelhouse/ssot` has not been generated yet.

### Installing Home Assistant test dependencies on demand

The repository uses [Poetry](https://python-poetry.org/) to manage all
development and test dependencies. Run `make install-dev` from the project root
to install `homeassistant`, `pytest-homeassistant`, and the
remaining dev/test packages into your Poetry-managed environment. This is the
quickest way to unblock `pytest` after cloning the repository or when a CI run
reports missing Home Assistant packages.

Alternatively, `make test-ha` runs the targeted regression smoke tests followed
by the full `pytest -q --cov` suite. Adjust `PYTEST_ARGS`/`PYTEST_COV_FLAGS` to
narrow the test selection.

#### Wheelhouse cache management

The `script/bootstrap_ssot_cached.sh` helper stages heavy wheels (e.g.
`homeassistant`, `pytest-homeassistant`) in `.wheelhouse/ssot`
for offline or cached installs. Delete the directory whenever you need to rebuild
the cache for a clean-room test of updated dependencies, or pass
`SKIP_WHEELHOUSE_REFRESH=1` to reuse the existing cache.

##### Sharing cached wheels between environments

The bootstrap script pulls down heavy wheels into `.wheelhouse/`. Package the
cache once and reuse it on future containers or machines instead of redownloading
hundreds of megabytes every regression run:

```bash
tar -czf wheelhouse-ha-cache.tgz -C .wheelhouse .
```

Copy `wheelhouse-ha-cache.tgz` to the new environment, extract it into
`.wheelhouse/` at the project root, and the next
`SKIP_WHEELHOUSE_REFRESH=1 script/bootstrap_ssot_cached.sh` invocation will reuse
the cached wheels without downloading them again:

```bash
mkdir -p .wheelhouse
tar -xzf wheelhouse-ha-cache.tgz -C .wheelhouse
```

When a dependency pin changes, delete the archive (and `.wheelhouse/`) or rerun
`script/bootstrap_ssot_cached.sh` to regenerate the cache before producing a fresh snapshot.

#### Running Home Assistant integration tests locally

1. Install Poetry if not already available: `pip install poetry`
2. Install the full development toolchain (linting, typing, tests): `make install-dev` (or `poetry sync --with dev,test`)
   - Minimal options-flow test stack (`homeassistant`, pytest helpers, and `bcrypt` only): `./script/install_options_flow_test_deps.sh`
3. Execute the regression suite, for example: `poetry run pytest tests/test_entity_recovery_manager.py tests/test_homeassistant_callback_stub_helper.py` or simply `make test-ha` (override pytest flags with `make test-ha PYTEST_ARGS="--maxfail=1 -k callback"` as needed)

### Available Make targets

- `make install`: Install Poetry dependencies.
- `make install-dev`: Install Poetry dependencies with dev and test groups.
- `make lint`: Run `ruff check . --fix` across the entire repository (auto-fixes safe issues).
- `make clean`: Remove Python bytecode caches via `script/clean_pycache.py` to keep local environments tidy during development.
- `make clean-node-modules`: Remove the `node_modules/` directory via `script/clean_node_modules.py`.
- `make test-ha`: Run targeted Home Assistant regression smoke tests followed by the full `pytest -q --cov` suite (output teed to `pytest_output.log`).
- `make test-unload`: Execute the targeted unload regression suite (`tests/test_unload_subentry_cleanup.py`) to verify the parent-unload rollback path.
- `make test-cov`: Run `pytest -q --cov` with coverage reporting (output teed to `pytest_output.log`).
- `make test-single TEST=<path>`: Run a single test file with optional `PYTEST_ARGS`.
- `make preflight`: Run the local preflight S1 to S8 and print the stage report; pass the tracks with `PREFLIGHT_PYTHONS="…"` (space separated, empty by default because the paths are machine-local). Unlike the other targets this one does not go through `poetry run`, because each track is its own virtualenv.
- `make translation-check`: Check for missing translation keys across all locale files.
- `make check-ha-compat`: Check dependency compatibility with Home Assistant via `script/check_ha_compatibility.py`.
- `make doctoc`: Regenerate the AGENTS.md table of contents with the pre-commit hook script `script/precommit_hooks/update_doctoc.py` (through `poetry run`).
- `make bootstrap-doctoc`: Install the DocToc npm dev dependency into the local cache.

---
## Features

- 🗺️ **Real-time Device Tracking**: Track Google FindMy devices with location data, sourced from the FindMy network
- ⏱️ **Configurable Polling**: Flexible polling intervals with rate limit protection
- 🔔 **Sound Button Entity**: Devices include button entity that plays a sound on supported devices
- 🛎️ **Ring event entity**: Each tracker records when Google confirms the start of a ring or the arrival of a stop sent from Home Assistant (events, not a ringing state)
- ✅ **Attribute grading system**: Best location data is selected automatically based on recency, accuracy, and source of data
- 📍 **Historical Map-View**: Each tracker has a filterable Map-View that shows tracker movement with location data, localized into every shipped UI language. It opens inside Home Assistant for signed-in users; a public link is there if you want one (see [Opening the map](#opening-the-map))
- 📋 **Statistic Entity**: Detailed statistics for monitoring integration performance
- #️⃣ **Multi-Account Support**: Add multiple Find Hub Google accounts that show up separately
- ❣️ **More to come!**

The manifest classifies Google Find My Device as a **hub** integration. Home Assistant treats the integration as a central coordinator that manages multiple connected devices, aligning documentation and compliance checks with the restored 1.7.0-3 metadata.

>[!NOTE]
>**This is a true integration! No docker containers, external systems, or scripts required (other than for initial authentication)!**
>
## Installation

### HACS (Recommended)
1. Click the button below to add this custom repository to HACS\
[![Open your Home Assistant instance and open a repository inside the Home Assistant Community Store.](https://my.home-assistant.io/badges/hacs_repository.svg)](https://my.home-assistant.io/redirect/hacs_repository/?category=integration&repository=GoogleFindMy-HA&owner=BSkando)
2. Install "Google Find My Device" from HACS
3. Restart Home Assistant
4. Add the integration through the UI

### Manual Installation
1. Download this repository
2. Copy the `googlefindmy` folder to `custom_components/`
3. Restart Home Assistant
4. Add the integration through the UI

## First-Time Setup

>[!IMPORTANT]
>**Authentication is a 2-part process.  One part requires use of a python script to obtain a secrets.json file, which will contain all necessary keys for authentication!  This is currently the *ONLY* way to authenticate to the FindMy network.**

### <ins>Authentication Part 1 (generate `secrets.json`)</ins>

Generate the `secrets.json` bundle with **this repository's own login tooling**. It runs the integration's up-to-date fork code, so the bundle is exactly what Home Assistant consumes, and it retrieves **both** required keys (including the `shared_key`) automatically in a single run — no manual device selection, and none of the `keys_missing` pitfalls of the external script below.

> [!IMPORTANT]
> Whichever option you pick, run the login from the **same public IP address / network** that your Home Assistant instance uses, and sign in with the **same Google account** that owns the trackers. Google ties the end-to-end encryption keys in `secrets.json` to the account and may revoke them when requests arrive from a different IP or region. A mismatch produces a bundle that lists your devices and can ring them, but cannot decrypt any location reports — see [Devices appear but no location updates](#authentication-expires-repeatedly).

**Option A — Docker login helper (recommended).** Run the bundled one-command wrapper on your Docker host and complete the Google login through a browser tab: [`custom_components/googlefindmy/docker-login/`](custom_components/googlefindmy/docker-login/README.md). It runs Chrome **inside the container** at a controlled version, so you are not at the mercy of whatever Chrome your desktop auto-updates to — the exact failure that currently breaks the external browser flow ([BSkando#207](https://github.com/BSkando/GoogleFindMy-HA/issues/207)). No local Python or Chrome is required, and it works on ARM Linux too.

**Option B — Bundled CLI (`main.py`).** Copy the *contents* of `custom_components/googlefindmy/` into a fresh, empty directory (so that `main.py`, `Auth/`, `NovaApi/`, etc. sit directly at its top level) and run `python main.py` from there. The flat layout is the supported way to run it: the script resolves `Auth/secrets.json` relative to its own directory, so a run in place at `custom_components/googlefindmy/main.py` writes into your Home Assistant configuration directory instead of a scratch folder. It does **not** behave differently otherwise: `main.py` runs the token bootstrap in either layout, so an in-place run without stored credentials opens the Chrome login just as a flat run does. (An earlier version of this paragraph promised the opposite; the directory-dependent branch it described no longer exists.) Note that "without credentials" means the file has no username or no token at all: a *stale* token counts as present, and the run then stops later with an instruction to repeat it as `python main.py --reauth`. The login also checks that you use the Google account the file is for: another account in sign-in 1 of 2 stops the run with exit status 3 before anything is saved (with `--reauth`, except in a `--diagnose-owner-key-versions` run, the file switches to that account instead), and another account in sign-in 2 of 2 stops it with exit status 3 before the key is saved (see [Forcing a fresh login](custom_components/googlefindmy/docker-login/README.md#forcing-a-fresh-login)). The browser packages this needs are `selenium` and `undetected-chromedriver`; install them where you run the CLI (`pip install selenium undetected-chromedriver`) — the scripts name the command themselves if they are missing. Run it from an **interactive terminal**: the desktop login opens Chrome on your own screen and asks you to confirm first, so it refuses to start when nobody can answer (see [Standalone login refuses to start](#standalone-login-refuses-to-start-attended-terminal-required)). If Chrome startup aborts with `only supports Chrome version …`, pin the version as described under [Chrome/ChromeDriver version mismatch](#chromechromedriver-version-mismatch-standalone-auth-scripts).

**No Docker host (for example Home Assistant OS)?** Neither option has to run on the Home Assistant machine itself. Any Windows, macOS or Linux computer with a desktop will do, as long as it uses the same internet connection (same public IP) as Home Assistant (see the note above). If that computer has Docker (for example Docker Desktop), use Option A there; otherwise use Option B with Google Chrome and Python 3.13 or newer.

**Sign-in app for Home Assistant OS / Supervised (experimental).** Add the repository you installed the integration from as an app repository, `https://github.com/BSkando/GoogleFindMy-HA` (stable version) or `https://github.com/jleinenbach/GoogleFindMy-HA` (development version) (**Settings → Apps → Install app → ⋮ → Repositories**; older versions: **Settings → Add-ons → Add-on store**), or use its button below, and install **Google Find My Device sign-in** (`googlefindmy_signin`). Start it and choose **Open web UI**: Google's sign-in page is shown on a page inside Home Assistant, also on a phone, with no viewer, port, password or option. The Supervisor builds the app on your host (3 minutes on a small virtual machine, about 660 MB on disk). It writes `/share/googlefindmy/secrets.json`, which the integration finds by itself when you add it (no copying). Passkeys and security keys are not supported yet. Steps, sign-in methods and known limits: [`googlefindmy_signin/DOCS.md`](googlefindmy_signin/DOCS.md).

**Option C — Home Assistant add-on (HA OS / Supervised, experimental: not yet tested on HA OS or Supervised, only as a plain Docker container on amd64).** *Deprecated in favour of the sign-in app above; it stays installable for now and will be removed in a later release.* Add the repository you installed the integration from as an app repository, `https://github.com/BSkando/GoogleFindMy-HA` (stable version) or `https://github.com/jleinenbach/GoogleFindMy-HA` (development version) (**Settings → Apps → Install app → ⋮ → Repositories**; older versions: **Settings → Add-ons → Add-on store**), or use its button below, and install **Google Find My Device login** (`googlefindmy_login`). It runs Option A's login on the Home Assistant host itself and writes `/share/googlefindmy/secrets.json`, which the integration picks up by itself (see the secrets watcher below). Your browser must reach the host on port 7900. Steps, options and limits: [`googlefindmy_login/DOCS.md`](googlefindmy_login/DOCS.md).

| You installed the integration from | Add this app repository | |
|---|---|---|
| BSkando (stable version, the HACS button of the README) | `https://github.com/BSkando/GoogleFindMy-HA` | [![Open your Home Assistant instance and show the add app repository dialog with the repository of BSkando pre-filled.](https://my.home-assistant.io/badges/supervisor_add_addon_repository.svg)](https://my.home-assistant.io/redirect/supervisor_add_addon_repository/?repository_url=https%3A%2F%2Fgithub.com%2FBSkando%2FGoogleFindMy-HA) |
| jleinenbach (development version) | `https://github.com/jleinenbach/GoogleFindMy-HA` | [![Open your Home Assistant instance and show the add app repository dialog with the repository of jleinenbach pre-filled.](https://my.home-assistant.io/badges/supervisor_add_addon_repository.svg)](https://my.home-assistant.io/redirect/supervisor_add_addon_repository/?repository_url=https%3A%2F%2Fgithub.com%2Fjleinenbach%2FGoogleFindMy-HA) |

Add only one of the two: with both, the store lists every app twice. If you already added the other one, you do not have to change it; the integration takes the result of either.

When either option finishes, copy the entire contents of the generated `secrets.json` (open it in a text editor, select all, copy) for Part 2.

<details>
<summary><b>Fallback: the external GoogleFindMyTools script</b></summary>

If you prefer the external tool, navigate to [GoogleFindMyTools](https://github.com/leonboe1/GoogleFindMyTools?tab=readme-ov-file#how-to-use) and follow the "How to use" directions for the `main.py` script. Two caveats make the options above the more robust choice:

> [!WARNING]
> You **MUST** go through **2 login processes**. After the first login your available devices are listed; you must then **select a device to locate**, which triggers a **second** login and retrieves the `shared_key`. If you stop after the device list appears, the resulting `secrets.json` has no `shared_key` and Home Assistant rejects the import with a `keys_missing` error, because locations cannot be decrypted without it.

> [!NOTE]
> The external browser login can abort with a Chrome/ChromeDriver version mismatch ([BSkando#207](https://github.com/BSkando/GoogleFindMy-HA/issues/207)). If you follow all of Leon's steps and still cannot get through the `main.py` sequence, try [BSkando/GoogleFindMyTools](https://github.com/BSkando/GoogleFindMyTools), or use Option A above, which sidesteps the desktop-Chrome dependency entirely.

</details>

#### Owner-key versions from the account vault

Some trackers are encrypted with a newer owner-key version than the one Google's Spot service hands out. Home Assistant can still decrypt them when `secrets.json` carries the owner keys of every version, read from the account's key vault during the login run (field `owner_key_versions`). The Docker login helper and `main.py` do this as described below; the sign-in app for Home Assistant OS and Supervised reads the vault in its step 3 of 3, unless you skip it, and keeps every version that the shared key opens.

A login run writes this field when both conditions hold:

- The vault was read in the same browser session. A full login (Google sign-in plus the unlock page) reads it together with the shared key. If the shared key is already cached but the field is missing, a normal run signs in to Google once more, without the unlock page, and reads only the vault.
- A self-test passes: the vault entry of the version Spot serves right now must decrypt to the owner key Spot returns. If Spot's version is not in the vault, or the entry does not match, the field is not written and the run prints `Note: owner-key versions were not saved (cause=..., entries=...)`. The `secrets.json` stays usable either way.

If Home Assistant imports a `secrets.json` that has a shared key but not this field, it keeps the versions from an earlier import. It removes them only if the shared key in Home Assistant opens none of them, or if the stored field is empty or malformed. "Versions in the bundle" in the Repairs texts below then names the kept versions, and "last read" means the last vault read that was imported.

When a tracker needs a newer version than Spot serves and the field has no key that opens this tracker, Home Assistant raises a Repairs issue for that tracker instead of asking you to re-authenticate the whole account. Its text names one of three remedies:

> A tracker needs owner key version {required_version}, but Google serves version {current_version} and the secrets bundle has no usable key for this version. Versions in the bundle: {bundle_versions}.
>
> Run the login tool again (Docker login helper or `main.py`) and import the new `secrets.json`. If the tool still keeps a `secrets.json` from an earlier login, delete that file first or start the tool with `--reauth` (Docker login helper: `GFMY_ARGS=--reauth`); otherwise it reuses the file and does not read the key vault again. On Home Assistant OS or Supervised, the app "Google Find My Device sign-in" does this too: do not skip its step 3. Other trackers are not affected.

> A tracker needs owner key version {required_version}, but Google serves version {current_version} and the key vault of this Google account did not hold this version when the login tool last read it. Versions in the bundle: {bundle_versions}.
>
> Google may add this version to the vault later; only a login run after that can fetch it. To try again, run the login tool (Docker login helper or `main.py`) and import the new `secrets.json`. If the tool still keeps a `secrets.json` from an earlier login, delete that file first or start the tool with `--reauth` (Docker login helper: `GFMY_ARGS=--reauth`); otherwise it reuses the file and does not read the key vault again. On Home Assistant OS or Supervised, the app "Google Find My Device sign-in" does this too: do not skip its step 3. Until then the tracker's locations stay unavailable, unless Google starts serving version {required_version}. This issue disappears once the tracker can be decrypted again. Other trackers are not affected.

> A tracker needs owner key version {required_version}, but Google serves version {current_version}. The secrets bundle has the key of this version and it can be opened, but it does not fit this tracker. Versions in the bundle: {bundle_versions}.
>
> The cause is not known. A new login reads the same key again and will probably not help. Please report this in the project on GitHub. Do not post your `secrets.json`, keys or identifiers there. This issue disappears once the tracker can be decrypted again or has been removed.

To see what the vault and Spot report, run the read-only diagnosis. It prints domain, version and epoch of each vault entry, their count, a cause class and the versions Spot serves, never key material, and it never writes the owner-key version field. Like any login run, it signs in first and may refresh the login tokens in `secrets.json`:

```bash
python main.py --diagnose-owner-key-versions        # optionally add a version: ... 3
```

### <ins>Authentication Part 2 (Home Assistant Steps)</ins>
1. Add the integration to your Home Assistant install.
2. In Home Assistant, paste the copied text from secrets.json when prompted.
3. After completing authentication and adding devices, RESTART Home Assistant!

### Automatic discovery & credential updates

- **Secrets watcher (automatic pickup):** Home Assistant watches for a fresh `secrets.json` and, when one appears, opens the config flow with the email and tokens pre-filled, so you can confirm the entry without pasting anything manually. Out of the box it watches the integration's `Auth/secrets.json`, the login container's `docker-login/data/secrets.json` and, on Home Assistant OS and Supervised, the login add-on's `/share/googlefindmy/secrets.json`, so neither the container nor the add-on hand-off needs any configuration; the integration options only add further paths for layouts that differ from these defaults. A file that names an account but holds no token yet is ignored: it cannot be imported. Only **one** file is ever written: the watcher observes one or more paths, it never keeps a second copy. If several watched files happen to exist at once, the newest one wins (by modification time, with a content-hash tiebreak). After a successful import Home Assistant deletes the imported bundle and any watched copy that belongs to the **same** Google account — mirroring the existing `Auth/` cleanup — so no redundant secret lingers on disk. The cleanup is also content-aware: if the login container wrote **fresher** credentials of that same account while you were still confirming the flow, only the copies carrying the imported content are removed and the newer bundle is kept, so the watcher picks it up on its next scan instead of losing it. A watched file for a **different** account is likewise kept and logged rather than being silently discarded. An aborted or failed flow deletes nothing, so you can simply retry.
- **Update flows for existing entries:** When the watcher detects refreshed credentials for an account that is already configured, the integration pushes a `discovery_update` flow. Accepting it reauthenticates the existing entry and keeps all devices and options intact.
- **New trackers need no flow at all:** A tracker that shows up in your Google account later is added as an entity on its own, without a discovery card, a dialog or a click. The device list is refreshed on its own schedule, so a new tracker appears within a few minutes; reloading the integration makes it immediate. Discovery is reserved for what it is meant for: a new account, and refreshed credentials for an account you already have.
- **Duplicate suppression:** Whatever opens a discovery flow, duplicates are suppressed using Home Assistant's `DiscoveryKey` mechanism, so the same bundle never queues two cards.

### Multi-account behavior and duplicate protection

- Home Assistant supports connecting multiple Google accounts, but **only one config entry per email address stays active**. When duplicate entries share the same Google account, the integration automatically disables and unloads the non-authoritative entries to prevent device duplication and token conflicts.
- The disabled entries remain visible in **Settings → Devices & Services** with an integration-managed disabled state so you can review or remove them manually. Reactivating a disabled duplicate requires removing the authoritative entry first or supplying credentials for a different Google account.
- The login container publishes exactly one port: the noVNC viewer (7900), opened by **your** browser. Where it binds and what you are told to open are configured separately (`GFMY_NOVNC_BIND` / `GFMY_NOVNC_URL_HOST`, or simply `bash login.sh --ip <address>`). Home Assistant cannot guess which address your browser can reach, so the launcher prints the URL to open rather than the integration. Details and defaults: [`custom_components/googlefindmy/docker-login/README.md`](custom_components/googlefindmy/docker-login/README.md#the-two-address-roles).
- If two `secrets.json` files for **different** accounts are ever present in the watched paths at the same time, only the newer file is imported; the older account's file is **kept** (not deleted) and logged, so it is discovered and offered on the next scan rather than being silently discarded. Write one bundle at a time; the login container always writes a single complete bundle, so this only matters if you place files manually.

### Interoperability and third-party linking

Third-party consumers should anchor on the `google_device_id` state attribute when associating Find My trackers with external data sources (for example, Bermuda BLE Trilogy listeners). MAC addresses rotate for privacy and are intentionally omitted from state; `google_device_id` is the stable, registry-aligned identifier that will not change across reboots. See [docs/Ephemeral_Identifier_Resolver_API.md](docs/Ephemeral_Identifier_Resolver_API.md#stable-device-identifier-state-api) for usage guidance and templating examples.

### Local BLE presence via Bermuda

The integration ships a bidirectional bridge to the [jleinenbach/bermuda](https://github.com/jleinenbach/bermuda) Bermuda BLE Trilateration fork. Two capabilities are available:

- **EID Resolver API (on by default, see [Switching off local Bluetooth resolution](#switching-off-local-bluetooth-resolution)).** Bermuda detects FMDN advertisements from your trackers locally and asks GoogleFindMy to map the ephemeral identifier to your `google_device_id`. The two integrations then share one Home Assistant device while keeping their own `device_tracker` entities, so live coordinates from your own BLE scanners and cloud coordinates from the Find Hub network coexist on the same tag.
- **FMDN Finder uploads (experimental, currently blocked).** When enabled via the `FEATURE_FMDN_FINDER_ENABLED` feature flag in `custom_components/googlefindmy/const.py`, the integration wires up a Bermuda listener that prepares an end-to-end encrypted Finder report for every stable area change. The actual upload to Google's Find Hub network is hard-disabled in `custom_components/googlefindmy/fmdn_finder/google_uploader.py` (`FMDN_UPLOAD_ENABLED = False`) because the endpoint requires DroidGuard attestation that Home Assistant cannot produce. The flag is therefore a developer-facing opt-in for the listener pipeline only. See [docs/BERMUDA_INTEGRATION.md](docs/BERMUDA_INTEGRATION.md) and [docs/FMDN_UPLOAD_LIMITATION.md](docs/FMDN_UPLOAD_LIMITATION.md) for details.

Setup steps, troubleshooting, the device-matching contract (congealment via HA `device_id`, never via MAC or entity name), and the FMDN throttling rules are documented in [docs/BERMUDA_INTEGRATION.md](docs/BERMUDA_INTEGRATION.md).

### Switching off local Bluetooth resolution

By default the integration matches the Bluetooth advertisements that Home Assistant hears to your trackers. That costs CPU time. If Home Assistant has no Bluetooth adapter and no Bluetooth proxy, there is nothing to match, and you can switch it off without losing anything: **Settings > Devices & services > Google Find My Device > Configure > Modify settings**, *Local Bluetooth resolution*. The diagnostics download shows the number of Bluetooth scanners as `bluetooth_scanner_count`.

The option belongs to each account, but the matching runs once for all accounts. It stops when all accounts have the option switched off. While one account has it on, the trackers of the others are matched as well. Saving the option triggers a reload of the entry.

**What stops working:**

- The battery level and the unwanted tracking protection state read over Bluetooth. Existing entities stay. The battery sensor shows its last value for at most 7 days after the last sighting.
- [Bermuda](#local-ble-presence-via-bermuda) can no longer assign the advertisements of these trackers to a device.
- The actions `read_beacon_state` and `recover_beacon_clock` fail with an error that names the option. A running clock search ends, and `stop_beacon_clock_search` reports `nothing_running`.
- The [automatic beacon clock search](#configuration-options) (`automatic_clock_search`) does not run, and its repair entries are removed; a repair dialog left open says why.
- The diagnostics no longer list changes of the protection state (`uwt_transitions` stays empty) or the flags of multi-part trackers, and the block `foreign_report_readings` no longer names the curve of a tracker.

**What stays:**

- Locations from Google's network, polling, the map and the action to ring a tracker. The integration does not ring over Bluetooth and does not upload Finder reports today, so nothing is lost there.
- The state of the automatic clock search: a repair entry that still stands shows again once you switch it on, a requested full search as the request it was.
- Tracker clocks that were found are kept for the next time you switch it on. Learned matches (locks) expire 90 minutes after the last reception and form again with the next one.

## Configuration Options

Accessible via the ⚙️ cogwheel button on the main Google Find My Device Integration page.

> [!TIP]
> The options table is a mirror of `OPTION_KEYS` and `DEFAULT_*` in `custom_components/googlefindmy/const.py`, which is the single source of truth for option order and defaults.

| **Option** | **Default** | **Units** | **Description** |
| :---: | :---: | :---: | --- |
| `ignored_devices` | none | - | Devices removed from tracking. Ignoring a device deletes it and its entities from the registries, so restoring it through **Manage ignored devices** reloads the integration to rebuild them. |
| `location_poll_interval` | 7200 | seconds | Default interval of automatic location requests for every tracker without its own *Location poll interval*; the form takes it in minutes (5 to 1440). See [Location poll interval per tracker](#location-poll-interval-per-tracker-tracker_poll_intervals) below. |
| `device_poll_delay` | 5 | seconds | How much time to wait between polling devices during a poll cycle. |
| `min_poll_interval` | 60 | seconds | Least time between two requests for the same tracker, manual or automatic; in effect at least 5 minutes. |
| `allow_history_fallback` | false | toggle | Falls back to Recorder history when no live device tracker state is available. |
| `enable_stats_entities` | true | toggle | Exposes the "Google Find My Integration" statistics entity (polling status, counters, etc.). |
| `google_home_filter_enabled` | true | toggle | Enables or disables Google Home device location filtering. |
| `google_home_filter_keywords` | nest,google,home,mini,hub,display,chromecast,speaker | text input | Comma-separated keywords used to filter out location data from Google Home devices. |
| `map_view_token_expiration` | false | toggle | Lets public map links from an earlier version expire (*Expiry for older public links* in the form, shown only while an account has such links). See [Older public links](#older-public-links-map_view_token_expiration). |
| `map_view_enabled` | true | toggle | Enables the map of this entry; while it is off, the map cannot be opened and the device pages have no link to it. Turning it on again brings the links on the device pages back; public links shared before stay invalid. |
| `map_link_generation` | none | - | Random value that the [older public links](#older-public-links-map_view_token_expiration) of this entry are derived with. Not a form field: revoking the older links removes it, and no new one is created. |
| `local_eid_resolution_enabled` | true | toggle | Matches the Bluetooth advertisements that Home Assistant hears to your trackers (*Local Bluetooth resolution* in the form). Switching it off saves CPU time; it takes effect once all accounts have it switched off. The automatic beacon clock search (`automatic_clock_search`) needs it. See [Switching off local Bluetooth resolution](#switching-off-local-bluetooth-resolution). |
| `semantic_locations` | none | - | User-defined semantic location zones (managed via a dedicated options flow step). |
| `delete_caches_on_remove` | true | toggle | Removes stored authentication caches when the integration is deleted. |
| `automatic_clock_search` | false | toggle | After Google reports a new pairing date for a tracker that is not matched over Bluetooth, runs one short search (60 seconds) for its beacon clock (`docs/FMDN.md` S3.3.1). It covers re-pairing only; a tracker whose clock fell behind after a battery change keeps its pairing date and needs the action `googlefindmy.recover_beacon_clock`. If the short search finds nothing while a recent own location report places the tracker inside the home zone (its position less its accuracy, as Home Assistant's zones count it), a repair entry asks you to place the tracker next to a Bluetooth scanner. Such reports need the tracker's *Automatic location polling* switch on, which is off by default; without it, the short search still runs, but no repair entry appears. Only your confirmation starts the full search, which covers the whole counter, compares only advertisements heard at -70 dBm or stronger since you confirmed and starts about 20 minutes after the confirmation at the earliest (leave the tracker next to the scanner); while it waits or runs, the repair entry says so and stops it if you submit it again. It may load one CPU core for several hours: the repair entry names the time estimated from the short search on your system, longer on a slow CPU and for earbuds with several components. A tracker shared between accounts is searched once and normally gets one repair entry, under its key, and a clock found through one account serves the others. No search repeats on its own, and while a search runs the action reports `busy`. Phones are left out. On the first start with this option, and after switching it on later, every tracker with a pairing date from the last 30 days counts as newly paired, so expect one short search each and, for those without a match, a repair entry; such a request closes on its own 30 days after the pairing date. A finding after a full search says only that no clock fits the advertisements heard close to the scanner: another tracker nearby starts the full search as well. When disabled, only the action `googlefindmy.recover_beacon_clock` searches, and open repair entries of the automatic search are closed. The search needs *Local Bluetooth resolution* (`local_eid_resolution_enabled`) on for at least one account: while it is off for all accounts, no search runs and its repair entries are removed, and those that still stand show again once it is on. The search state (`googlefindmy_clock_auto_search`), the learned clock anchors (`googlefindmy_eid_clock_anchors`) and the repair entries are kept until the last config entry is removed. |
| `contributor_mode` | in_all_areas | selection | Chooses whether Google shares aggregated network-only data (`high_traffic`) or participates in full crowdsourced reporting (`in_all_areas`). |
| `stale_threshold` | 3900 | seconds | After this many seconds (default: 65 minutes) without a location update, the tracker state becomes `unknown`. Use the "Last Location" entity to always see the last known position. |
| `show_location_age` | true | toggle | Adds a `location_age` attribute (in seconds, rounded to 60s) to each tracker entity. Like `location_status`, it holds the value of the last observation and changes only with the next one, that is whenever anything else the tracker publishes changes: a new fix, a recomputed fix with the same `last_seen` (for example a new position or accuracy), the change to `stale`, an availability change, or a new device name from Google. So a tracker without a new fix does not look fresher than another one. The live age is on the "Last Seen" sensor of each device, the live status on its "Location status" sensor. Excluded from Recorder history to keep DB size predictable. |
| `speed_gate_enabled` | true | toggle | Discards a far jump that would require an implausible speed, so a single stray crowd report cannot teleport a tracker. |
| `roundtrip_confirm_enabled` | true | toggle | Requires a second, independent report before a device that returned to a previous position is moved back there. |
| `accuracy_gate_enabled` | true | toggle | Discards a coarse fix (200 m or more, and at least 4x worse than the cached one) when a better, still-fresh position is already known. The coarse position is shown live by the per-device "Discarded coarse fix" diagnostic sensor (the time of the coarse fix as its state, `coarse_accuracy`, `coarse_latitude` and `coarse_longitude` as attributes, no map marker); that sensor shows `unknown` most of the time, see [Supported devices and functions](#supported-devices-and-functions). The main tracker holds the `coarse_*` attributes of its last observation; the Last Location tracker has none. Turning the gate off restores the previous behaviour. |
| `outlier_hold_enabled` | true | toggle | Holds back a single crowd-sourced report instead of showing it when it is coarser than 75 m, at least 4x less accurate than the current position, no farther away than ten times its own accuracy, and would take the tracker out of the zone it is in. The next report that brings a position of its own decides: outside that zone as well, it is shown and the held report is dropped; back in the zone, the held report is dropped. Without a further report within 30 minutes the held report is shown, and the per-device "Hold state" diagnostic sensor marks it as unconfirmed until the next report. The device's own reports are never held, and `accuracy_gate_enabled` is not affected. A held report lives in memory only: changing any setting (including turning this off) normally reloads the entry and drops it, as does a Home Assistant restart; where no reload runs, the hold ends as described above. |
| `zone_snap_enabled` | true | toggle | Keeps the shown position inside the zone Home Assistant assigns the tracker to. Applies only when the measured point lies outside that zone's circle and in no other zone (passive zones do not count), and only to measured positions with a measured accuracy. Moves the point by no more than its accuracy; state and accuracy stay unchanged, and the measurement is available in `measured_latitude` and `measured_longitude`. See "Position in a zone" below. |
| `automatic_polling_disabled` | none | - | Trackers whose *Automatic location polling* switch is off. Written by that per-tracker switch, not edited here; see [Automatic location polling per tracker](#automatic-location-polling-per-tracker-automatic_polling_disabled) below. |
| `automatic_polling_enabled` | none | - | Trackers whose *Automatic location polling* switch was turned on. Written by that per-tracker switch, not edited here; a tracker in neither list is off. |
| `automatic_polling_changed_at` | none | - | UTC time of the last change of the *Automatic location polling* switch, per tracker. Written by the switch together with `automatic_polling_disabled` and `automatic_polling_enabled`, not by the user; it dates the periods of a comparison and survives a restart. |
| `tracker_poll_intervals` | none | seconds | Own location poll interval per tracker. Written by the per-tracker number *Location poll interval*, not edited here; see [Location poll interval per tracker](#location-poll-interval-per-tracker-tracker_poll_intervals) below. |

### Automatic location polling per tracker (`automatic_polling_disabled`)

Each tracker has a configuration switch **Automatic location polling**. It is
off by default for every tracker; turn it on per device. While it is off, the
integration sends no automatic location request
for that tracker: not on the regular poll cycle, not at startup, not on a
requested refresh. Everything else stays as it is:

- A manual locate still works: the **Locate now** button and the
  `googlefindmy.locate_device` action. Automations that call this action or
  press the button count as manual locates and are not stopped by the switch.
- The device list is still fetched for the whole account; it cannot be turned
  off per tracker.
- Bluetooth sensors and the protection mode sensor keep working.

Turning the switch on or off does not reload the integration. Each change
writes one INFO line `AUTOMATIC_POLLING_CHANGE canonical=<id> new=<on|off>
changed=<UTC>` without the device name.

Turning the switch on shows a Home Assistant notification for that device,
which explains what the automatic requests do on it. A phone that Google lists
without a canonical ID shows a message on the phone each time it is located.
For a tracker, it is not known whether frequent requests trigger Google's
warning about unknown trackers, and it cannot be ruled out. A phone that Google
lists with a canonical ID gets no notification when Google marks it as a phone,
by its device type or by a locate action for phones; a device with a canonical
ID without that mark (a tablet, for example) gets the tracker text. Turning the
switch off, deleting the device in Home Assistant, or Google no longer listing
it removes the notification. After removing the whole integration entry, or
one of its subentries, it stays until it is dismissed or Home Assistant
restarts. A restart or reload never creates one. The integration does not send
it to a phone: to get it there, create an automation with a
`persistent_notification` trigger and a `notify.mobile_app_<device>` action.

Every choice is stored: turning a tracker on puts it into
`automatic_polling_enabled`, turning it off puts it into
`automatic_polling_disabled`, and a tracker is never in both. A tracker in
neither list has no choice yet and is off.

**After updating from a version where the switch was on by default:** on the
first start after the update, every tracker without a stored choice is off,
also Android phones. A tracker that you switched off stays off, and one that you
switched off and on again stays on. A tracker that you left on without ever
touching the switch cannot be told apart from one nobody looked at, so it is off
too. Home Assistant then shows a notice under **Settings → Repairs** with the
number of trackers of the account that are no longer polled automatically;
select **Got it** to close it. A new installation gets no notice. Limits:

- If you go back to an older version and turn a tracker on there, turn it on
  again after the next update.
- A tracker that gets a new id (new pairing, or location sharing turned off and
  on again) loses its choice and is off afterwards.
- Disabling an account that is not loaded at that moment (for example while
  its setup retries) does not remove its notice; select **Got it** or remove
  the account instead.

The three options store only the Google ids of your own trackers and the time of
the last change, in the integration's options. Removing a tracker from Home
Assistant does not remove its id from them: if the same tracker comes back, its
switch keeps its last setting. The ids are deleted together with the integration
entry.

#### Trackers that ring by themselves

Trackers are built to warn people who are followed by a tracker that is not
theirs. When you turn on automatic location polling for a tracker, the
integration shows this notice:

> Trackers are meant to help you find lost items, not to follow people
> secretly. Google and Apple protect against this with unknown tracker alerts:
> if a tracker moves with another person for a while without its owner, that
> person's phone warns them, and the tracker can play a sound. To protect
> against misuse, Google evaluates, among other things, when you request the
> location of your items. Whether frequent automatic polls trigger such an
> alert is not known; it cannot be ruled out, even if the item is not lost.
> Only poll as often as you really need to, and only locate your own items.
> You can turn automatic location polling off again at any time.

##### Why does a tracker ring by itself?

The integration rings a tracker only when asked to: a request to start a
sound is built only when someone presses **Play sound** or calls the
`googlefindmy.play_sound` action, and a locate request carries no sound
command. A ring that nobody
started here can come from the Find Hub app or website, used with your Google
account, or from the tracker's *unwanted tracking protection mode*.

Google does not publish when its server switches that mode on. Published
research describes it like this (Boettger et al., PoPETs 2025(4), measured in
early 2025):

- The server switches the mode on once the tracker has been separated from its
  owner for at least 30 minutes and another person's phone has reported its
  location. How long the tracker has been separated is taken from the owner's
  last location report: if the owner reports the tracker at least every 30
  minutes, the mode is never switched on (section 7.1.2). Switching it on needs
  an Android phone with an internet connection near the tracker
  (section 4.2.3).
- Switching the mode off needs an Android device of the owner near the tracker
  (section 4.2.3).

The Find Hub specification maps this mode onto the separated state of the
DULT standard for detecting unwanted location trackers (see the glossary in
[`docs/PLAY_SOUND_ARCHITECTURE.md`](docs/PLAY_SOUND_ARCHITECTURE.md#glossary)).
Home Assistant shows the mode as each tracker's *Unwanted Tracking Mode*
binary sensor while it receives the tracker's Bluetooth advertisements, and
logs its changes as `FMDN_UWT_TRANSITION` lines (see
[Reporting unwanted tracking protection mode changes](#reporting-unwanted-tracking-protection-mode-changes-210-211-222)).
While a tracker is in this mode, it can ring in three ways:

- Another person's phone can play a sound on it without any key (the DULT
  non-owner sound, row 2 of the
  [ring sources](docs/PLAY_SOUND_ARCHITECTURE.md#three-ring-sources-confirmed-by-nordic-sdk)).
- The tracker itself can play a sound when it is moved, once the mode has
  lasted a random 8 to 24 hours (a DULT requirement, not a measurement; see
  [`docs/TRIGGER_MECHANISMS.md`](docs/TRIGGER_MECHANISMS.md), section 4).
- Google's server can send the tracker's ring key to another person's Android
  phone that has reported the tracker; that phone then tries to connect to the
  tracker over Bluetooth and play a sound. The research describes this as
  Google's server-side way of meeting the DULT requirement that a tracker
  which has been in this mode for several hours plays a sound, and calls it
  server-dependent (sections 4.2.3 and 7.2.1).

Because the length of the separation is taken from the owner's last report,
our reading of section 7.1.2 is that the mode can also switch on while the
tracker is still with you, whenever no device of yours reports it for 30
minutes or more and another person's phone does, for example while your phone
is switched off or in airplane mode. This is an inference, not a measurement;
whether a phone without an internet connection switches the mode off again
over Bluetooth is not known.

It is an open hypothesis that location requests contribute to the ringing as
well. *Automatic location polling* is off by default for every tracker, and
the notice above names the open question: whether frequent automatic polls
trigger an unknown tracker alert is not known, and it cannot be ruled out.
The [controlled comparison](#controlled-comparison-automatic-location-polling-off-for-one-tracker-242)
below describes how to test it with two of your own trackers.

##### What you can do

- **If a tracker rings without anyone pressing Play Sound,** turn its
  *Automatic location polling* switch off, or leave it off. It is off by
  default until you turn it on.
- **If you still want a location at fixed times,** let an automation press the
  tracker's **Locate now** button, for example once every morning. Such
  locates count as manual locates: the switch does not stop them, and the
  5-minute minimum between two requests for a tracker still applies. They are
  location requests too, so keep them rare. Pick the button on the tracker's
  device page; its entity ID depends on the device name and the language of
  your installation.

  ```yaml
  triggers:
    - trigger: time
      at: "07:00:00"
  actions:
    - action: button.press
      target:
        entity_id: button.my_tracker_locate_now
  ```

- **If you use a tracker against theft:** a phone that travels with a tracker
  that is not its owner's still gets the unknown tracker alert, and the alert
  lets that person play a sound on the tracker to find it.
  [This guide by Teju Nareddy](https://tejunareddy.com/blog/silent-moto-tag-2-bike-tracker)
  shows a reversible hardware change that silences the speaker of a moto tag 2;
  the alert on the phone stays, and locating keeps working. Opening the case
  breaks its water seal and may void the warranty. We have not tested it. Use
  it only on your own property, never to track a person.

### Location poll interval per tracker (`tracker_poll_intervals`)

Each tracker has a configuration number **Location poll interval**, in minutes,
on its device page. It sets how often the integration asks Google for the
location of that tracker while its *Automatic location polling* switch is on.
A tracker without its own value uses the account option
`location_poll_interval` (default 120 minutes); an Android phone that Google
lists without a canonical ID uses 15 minutes instead. The number shows the
interval the tracker actually runs on: a value below `min_poll_interval` is
raised to it, and an older value that is no whole number of minutes is rounded
up. Setting the number does not reload the integration. Examples: 5 min is
300 s, 6 min is 360 s, 60 min is 3600 s.

- No interval is shorter than set; each request can be late by the time this
  account needs for the trackers due before it: up to 65 s per tracker for
  Google's answer (about 30 s when no finder is nearby) plus the device poll
  delay.
- A location update in between (push or manual locate) restarts the interval.
- One exception: when the push channel comes back after an outage, every
  tracker is asked once at once, as before, still not within 5 minutes of
  its last request; an Android phone listed without a canonical ID keeps
  its interval.
- The lowest value is 5 minutes. Away from your own phone, new locations come
  only from finder devices, and after an hour of continuous requests Google
  hands out a new finder report for a tracker at most every 5 minutes (`high_traffic`)
  or 10 minutes (`in_all_areas`) (Böttger et al., ["Okay Google, Where's My
  Tracker?"](https://petsymposium.org/popets/2025/popets-2025-0147.pdf),
  PoPETs 2025(4), section 4.3.4). A shorter interval would only send more
  requests.
- Reports from other people's phones (the finder network) arrive almost only
  as the answer to a request (same paper, section 4.4.2), so a long interval
  delays them until the next request.
- With empty answers (about 30 s each) and a device poll delay of 5 s, one
  account can keep eight trackers at 300 s. If an account cannot fit all its
  trackers, the intervals grow.
- The number has two attributes: `next_automatic_poll`, the UTC time from which
  the tracker may be asked automatically again (empty while its automatic
  polling is off), and `last_automatic_interval_s`, the measured time between
  its last two automatic attempts, in seconds. Both are kept out of the
  recorder history.

**Locate now.** The button is greyed out only while a location request for
this tracker is running, for 5 minutes after the last request for this tracker
reached Google, and while the tracker is considered absent. The 5 minutes apply
after an automatic request too, and also if it returned no new location: Google
hands out new finder reports for a tracker at most every 5 to 10 minutes. If
the configured minimum poll interval is higher, it replaces the 5 minutes. For
the button of a tracker, the age of the last report shortens the wait: if the
last request brought a report that was older than 4 minutes, the button is free
again one minute after the request; otherwise 5 minutes after the time of the
report, and at most 5 minutes after the request. Phones, the `locate_device`
action and automatic requests keep the 5 minutes from the request. A press
without a signed-in user (for example from an automation) also keeps the
5 minutes; a press through the API with the token of a user (for example from
Node-RED) counts as a press of that user. Requests for other trackers never
grey it out, and several trackers can be located at the same time. The
`locate_device` action follows the same rules without the absence check: while
a request for this tracker is running or within the 5-minute floor, it sends no
request, logs a warning and returns at once. Previously, while a manual locate
for this tracker was running, it waited for it and was then rejected. Before
this change the button was greyed out during every polling cycle of the
account, for 60 seconds after a manual locate started and, after a successful
one, for up to 10 minutes depending on the account interval.

**After updating.** The first start converts the stored account interval once
to the spacing it really produced (the poll timer started a cycle at the first
60-second tick after the interval), so the load of an account does not rise:

| Stored before | Interval after | Requests |
| ---: | ---: | :--- |
| 60 s | 300 s | −60 % |
| 120 s | 300 s | −40 % |
| 241 s | 300 s | unchanged |
| 300 s | 360 s | unchanged |
| 3600 s | 3660 s | unchanged |

The table assumes short poll cycles. Before the update the next tick was also
counted from the end of a cycle, so with cycles of a minute or longer the old
spacing was longer by about the duration of the cycle, and a tracker can now be
asked slightly more often than before.

Values below 300 s can no longer be set. An account without a stored value,
and every new account, uses the new default of 120 minutes; for such an
existing account the requests per tracker drop from one every 360 s to one
every 7200 s. Every Android phone listed without a canonical ID whose automatic
polling is on gets its previous spacing, counted without the duration of a
poll cycle, as its own value: the smallest multiple
of the converted account interval above 15 minutes (a stored account interval
of 5 min gives 18 min, 10 min gives 22 min, 14 min gives 30 min, 15 min gives
16 min, 60 min gives 61 min). Phones whose automatic polling is off follow the
default of 15 minutes. If a poll cycle of the account took longer than about a
minute (from about 11 polled devices), such a phone can be asked more often
than before; with shorter cycles, less often.

### Opening the map

**From the device page.** The link on the page of a tracker opens the map inside
Home Assistant, in the browser and in the companion app. It contains no token:
the map opens for signed-in users who may read the tracker entity, other users
get "Map not found", and without signing in it does not open. Without a filter it shows the last 7 days; with the
filters you can go back as far as the recorder keeps the history.

**From a dashboard, also for users without administrator rights.** Home
Assistant shows device pages to administrators only. To give other users the
map, open it once yourself, press **Share** at the top and copy the **Link for a
dashboard**. In the dashboard editor, add a *Shortcut* card with the action
*Navigate* and paste the copied path. In YAML a button card does the same:

```yaml
type: button
name: Map
icon: mdi:map
tap_action:
  action: navigate
  navigation_path: /googlefindmy-map/<entry>/<device>   # the copied path
```

**With a public link.** A public link opens the map *without signing in*, for
example for somebody who has no Home Assistant account. Administrators create one
under **Share** > **Create public link**, with a name that tells later whom it is
for, and with an end: after 1, 7 (preselected) or 30 days, or only when it is
revoked. The link opens the map of this one device and shows the last 7 days at
most, whatever filter is set. Whoever has it can see where the device was and can
pass it on.

Without a public link the map opens only for signed-in users.

### Revoking public links

**Share** lists the public links of the device with their creation date and expiry;
**All public links** lists those of all devices and accounts. There an administrator
can copy a link again, revoke a single one, or revoke all of them. A revoked link
stops working at once, and the others go on working.

The button **Revoke all public map links** on the *Google Find My Integration* device
does the same for every link of one account; an automation can press it. Turning
**Enable map view** off revokes the public links of the account too, and turning it on
again does not bring them back. The links on the device pages and dashboards contain
no token and are never affected.

If the list says that a link is *revoked, but not saved yet*, the link does not work,
but Home Assistant could not write the change to the disk. Fix the cause (often a full
disk) and press **Try again**; otherwise the link can work again after a restart.

If the public links or the *map access store* could not be read or have unexpected
content (see the log), all public links are refused and nothing is overwritten. Reload
the integration, or restore `.storage/googlefindmy_map_links` and
`.storage/googlefindmy_map_secret` from the same backup. If a file is damaged so badly
that Home Assistant itself moves it aside (its log names the `.corrupt` copy), the
public links in it are lost and have to be created again. Restoring a backup brings
back links that were revoked after it was made. The map inside Home Assistant needs
neither file.

### Older public links (`map_view_token_expiration`)

What becomes of a public link that was copied from the map before links could be
managed one by one depends on the version it was copied from:

* **1.15.54 or 1.15.55:** it goes on working, with the settings you had. It opens the map
  of every device of its account, and nobody recorded which ones were passed on. That
  is why **Share** shows one line, *Older links*, for the whole account. There you can
  revoke them together once you have replaced those you still need.
* **Stable version 1.12.0 or earlier, or development version 1.15.53 or earlier:** it no
  longer works, because it could be computed by somebody who knew two ids of the
  installation. Create a new public link.

Stable releases and development versions are numbered separately, so a stable release
after 1.12.0 can have a lower number than 1.15.53. Public links created under **Share**
are not meant here; they work until they expire or are revoked.

The option **Expiry for older public links** applies only to links copied from 1.15.54 or
1.15.55. While it is **off** (the default), they work until you revoke them. With it
**on**, such a link works for one to two weeks after it was copied. The integration never changes this setting.

If you go back to 1.15.55, the links created here do not open there, and that version
issues links of the older kind again. After the next update the line *Older links* is
back for that reason, also if you had revoked them before.

If you go back to 1.12.0 or earlier, the links created here do not open there either, and
links copied from such a version work again until you update.

### Google Home filter behavior

The Google Home filter helps prevent noisy location updates from speakers and displays that frequently report "Home":

* **Defaults**: The filter starts enabled with keywords `nest`, `google`, `home`, `mini`, `hub`, `display`, `chromecast`, and `speaker`.
* **Detection**: Any detection whose semantic name contains one of these keywords is treated as a Google/Nest/Chromecast device.
* **Substitution**: When a Google Home detection is away from Home, the integration substitutes the `zone.home` latitude/longitude (and radius when available) so Home Assistant resolves the tracker to `home` instead of the semantic label.
* **Debounce window**: Consecutive "home" or Google Home detections for the same device within 15 minutes are suppressed to reduce spam.
* **Tuning**: Adjust `google_home_filter_enabled` and `google_home_filter_keywords` from the integration's options flow to refine matching or disable substitution. The keywords field accepts comma-separated values or a list; changes update both the detection logic and the config flow copy.

## Subentries and feature groups

Home Assistant's config-entry **subentries** let the integration organize devices and helper entities into feature groups. The coordinator deterministically provisions two subentries—`SERVICE_SUBENTRY_KEY` and `TRACKER_SUBENTRY_KEY`—and recreates them after reloads or restarts so entity grouping stays stable across updates. Both subentries persist alongside the config entry, storing group metadata and diagnostics based on their constant identifiers (the tracker subentry also stores `visible_device_ids`; the service subentry never does). Options and credentials are account-wide and live on the config entry itself, so the **Settings** and **Credentials** options steps offer no group choice; only **Visibility** and the **Repairs** steps ask for a feature group, because they assign devices to one.

Home Assistant 2025.11+ handles subentry platform scheduling automatically. The parent `async_setup_entry` forwards the platform list **once** (no `config_subentry_id` allowed). Each platform then iterates the subentry coordinators on `entry.runtime_data` and calls `async_add_entities(..., config_subentry_id=<subentry_id>)` so devices and entities attach to the correct child entry. This pattern prevents orphaned tracker devices and avoids the silent failure caused by manual per-subentry forwarding.

- **Parent–child enforcement:** Each child is a `ConfigEntry` whose `parent_entry_id` links it to the owning parent. Device Registry entries attach to the parent or a specific child—never both—and subentry `unique_id` values only need to be unique within the parent scope.
- **Lifecycle guardrail:** Leave `async_setup(hass, config)` for domain-level helpers only. Instance work lives in `async_setup_entry`, which receives the populated entry and iterates `entry.subentries` so the parent and every child load without triggering `homeassistant.config_entries.UnknownEntry` during startup or reloads.

### Service hub subentry

The service hub subentry, identified by `SERVICE_SUBENTRY_KEY`, represents the account-level hub device for the integration.

- Home Assistant localizes the hub device name in the UI using `SERVICE_DEVICE_TRANSLATION_KEY` instead of a hard-coded string, so translations stay synchronized with the codebase.
- The hub publishes only integration-scope diagnostics (polling status, authentication health, statistics counters) and intentionally surfaces **zero tracker devices** via `visible_device_ids`. It is the logical parent for trackers, not a list of them.
- All diagnostic entities exposed here point to a shared service device in Home Assistant's device registry. Each entity still exports a stable unique ID and provides `DeviceInfo`, which Home Assistant uses to group the diagnostics under the service hub in the UI.[1]
- This shared hub device is what users see as the central integration device in the UI, reflecting Home Assistant's hub-style integration guidance.[1]

### Tracker subentry

The tracker subentry, keyed by `TRACKER_SUBENTRY_KEY`, represents the phones, tablets, and tags imported from Google Find My Device.

- Each tracker entry backs per-device entities such as `device_tracker`, “last seen” timestamp sensors, location status and coarse-fix sensors, control buttons for actions like ring / play sound / locate, and the [Ring event entity](#ring-event-entity).
- Trackers register as individual device entries in the Home Assistant device registry with their own unique IDs and `DeviceInfo`. They remain standalone devices—Home Assistant automatically associates them with the correct config-entry subentry without manual `via_device` or `via_device_id` pointers.[1]
- Trackers never appear in the service hub’s `visible_device_ids` list and are never assigned to the service hub subentry; they stay within the tracker subentry so repairs and options target the correct devices.

### Subentry flow abort reasons

Config flows communicate state transitions through **abort reasons**, which power the toast notifications and translation strings surfaced in Home Assistant dialogs. Subentry-related flows use the following reason keys:

| Reason key | Where it appears | Meaning |
| --- | --- | --- |
| `invalid_subentry` | Options steps and repairs forms | The requested feature group could not be resolved or was removed during the flow. |
| `repairs_no_subentries` | Repairs entry point and move action | No feature groups exist, so the repairs workflow cannot continue. |
| `repair_no_devices` | Repairs → Move devices | A move operation was attempted without selecting any devices. |
| `subentry_move_success` | Repairs → Move devices | The selected devices were re-assigned successfully; the flow exits with a success toast. |
| `subentry_delete_invalid` | Repairs → Delete subentry | There are too few removable feature groups to continue. |
| `subentry_remove_failed` | Repairs → Delete subentry | Removing the requested feature group failed unexpectedly. |
| `subentry_delete_success` | Repairs → Delete subentry | A feature group was deleted (after optional device reassignment). |
| `reconfigure_successful` | Credentials refresh flow | The integration applied the new credentials and reloaded. |
| `credentials_saved_not_reloaded` | Credentials refresh flow | The new credentials were stored, but the entry could not be reloaded (it is disabled, ignored, or in a state a reload cannot come back from). They take effect the next time it is set up successfully. |

The `strings.json` and translation files under `custom_components/googlefindmy/translations/` provide localized messages for each key so UI notifications remain consistent.

## Services (Actions)

The integration provides a couple of Home Assistant Actions for use with automations.  Note that Device ID is different than Entity ID.  Device ID is a long, alpha-numeric value that can be obtained from the Device info pages.

| Action | Attribute | Description |
| :---: | :---: | --- |
| googlefindmy.locate_device | Device ID (required) | Request fresh location data for a specific device. Requires control permission on the device's entities when called by a user (see [Permissions](#permissions)). |
| googlefindmy.play_sound | Device ID (required) | Play a sound on a specific device for location assistance.  Devices must be capable of playing a sound.  Most devices should be compatible. When the sound cannot be started, the action reports one of two things, and they differ in what you should do about it. *Suppressed* means the command was never sent because this instance is briefly unable to reach the device; it clears itself, and retrying shortly is the whole of the remedy. *Rejected* means the command was refused or failed for a reason this integration cannot clear by itself: the sign-in expired, the device reports that it cannot ring, a token is missing, or the server refused the request or rate-limited it. The log entry for the attempt names which one it was, and that matters, because the remedies differ: a rate limit does pass with time, an expired sign-in needs a new sign-in, and a device that cannot ring will never ring. Both are action errors, so a script or automation calling this action stops at this step unless you wrap it in `continue_on_error: true`. Note that a successful call means Google accepted the command, not that the device rang: no reply of the cloud API proves a ring. Requires control permission on the device's entities when called by a user (see [Permissions](#permissions)). |
| googlefindmy.stop_sound | Device ID (required), Request UUID (optional, deprecated) | Stop the active sound on the selected device. Every stop carries a fresh request ID of its own, as Google's Find Hub website does, and Google applies a stop to the device, not to one particular ring request; in one test it also stopped a ring started from the Find Hub app. *Request UUID* is still accepted so that existing automations keep working, but it is deprecated and ignored. A successful call means Google accepted the stop, not that the device went quiet; whether the stop reached the tracker is shown by the tracker's [Ring event entity](#ring-event-entity) (event `stop_reached_tracker`). If this instance started the ring itself and the tracker has not yet confirmed that the ring started, the stop is held back until 1.5 seconds after that confirmation, and at the latest until 12 seconds after Google accepted the Play Sound when no confirmation arrives, because a stop that reaches the tracker while its ring is starting can leave the tracker unresponsive until its button is pressed (observed on a moto tag); the action returns once the stop has been sent, and the wait is logged. When the stop cannot be sent, the action reports one of two things. *Not sent* means Home Assistant is briefly unable to reach the device, or the integration is being unloaded or Home Assistant is stopping; try again in a moment. *Could not be completed* means the request was refused or failed, usually because of an expired sign-in, a missing token, a server or network error, or a rate limit; the log entry for the attempt names the reason. Both are action errors, so a script or automation calling this action stops at this step unless you wrap it in `continue_on_error: true`. Requires control permission on the device's entities when called by a user (see [Permissions](#permissions)). |
| googlefindmy.locate_external | Device ID (required), Device Name (optional) | Trigger the locate flow via the external helper while optionally labeling logs with a human-readable device name. Requires control permission on the device's entities when called by a user (see [Permissions](#permissions)). |
| googlefindmy.refresh_device_urls | - | Rewrites the map link on the device pages. Normally not needed, because the integration does it when it starts. Administrators only when called by a user. |
| googlefindmy.rebuild_device_registry | - | Maintenance: rebuilds device registry links for Google Find My hubs and removes tracker devices incorrectly tied to the parent entry. Administrators only when called by a user. |
| googlefindmy.read_beacon_state | Device ID (required), Bluetooth address (optional), Timeout (optional), Include raw response (optional), EID search window (optional), EID to search for (optional), Identity to connect to (optional), Derivation search window (optional) | Diagnostic for administrators, returns a response: connects to the tracker over Bluetooth and reports whether it holds the integration's EIK, whether the account key is the owner key, and whether its EID matches. Read-only and silent unless called; see `docs/FMDN.md` section S13. |
| googlefindmy.check_device_keys | Device ID (required), Fetch the device list (optional) | For administrators, returns a response: compares the key material held for one tracker, in memory, in the last device list and, with *Fetch the device list*, in a device list fetched from Google for this call. For a tracker that is heard over Bluetooth but never matched it shows whether the identity key used for the matching is the one Google stores, whether the keys Google stores beside it belong to that key, and whether Google lists newer, rotated identity keys for it. Encrypted keys are decrypted with the account keys already stored for the entry; the check fetches or renews none of them; it sends a request only with *Fetch the device list*: the device-list request a regular update sends, which like any update can obtain or renew the access token and send the request again. The response holds truth values, counts, dates and four-character fingerprints, never a key. Reads only: nothing is sent to the tracker and no device data or key is stored. See `docs/FMDN.md` section S14. |
| googlefindmy.recover_beacon_clock | Device ID (required), Listen first (optional), Search ahead (optional), Counter hint (optional), Time budget (optional), Minimum signal strength (optional), Include matched advertisements (optional) | For administrators, returns a response: finds the clock of a tracker that is heard over Bluetooth but never matched, because its clock fell behind (a battery change) or runs ahead of its pairing date. Compares the advertisements that matched no device with the tracker's keys, nearest to the expected clock and to each further starting point first, and remembers the clock on a match, so that local Bluetooth attribution works again. Sends nothing to the tracker and runs only when called; the search loads the CPU for up to 15 minutes unless *Time budget* says otherwise. *Listen first* waits up to 600 seconds for advertisements before it searches. The call returns when the search ends, after up to *Listen first* plus *Time budget* (about 24 h 10 min at the maximum of both), or within about a second once Home Assistant stops or the last entry with local Bluetooth resolution on is reloaded, removed or switched off while it listens or searches (a key lookup still running ends first, after at most 45 seconds). The action `googlefindmy.stop_beacon_clock_search` ends it as quickly, except during that key lookup, when no search runs yet. Where nothing could be searched (no key, no pairing date in the past, another search running, stopped before the start) the action fails with an error instead of a response. *Search ahead* sets how far past the expected clock the search reaches, by default three years. The search also starts at the clocks already recovered for other trackers and, with *Counter hint*, at a counter you give (the `counter` of an earlier match), each time that far to either side. *Minimum signal strength* limits the search to what was heard that strongly, for a tracker held next to a scanner. *Include matched advertisements* is a check of the search itself: a tracker that is matched normally must be found with an offset near zero, and such a match stores nothing. The response lists what was heard by signal strength, age and length, never by identifier. See `docs/FMDN.md` section S3.3.1. |
| googlefindmy.stop_beacon_clock_search | - | Stops the beacon clock search that runs, usually within about a second: one started by `googlefindmy.recover_beacon_clock`, or the full search requested through a repair, whose repair then says again what it said before the request. Can return a response with `result`: `stopped`, `nothing_running` (no error, so an automation may call it at any time) or `short_search_running` (a short automatic search of 60 seconds, which runs out). A stopped `recover_beacon_clock` returns `cancelled` with what it had searched, or fails with an error if it was still listening. A requested full search that still waits counts as `nothing_running`; its repair stops it. Another search that waits, also one for the same tracker, can start within a minute after the stop. A clock found just before the stop is kept. Administrators only when called by a user. See `docs/FMDN.md` section S3.3.1. |
| googlefindmy.rebuild_registry | Mode (optional), Config Entry ID(s) (optional) | Maintenance. Mode *Rebuild* (the default) unloads each target entry, removes the entities and devices registered to its subentries and sets the entry up again, which creates them anew; the entry is set up again even when that removal fails. Mode *Migrate* reapplies the data→options, unique ID and button relinking migrations and reloads. Without a payload the first configured entry is targeted; pass one or many `entry_id` values to target specific entries. A disabled entry is cleared but stays disabled. Administrators only when called by a user. |
| googlefindmy.trigger_device_refresh | Target: a Google Find My button entity | Entity action: requests an immediate data refresh for the Google account the selected button belongs to. Every button of the integration is a valid target. |

### Permissions

Actions are checked against the user who calls them. Calls without a user, such as
automations and scripts that run on their own, are not affected. A script that a user
starts directly carries that user's context and is checked like a direct call.

- **Device actions** (`locate_device`, `locate_external`, `play_sound`, `stop_sound`):
  administrators may always call them. Other users need control permission on every
  enabled entity of this integration on the target device. Read-only users are
  therefore rejected. A device without such an entity, named by its device ID or one of
  its entity IDs, cannot be called by non-admins.
- **Same tracker in two accounts:** if the tracker belongs to more than one configured
  Google account, the action may run through any of them, so the user needs control
  permission on the entities of every device of that tracker. This holds for every way
  of naming the target (device ID, entity ID or Google ID). Named by its Google ID, the
  tracker is the target, so a device of it without enabled entities does not block the
  call.
- **Maintenance actions** (`refresh_device_urls`, `rebuild_device_registry`,
  `rebuild_registry`) are for administrators only.
- **Maintenance buttons** (Reset statistics, Regenerate FCM token, Regenerate ADM token,
  Revoke all public map links) are for administrators only when a user presses them; automations and scripts without
  a user are not affected. Other users get an "Unauthorized" error and nothing is reset,
  regenerated or revoked, although the "last pressed" time still changes. The four buttons are
  configuration entities: they are listed under "Configuration" on the device page and
  are not targets of actions aimed at a whole device or area. Existing installations
  move them there on the next restart of Home Assistant.
- **The rejection is the same** whether the device is unknown or the permission is
  missing, and it names neither the device nor an entity.
- **Buttons** forward the user who pressed them. A user with control permission on the
  button but not on every entity of the device can press it, and the action rejects the
  call. The Play Sound and Stop Sound buttons show that rejection. The Locate button
  does not wait for the action, so the rejection only appears in the Home Assistant log.
  As with every button, the "last pressed" time changes on every press, whether or not
  the action accepts it.

## Ring event entity

Every tracker gets an event entity named **Ring** (enabled by default). It records what Home Assistant can actually measure about a Play Sound or Stop Sound that this Home Assistant instance sent, and nothing else. It has two event types:

| Event type | Shown as | Fired when | Attributes |
| --- | --- | --- | --- |
| `ring_start_confirmed` | Ring start confirmed | Google reports that the tracker started the ring requested by this instance's Play Sound (the third of the three push messages Google sends for each request) | `request_id`: first 8 characters of the request ID; `seconds_since_accepted`: seconds from Google accepting the Play Sound to this confirmation, left out when Google's answer to the Play Sound was lost or arrived only after the confirmation |
| `stop_reached_tracker` | Stop reached tracker | Google reports that a Stop Sound sent by this instance reached the tracker | `request_id`: first 8 characters of the request ID; `seconds_since_sent`: seconds from sending the stop to this report |

Home Assistant does not show whether the tracker is still ringing: Google sends no end signal, and rings started from the Find Hub app or website are not visible to Home Assistant.

What that means in practice:

- The entity's state is the time of its last event, as for every event entity, and each event appears in the logbook with that time. An event says that Google's message arrived; it says nothing about whether the tracker is ringing afterwards. `stop_reached_tracker` is reported whether or not the tracker was still ringing at that moment.
- A ring usually ends by itself about 60 seconds after it started at the tracker (not after the button press), as observed on two tracker models. Home Assistant does not turn this into a state, because a ring can also end earlier, by the button on the tracker or by a stop from somewhere else, and none of that is reported.
- The confirmation can take a while: from Home Assistant it took up to about 20 seconds after Google accepted the Play Sound, and a stop took about 4 seconds to reach a tracker next to an awake phone (the best case measured; it may take longer when the phone sleeps or the tracker is far away). A tracker that never confirms its ring (some models accept the command and stay silent) produces no `ring_start_confirmed` event.
- No event is created for a Play Sound or Stop Sound sent from the Find Hub app, the website or another Home Assistant instance, for a message that belongs to another configured Google account, for a repeated message, or by a restart or reload of Home Assistant.
- Phones that Google lists without a canonical ID do not get this entity.
- Automations can trigger on the entity's state change and read the `event_type` attribute.

## Supported devices and functions

- **Device coverage:** Phones, tablets, and compatible Bluetooth trackers in Google's Find Hub network are confirmed to work; a tablet appeared once the Find Hub app was installed on it ([BSkando#224](https://github.com/BSkando/GoogleFindMy-HA/issues/224)). Earbuds and headphones: the integration computes the EIDs of Pixel Buds Pro 2 per component (measured on one pair with firmware 6.144, see `docs/FMDN.md` S3.4.1). On that pair, a live Home Assistant installation matched all five series across different placements of the earbuds, and Bermuda placed the earbuds in a room. With the earbuds in the closed case, the only FMDN frames received from the pair (series 255) were 50-byte extended advertisements, so room tracking in that state needs a Bluetooth proxy that receives extended advertising. Other models have not been confirmed either way. Fast Pair devices such as earbuds appear as their own device and are located when automatic polling is on for them. The integration shows the devices that Google's device list returns; Wear OS watches have not shown up in the integration so far ([BSkando#148](https://github.com/BSkando/GoogleFindMy-HA/issues/148), [BSkando#224](https://github.com/BSkando/GoogleFindMy-HA/issues/224)). An Android phone that Google lists without a canonical ID (observed for a phone that appears in a second Google account; measured on one phone, so tablets, watches and other Android devices without a canonical ID are untested) is shown as a device of its own and is reached through its Android ID. The Android ID never appears in an entity, an attribute, a diagnostics download or a log record: the device id is a keyed hash of it (`aphone-…`), so renaming the phone keeps its entities and history, and a phone that reports a new Android ID becomes a new device. Each time such a phone is located, it may show a notification on the phone. The integration therefore asks it automatically, while its *Automatic location polling* switch is on, by default every 900 s, independent of the account's polling interval, and its schedule is kept across a restart of Home Assistant or a reload of the integration; its own *Location poll interval* can set any value from 5 minutes (see [Location poll interval per tracker](#location-poll-interval-per-tracker-tracker_poll_intervals)). "Locate now" follows the 5-minute floor of every tracker, not this interval. The "Play Sound" and "Stop Sound" buttons appear when Google lists these actions for the phone. The answer to a locate request also carries the phone's battery level and the name of the Wi-Fi network it is connected to; they are shown as the sensors "Battery" and "Wi-Fi network". A phone that Google lists with a canonical ID and that offers the locate action gets the same two sensors in its owner's account. Automatic requests ask it like a tracker, at its location poll interval: they return the last location the phone reported by itself, not a freshly requested one (5.7 and 21.5 minutes old in a test on one phone), and showed no notification on the phone (two requests). "Locate now" and the services `locate_device` and `locate_external` ask the phone directly with the locate action, and only such a direct request returns the battery level and the Wi-Fi name. If the phone cannot be asked or does not answer in time (for example while the push channel is not ready), the direct request returns no new location and does not fall back to the tracker path; the shown location stays until the next request. Every direct request showed a notification from Google Play services on the phone (a short notice that the device was found, in the language of the phone; only a phone set to German was tested), from the owner's own account as from an account the phone is shared into (three requests on one phone), and so did locating the phone on Google's Find Hub website (once). The two sensors are created with the first direct request, change only with a direct request, and show `unknown` after 7 days without one; to get regular values, call one of the services from an automation of your own and accept the notification. Automatic requests reach the phone only while its *Automatic location polling* switch is on, which is off by default; "Locate now" keeps working. The 15-minute default for phones listed without a canonical ID does not apply to this phone. "Play Sound" and "Stop Sound" ring through the phone when Google lists the phone's ring and stop actions, and take the tracker path when Google lists only the tracker sound actions. A phone with a canonical ID that does not offer the locate action is located like a tracker and does not get these two sensors. After a restart, the two sensors come back once the device list offers the locate action again; while it does not, Home Assistant shows them as no longer provided. A battery level of 0 % is not transmitted, so after such an answer the battery sensor shows `unknown`. The Wi-Fi name is personal data: it is never logged and is redacted from diagnostics, but like the state of any sensor it is stored in the recorder history and the logbook. To keep it out of the history, exclude the entity in your configuration (`recorder:` → `exclude:` → `entities:`). Other devices that Google returns without a canonical ID are skipped. A warning in the Home Assistant log reports how many of them look like trackers or were shown in the previous poll (once per change of that number and again after each reload or restart of the integration); Android devices and listings without device details are logged at debug level instead, so a missing device without that warning needs a debug log to tell why.
- **Manufacturer and model:** Each device shows the manufacturer and model that Google lists for it; a value Google leaves out is shown as `Google` or `Find My Device` once the device list has been synced to the device registry. Phones now carry the manufacturer and model reported by Google, so Battery Notes may offer a new discovery for each phone device.
- **Entities created:** Each tracked device exposes a `device_tracker` entity for live location, a binary sensor for connection state, a "Last Seen" timestamp sensor, a "Location status" sensor (`current`, `aging` or `stale` against the stale threshold; right after a Home Assistant restart it can show `unknown` until the restored location is loaded, so an automation on `stale` should also name the previous state), a "Discarded coarse fix" diagnostic sensor (the time of a newer, imprecise fix the accuracy gate discarded), a "Hold state" diagnostic sensor (`none` most of the time, `held` while a single crowd-sourced report that would take the tracker out of its zone is held back, `unconfirmed` while the position shown is a held report that was published after 30 minutes without a further report; see `outlier_hold_enabled`), a Plus Code (Open Location Code) sensor, and a "Ring" event entity (see [Ring event entity](#ring-event-entity)). The "Discarded coarse fix" sensor shows `unknown` most of the time, and that is normal: it has a value only while a discarded fix is newer than the position the tracker shows. The value disappears when a fix that is as new or newer is accepted, when the discarded fix becomes older than `stale_threshold` (default 3900 seconds; the sensor follows at its next update, within about a minute), and when the integration is reloaded, as on a Home Assistant restart, because the discarded fix is kept in memory only. Being a diagnostic entity, it is listed under "Diagnostic" on the device page and is not shown on the auto-generated dashboard. In an automation, a state later than the "Last Seen" sensor means that a newer, but imprecise sighting exists. Entity IDs are derived from the entity name when an entity is created: in the system language for most Latin-script languages, otherwise from the English name. An existing entity keeps its entity ID when the name changes; an entity created for the first time (a new installation or a device that was never added before) gets one from the current name, in English `sensor.*_discarded_coarse_fix`, so one installation can hold both forms. A German installation has neither of them. Look the sensors up by name on the device page. Optional helper entities (statistics, sound trigger button) are added depending on options and device capabilities, and a BLE battery sensor is added when the device is matched to a local Bermuda BLE tracker that reports battery. After a Home Assistant restart, a BLE battery sensor that existed before is created again at setup and shows its last value for up to 7 days after the last BLE sighting; after that it shows `unknown` while the tracker is present and `unavailable` while it is absent.
- **Device picture:** The main `device_tracker` entity shows Google's product image of the device model as its picture (the Last Location tracker shows none). Home Assistant passes only the image address on; your browser loads the image directly from Google at `lh3.googleusercontent.com`, without signing in. The address belongs to the model, not to your device or account: devices of the same model share it, and it carries no device identifier. Google therefore sees that a browser requested a product image, as with any image hosted by a third party. Only `https` addresses on that host are used; a device without such an address keeps the default icon. The picture appears after the first device list refresh following a restart.
- **Action support:** Sound playback is available on hardware that exposes the native "Play sound" action within Google's ecosystem.  The integration hides the button on devices that do not advertise support, aligning with [Home Assistant action documentation](https://developers.home-assistant.io/docs/core/integration-quality-scale/rules/docs-supported-functions/).

## Data updates and background behavior

- **Startup:** The initial device-list refresh runs during setup, while sequential location polling runs in the background so Home Assistant can finish startup before the first location cycle completes. See [Location polling and Home Assistant startup](docs/STARTUP_POLLING.md) when diagnosing "Wrapping up startup" delays.
- **Snapshot merge semantics:** Push updates from the FCM listener are merged into the coordinator snapshot rather than replacing it. Devices that were not part of a push event keep their previous metadata, which prevents transient gaps in the device tracker registry between full poll cycles. The subentry-device index is rebuilt from the merged snapshot.
- **Coordinator-driven updates:** Location and metadata are refreshed through Home Assistant's [`DataUpdateCoordinator`](https://developers.home-assistant.io/docs/integration_fetching_data/): the device list every 300 seconds, and the location of each tracker at its own location poll interval (default 120 minutes, see [Location poll interval per tracker](#location-poll-interval-per-tracker-tracker_poll_intervals)).  Staggered per-device delays keep API calls within Google's rate limits.
- **Position smoothing:** Two overlapping reports are averaged by their accuracy, but the older one counts less the older it is (its radius grows steadily since its last report), and the averaged position never lies more than a few metres from the more trustworthy of the two (inside a zone the shown point can then move further, see "Position in a zone"). After a long silence the tracker therefore shows the new report with its own, larger radius instead of the old, precise place. A report without a measured radius never takes the place of a measured position: after a long silence it is shown as it is and marked as estimated, otherwise it moves the shown position by a few metres at most. The outlier and accuracy checks still compare new reports against the last precise fix for as long as it is fresh and the shown position is close to it, also after the position has been away and come back. While an estimated position is shown they pause: the next measured report is shown, however coarse it is, because a measurement is better than an estimate.
- **Position in a zone:** Home Assistant counts the accuracy of a position as tolerance when it assigns a tracker to a zone, so a tracker can be "home" while its point lies outside the zone's circle. With `zone_snap_enabled` (default on) the tracker then shows the point inside the zone that the measurement still allows and that is closest to the point shown last. The point moves by no more than its accuracy, and only if Home Assistant would put it in exactly the same zones. Left as measured are points that already lie in the circle of a zone that is not passive, positions that reach into the zone by less than about a metre (0.1 % of the radius for large zones), points whose shift would make Home Assistant see other zones, some points at zones many kilometres wide, positions with an estimated accuracy, places you have assigned yourself and the home position set by the Google Home filter. When the tracker leaves the zone, the measured position is shown at once. While a point is moved, the attributes `measured_latitude` and `measured_longitude` hold the measurement; the Plus Code is always that of the measurement. Automations that compute distances from the tracker's coordinates can use these attributes or switch the option off.
- **Manual refresh:** Call the `googlefindmy.locate_device` action to request fresh data outside the scheduled polling cycle.  The integration debounces requests to avoid repeated queries that would exceed the appropriate polling guidance.
- **Repair flows:** When authentication expires or Google invalidates API tokens, the integration raises a [Home Assistant repair issue](https://developers.home-assistant.io/docs/core/platform/repairs/) that guides you through reauthentication without removing the config entry.
- **Unused token files:** When the integration starts, once a day while an account is loaded and after an account is removed, it looks in `.storage` for its token files that belong to no configured account, for example from an account removed with `delete_caches_on_remove` off. If it finds any, a repair names their number and dates and deletes them once you confirm. Files of configured accounts are kept, including disabled ones; damaged copies (`.corrupt`) are only counted. Ignoring the repair hides it until the set of files changes. This needs an account that has been enabled at some point since Home Assistant last started; with only disabled accounts, or none, delete the files by hand.

### Optional: `gmpy2` for reports on SECP160r1 (advanced)

Rotating EIDs of FMDN trackers on SECP160r1, the common case, are computed from
a table of precomputed points that the integration builds once per start, on
first use. `gmpy2` plays no part in that. It still helps in one place: the key
agreement that decrypts a single report from another finder on SECP160r1 runs in
`python-ecdsa`, which automatically uses `gmpy2` (preferred) or `gmpy` for its
modular arithmetic **if either is importable**, with no configuration. If
neither is present, it falls back to pure Python. Trackers that use P-256 (observed as rare, see
[`docs/FMDN.md`](docs/FMDN.md)) run on a path that is already C-backed
(`cryptography`), so they are unaffected.

This is purely optional and the effect is small: the key agreement took roughly
0.6 ms instead of 0.8 ms per report on an x86_64 desktop CPU (**~1.4x**). ARM
CPUs were not measured.

You can verify which backend would be used (and which accelerator versions are
installed) from the integration's diagnostics download (`crypto.ecdsa_acceleration`
and `crypto.gmpy2_version`) or from a one-time DEBUG log line at startup. Note
that this reports *import availability and installed version*, not guaranteed
runtime acceleration: a broken `gmpy2` install would still appear installed
while `python-ecdsa` silently falls back to pure Python.

| Platform | gmpy2 wheel? | Effect on the key agreement |
|---|---|---|
| x86_64 / aarch64 (glibc) | yes | small speedup (~1.4x x86_64), used automatically |
| aarch64 (musl) | yes (>= 2.3.1) | small speedup, used automatically |
| armv6 / armv7 (32-bit) | no | not installable, no effect |

On **32-bit ARM (armv6/armv7)** there is no `gmpy2` wheel and a source build
fails, so it cannot be used there. Because it only affects single reports, and
saved less than a millisecond per report on the desktop CPU above, installing
`gmpy2` is a minor, optional tweak rather than a recommended step.

## Map View localization

The Map View is a self-rendered HTML page served by the integration, so it does
**not** receive Home Assistant's frontend translations (those cover only entity,
config and service strings). Its labels live in a dedicated catalog,
[`custom_components/googlefindmy/map_i18n.py`](custom_components/googlefindmy/map_i18n.py),
and are resolved server-side from `hass.config.language` with an English
fallback. `Plus Code` stays untranslated on purpose (it is Google's brand name).

To add or adjust a language, edit the `MAP_LABELS` dict in that module: add a
locale entry with the **same key set** as `en` (a unit test enforces that every
locale carries every key with a non-empty value). This catalog is intentionally
separate from `strings.json` / `translations/`, so `make translation-check`,
`translation_key_check.py` and `translation_placeholder_check.py` are unaffected
by map-label changes and there is no hassfest schema risk.

## Known limitations

- **Historical data availability:** Map View history is generated locally and depends on the Recorder integration retaining statistics; pruning recorder data will remove historical traces.
- **Offline devices:** Google only reports the last known location for powered-off or offline hardware.  Devices may appear as `unavailable` until they reconnect to the Find My network.
- **Authentication tooling:** Generating `Auth/secrets.json` requires a one-time browser login, produced either by this repository's own tooling (the Docker login helper or the bundled `main.py`, see [Authentication Part 1](#authentication-part-1-generate-secretsjson)) or by the external GoogleFindMyTools script.  Future changes to Google's login flow may require updated tooling before the integration can connect again.
- **DIY microcontroller trackers:** Trackers registered with GoogleFindMyTools (ESP32 or Zephyr firmware) advertise a fixed EID that never rotates; the integration recognises it over BLE ([details](docs/BLE_BATTERY_SENSOR.md)). The stock firmware sends no battery information, so no BLE battery sensor appears for such a tracker; with firmware that does send it, the sensor shows the level as for any tracker, except for the one state described in the details. Because the EID never changes, one captured advertisement can be replayed near any of your Bluetooth adapters or proxies, so presence and room for such a tracker are weaker evidence than for a rotating tracker. Log lines withhold the flags byte, the mask and the battery level of these trackers.
- **Multiple households:** Home Assistant imports all trackers from the authenticated Google account.  Fine-grained sharing to limit visibility per household member is not yet available and should be handled via entity permissions.

## Uninstallation / Removal

1. Disable or delete related automations, dashboards, and notification flows that reference `googlefindmy` entities to prevent "entity not found" errors after removal.
2. Open **Settings → Devices & Services → Integrations → Google Find My Device**.
3. Use the **⋮ menu → Delete** action to remove the config entry.  Home Assistant will unload the entities. The stored token file is deleted if `delete_caches_on_remove` is on (the default); otherwise it stays in `.storage`, and a [repair](https://www.home-assistant.io/integrations/repairs/) offers to delete it, provided an account has been enabled since Home Assistant last started. If no enabled account is left, that offer ends with the next restart of Home Assistant. `.corrupt` copies of it always stay. Deleting the entry does not end the token at Google.
4. If you installed through HACS, remove the integration from HACS to stop future updates.  For manual installs, delete `custom_components/googlefindmy/` from your Home Assistant configuration directory.
5. Restart Home Assistant to clear any cached services.  If you encounter lingering repairs, resolve them through the [Home Assistant Repairs dashboard](https://www.home-assistant.io/integrations/repairs/).

## Concrete use cases

- Trigger a sound alert on a misplaced tracker via the `googlefindmy.play_sound` action when a BLE beacon indicates it is nearby.
- Build an automation that notifies you when a tracker enters or leaves a geofenced zone based on the `device_tracker` entity state.
- Monitor integration health by surfacing the statistics entity in dashboards to verify polling intervals and API latency.
- Combine the Map View history with [companion dashboards](https://github.com/BSkando/GoogleFindMy-Card) to visualize multi-day movement patterns for shared family devices.

## Troubleshooting

### No Location Data
- Check if devices have moved recently (Find My devices may not update GPS when stationary)
- Check battery levels (low battery may disable GPS reporting)

### Chrome/ChromeDriver version mismatch (standalone auth scripts)
When you run the standalone helper scripts (`get_oauth_token.py`,
`Auth/auth_flow.py`, `KeyBackup/shared_key_flow.py`) from the command line,
`undetected_chromedriver` downloads a driver for your installed Chrome version.
If the Chrome-for-Testing **stable** channel has moved ahead of the Chrome build
offered to your desktop (for example the driver targets Chrome 150 while only
149 is installed), startup can abort with `only supports Chrome version 150`.

The integration auto-detects the installed version and passes it through, so
this usually resolves itself. If detection fails, or you need to pin a specific
version, use the layered override (priority: **CLI flag > environment variable >
auto-detection**):

| Override | CLI flag | Environment variable |
| --- | --- | --- |
| Chrome binary path | `--chrome-path /path/to/chrome` | `GOOGLEFINDMY_CHROME_PATH` |
| Chrome major version | `--chrome-version 149` | `GOOGLEFINDMY_CHROME_VERSION` |

```bash
# Pin the major version on the command line
python custom_components/googlefindmy/get_oauth_token.py --chrome-version 149

# Or via environment variables. These also cover the Home Assistant runtime
# path, which has no command line of its own.
export GOOGLEFINDMY_CHROME_VERSION=149
export GOOGLEFINDMY_CHROME_PATH=/usr/bin/google-chrome
```

Run any of the scripts with `--help` to list the available options.

### The standalone login closes your other Chrome windows

**Before it starts its own browser, the standalone login terminates the Chrome
processes it finds running.** This is deliberate, not a bug: the login has to
drive a browser session it controls end to end, and an already running Chrome
would otherwise capture the sign-in and keep the credentials out of reach.

What that means in practice:

- **Close your Chrome windows before you run any of the helper scripts**
  (`get_oauth_token.py`, `Auth/auth_flow.py`, `KeyBackup/shared_key_flow.py`,
  or `main.py`). Unsaved tabs are lost as with any forced quit.
- **Do not start a login while other automation is using Chrome** on the same
  machine and user account (scraping jobs, kiosk displays, printing services).
- **The match is on the whole command line, not on the program name.** The
  cleanup uses `pgrep -f chrome`, so anything whose command line contains
  `chrome` is terminated too — a monitoring script called
  `chrome_metrics.py`, for example. If you run such a process, stop it or rename
  it before a login run.
- The scripts protect their own process and its parents, so running them from a
  terminal or a test runner does not terminate that terminal.
- Inside the provided login container the cleanup is skipped, because there it
  would tear down the container's own browser stack.
- **In Home Assistant this does not happen — with one exception worth knowing.**
  No module Home Assistant loads reaches `create_driver`. The exception is the
  interactive key-backup fallback: it is loaded dynamically and, in a Home
  Assistant process started in the foreground of a terminal whose bundle carries
  no shared key, it used to be able to reach the same code. That guard now
  requires the command-line tool itself, which identifies itself through the
  `GOOGLEFINDMY_CLI_PROCESS` marker rather than through an attached terminal.
  Exporting that marker into a Home Assistant process puts the old behaviour
  back — it is an opt-in for wrappers, not a lock.

### Standalone login refuses to start (attended terminal required)
The desktop login opens Chrome **on your own screen** and prints a "Press Enter
to continue" prompt first, so you decide when a browser window takes over. When
standard input is not a terminal there is nobody to decide, and the flow aborts
before Chrome starts:

```
RuntimeError: [AuthFlow] The interactive Chrome login needs an attended terminal
(stdin is not a terminal).
```

This is deliberate. An unattended run would open a browser nobody is watching,
and reading the prompt from a pipe would swallow the account e-mail that the CLI
asks for on the same standard input a moment later. Pick the option that matches
your situation:

| Situation | What to do |
| --- | --- |
| Normal shell / SSH session | Nothing — this is the supported path. |
| IDE run window (PyCharm, VS Code) that proxies stdin | `export GOOGLEFINDMY_ASSUME_INTERACTIVE=1` for that run. |
| No graphical desktop, or you prefer a browser tab | Use the [Docker login helper](custom_components/googlefindmy/docker-login/README.md); its entrypoint sets `GOOGLEFINDMY_CONTAINER_LOGIN=1` itself, and the prompt does not apply there because Chrome runs inside the container. |
| Automated caller (no browser window wanted) | Call the flow with `headless=True`. |

> [!WARNING]
> `GOOGLEFINDMY_ASSUME_INTERACTIVE=1` only claims "a human is sitting here"; it
> does not make an unattended run work. Set it per invocation, not permanently
> in a container, service unit or shell profile — that would restore exactly the
> unattended browser start this check prevents.

### Location updates stopped after an upgrade
Location data is fetched **outbound** from Home Assistant to Google (FCM push plus Nova/SPOT polling); it does **not** depend on your Home Assistant internal or external URL configuration. If updates stop after upgrading the integration:
1. **Reload the integration** (Settings → Devices & Services → Google Find My Device → ⋮ → Reload) or restart Home Assistant. This re-establishes the FCM connection and refreshes tokens, which resolves most post-upgrade stalls.
2. If updates are still missing, review the logs for authentication errors and re-authenticate if prompted (see [Authentication Expires Repeatedly](#authentication-expires-repeatedly)).

> **Note on the internal/external URL:** Your Home Assistant internal/external URL only affects the address in a [public map link](#opening-the-map), not location reception. Changing it can appear to "fix" updates because it triggers a reload or restart, but it is the restart that restores tracking, not the URL value. A configuration such as internal `http://ip-address:8123` plus external `https://your-domain:8123` is perfectly valid.

### Own location reports fail to decrypt
Symptom: the log shows the warning `All own-report decryptions failed`, and the phone's position no longer updates. In the reported case (#243) the log also showed `Decryption auth failed (InvalidTag)` for each own report. The integration does not determine the cause; with debug logging enabled it writes one `[OWN-REPORT-DIAG]` line per failed report. Please include these lines when you report the problem.

Reported workaround (one confirmed case, #243, 2026-11-13): in the Find Hub app, open the phone's settings, switch off the setting that allows the device to be located (German UI: "Standortermittlung für Gerät zulassen"; English label not verified), wait about five minutes, switch it back on and request a locate. In that case the phone reported its location again.

Side effects:
- Google gives the phone a new ID (three of three times on one phone, 2026-11-12), so the integration creates a new device; its entity ID may end in `_2`. Update automations, dashboards and scripts that use the old entity. The old device is removed after two consecutive complete device lists no longer show it.
- The new device's history starts with its first new position. In the reported case no positions from the time without updates appeared afterwards (#243).

For a tracker, the cause can be a rotated identity key. Google can rotate a tracker's identity key and list the new key, encrypted under the old one, in the device list (`keyRotationInformation`). In the observed case (two trackers, December 2026) this happened without a reset or a new pairing, on the day the own reports stopped decrypting; about a week later the device list carried the new key as the tracker's regular key. The integration follows such a rotation on its own: it uses the newest rotated key first, unless the keys Google stores beside it belong to another key, and keeps the key from pairing as a fallback, for location reports and for the Bluetooth matching. Nothing needs to be done, and nothing is written to Google (`docs/FMDN.md`, S6.4).

### FCM Connection Problems
- The integration waits up to 30 seconds for a device response pushed over FCM
- Check firewall settings for Firebase Cloud Messaging
- Review FCM debug logs for connection details
- Ensure port 5228 is forwarded if you run this behind reverse-proxy, inside KVM or any other virtual environment not directly exposed.

### Locate requests succeed but no location arrives (one account)
Symptom: with two or more Google accounts configured, the devices of one account stop updating although the log shows no error; with debug logging, its locate requests are accepted and then end with `No location response received`. The Find Hub app still shows current positions.

Cause in the measured case (issue 224 follow-up, 2026-11-14): Google accepted every locate request of that account but no longer delivered pushes to its push token. Each account has its own push token since upstream V1.7; before that all accounts shared one, so the problem could not show.

Self-healing: after three accepted requests in a row without any push on that account's channel, the integration re-registers that account's push token once and logs a warning containing `FCM push channel silent after`, followed by the number of silent requests (3 or more). It does this at most every four hours per account; the count and the four hours start over when Home Assistant restarts or the integration entry is reloaded. The device identity is kept, so devices and entities stay as they are.

Manual fix: press **Regenerate FCM Token** on the service device of that account, then press **Locate now** on one of its devices. In the measured case the next two requests were answered within a second.

Observed values (one Home Assistant, two accounts, 2026-11-14): a new push token was issued about 4 seconds after re-registration; the **Locate now** button stays unavailable for several minutes after a locate; the Google login token expired after 716 minutes, which showed as three HTTP 401 answers that recovered on their own.

### Authentication Expires Repeatedly
- Google may revoke tokens when API requests originate from a different IP address or geographic region than where the token was originally created.
- **Common scenario:** `secrets.json` generated on a laptop at home, but Home Assistant runs on a cloud VPS or a server in another country.
- **Fix:** Run the authentication script on the same network (same public IP) where your Home Assistant instance is located, then re-import the credentials.

### Rate Limiting
The integration respects Google's rate limits by:
- Sequential device polling (one device at a time)
- Configurable delays between requests
- Minimum poll interval enforcement

### "Invalid handler specified" when adding the integration
- Home Assistant shows this error when the config flow fails to register. Double-check that `custom_components/googlefindmy/manifest.json` sets `"domain": "googlefindmy"` and `"config_flow": true`.
- Inspect `custom_components/googlefindmy/config_flow.py` to ensure the `ConfigFlow` class inherits from `config_entries.ConfigFlow` and declares the domain via `class ConfigFlow(..., domain=DOMAIN)` (or `domain = DOMAIN`).
- Enable targeted debug logging while reproducing the issue to confirm the handler lifecycle:
  ```yaml
  logger:
    default: info
    logs:
      homeassistant.config_entries: debug
      homeassistant.data_entry_flow: debug
      homeassistant.loader: debug
      homeassistant.setup: debug
      custom_components.googlefindmy: debug
  ```
  You can apply the same levels temporarily via **Settings → System → Logs → Configure** or by calling the `logger.set_level` service.
- Review the Home Assistant logs for the integration's import-time entry (`ConfigFlow import OK; class=ConfigFlow, class.domain=googlefindmy, const.DOMAIN=googlefindmy, class_id=...`) followed by the registry verification messages to ensure the handler is present in `HANDLERS`.
- Run `pytest tests/test_config_flow_basic.py -q` to exercise the smoke tests that validate the handler registration and user-step initialization before retrying the flow.
- Automatic retry with exponential backoff

### Running pip-audit behind TLS inspection

Corporate proxies that intercept HTTPS often replace the default certificate
authority chain, which breaks tools such as `pip-audit`. Use
`python script/bootstrap_truststore.py` to merge your organization's CA bundle
with the upstream [``certifi``](https://pypi.org/project/certifi/) trust store
and (optionally) generate a `pip.conf` that points at an internal PyPI mirror.

1. Collect your proxy or internal PKI certificate in PEM format and save it as
   `company-ca.pem` in the repository root.
2. Run
   `python script/bootstrap_truststore.py --ca-file company-ca.pem --emit-exports`.
   The helper creates `.truststore/ca-bundle.pem` and prints the environment
   overrides required by both `pip` and `pip-audit`.
3. Export the recommended variables in the shell that will run security checks:
   ```bash
   export REQUESTS_CA_BUNDLE="$(pwd)/.truststore/ca-bundle.pem"
   export PIP_CERT="$(pwd)/.truststore/ca-bundle.pem"
   ```
4. (Optional) Provide an internal package index while generating the trust
   store, for example:
   ```bash
   python script/bootstrap_truststore.py \
       --ca-file company-ca.pem \
       --pip-config .truststore/pip.conf \
       --index-url https://pypi.internal.example/simple \
       --emit-exports
   export PIP_CONFIG_FILE="$(pwd)/.truststore/pip.conf"
   ```
5. Invoke `pip-audit` using the normal repository instructions. The tool now
   trusts the injected certificates and can reach either the public index or
   your internal mirror without disabling TLS verification.

The generated artifacts remain in `.truststore/` so developers can refresh
them whenever certificates rotate without committing secrets to version
control. The helper always creates this directory in the repository root, and
the `.gitignore` entry ensures the resulting bundle, optional `pip.conf`, and
any exported environment snippets never land in commits. It is safe to delete
the folder between runs; a subsequent invocation of
`script/bootstrap_truststore.py` recreates it with the latest certificates and
configuration.

### 401 Unauthorized responses
- When Google's Nova endpoint returns 401, the integration now clears both the
  entry-scoped and global ADM token cache entries before refreshing. This
  ensures a brand-new token is minted and stored automatically, without
  requiring you to restart Home Assistant or re-run the configuration flow.
- The regeneration also refreshes the associated metadata so subsequent
  requests resume with the updated token immediately.

### Reporting P-256 tracker results (#223)

Crowdsourced (foreign) reports from P-256 trackers are decrypted with
*provisional readings*: the report does not say how its key and nonce were
derived, so the integration tries several candidates and keeps the one that
verifies. Which candidate real trackers use is not yet confirmed. Your result
decides which readings stay; the code (`P256_FOREIGN_READINGS` in
`FMDNCrypto/foreign_tracker_cryptor.py`) states when the others may be removed,
see also "Foreign-report readings" in
[`docs/CRYPTOGRAPHY.md`](docs/CRYPTOGRAPHY.md#foreign-report-readings).

1. **Search the log for `FMDN_FOREIGN_READING`.** Each line starts with
   `FMDN_FOREIGN_READING <status>:`, where the status is one of:
   - `decrypted`: a report was decrypted with a provisional reading (logged at
     **INFO**, once per device and reading);
   - `all_failed`: reports from a tracker failed with every reading (**WARNING**);
   - `unsupported_length`: a report's `Sx` length matches no curve (**WARNING**).
2. **Make INFO visible.** The `decrypted` line is logged at INFO and is hidden
   at the default level. Either call the `logger.set_level` action (no restart
   needed; it lasts until the next restart):
   ```yaml
   action: logger.set_level
   data:
     custom_components.googlefindmy: info
   ```
   or add the same line to your `configuration.yaml` and restart Home Assistant:
   ```yaml
   logger:
     logs:
       custom_components.googlefindmy: info
   ```
   If your `configuration.yaml` already has a `logger:` section, add the line
   under its existing `logs:` key. Do **not** add a second `logger:` section: a
   duplicate key replaces the first one (Home Assistant only logs a warning).
   The log view under **Settings → System → Logs** lists warnings and errors
   only; the INFO line appears in the full log. It is written with the next
   report that decrypts after INFO was enabled.
3. **Diagnostics.** Download the integration's diagnostics and copy **only** the
   `foreign_report_readings` block. It names no device and carries no ID, but
   the rest of the diagnostics file contains the entry id in clear.
4. **What to post:** the `FMDN_FOREIGN_READING` line(s) and/or the
   `foreign_report_readings` block, your integration version, and whether the
   tracker's location now updates.
5. **Never post keys, EIDs, coordinates or IDs.** The log lines and the block
   are built to contain none of these.
6. **Where:** <https://github.com/BSkando/GoogleFindMy-HA/issues/223>

### Reporting unwanted tracking protection mode changes (#210, #211, #222)

Trackers in the Find Hub network can enter *unwanted tracking protection
mode*. The integration reads the mode from each advertisement of your own
trackers (frame type and hashed-flags bit) and shows it as the protection mode
binary sensor. What makes Google's service turn the mode on for a tracker is
not published. To narrow it down, the integration records each change of the
mode it sees in an advertisement of one of your trackers, per device, together
with how long before the change it last tried to request the device's location
from Google.

1. **Search the log for `FMDN_UWT_TRANSITION`.** One line is written per
   change, for example:
   ```text
   FMDN_UWT_TRANSITION kind=change device=<id> canonical=<id> old=off new=on source=flags_bit flags=framed frame=0x41 decoded=0x01 payload_len=29 poll_age_s=66 prev_seen_age_s=60 observed=2027-01-15T08:01:10Z seq=2 suppressed=0
   ```
   - `old`/`new`: the mode before and after. The first known mode of a device
     is written with `old=unknown`: after a restart, after the entry was
     reloaded, and after a single refresh in which the device's identity was
     not available, for example because its key could not be decrypted once.
   - `source`: whether the hashed-flags bit (`flags_bit`) or the frame type
     (`frame_type`) showed the mode.
   - `decoded`: the decoded hashed-flags byte. Trackers with a static EID (DIY
     microcontroller trackers registered with GoogleFindMyTools) show
     `withheld`: their flags mask never changes, and the byte would reveal it.
   - `poll_age_s`: seconds between the last location request this integration
     sent for the device and the advertisement that showed the change. The
     clock starts immediately before the request is sent, after the push
     registration and the token fetch (together a minute or more on a
     reconnect). An attempt that stopped before that does not count, whatever
     the reason: no push token, a failed push registration, a configuration
     error, a failure while building the request or fetching a token, or a
     time limit or cancellation before the request was sent. A request that
     was sent counts even if it failed afterwards, for example with a network
     or server error.
     `none` if there was no such request since the start, or if it came after
     the advertisement.
   - `prev_seen_age_s`: seconds since the old mode was last seen.
   - At most 12 lines per device and hour are written at INFO, counted per
     account: a tracker shared between two accounts can write 24. Further
     ones go to DEBUG. Once the limit has freed up, the next advertisement of
     the device writes a line with `kind=resync` that repeats the current
     mode, and `suppressed=<n>` says how many lines went to DEBUG.
2. **Make INFO visible.** The line is logged at INFO and is hidden at the
   default level. Call the `logger.set_level` action (no restart needed; it
   lasts until the next restart):
   ```yaml
   action: logger.set_level
   data:
     custom_components.googlefindmy.eid_resolver: info
   ```
   or add the same line under `logger:` → `logs:` in your `configuration.yaml`
   and restart Home Assistant (one `logger:` section only, as described for
   #223 above). The log view under **Settings → System → Logs** lists warnings
   and errors only; the line appears in the full log. It is written with the
   next change after INFO was enabled.
3. **Diagnostics.** Without any logging configuration, the same changes are
   kept in the diagnostics: open **Settings → Devices & services → Google Find
   My Device**, choose **Download diagnostics** in the menu of the entry, and
   copy **only** the `uwt_transitions` block. It names each device by a
   position (`device_index`) and holds the last 200 events of the entry
   (changes and `resync` lines) since Home Assistant started or the entry was
   last reloaded.
4. **What to post:** the `FMDN_UWT_TRANSITION` lines and/or the
   `uwt_transitions` block, your integration version, and your
   `location_poll_interval` setting. `device=` and `canonical=` are
   identifiers of your own Home Assistant instance and your own Google account
   (class (b) in `AGENTS.md`), they carry no meaning outside it, so posting
   them is harmless; device names never appear in this line.
5. **Never post keys, EIDs, coordinates, device names or e-mail addresses.**
   The line and the block are built to contain none of these.
6. **Where:** <https://github.com/BSkando/GoogleFindMy-HA/issues/210>

#### Controlled comparison: automatic location polling off for one tracker (#242)

Some users report that their trackers ring, or enter unwanted tracking
protection mode, more often while the integration is running. It is an open
hypothesis that location requests contribute to this. No remedy is known. The
switch *Automatic location polling* lets you compare two trackers under the
same conditions:

1. Pick two trackers of the same account and leave them together in a place
   where the problem has occurred before and where other people's phones pass
   by, with no Android phone signed in to that Google account nearby (for
   example at home with a household member who has no Android phone signed in
   to that account). According to published research (Böttger et al., PoPETs
   2025(4), section 7.1.2, measured in early 2025), the protection mode is
   never switched on while an Android phone of the owner reports the tracker
   at least every 30 minutes. With such a phone near both trackers, neither of
   them is expected to change, and the comparison would show nothing. Periods
   with nobody there to hear a ringing count only for the second measure.
2. Turn *Automatic location polling* off for tracker A and turn it on for
   tracker B. During the comparison, do not locate either tracker by hand or by
   an automation, or note every time you do.
3. After a few days, swap the roles: A on, B off. Several days per role are
   needed; with only a handful of events, no conclusion is possible either
   way.
4. The main measure is the ringing. The integration cannot detect that a
   tracker rings, so only your notes count. For each ringing, write down the
   date and time, the place in general terms (such as "home" or "office"),
   which tracker it was (A or B, not its name), and whether an Android phone
   of the account was nearby (yes, no, or iPhone only). Ringing can only be
   noted while someone is there to hear it; note roughly when that was the
   case.
5. The second measure is the protection mode; a tracker can be in that mode
   without ringing. Evaluate only the `FMDN_UWT_TRANSITION` lines (or the
   `uwt_transitions` block of the diagnostics, which keeps the last 200 events
   of the account even when more than 12 lines per device and hour fall back
   to debug level) and the rows in `coordinator.devices` of the diagnostics.
   Do not use the history of the protection mode binary sensor: it is written
   with the next coordinator update, so its time stamps do not show when the
   mode changed.
6. The log line
   `AUTOMATIC_POLLING_CHANGE canonical=<id> new=<on or off> changed=<UTC>`
   (logger `custom_components.googlefindmy.coordinator.main` at `info`) and
   `automatic_polling_changed_at` date each swap. `locate_requests_auto` and
   `locate_requests_manual` count the requests that were actually sent since
   `locate_requests_counted_since`; a restart or reload resets them, and a retry
   after a server error counts again.
   Removing a tracker from the integration sets its counters to zero while
   `locate_requests_counted_since` keeps its value; removing a tracker ends the comparison for it.
   `uwt_device_index` tells which events
   belong to which row.
7. Limits: changes of the mode are only seen while Home Assistant receives the
   tracker over Bluetooth; requests from the Find Hub app or other tools are
   not visible here. The switch only stops automatic location requests;
   locating by hand or by an automation still sends them. The device list is
   still fetched for the whole account about every five minutes, for both
   trackers alike. A result without a difference between A and B therefore
   says something about the location requests only, not about the device list
   or the integration as a whole. To cover those as well, you can add a period
   with the integration disabled and note the ringing in the same way; no log
   lines or counters are written during that period.
8. What to post: whether an Android phone of the account was near the
   trackers during the comparison (yes, no, or iPhone only); for each role,
   and for a period with the integration disabled if you had one: the period,
   your ringing notes from step 4, the number of `FMDN_UWT_TRANSITION` lines
   with `new=on` per tracker (or of `uwt_transitions` events with `new` `on`),
   the counters and your integration version. No device names, keys, EIDs,
   coordinates or e-mail addresses.

## Privacy and Security

- All location data uses Google's end-to-end encryption
- Your Google credentials are stored unencrypted in Home Assistant's own
  storage, as Home Assistant does for every integration. See
  [Security considerations](#security-considerations) for who can read them
- All GPS coordinates are processed locally. The integration itself sends no
  location data anywhere except to Google, which is where it comes from.
- **The exception, and it is yours to trigger.** Opening a Map View page
  loads **map tiles** from OpenStreetMap, and which party OpenStreetMap sees
  depends on your Core version. The page detects that at runtime; the minimum
  Core version above does not change:
  - **Core 2026.9 or newer** ships the `map_tiles` integration (a dependency of
    `frontend`, so it is loaded in every standard installation). The page then
    requests its tiles from your own instance (`/api/map_tiles/raster/...`),
    and the instance forwards them to OpenStreetMap with Home Assistant's
    application `User-Agent` and contact address, through a server-side cache.
    OpenStreetMap sees your instance, not your browser's address and not your
    installation URL (which the direct path below reveals through the referrer
    when you open the page through Nabu Casa or another public hostname).
  - **Older Cores** keep the previous behaviour: the browser fetches the tiles
    directly from `https://tile.openstreetmap.org/...` with
    `referrerPolicy: 'origin'`, so OpenStreetMap sees the browser's address and
    the origin of the page, but not its path and not the access token in it.

  On both paths the page fits its view to *all* locations it shows, so with
  the default history window the requested area is the area your device moved
  through during that window, not just its current position. The requests carry
  no device name, no account and no coordinates as such, but the requested
  tiles do describe that area, now as seen from the instance on the proxy path
  and from the browser on the direct path.

  The Leaflet library that draws the map is shipped with the integration and
  embedded inline in the page: no CDN is contacted. Nothing is requested while
  no Map View page is open, and no other page of this integration loads
  either.

## Security considerations

### What is stored, and where

| What | Where | Notes |
| --- | --- | --- |
| The credential bundle you paste during setup | Home Assistant's storage, one file per config entry: `.storage/googlefindmy_secrets_<entry_id>` | Written by the integration's token cache, not by you. Readable only by the user Home Assistant runs as (`0600`), if the file system supports permissions; a file from an earlier version is restricted when its entry is loaded. If that fails, there is a warning in the log |
| Google account e-mail | The config entry itself (`.storage/core.config_entries`) | Needed to restart without asking you again |
| The location history of every tracker | Home Assistant's recorder database (`home-assistant_v2.db` by default) | Not written by this integration but by Home Assistant, recording the entities it creates, including the measured position in `measured_latitude`/`measured_longitude` while a point is moved into its zone, and the recorder-only `last_latitude`/`last_longitude` attributes the Map View reads back (`map_view.py`, `get_significant_states`). It is kept for as long as your `recorder` `purge_keep_days` says, and it travels with any backup that includes the database (Home Assistant's backup manager offers that as a choice; a recorder pointed at an external database is not in the backup at all). Exclude the entities under `recorder:` if you do not want that history |
| The pasted bundle and the OAuth token | Also the config entry (`.storage/core.config_entries`) | On **initial setup** they are moved into the token cache on the first successful start and removed from the entry. Three cases keep them there indefinitely: a setup that fails before that point, a first start that imports a legacy `Auth/secrets.json` into the token cache, and any later credential replacement (reauth or the options flow), because `config_flow.py` → `_persist_secrets_bundle` writes them back and the reload then finds a primed cache and skips the removal (`__init__.py`, the `legacy_cache_primed` branch). Confirming a newly found bundle for an account that is already set up (`discovery_overwrite`) is such a replacement too. Home Assistant decides the permissions of `.storage/core.config_entries`, and `0600` does not apply to it: by default other local users can read this copy (`0644`). To get rid of the copy after a replacement, delete the entry and add it again: the first start of a new entry moves the credentials out of it. If there is a legacy `Auth/secrets.json`, remove it before you add the entry again, and copy its contents first if you have no other copy: you paste them during setup. You then have to set the options of the entry again, and changes you made to its entities can be lost. The diagnostics download redacts the copy |
| AAS master token; the ADM and SPOT tokens derived from it; FCM push identity, the shared key and the owner key | Same per-entry storage file; the imported bundle is also in the config entry after a credential replacement, with the AAS token, both keys, the FCM push identity and any ADM token it contained | Refreshed automatically; the long-lived ones are what make the integration work after a restart. In the config entry only the FCM push identity is kept up to date |
| When each tracker was last asked for its location (one wall-clock time per tracker id, key `poll_anchor_at`) | Same per-entry storage file | Lets a restart continue each tracker's own schedule instead of asking every tracker at once; a removed tracker drops out at the next save, which follows the next poll cycle |
| The token of a public map link | Not stored: derived on demand from the map link secret (next row) and the random id of the link when an administrator opens the list of [public links](#revoking-public-links). The link on the device page contains no token | Treat a public link as long-lived bearer material: it works without Home Assistant's login, so whoever holds it sees where the device was in the last 7 days. The token opens the map of one device (`map_access.py` → `resolve_public_access`) until the link expires or is [revoked](#revoking-public-links). An [older link](#older-public-links-map_view_token_expiration) opens the map of every device of its config entry instead, also if somebody replaces the device id in the address. On Core 2026.9 or newer a page opened with this token can also fetch the current map tiles access token of Core's `map_tiles` proxy (`/api/googlefindmy/map_tiles_token`, same share-token check as the page itself, with the share token sent in the `X-GoogleFindMy-Map-Token` request header rather than in the URL, so it does not land in access logs), which grants nothing but the tile and map resources of that proxy (raster and vector tiles, TileJSON, glyphs, sprites; as of Core 2026.9), rotates every 30 minutes and is already embedded in the page's HTML |
| The map link secret (32 random bytes) | `.storage/googlefindmy_map_secret`, one file for all accounts, readable by the Home Assistant user only | Created on the first start, never logged and not part of the diagnostics download. It stays until the last account is removed, and it travels with a backup, so public links keep working after a restore. Without it no public link can be computed |
| The public map links: a random id, the config entry and device they belong to, name, creation date and expiry | `.storage/googlefindmy_map_links`, one file for all accounts, readable by the Home Assistant user only | Written when an administrator creates or revokes a link. It contains no token: without the map link secret the file opens no map. The record of an expired link, which no longer works, leaves the file at the next change; those of an account with the account, and the file with the last account. The diagnostics download holds only the number of links |

**Backups contain these credentials.** Home Assistant writes `.storage` in clear
text ([discussion](https://github.com/home-assistant/architecture/discussions/556))
and includes it in its backups, so keep backup encryption on
([on by default for automatic backups since 2025.1](https://www.home-assistant.io/blog/2025/01/03/release-20251/)).
The action `backup.create`, which exists only on installations without a
Supervisor, never encrypts; use `backup.create_automatic` once automatic backups
are set up with encryption. For `hassio.backup_full` and `hassio.backup_partial`
the password is optional, so set one. A copy of the configuration directory you
make yourself is not encrypted either.

**A separate Google account limits the damage of a leak.** Let that account own
the trackers and sign in with it, as
[Authentication Part 1](#authentication-part-1-generate-secretsjson) requires.
Whether everything works for trackers that are only shared with it has not been
tested.

**Files the integration does not touch on its own.** The token files of disabled or removed
entries and `.corrupt` copies that already exist may keep their old permissions,
usually readable by other local users. A `.corrupt` copy of
`core.config_entries` can contain the credentials as well. A repair reports the
token files of removed entries and deletes them once you confirm; with only
disabled accounts, or none, since the last start of Home Assistant, delete them by
hand. Files of disabled entries stay.
Delete the `.corrupt` copies you do not need by hand. The integration does not
change the permissions of dropped bundles (`secrets.json` on one of the watched
paths below) either.

`secrets.json` is **not** part of the running integration. It is produced by the
manual command-line login, and if you paste its contents, no file by that name
ever reaches the Home Assistant machine. Its *contents* do: `async_setup_entry`
hands the normalised bundle to `_async_save_secrets_data`, which stores it in
the per-entry file listed in the table above. What pasting avoids is a second,
loose copy on disk, not storage as such.

There is a second, optional hand-off that does put the file there, so it belongs
in this list. The integration watches three paths for a dropped bundle
(`discovery.py` → `_default_watch_paths`): the bundled `Auth/secrets.json`, the
login container's `docker-login/data/secrets.json` and the login add-on's
`/share/googlefindmy/secrets.json`. The advanced option
`secrets_extra_watch_paths` adds any further paths you configure
(`discovery.py` → `_collect_extra_watch_paths`), and those are watched the same
way. A bundle found on any of them starts a discovery flow. Each account has at
most one unanswered discovery card: a newer bundle of the same account replaces
the content of the card you have not answered yet, and confirming a card imports
the newest bundle of that account that is on disk at that moment (on an exact
tie of modification times with a copy of the confirmed content, that content is
kept). Home Assistant then remembers, in the entry, which bundle it imported for
the account (also for a bundle taken over in the setup preview): a bundle with other content that is not newer than that one no
longer raises a card, also after a restart, so an older copy left on disk (for
example on a path Home Assistant cannot write to) does not come back to replace
the imported credentials. "Newer" goes by the file's modification time, so a
bundle copied with its old time kept counts as old. An entry set up before this record existed has none until its next
import from a watched bundle. The copy is
deleted once Home Assistant is observed to hold the imported credentials
(`config_flow.py` → `_async_delete_watched_secrets`, armed by
`async_setup_entry`). Until then — and indefinitely if you never confirm the
flow, or if the import fails — the file stays on the Home Assistant machine in
clear. Deletion is also best-effort: a path Home Assistant cannot write to
keeps its copy. That one case does announce itself, in the Home Assistant log:
`Failed to remove watched bundle file after import for entry <entry_id>: <path>; delete the file by hand, the account is already imported`
(`config_flow.py` → `_remove_if_digest_matches`); search for it if you used a
watched path, and remove the named file yourself. The other case is silent by
construction: a flow you never confirmed never reaches the deletion at all, so
no message will ever appear for it. If you use that route, remove every such
copy yourself when you abandon an import, including the ones behind
`secrets_extra_watch_paths`. A legacy `Auth/secrets.json` found by
the token cache is imported once and then deleted (`Auth/token_cache.py`,
`os.remove(legacy_path)`), best-effort in the same way: on a read-only mount
the file stays, and the log says so
(`Failed to remove legacy cache file after migration: <path>`). Search for that
line too, and remove the file yourself if it appears.

### Who can read it

- **The token file:** the user Home Assistant runs as, and root. Other local
  users cannot open it once its permissions are restricted (see above).
- **The copy in the config entry**, if there is one, and the recorder database:
  any local user who can read the files in the configuration directory.
- **All of it:** administrators of Home Assistant, root, add-ons with access to
  the configuration directory, and anyone who gets hold of an unencrypted backup.

This is not special to this integration: the `.storage` directory holds the
credentials of every integration you have installed, and the recorder database
holds their history. The restricted token file keeps out other local users, nobody
else, so protect the Home Assistant instance and its backups.

Diagnostics downloads are redacted before they leave Home Assistant
(`diagnostics.py`, `TO_REDACT` and `TO_REDACT_PREFIXES`), including the pasted
bundle and the key names the token cache builds at run time, so an attached
diagnostics file does not contain the token fields the integration knows
about. In key names, every word that contains an `@` is replaced by
`<account-N>`, so an e-mail address does not survive there either.
Redaction of values works by field name: a value stored under a name neither
list covers is passed through as it is. The file does contain the entry id in
clear.

### What is *not* part of the Home Assistant runtime

Chrome and Selenium. The browser-based credential extraction is a manual step
you run yourself, from a terminal, on your own machine. No module Home Assistant
loads imports Selenium or starts a browser: an import-graph walk from every
module Home Assistant loads on its own reaches no browser package, while the
same walk from `chrome_driver.py` does — so the check can fire. "Every module"
means: `__init__.py`, the entry point; the four Home Assistant looks up by
filename (`config_flow.py`, `diagnostics.py`, `repairs.py`,
`system_health.py`), which the check lists explicitly because that convention
is Home Assistant's rather than ours; `eid_resolver.py`, which is an ordinary
import of `__init__.py` and would be crawled anyway, seeded as its own entry
because it is where the decryption path starts; and the platform modules, which
the check reads from `PLATFORMS` because that list does change. From each of them it follows
imports inside function bodies as well, and `importlib.import_module` calls
whose target is a literal string, because a module reached only that way is
reached all the same. A dynamic import whose target is assembled at run time
is beyond it, which is a limit of reading source without executing it rather
than an oversight. Three such calls exist here, and all three resolve from
tables of constants in the package (`__init__.py` → `_PROTO_DECODER_PATHS`, and
the two module names in `integration_modules.py`): protocol decoders and the
integration's own API module, no browser among them.

The interactive key-backup fallback used to be the one qualification here: it is
loaded dynamically through `importlib`, and its guard asked whether a terminal
was attached — a question a foreground Home Assistant answers with yes. It now
asks two (`KeyBackup/shared_key_retrieval.py` → `_retrieve_shared_key_hex`):
whether this process is the command-line tool, which it learns from the
`GOOGLEFINDMY_CLI_PROCESS` marker that `main.py` sets on itself and Home
Assistant never sets, and whether somebody is present to answer the browser
prompt. Either answer missing is refused with a message that names what is
missing. Read that as the default rather than as a lock: the marker is an
environment variable and is inherited, so a Home Assistant process started with
it exported, on a terminal, has answered both questions itself. The refusal
message says as much, because an unforeseen command-line wrapper has to be able
to identify itself somehow. What changed is that this now takes a deliberate
act instead of happening to anyone who starts Home Assistant in a terminal.

### If your credential bundle leaks

Treat a leaked bundle as a possible compromise of your whole Google account, not
only of what this integration can reach. For the location of your trackers, two
things have to be kept apart, because only one of them is hopeless:

- **Reports the holder already received** stay readable. The keys that decrypt
  them are in the copy, and no documented way exists for you to rotate them.
- **Reports from now on** are a different question. Removing a tracker from Find
  Hub is the step that touches its device-side key material, so containment is
  not futile: step 5 below is what ends future location access, for as long as
  the tracker stays removed. Re-pairing one to the same account can hand it
  back; see the note under step 5.

| What is in the bundle | What it opens | Can you revoke it? |
| --- | --- | --- |
| `aas_token` (long-lived Android account credential) | Mints fresh API tokens at will, without your password and without 2-Step Verification. It can reach other Google services too: the author of an unofficial Google Keep client warns that this token ["has full access to your account"](https://github.com/kiwiz/gkeepapi/blob/main/src/gkeepapi/__init__.py). Gmail has not been tested | Not with Google's API: the revocation endpoint rejects it (`invalid_token`), and in our test it kept working. Whether a password change or a sign-out ends it is not documented |
| `adm_token_*` (short-lived API token) | Lists your devices, requests locations, rings them — but returns **ciphertext** without the keys below | Expires by itself within hours; a holder of the `aas_token` just mints another |
| `fcm_credentials` (push identity) | Receives the push stream and decrypts its **transport** envelope (`Auth/firebase_messaging/fcmpushclient.py` → `_handle_data_message`), and presents to Google as the same device. The reports inside are still encrypted: turning them into coordinates needs the key chain in the row below (`location_request.py` → `location_callback` calls `async_decrypt_location_response_locations` with the entry cache) | Not documented for a third party's copy |
| `shared_key` and `owner_key` | Open the **decryption chain**: the shared key unwraps the server-provided owner key, from which the tracker's identity key and finally the report key are derived. This is the step that turns "can list and ring your devices" into "can see where you are" | Not documented |
| Your Google account e-mail, the device identifier, usage timestamps | Identifies the account and the device the tokens were issued for | Not applicable |

**If the location is what is at risk right now, do step 5 first**, for every
tracker whose location must be protected. It is the
only step in this list that touches the device side of the key material, and
steps 1 to 4 have documented effects on account access but undocumented effects
on the copy somebody already holds. In the ordinary case, work through the list
as numbered.

**What to do.** Every step below is something Google documents; where the
documentation stops, this says so instead of guessing.

1. **Change your Google password.** Google states you are then "signed out
   everywhere except … some devices with third-party apps that you've given
   account access"
   ([support](https://support.google.com/accounts/answer/41078)). Whether the
   `aas_token` falls under that exception is *not documented*, so do not treat
   this step as sufficient.
2. **Review your devices and sign out anything you do not recognise**
   ([support](https://support.google.com/accounts/answer/3067630)). The page
   does not state what signing out does to already issued tokens.
3. **Review third-party access and remove what you do not want.** "If you remove
   access, the app can't access your Google Account"
   ([support](https://support.google.com/accounts/answer/13533235)). Whether a
   grant made this way appears in that list is not documented.
4. **Check your account's security activity and turn on 2-Step Verification**
   ([support](https://support.google.com/accounts/answer/6294825)).
5. **If the location itself is what you need to protect, remove every affected
   tracker from Find Hub**: the stolen credentials list *your devices*, not one
   of them, so removing a single tracker leaves the rest reachable. Removing a
   tracker deletes its associated data
   ([support](https://support.google.com/android/answer/14800516)). This is the
   only step in the list that touches the device-side of the key material.

   **Do not pair a new tracker to that account while the bundle may still
   work.** This step contains the trackers you removed, and only while they stay
   removed: it does not rotate the account-level material. The `aas_token` can
   still mint fresh Spot and ADM tokens (`Auth/spot_token_retrieval.py` →
   `_async_generate_spot_token`), and registration encrypts a new tracker's
   identity key with the *account's* owner key
   (`SpotApi/CreateBleDevice/create_ble_device.py` → `register_esp32`,
   `encrypt_aes_gcm(owner_key, eik)`) — the same owner key the leaked shared key
   unwraps. A tracker paired after the leak is therefore readable again by the
   same copy. Use a different Google account for new trackers until you have
   confirmation from Google that the old credentials no longer work.
6. **Locally:** delete your copy of `secrets.json`, dropped bundles on the
   watched paths, `.corrupt` copies of the token file and of
   `core.config_entries` in `.storage`, and old backups that contain the
   credentials, remove the config entry, and run the login again. This gives
   *you* fresh credentials; it does nothing to the thief's copy. If you turned
   the *delete caches on remove* option off, removing the entry keeps
   `.storage/googlefindmy_secrets_<entry_id>` on disk (`__init__.py` →
   `async_remove_entry`): turn the option back on before you remove the entry,
   confirm the repair for unused token files afterwards (it needs an account
   that has been enabled since Home Assistant last started), or delete that
   file yourself.

**The uncomfortable part, stated plainly:** steps 1 to 4 all act on account and
token access. The two items that decrypt your location, `shared_key` and
`owner_key`, are key material the holder already has locally, and no Google
documentation we could find describes a way for an account owner to rotate or
revoke them. Until that changes, a leaked bundle should be assumed to keep
decrypting whatever it already received. That is the part you cannot undo.
Step 5 ends future access to the **location**, and only to that. For the rest of
the Google account only steps 1 to 4 are available, and whether they end the
leaked `aas_token` is not documented.

### Reporting a security issue

Use GitHub's private vulnerability reporting (the *Security* tab of this
repository, *Report a vulnerability*) for anything with an attacker in it, and a
normal issue — one per item — for hardening suggestions. If this repository does not
offer private reporting, see [SECURITY.md](SECURITY.md).

## Contributing

Contributions are welcome and encouraged!

To contribute, please:
1. Fork the repository
2. Create a feature branch
3. Install the development dependencies with `make install-dev` (or `poetry sync --with dev,test`)
4. Install the development hooks with `pre-commit install` and commit from the activated project environment, because the lint, type and test hooks run its tools. Ensure `pre-commit run --all-files` passes before submitting changes. If the CLI entry points are unavailable, use the `python -m` fallbacks from the [module invocation primer](AGENTS.md#module-invocation-primer) to run the same commands reliably.
5. Run `python script/local_verify.py` to execute the required `ruff format --check` and `pytest -q` commands together (or invoke `python script/precommit_hooks/ruff_format.py --check ...` and `pytest -q` manually if you need custom arguments). Before opening a pull request, `python script/local_verify.py --all` runs the wider preflight (format, lint, types, spelling, suite plus project coverage, patch coverage) and reports every stage as `OK`, `FAILED`, `NOTE` or `NOT CHECKED` with a reason; see `script/AGENTS.md`.
6. When running pytest (either through the helper script or directly) fix any failures and address every `DeprecationWarning` you encounter—rerun with `PYTHONWARNINGS=error::DeprecationWarning pytest -q` if you need help spotting new warnings.
7. Test thoroughly with your Find My devices
8. Submit a pull request with detailed description

For quick sanity checks during development, run the lint and type checks after installing dev dependencies:

```bash
make install-dev
poetry run ruff check .
poetry run mypy --strict
```

### Release process

- Update the version in both `custom_components/googlefindmy/manifest.json` and `custom_components/googlefindmy/const.py` (`INTEGRATION_VERSION`) at the same time so the manifest metadata and runtime constants remain in sync.
- Run the full verification suite (`ruff format --check`, targeted pytest modules, and `pytest -q`) before tagging a release to confirm the version bump did not introduce regressions.

### Development Scripts

Manifest validation (`hassfest`) runs in CI. Every pull request executes the
[`hassfest-auto-fix`](.github/workflows/hassfest-auto-fix.yml) workflow, which
runs the
[`home-assistant/actions/hassfest`](https://github.com/home-assistant/actions/tree/master/hassfest#readme)
GitHub Action, rewrites manifests when needed and re-runs the validator to
confirm the fixes. Pushes to `main` are validated (blocking) by the `hassfest`
job in `ci.yml`.

When you need to inspect or download the results locally:

1. Open the relevant workflow run from the PR or commit.
2. Expand the **Run hassfest (may rewrite manifest)** step to review the console
   output, or download the generated artifact directly from the workflow UI.
3. If you need a fresh validation pass, re-run the job from the PR (the
   workflow has no `workflow_dispatch` trigger, so there is no **Run workflow**
   button).

## Legacy CLI helpers & token cache selection

Several modules still expose lightweight CLI entry points (for example the device
listing helper and the standalone "Play/Stop Sound" examples). These scripts now
require you to target a specific Home Assistant config entry whenever more than
one token cache is available. Set the environment variable
`GOOGLEFINDMY_ENTRY_ID` to the desired config entry ID before running the CLI, or
pass a `cache=` override when instantiating the legacy `FcmReceiver` shim. If you
omit the entry ID while multiple caches are active the CLI will abort with a
message listing the available IDs so you can pick the right account.

## Credits

- Böttger, L. (2024). GoogleFindMyTools [Computer software]. https://github.com/leonboe1/GoogleFindMyTools
- Böttger, L. (2026). Spot: an unofficial iPhone and iPad client for Google Find My Device / Find Hub trackers [Computer software]. https://github.com/leonboe1/Spot
- Firebase Cloud Messaging integration. https://github.com/home-assistant/mobile-apps-fcm-push
- @txitxo0 for his amazing work on the MQTT based tool that I used to help kickstart this project!
- Open Location Code (Plus Code) encoder, (c) Google (Apache-2.0), vendored from
  [google/open-location-code](https://github.com/google/open-location-code),
  commit `dcff1534f70a0d7244d0d1c357c20f0aa28ab355`; modified: encode-only path.
  See [`custom_components/googlefindmy/vendor/openlocationcode/LICENSE`](custom_components/googlefindmy/vendor/openlocationcode/LICENSE).

[1]: https://developers.home-assistant.io/blog/2019/10/05/simple-mode/?utm_source=chatgpt.com "Simple Mode in Home Assistant 1.0"

## Special thanks to some amazing contributors!

- @DominicWindisch
- @suka97
- @jleinenbach

## Disclaimer

This integration is not affiliated with Google. Use at your own risk and in compliance with Google's Terms of Service. The developers are not responsible for any misuse or issues arising from the use of this integration.
