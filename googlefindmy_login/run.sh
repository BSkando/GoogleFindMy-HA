#!/usr/bin/env bash
# googlefindmy_login/run.sh
#
# Start wrapper of the Home Assistant add-on "Google Find My Device login".
#
# The add-on is a thin wrapper: the login logic (noVNC hardening, password, TLS,
# signal relay, handoff) lives in the installed integration. This script
#   1. reads the add-on options,
#   2. copies the installed integration to /app/gfmy (without stored credentials),
#   3. installs the integration's start-novnc.sh,
#   4. checks an existing /share/googlefindmy/secrets.json against the option
#      google_email (an older integration gets the address pre-filled instead),
#   5. runs the integration's docker-login/entrypoint.sh and passes its exit status on.
#
# The roots below default to the add-on container paths. The GFMY_ADDON_*
# variables exist for the tests in tests/test_addon_login_run_sh.py; the
# Supervisor does not set them.
set -euo pipefail

OPTIONS="${GFMY_ADDON_OPTIONS:-/data/options.json}"
HA_ROOT="${GFMY_ADDON_HA_ROOT:-/homeassistant}"
SHARE="${GFMY_ADDON_SHARE:-/share}"
APP_DIR="${GFMY_ADDON_APP_DIR:-/app/gfmy}"
NOVNC_TARGET="${GFMY_ADDON_NOVNC_TARGET:-/opt/bin/start-novnc.sh}"
BUILD_REQUIREMENTS="${GFMY_ADDON_BUILD_REQUIREMENTS:-/app/requirements.txt}"
RUN_USER="${GFMY_ADDON_USER:-seluser}"
RUN_GROUP="${GFMY_ADDON_GROUP:-seluser}"
SUDO="${GFMY_ADDON_SUDO:-sudo}"

SOURCE="${HA_ROOT}/custom_components/googlefindmy"
TARGET_DIR="${SHARE}/googlefindmy"
SECRETS="${TARGET_DIR}/secrets.json"

info() { printf '[addon] %s\n' "$*"; }
fail() { printf '[addon] ERROR: %s\n' "$*" >&2; }

# --- 1. Options ---------------------------------------------------------------
# options.json belongs to root with mode 0600; this script runs as seluser. The
# values come back one per line in a fixed order, ended by a "." line; no
# value can hold a line break, because control characters are refused.
options_json="$("${SUDO}" cat "${OPTIONS}")"
option_lines="$(GFMY_ADDON_OPTIONS_JSON="${options_json}" python3 -I -c '
import json, os, sys

data = json.loads(os.environ["GFMY_ADDON_OPTIONS_JSON"])

def text(key):
    value = data.get(key) or ""
    if not isinstance(value, str) or any(ord(c) < 32 or ord(c) == 127 for c in value):
        sys.exit(f"[addon] ERROR: option {key} must be a single line of text")
    return value.strip()

email = text("google_email")
if "@" not in email:
    sys.exit("[addon] ERROR: set the option google_email to your Google account address")
values = (
    email,
    "1" if data.get("reauth") is True else "",
    "1" if data.get("debug") is True else "",
    text("novnc_host"),
    text("keyboard_layout"),
    text("locale"),
)
print("\n".join(values))
print(".")
')"
mapfile -t option_values <<<"${option_lines}"
if [ "${#option_values[@]}" -ne 7 ] || [ "${option_values[6]}" != "." ]; then
  fail "could not read the add-on options"
  exit 1
fi
opt_email="${option_values[0]}"
opt_reauth="${option_values[1]}"
opt_debug="${option_values[2]}"
opt_novnc_host="${option_values[3]}"
opt_keyboard_layout="${option_values[4]}"
opt_locale="${option_values[5]}"

# A loopback bind makes entrypoint.sh skip the noVNC hardening, while the
# Supervisor still publishes port 7900 on the network. Refuse it.
host_bare="${opt_novnc_host#[}"
host_bare="${host_bare%]}"
case "${host_bare,,}" in
  127.* | ::1 | localhost)
    fail "novnc_host must not be a loopback address; leave it empty or set the Home Assistant host's LAN address"
    exit 1
    ;;
esac

# --- 2. Installed integration -------------------------------------------------
# Checked as root: /homeassistant can be root-owned 0700, and a check as the
# login user would then report a present integration as missing
# (BSkando/GoogleFindMy-HA#260).
if ! "${SUDO}" test -f "${SOURCE}/main.py" || ! "${SUDO}" test -f "${SOURCE}/docker-login/entrypoint.sh"; then
  fail "Google Find My Device integration not found under ${SOURCE}; install the integration first (HACS), then start the add-on again"
  exit 1
fi

# --- 3. Flat copy without stored credentials -----------------------------------
# main.py recognises the stand-alone run by its parent folder, and entrypoint.sh
# changes to /app/gfmy. A symlink would resolve back into custom_components.
# Only the reading side runs as root (see section 2); the copy belongs to the
# login user, which runs entrypoint.sh. As root, tar also reads files the login
# user could not; the exclusions therefore also cover a leftover temporary file
# of an interrupted atomic write of secrets.json (mode 0600).
mkdir -p "${APP_DIR}"
"${SUDO}" tar -C "${SOURCE}" --anchored \
  --exclude=./Auth/secrets.json \
  --exclude='./Auth/.secrets.json.*.tmp' \
  --exclude=./docker-login/data \
  -cf - . | tar -C "${APP_DIR}" -xf -

if ! cmp -s "${APP_DIR}/requirements.txt" "${BUILD_REQUIREMENTS}"; then
  info "The integration needs other Python packages than this add-on image has; rebuild/update the add-on if the login fails."
fi

# --- 4. noVNC launcher ----------------------------------------------------------
"${SUDO}" install -m 0755 "${APP_DIR}/docker-login/start-novnc.sh" "${NOVNC_TARGET}"

# --- 5. Output folder and account address -------------------------------------
# install -d follows a symbolic link as root and would hand its target to the
# login user; anything with write access to /share could plant one. The check
# runs as root as well: as the login user it sees no link when /share is not
# traversable for that user.
if "${SUDO}" test -L "${TARGET_DIR}"; then
  fail "${TARGET_DIR} is a symbolic link; remove it, then start the add-on again."
  exit 1
fi
"${SUDO}" install -d -o "${RUN_USER}" -g "${RUN_GROUP}" -m 0700 "${TARGET_DIR}"

# secrets.json appears only with the sign-in: main.py gets the account in
# GOOGLEFINDMY_ACCOUNT_EMAIL (section 6) and compares it after sign-in 1. A file
# that names an account must still be that account. An integration that does
# not read the variable yet gets the address pre-filled as before; otherwise its
# main.py would ask for it, and stdin carries the "q" for the device list.
prefill=""
if ! grep -qF 'os.environ.get("GOOGLEFINDMY_ACCOUNT_EMAIL"' "${APP_DIR}/main.py"; then
  prefill="1"
  info "The installed integration is older than this add-on; update it. Until then the account address is pre-filled in ${SECRETS}."
fi

account_rc=0
GFMY_ADDON_EMAIL="${opt_email}" GFMY_ADDON_PREFILL="${prefill}" python3 -I -c '
import json, os, sys, tempfile

path = sys.argv[1]
email = os.environ["GFMY_ADDON_EMAIL"]
try:
    with open(path, encoding="utf-8") as handle:
        raw = handle.read()
except FileNotFoundError:
    data = {}
except (OSError, UnicodeDecodeError) as err:
    sys.exit(f"[addon] ERROR: cannot read {path} ({type(err).__name__}); fix its permissions or delete it")
else:
    try:
        data = json.loads(raw)
    except ValueError:
        sys.exit(f"[addon] ERROR: {path} is not valid JSON; repair or delete it")
    if not isinstance(data, dict):
        sys.exit(f"[addon] ERROR: {path} is not a JSON object; repair or delete it")

current = data.get("username")
if isinstance(current, str) and current.strip():
    if current.strip().casefold() == email.casefold():
        sys.exit(0)
    sys.exit(2)

if not os.environ.get("GFMY_ADDON_PREFILL"):
    sys.exit(0)

data["username"] = email
fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=".secrets.", suffix=".tmp")
try:
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        json.dump(data, handle, indent=2)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)
except BaseException:
    os.unlink(tmp)
    raise
' "${SECRETS}" || account_rc=$?
if [ "${account_rc}" -eq 2 ]; then
  fail "${SECRETS} belongs to another Google account than the option google_email."
  fail "Set google_email to the signed-in account, or delete ${SECRETS} to start over."
  exit 2
elif [ "${account_rc}" -ne 0 ]; then
  exit "${account_rc}"
fi

# --- 6. Environment for entrypoint.sh -----------------------------------------
gfmy_args=""
[ -n "${opt_reauth}" ] && gfmy_args="--reauth"
[ -n "${opt_debug}" ] && gfmy_args="${gfmy_args:+${gfmy_args} }--debug"

case "${opt_novnc_host}" in
  "") url_host="<home-assistant-host>" ;;
  *:*) url_host="[${host_bare}]" ;;
  *) url_host="${opt_novnc_host}" ;;
esac

export GOOGLEFINDMY_SECRETS_PATH="${SECRETS}"
# main.py compares the signed-in account with it and stores it when the browser
# shows no address; read before opt_email is cleared below.
export GOOGLEFINDMY_ACCOUNT_EMAIL="${opt_email}"
export GOOGLEFINDMY_CONTAINER_LOGIN=1
# main.py and entrypoint.sh leave out the command-line and Docker remedies.
export GOOGLEFINDMY_ADDON_LOGIN=1
export PYTHONUNBUFFERED=1
export GFMY_NOVNC_BIND="${opt_novnc_host:-0.0.0.0}"
export GOOGLEFINDMY_NOVNC_URL="http://${url_host}:7900"
# With a concrete host, hand the URL host over (IPv6 in brackets): entrypoint.sh
# keeps a set URL host and strips the brackets for the certificate itself, but
# rebuilds the URL from the bare bind when it is unset.
if [ -n "${opt_novnc_host}" ]; then
  export GFMY_NOVNC_URL_HOST="${url_host}"
else
  unset GFMY_NOVNC_URL_HOST
fi
export GFMY_ARGS="${gfmy_args}"
export GOOGLEFINDMY_LOGIN_LOCALE="${opt_locale}"
export GFMY_KEYBOARD_LAYOUT="${opt_keyboard_layout}"
export GFMY_KEYBOARD_FIX=1
# Never print the bundle, never hand ownership to a host user, and let
# entrypoint.sh derive the noVNC hardening from the bind itself.
unset GFMY_CLEARTEXT GFMY_NOVNC_HARDEN GFMY_NOVNC_TLS \
  GFMY_HOST_UID GFMY_HOST_GID GOOGLEFINDMY_NOVNC_PASSWORD
unset options_json option_lines option_values opt_email

# --- 7. Run the integration's entrypoint.sh -----------------------------------
info "Open the noVNC URL from the log below and sign in to Google."
info "When the log shows 'Goodbye!', the sign-in is complete and the add-on stops; stop it yourself if it keeps running."

# entrypoint.sh comes from a HACS ZIP without the executable bit, so it runs
# through bash. It runs as a child (not exec) so that this script can report
# main.py's account check (exit 3); TERM and INT from the Supervisor are relayed
# as TERM, which entrypoint.sh traps (an async child ignores INT).
# stdin "q" answers main.py's device-list prompt after the sign-in.
child=""
relay() { [ -n "${child}" ] && kill -TERM "${child}" 2>/dev/null || true; }
trap relay TERM INT

bash "${APP_DIR}/docker-login/entrypoint.sh" <<<'q' &
child=$!
rc=0
wait "${child}" || rc=$?
# A relayed signal interrupts wait; wait again until the child has ended.
while kill -0 "${child}" 2>/dev/null; do
  rc=0
  wait "${child}" || rc=$?
done

if [ "${rc}" -eq 3 ]; then
  fail "The Google account signed in to Chrome differs from google_email; the sign-in was not completed."
  fail "Check the option google_email, or enable reauth to switch to the signed-in account."
fi
exit "${rc}"
