#!/usr/bin/env bash
set -euo pipefail

# bootstrap_ssot_cached.sh
# -------------------------
# Helper script that primes a local wheelhouse with the Home Assistant Single
# Source of Truth (SSoT) dependencies and installs them from the cache. The
# first invocation downloads the wheels into `.wheelhouse/ssot`, while
# subsequent runs reuse the cached artifacts when SKIP_WHEELHOUSE_REFRESH=1
# is provided explicitly. A wheelhouse without a regular file at its top level
# is filled first, even with SKIP_WHEELHOUSE_REFRESH=1.

PYTHON_BIN=${PYTHON:-python3}
WHEELHOUSE_DIR=${WHEELHOUSE:-.wheelhouse/ssot}
SKIP_REFRESH=${SKIP_WHEELHOUSE_REFRESH:-0}
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
MANIFEST_FILE=${SSOT_MANIFEST:-"${SCRIPT_DIR}/ssot_wheel_manifest.txt"}

# pytest-homeassistant requires Python 3.14.2 or later; older interpreters
# (the declared floor) only have the retired custom-component plugin.
if "${PYTHON_BIN}" -c 'import sys; sys.exit(sys.version_info < (3, 14, 2))'; then
  HA_TEST_PLUGIN="pytest-homeassistant"
  OTHER_TEST_PLUGIN="pytest-homeassistant-custom-component"
else
  HA_TEST_PLUGIN="pytest-homeassistant-custom-component"
  OTHER_TEST_PLUGIN="pytest-homeassistant"
fi

SSOT_REQUIREMENTS=(
  "homeassistant"
  "${HA_TEST_PLUGIN}"
)

SUPPORT_PACKAGES=(
  "setuptools"
  "wheel"
)

mkdir -p "${WHEELHOUSE_DIR}"

if [[ "${SKIP_REFRESH}" != "1" ]] || [[ -z "$(find "${WHEELHOUSE_DIR}" -mindepth 1 -maxdepth 1 -type f -print -quit)" ]]; then
  echo "[bootstrap_ssot_cached] Downloading wheels into ${WHEELHOUSE_DIR}" >&2
  "${PYTHON_BIN}" -m pip download \
    --dest "${WHEELHOUSE_DIR}" \
    --exists-action=i \
    "${SSOT_REQUIREMENTS[@]}" \
    "${SUPPORT_PACKAGES[@]}"
else
  echo "[bootstrap_ssot_cached] Reusing cached wheels in ${WHEELHOUSE_DIR}" >&2
fi

if [[ -f "${MANIFEST_FILE}" ]]; then
  mapfile -t EXPECTED_PATTERNS < <(grep -E -v '^\s*(#|$)' "${MANIFEST_FILE}")
  if (( ${#EXPECTED_PATTERNS[@]} )); then
    MISSING=()
    for pattern in "${EXPECTED_PATTERNS[@]}"; do
      if ! find "${WHEELHOUSE_DIR}" -maxdepth 1 -type f -name "${pattern}" -print -quit | grep -q .; then
        MISSING+=("${pattern}")
      fi
    done
    if (( ${#MISSING[@]} )); then
      echo "[bootstrap_ssot_cached] Missing expected wheel(s): ${MISSING[*]}" >&2
      if [[ "${SKIP_REFRESH}" == "1" ]]; then
        echo "[bootstrap_ssot_cached] Set SKIP_WHEELHOUSE_REFRESH=0 to refresh the cache." >&2
      fi
      exit 1
    fi
  fi
fi

echo "[bootstrap_ssot_cached] Installing SSoT requirements from ${WHEELHOUSE_DIR}" >&2
"${PYTHON_BIN}" -m pip install \
  --no-index \
  --find-links "${WHEELHOUSE_DIR}" \
  --upgrade \
  "${SUPPORT_PACKAGES[@]}" \
  "${SSOT_REQUIREMENTS[@]}"

# pip upgrades the packages it is given and never removes a differently named
# one; an environment from an earlier run would keep the other plugin, and
# tests/helpers/ha_plugin.py stops the run when both are installed. Removed only
# after the install succeeded, so a failed install leaves the environment as it was.
"${PYTHON_BIN}" -m pip uninstall --yes "${OTHER_TEST_PLUGIN}"
