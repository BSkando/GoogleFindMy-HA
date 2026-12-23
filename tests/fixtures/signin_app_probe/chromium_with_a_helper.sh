#!/bin/sh
# tests/fixtures/signin_app_probe/chromium_with_a_helper.sh
# The first process is gone at once; the helper goes on writing to the profile.
# Its number is left next to this file, so the test runs a copy.
(while :; do mkdir -p "$HOME/x"; : > "$HOME/x/$$"; done) &
echo $! > "$(dirname "$0")/helper"
