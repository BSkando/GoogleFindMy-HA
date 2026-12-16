# Changelog

## 0.1.3

- The add-on now checks for and copies the installed integration as root, so it
  also starts when `/homeassistant` is not readable for the login user
  (BSkando/GoogleFindMy-HA#260). The check for a symbolic link at
  `/share/googlefindmy` likewise runs as root. `/share` must still be
  accessible to the login user, because the sign-in writes there.

## 0.1.2

- The image no longer installs `beautifulsoup4`. Neither the add-on nor the
  integration uses it. No functional change.

## 0.1.1

- The project link of the add-on points to the upstream repository
  `BSkando/GoogleFindMy-HA`, where the add-on is installed from. No functional
  change.

## 0.1.0

- First version: runs the docker-login helper of the installed Google Find My
  Device integration and writes `secrets.json` to `/share/googlefindmy/`.
  Experimental, not tested on Home Assistant OS.
