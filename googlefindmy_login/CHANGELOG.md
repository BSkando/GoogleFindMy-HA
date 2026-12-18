# Changelog

## 0.1.4

- The add-on no longer pre-creates `/share/googlefindmy/secrets.json` with only
  the account address before the sign-in. It hands the option `google_email`
  over in the environment instead; the file appears only with the sign-in, so
  the integration no longer meets an address-only file without a token. An
  existing file is still checked against `google_email` and left as it is.
- The integration now picks the file up by itself (it watches
  `/share/googlefindmy/secrets.json` by default) and deletes it after the
  import; copying its content into the setup form is only needed with an older
  integration.
- With an integration older than this add-on, the add-on pre-fills the address
  as before and asks in its log to update the integration.
- A `secrets.json` the add-on cannot read now stops the start with one error
  line instead of a Python traceback.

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
