# Google Find My Device login (add-on)

> [!WARNING]
> **Deprecated.** This add-on stays installable for now and will be removed in a
> later release. The same repository offers **Google Find My Device sign-in**
> (`googlefindmy_signin`) for the same purpose: Google's page is shown inside
> Home Assistant, without a viewer, a port or a password, the image is a third
> of the size, and it cannot read your Home Assistant configuration. Its limits
> are in its own documentation; passkeys and security keys work with neither.

This add-on runs the one-time Google sign-in of the
[Google Find My Device integration](https://github.com/BSkando/GoogleFindMy-HA)
on your Home Assistant host. It is meant for Home Assistant OS and Supervised
installations, where you cannot start the integration's Docker login helper
(`custom_components/googlefindmy/docker-login/`) yourself.

The add-on is a thin wrapper around that helper. At every start it copies the
**installed** integration and runs its own login scripts, so the produced
`secrets.json` always matches the integration version you have installed. Chrome
runs inside the add-on; you drive it from your browser through a noVNC viewer.

> [!NOTE]
> The add-on is experimental. It has not been tested on Home Assistant OS or
> Supervised yet: it was tested only as a plain Docker container on one amd64
> host, and its image build is checked for amd64 and aarch64 in CI. Please report
> problems and successes in the
> [issue tracker](https://github.com/BSkando/GoogleFindMy-HA/issues).

## Before you install

- Install the Google Find My Device integration first (for example through HACS).
  The add-on refuses to start without it.
- The add-on is **built locally** on your host; no image is downloaded ready-made.
  The first installation downloads a Chrome base image and builds an image of
  about 2.5 GB (measured on amd64). On a Raspberry Pi with an SD card this takes a long time; an SSD
  helps.
- Supported architectures: `amd64` and `aarch64`.
- Use only one of the two sign-in apps of this repository per sign-in: this one
  or **Google Find My Device sign-in**. Both write the same file, and the last
  one wins.

## Installation

Use the repository you installed the integration from:

| You installed the integration from | Add this app repository | |
|---|---|---|
| BSkando (stable version, the HACS button of the README) | `https://github.com/BSkando/GoogleFindMy-HA` | [![Open your Home Assistant instance and show the add app repository dialog with the repository of BSkando pre-filled.](https://my.home-assistant.io/badges/supervisor_add_addon_repository.svg)](https://my.home-assistant.io/redirect/supervisor_add_addon_repository/?repository_url=https%3A%2F%2Fgithub.com%2FBSkando%2FGoogleFindMy-HA) |
| jleinenbach (development version) | `https://github.com/jleinenbach/GoogleFindMy-HA` | [![Open your Home Assistant instance and show the add app repository dialog with the repository of jleinenbach pre-filled.](https://my.home-assistant.io/badges/supervisor_add_addon_repository.svg)](https://my.home-assistant.io/redirect/supervisor_add_addon_repository/?repository_url=https%3A%2F%2Fgithub.com%2Fjleinenbach%2FGoogleFindMy-HA) |

Add only one of the two: with both, the store lists every app twice. If you already
added the other one, you do not have to change it; the integration takes the
result of either.

The button opens your Home Assistant with this repository pre-filled. Without it:

1. In Home Assistant, open **Settings → Apps → Install app** (add-ons are called
   apps in current versions; older versions show **Settings → Add-ons → Add-on
   store**).
2. Open the menu (three dots, top right) → **Repositories**.
3. Add this repository URL:
   `https://github.com/BSkando/GoogleFindMy-HA`
4. Find **Google Find My Device login** in the store and install it.

## Options

| Option | Required | Meaning |
| --- | --- | --- |
| `google_email` | yes | The Google account that owns your trackers. Sign in with **exactly this account** in the viewer. |
| `reauth` | no | Force a fresh sign-in even if a usable `secrets.json` exists. Also the way to switch to another account (see below). |
| `debug` | no | Verbose logging of the login and key steps. |
| `novnc_host` | no | The LAN address of your Home Assistant host (for example `192.168.1.20`). When set, the viewer uses HTTPS with a self-signed certificate. A loopback address (`127.0.0.1`, `::1`, `localhost`) is rejected. |
| `keyboard_layout` | no | Keyboard layout for the viewer, for example `de`. Helps when characters such as `@` do not arrive. |
| `locale` | no | Language of the Google sign-in pages, for example `de-DE`. |

## Usage

1. Set `google_email` and save.
2. Start the add-on and open its **Log** tab.
3. The log shows a line like
   `noVNC available at http://<address>:7900 (password: …)`.
   The password is new for every start. Open the address in your browser
   (replace `<home-assistant-host>` with your host's address if `novnc_host` is
   empty) and enter the password.
   With `novnc_host` set the address starts with `https://`; your browser warns
   about the self-signed certificate once, which is expected.
4. Wait until the Google sign-in page opens by itself in the viewer; on a slow
   machine this can take a few minutes. Sign in on that page and do not open
   another address, such as the Gmail website: the login waits for the result of
   the page it opened. The integration then reads the key vault, which may ask you
   to sign in a second time.
5. When the log shows `Goodbye!`, the sign-in is complete. The add-on then
   stops; stop it yourself if it keeps running.

The result is written to `/share/googlefindmy/secrets.json`.

### Import into the integration

The integration watches `/share/googlefindmy/secrets.json` by itself; Home
Assistant OS and Supervised map `/share` into Home Assistant at that path, so
there is nothing to configure:

- When you add the integration for the first time, the setup dialog offers the
  file it found there. Confirm it.
- When the integration is already set up, a discovery card appears for the new
  or renewed account. Confirm it.

After the import the integration deletes the file. The file only appears once
the sign-in has a result: from add-on version 0.1.4 on, the add-on no longer
writes the account address into it beforehand. A file that holds no token, such
as the address-only file an aborted run of an older add-on version left behind,
is ignored and not deleted; delete it yourself.

An integration version that does not watch this path yet does not pick the file
up. Update the integration, or paste the file's content instead (the add-on then
also writes the account address into the file before the sign-in, as older
add-on versions did, and asks in its log to update the integration):

1. Open `/share/googlefindmy/secrets.json` with the File editor add-on or
   through the Samba share (`share/googlefindmy/secrets.json`).
2. Copy the whole content and paste it into the field
   **Contents of secrets.json file** when you add the integration.

### When the add-on stops with an error

- *Integration not found:* install the integration first, then start again.
- *Cannot read `/share/googlefindmy/secrets.json`:* the add-on may not read the
  file that is there. Fix its permissions or delete it, then start again.
- *`secrets.json` belongs to another Google account than the option
  `google_email`:* a file from another account is already in
  `/share/googlefindmy/`. Set `google_email` to the account you want, or delete
  the file to start over. The add-on never mixes two accounts in one file.
- *The Google account signed in to Chrome differs from `google_email`:* you
  signed in with another account than the option names. In sign-in 1 of 2
  nothing was saved; in sign-in 2 of 2 the key was not saved, and the result of
  sign-in 1 of 2 is kept.
  Check `google_email`, or enable `reauth` to switch to the signed-in account.
  After such a switch, set `google_email` to the new account before the next
  start.
- *The signed-in account could not be checked:* the Google page did not finish
  loading within two minutes. The result of sign-in 1 of 2 is kept; start the
  add-on again. If it happens every time, run the login on another computer, as
  described in the README of the integration.

The log never shows a value from `secrets.json`; account addresses appear
masked.

## After use

The add-on is only needed for the sign-in. Afterwards:

1. Stop the add-on if it is still running.
2. The integration deletes `/share/googlefindmy/secrets.json` after the import.
   If you pasted its content by hand instead, delete the file yourself once the
   integration is set up: it holds the credentials of your Google account.
3. Uninstall the add-on if you do not expect to sign in again soon; it frees
   about 2.5 GB. To sign in again later, install it again from the store.

### Updates

You do not need to update the add-on when you update the integration: it copies
the installed integration at every start. Home Assistant offers an add-on update
only when the add-on's own version changes, and automatic updates are off unless
you switch them on. An update rebuilds the image on your host, which takes as
long as the first installation.

## License and origin

GPL-3.0, like the integration. The container login design is adapted from
[sincze/GoogleFindMyTools @ `docker-novnc-auth`](https://github.com/sincze/GoogleFindMyTools/tree/docker-novnc-auth);
the integration is based on
[leonboe1/GoogleFindMyTools](https://github.com/leonboe1/GoogleFindMyTools).
