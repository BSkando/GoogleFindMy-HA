# Google Find My Device login (add-on)

This add-on runs the one-time Google sign-in of the
[Google Find My Device integration](https://github.com/jleinenbach/GoogleFindMy-HA)
on your Home Assistant host. It is meant for Home Assistant OS and Supervised
installations, where you cannot start the integration's Docker login helper
(`custom_components/googlefindmy/docker-login/`) yourself.

The add-on is a thin wrapper around that helper. At every start it copies the
**installed** integration and runs its own login scripts, so the produced
`secrets.json` always matches the integration version you have installed. Chrome
runs inside the add-on; you drive it from your browser through a noVNC viewer.

> [!NOTE]
> The add-on is experimental and has not been tested on every Home Assistant OS
> board yet. Please report problems and successes in the
> [issue tracker](https://github.com/jleinenbach/GoogleFindMy-HA/issues).

## Before you install

- Install the Google Find My Device integration first (for example through HACS).
  The add-on refuses to start without it.
- The add-on is **built locally** on your host; no image is downloaded ready-made.
  The first installation downloads a Chrome base image and builds an image of
  about 1 GB. On a Raspberry Pi with an SD card this takes a long time; an SSD
  helps.
- Supported architectures: `amd64` and `aarch64`.

## Installation

1. In Home Assistant, open **Settings → Add-ons → Add-on store**.
2. Open the menu (three dots, top right) → **Repositories**.
3. Add this repository URL:
   `https://github.com/jleinenbach/GoogleFindMy-HA`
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
4. Sign in to Google in the viewer. The integration then reads the key vault,
   which may ask you to sign in a second time.
5. When the log shows `Goodbye!`, the sign-in is complete. The add-on then
   stops; stop it yourself if it keeps running.

The result is written to `/share/googlefindmy/secrets.json`.

### Import into the integration

The first time, paste the file's content into the integration:

1. Open `/share/googlefindmy/secrets.json` with the File editor add-on or
   through the Samba share (`share/googlefindmy/secrets.json`).
2. Copy the whole content and paste it into the field
   **Contents of secrets.json file** when you add the integration.

To let the integration pick up a renewed file by itself later, add
`/share/googlefindmy/secrets.json` to the integration option
**Additional secrets.json watch paths (one per line)**.

### When the add-on stops with an error

- *Integration not found:* install the integration first, then start again.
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

The log never shows a value from `secrets.json`; account addresses appear
masked.

## After use

The add-on is only needed for the sign-in. Afterwards:

1. Stop the add-on if it is still running.
2. Once the integration has imported the file, delete
   `/share/googlefindmy/secrets.json` unless you use the watch path above. The
   file holds the credentials of your Google account.
3. Uninstall the add-on if you do not expect to sign in again soon; it frees
   about 1 GB.

## License and origin

GPL-3.0, like the integration. The container login design is adapted from
[sincze/GoogleFindMyTools @ `docker-novnc-auth`](https://github.com/sincze/GoogleFindMyTools/tree/docker-novnc-auth);
the integration is based on
[leonboe1/GoogleFindMyTools](https://github.com/leonboe1/GoogleFindMyTools).
