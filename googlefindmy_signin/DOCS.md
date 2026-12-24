# Google Find My Device sign-in (app)

This app does the one-time Google sign-in of the
[Google Find My Device integration](https://github.com/BSkando/GoogleFindMy-HA)
on Home Assistant OS and Supervised. Google's sign-in page runs in a browser
inside the app and is shown on a page inside Home Assistant. There is no remote
desktop, no port to open, no password and nothing to configure.

> [!NOTE]
> The app is experimental. Please report problems and successes in the
> [issue tracker](https://github.com/BSkando/GoogleFindMy-HA/issues).

## Before you install

- The app is **built locally** on your host; no image is downloaded ready-made.
  The installation downloads a small Debian base image and installs Chromium
  into it: about 660 MB on disk. On a small
  virtual machine (one core, 2 GB of memory) the installation took 3 minutes;
  a Raspberry Pi with an SD card will take longer.
- **Memory:** app and browser used about 307 MB with Google's first page open.
  A Raspberry Pi 3 with 1 GB is untested. If the memory is not enough there, run
  the login on another computer (README of the integration, Option A or B).
- Supported architectures: `amd64` and `aarch64`.
- Use a current version of the integration. Release 1.11.0 and older do not look
  for the result by themselves; see [Import](#import-into-the-integration).
- Use only one of the two sign-in apps of this repository per sign-in: this one
  or **Google Find My Device login**. Both write the same file, and the last one
  wins.
- Passkeys and security keys are not supported yet; see
  [Which ways to sign in work](#which-ways-to-sign-in-work).
- Read [Known limits](#known-limits) before you sign in.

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

1. In Home Assistant, open **Settings → Apps → Install app** (older versions:
   **Settings → Add-ons → Add-on store**).
2. Open the menu (three dots, top right) → **Repositories**.
3. Add this repository URL:
   `https://github.com/BSkando/GoogleFindMy-HA`
4. Find **Google Find My Device sign-in** in the store and install it.

## Usage

1. Start the app and choose **Open web UI**. From the start you have 15 minutes
   for opening the page and for steps 1 and 2 together; after that the app stops
   and you start it again.
2. **Step 1 of 3:** sign in to Google on the page that appears.
3. **Step 2 of 3:** enter the screen lock of your Android phone: PIN, password
   or pattern. It unlocks the key that decrypts locations. Google may ask for
   your password once more before this.
4. **Step 3 of 3:** the app opens Google's Find Hub page, which usually asks you
   to sign in once more: it has a sign-in of its own. Use the same account. This
   step has its own five minutes; see
   [Keys for newer trackers](#keys-for-newer-trackers-step-3).
5. The page says **You are signed in** and whether the keys of step 3 are
   included. The app writes the result to `/share/googlefindmy/secrets.json` and
   stops.

If you close the tab before the end, choose **Open web UI** again: the sign-in
goes on where it was. If you stop the app during step 3, the result of steps 1
and 2 is saved; if you stop it earlier, nothing is.

### Import into the integration

Add the integration: **Settings → Devices & services → Add integration → Google
Find My Device**. It finds the file, names the account and offers to import it.

If the integration is already set up, it notices the file by itself within
about a minute and shows the account under **Discovered** on the same page.
Nothing is replaced without asking you first.

After the import the integration deletes the file from `/share`.

If the integration does not find the file, its version may be too old to look
there: this app is updated on its own, not together with the integration. Update
the integration. Or open the file with the File editor app or through the Samba
share (`share/googlefindmy/secrets.json`), paste its content into the field
**Contents of secrets.json file** when you add the integration, and delete the
file afterwards.

## Keys for newer trackers (step 3)

Some trackers use a newer version of the account's key than the one Google
normally hands out. Step 3 fetches every version from Google's Find Hub page, as
the other logins of the integration do.

**Skip this step** (with the keyboard: Shift+Tab, then Enter) ends the sign-in
without them. The cost: Home Assistant may not be able to read trackers with a
newer key, and then says so under **Settings → System → Repairs**. To fetch the
keys later, run the app again, go through all three steps and confirm the new file
under **Discovered**.

Nothing in step 3 can cost you the sign-in. If it fails, brings no keys or takes
longer than five minutes, the result is written without them, and the last page
says why.

## Which ways to sign in work

| Method | Works |
| --- | --- |
| Password | Yes |
| Tap **Yes** on your phone | Yes |
| Code from an authenticator app, a text message, a call or a printed list | Meant to work; not tested with a real account yet |
| Work or school account that signs in on the organisation's own page | Meant to work, not tested; pages that open a second window will not work |
| Passkey or security key | **Not supported yet.** Choose **Try another way** on Google's page |
| Account in the Advanced Protection Program, or with security keys only | **Not supported yet** |

Passkeys and security keys are tied to the browser and device in front of you.
Google's page runs in a browser on your Home Assistant, which cannot reach them.
The app declines Google's request so that the page offers the other ways.

If your account has no other way, run the login on a computer instead, as the
README of the integration describes (Option A or B).

## Known limits

- **Google's page is in English for Chinese, Japanese and Korean.** The app has no
  font for these languages; it would take another 91 MB.
- **How Google reacts to this kind of sign-in is not known.** Like every login
  of this integration, the app signs in the way an Android device does: the
  browser opens Google's sign-in page for Android set-up, and the app then asks
  Google for a link that signs the browser in, naming Google Play services as
  the asking app. Google may answer with extra questions, may flag the sign-in
  as unusual, and could in the worst case lock the account. None of this was
  seen in the sign-ins made so far, which were few and with one account. Use an
  account you can recover, and keep a second way to sign in at hand.
- **Chromium runs without its own sandbox.** The sandbox needs rights that an
  app does not have. Instead, the browser runs as a user without rights
  (`nobody`), with an empty profile that is deleted afterwards, and it only
  opens Google's pages. The small program around it keeps root's rights, because
  `/share` belongs to root.
- **Google's pages change.** The app follows the pages as they were in December
  2026. When Google changes them, a sign-in can fail until the app is updated;
  the other login options of the integration stay available.

## What happens to your data

- You type on Google's own page. It runs in a browser inside this app, on your
  Home Assistant, with an empty profile that is deleted afterwards.
- Your password, codes and screen lock are passed on to that page. They are not
  stored and not logged.
- They travel from your browser to your Home Assistant. If you open Home
  Assistant with `http://`, that part is not encrypted; the page warns you.
- Only Home Assistant administrators can open the page, and only the one who
  opened it first until the sign-in is over.
- In step 3 the app reads the key versions that Google's Find Hub page gets.
  They stay locked with the Find Hub key; versions that this key does not open
  are left out.
- The result is an account token, the Find Hub key and, if fetched, these key
  versions, in `/share/googlefindmy/secrets.json`. The file is written once, at
  the very end, or when the app is stopped during step 3. Every app that maps `/share` can read it: import it soon.
- The integration keeps the result in Home Assistant's own storage, so it is
  part of your backups. The token gives wide access to your Google account:
  protect your backups. Removing the device this sign-in added from the device
  list of your Google account may not end this access; Google does not document
  whether it does.
- The log never shows a token, a key, an account address or anything you type.

The app can write to `/share` and has no access to your configuration, to Home
Assistant's API or to the Supervisor's.

## After use

The app is only needed for the sign-in. It stops by itself. Uninstall it if you
do not expect to sign in again soon; to sign in again later, install it again
from the store. An update rebuilds the image on your host, which takes as long
as the first installation.

## License

GPL-3.0, like the integration, which is based on
[leonboe1/GoogleFindMyTools](https://github.com/leonboe1/GoogleFindMyTools).
