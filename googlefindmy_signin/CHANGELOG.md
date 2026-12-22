# Changelog

## 0.1.0

- First version: one Chromium without a desktop, shown on a page of its own
  inside Home Assistant (ingress). No noVNC, no port, no password, no options,
  and no access to the Home Assistant configuration.
- Built locally by the Supervisor, like **Google Find My Device login**, which it
  is meant to replace: about 660 MB on disk instead of about 2.2 GB.
- Works on a phone, with the phone's own keyboard and for screen lock patterns.
- Three steps: sign in to Google, enter the phone's screen lock, and fetch the
  owner-key versions of the account vault (`owner_key_versions`) from Google's
  Find Hub page, which usually asks for one more sign-in. Step 3 can be skipped;
  trackers with a newer key may then stay unreadable.
- A finished sign-in is kept when step 3 fails or the app is stopped during it.
- If Google asks for another sign-in before the screen lock, it must be for the
  same account: another account is refused, and nothing is saved. (If Google does
  not say which accounts the browser is signed in to, the app cannot check this.)
- Requests for a passkey or security key are declined, so that Google offers
  another way.
- Only the person who opened the sign-in can see and use it until it is over.
