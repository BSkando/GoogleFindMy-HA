# Changelog

## 0.1.0

- First version: one Chromium without a desktop, shown on a page of its own
  inside Home Assistant (ingress). No noVNC, no port, no password, no options,
  and no access to the Home Assistant configuration.
- Built locally by the Supervisor, like **Google Find My Device login**, which it
  is meant to replace: about 660 MB on disk instead of about 2.2 GB.
- Works on a phone, with the phone's own keyboard and for screen lock patterns.
- Usually one Google sign-in instead of two. If Google asks for a second one, it
  must be for the same account: another account is refused, and nothing is
  saved.
- Requests for a passkey or security key are declined, so that Google offers
  another way.
- Only the person who opened the sign-in can see and use it until it is over.
- Offered after the sign-in: fetch the owner-key versions of the account vault
  (`owner_key_versions`) with one more sign-in on Google's Find Hub page.
