# Changelog

## 0.1.2

- When a page of Google's hangs, the connection to your page no longer breaks. An
  address you enter meanwhile is no longer lost, and **Skip this step** works.
- If Google's page has not taken a tap or key after about three seconds, your
  page says that it is not responding, until it goes on. Taps and scrolling
  meanwhile are dropped: they were meant for a picture that is gone. After such a
  tap, tap again before you type. Typing without a tap and a screen lock pattern
  you have begun are kept.

## 0.1.1

- The app ends in time, and a newly opened page is served at once, even if the
  page open before has stopped reading, as on a phone that sleeps.
- A page of Google's that is slow to answer no longer ends the sign-in.
- If the browser was signed in to a second account besides the right one, the
  last page says so. It used to name the wrong reason. Such a sign-in is still
  refused, and nothing is saved.
- If Google's page gives no picture, the page says so and what to do.
- Step 3 only reads answers that come from Find Hub's own address. The log says
  when an answer was missing, and no longer warns after a normal sign-in.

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
