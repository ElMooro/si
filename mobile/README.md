# JustHodl on the phone

Two parts, built and tested in GitHub Actions (`.github/workflows/build-mobile.yml`):

- `ui/` the screens (Preact, lightweight-charts), one bundle served inside the app from an address that does not exist on the web.
- `android/` the shell: plain Android without any library. It fetches data (`Reads`), keeps secrets in the phone's key store
  (`Keys`), shares, saves pictures, opens pages of the site (`Site`), checks price alerts and feed messages while the app is
  closed (`Watch`) and brings newer versions (`Update`).

The chart feed is the engine `aws/lambdas/justhodl-community`. Members reach that engine only.

## Who sees what
| | owner | member | nobody signed in |
|---|---|---|---|
| Today, Chart with all symbols, 13 tools, pages of the site | yes | no | no |
| Feed: charts, views, surveys, thumbs up, chat | yes | yes | no |
| Feed's own charts (`cf_open.py`: official and open sources) | yes | yes | no |
| Pictures of prices licensed for his own use | his own only | never | no |
| Joining, reports, putting people out (hidden while `JOIN` is off) | yes | no | no |

JustHodl is for his personal use (Khalid, 2026-12-24), so joining is `closed` and the app offers no new accounts (`JOIN` in
`ui/src/lib/auth.js`). Everything for other people is built, tested and switched off. No key of any provider or engine is in the app.

## Working on it
```
cd mobile && npm ci
node scripts/build.mjs            # screens into dist/
node --test test/lib.test.mjs     # sums, formats, signals
node scripts/dev.mjs              # the screens in a browser, with a pretend phone, on :8866
```
`Phone app check` presses every button of the screens for the owner, a new member and a stranger. `Build Mobile App` makes the
signed file, runs it on an Android 15 phone (`test/phone.mjs`) and, on main, publishes both parts. Test pictures show the
owner's system, so they leave the runner encrypted (`test/seal.sh`).

## New versions
A push to main that touches `mobile/` publishes. Screens reach installed phones at the next start (signed, checked on the phone);
a new shell is offered under You. The signing key is in the repository's secrets (`ANDROID_KEYSTORE_*`): without that key no
phone takes an update, so it must never be lost or replaced.

## Stores
The file installs directly on Android. Google Play (an account, a one-time fee, its terms) and an iPhone version (Apple's
developer programme, a yearly fee) are the owner's decisions; the notes for a listing are in `store/`.
