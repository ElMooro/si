# The second address, 00s.co

Khalid, 2026-12-25: "Yes, use 00s.co": the same system on a second address. Not a copy: one set of pages, engines and data.

Worker `justhodl-second-address` (`cloudflare/workers/justhodl-second-address`) hands every request to https://justhodl.ai and
the answer back. It has no key, no pass and no storage. **Never give it one:** that is what makes the sign-in lock
(`SIGN_IN_DOOR.md`) hold on both addresses without a line of its own.

| What | How |
|---|---|
| The domain | GoDaddy keeps the registration; nameservers destiny + rommy.ns.cloudflare.com; zone 00s.co on Cloudflare's Free plan, Always Use HTTPS, TLS 1.2 or newer |
| The way to the Worker | two Workers Routes in the dashboard, `00s.co/*` and `www.00s.co/*`; the repo's key may not write to this zone. The A and CNAME records under them are GoDaddy's old ones: keep them (proxied), a route needs a record |
| A page's own full addresses (`https://justhodl.ai/...`) | `/_two/shim.js`, put first in every page, sends them through 00s.co; links too |
| API and engines that answer pages of justhodl.ai only | `/_two/a/*` and `/_two/e/<id>/*` (list `ENGINES`; find new ones with the action `cors`) |
| Sign-in | the sign-in service knows justhodl.ai only: `auth.js` and `jh-landing.js` come back through `address-return.html` there |
| Search engines | robots.txt refuses, `X-Robots-Tag: noindex`; every page names justhodl.ai as its main address |
| Saved in the browser (sign-in, layout, settings) | each address keeps its own; what is saved to the account is on both |

Workflow **Second address (00s.co)**: `look` (records, zone), `cors`, `check` (every page beside the first address on desktop, the
main ones on a phone, and the lock rehearsed). All read only.

**New work** needs nothing for it. A page that calls a new engine whose own CORS setting names justhodl.ai only: add the engine to `ENGINES`.
**Off:** remove the two routes, or set the domain back to GoDaddy's own nameservers (ns75 and ns76.domaincontrol.com) at GoDaddy.
