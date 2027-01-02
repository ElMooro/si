# The sign-in door of justhodl.ai

Khalid, 2026-12-23: "Yes, add a sign-in", then "nothing should show up on the website. You can only see the syetem in the
desktop app". The site is one person's. Once the door is on, a browser gets an empty page from every address, also with the
owner's cookie; the pages open in the Windows app only, after a sign-in.

The app makes a random key on its first start and says it with every request to justhodl.ai (cookie `__Secure-jh_app` for
its pages, header `X-JH-App` for its own reads and our proofs,
`desktop/src/main/door.js`). Signing in inside the app gives it a cookie that carries that key's digest, so the cookie opens
nothing anywhere else. The update feed and the installer stay open, so that a copy that is not updated yet can update.

| Piece | Where |
|---|---|
| In front of every page | Worker `justhodl-door` (`cloudflare/workers/justhodl-door`) |
| The same question on the data | `src/door-pass.js` in `justhodl-data-proxy` and `justhodl-ai-proxy` (one file, three copies; a test compares them) |
| Pages' own calls | `/_door/shim.js`, put first in every page by the Worker: calls to the proxies, the bucket and engine addresses go through `/_door/` on justhodl.ai |
| One-time code by e-mail | Lambda `justhodl-door-relay` (needs nothing from the sign-in service) |
| Engines and runner scripts | `import jh_pass` (`aws/shared/jh_pass.py`) |
| Engines with an address of their own | `aws/shared/door_guard.py` in front of the engine (`"handler": "door_guard.<module>"`) |
| Off / watch / on | KV `door:mode` for the site, SSM `/justhodl/door/mode` for the engines; workflow **Site sign-in door** sets both |

**Locked out?** (1) "E-mail me a code" on the sign-in page, in the app. (2) GitHub → Actions → *Site sign-in door* → Run workflow → `off`.

**Did a stranger get anything all the same?** Workflow *Stranger watch*, `STRANGER_WATCH.md`.

**A second address:** 00s.co hands everything to justhodl.ai and holds no key, so this lock covers it too (`SECOND_ADDRESS.md`).

**New work**
- An engine or script that reads justhodl.ai, a proxy or the bucket over the web: `import jh_pass`. Reading S3 with boto3 needs nothing.
- A browser proof: `aws/ops/checks/door_browser.py`: its cookie in the context and its `headers_for(url)` on each request (the app key and,
  for our own addresses only, the pass).
- A page that calls a new engine address: add its id to `ENGINES` in all three copies of `door-pass.js` (a test finds it), and give the engine the entry point `door_guard.lambda_function` (`aws/shared/door_guard.py`).

**The service secret** (`/justhodl/api-admin/token`) makes the door key, the pass and the bucket value. It is changed with
`aws/ops/checks/service_secret.py`, one step at a time, and nobody signs in again (Khalid, 2026-12-25: "Yes, replace the pass"):

| Step | What | Then |
|---|---|---|
| `add` | a new secret beside the first (`/justhodl/api-admin/token-2`); the bucket answers both words | run deploy-workers with `all-three`: they accept both and count every use of the second (KV `door:second:*`) |
| name his devices | KV `door:carry:<mark>` for each of his own installed apps (the marks are in the counts; a computer his phone allowed needs none) | only these get their cookie signed again; nobody else's old cookie outlives the change |
| `swap` | the two change places; every engine that holds the secret starts again (or gets it in its setting) | deploy-workers for all three again |
| look | `uses()`: nobody comes with the second one any more, his phone has a new cookie | |
| `drop` | the second is gone, the bucket answers one word | deploy-workers for all three again, then prove that the old one opens nothing |

The way back is `swap` again (before `drop`), or `earlier()` put back as the second and `swap` (after it). A deploy at any moment is safe: it reads both.
Do not raise `door:epoch` for this.

**On since 2026-12-25 19:29 UTC** (Khalid: "Yes, switch it on"). `UNREAD` in `door_guard.py` and `DEFAULT_MODE` in the three `door-pass.js` say
"on" as well (a test keeps them together), so a store that cannot be read stays shut. `off` in the workflow still opens everything.
What anybody outside gets: workflow **Stranger account test** with `outside` (no account is made; the result is encrypted).

## No sign-in in the Windows app (Khalid, 2026-12-25)

"The desktop app shouldnt have no sign in bcs you are just complicating stuff." Google also refuses sign-ins inside an app window.

Each installed app has a random key of its own. The installer is a public download, so a key alone is nothing: it counts once the
owner's phone app, already signed in, has allowed that one computer.

| Step | Who | What |
|---|---|---|
| 1 | Windows app, at start | `POST /_door/link/open`: not allowed yet, so a small window shows a six-digit number |
| 2 | phone app | shows the same number with **Allow** (same network), or Account > Allow your computer to type it |
| 3 | Windows app | asks again: gets the door's cookie and, for its pages, an ordinary sign-in (`/owner-session` in the data proxy, asked for by the door alone), kept where the site keeps one |

After that nothing is asked again. No phone at hand: "E-mail me a code" in the same window. **Sign out everywhere** (the Site sign-in
door workflow) forgets every allowed computer. A computer allowed by a build's own test is forgotten after 25 minutes. Code: `justhodl-door/src/link.js`, `justhodl-data-proxy/src/owner-session.js`,
`desktop/src/main/link.js`, `mobile/ui/src/computer.jsx`. Every Windows build proves it on the live site (`desktop/e2e/link.e2e.mjs`):
a fresh copy gets no owner's data, an allowed one opens Sharadar, the next copy is still shut out. In a page, "are we in the app
with no sign-in" is `window.jhDesktop && typeof window.jhDesktop.link === "function"`; ask for the owner with `jhDesktop.link()`.

## 2026-12-25, first use on his own laptop

His tap was counted at once, but his computer kept hearing the store's old "no" for up to a minute, and in that minute Sharadar
opened Google's page: the service worker had kept an old copy of `/auth.js?v=20260909` (an address that does not name its content),
from before the app lost its sign-in. Repaired:
- the answer is also left in the data centre's own cache, so the computer hears it within seconds (`link.js` `quick`); both screens
  say Connected (`/_door/link/connected`);
- the service worker asks first for every script whose address does not name its content, and a new app version starts with no kept copies;
- the Windows app opens no sign-in page at all (`links.js`, kind `auth` answers `link`), and a page inside the chart's window knows the app too;
- a page that lost its sign-in on an allowed computer gets a new one by itself.

A browser's preflight (OPTIONS) can't say who asks, so it passes the door; no route of a Worker may answer one with content or fetch anything for it (`tests/worker-preflight.test.js`, 2026-12-26).
