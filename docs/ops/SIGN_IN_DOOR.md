# The sign-in door of justhodl.ai

Khalid, 2026-12-23: "Yes, add a sign-in". The site is one person's; nobody else opens its pages or the data behind them.

| Piece | Where |
|---|---|
| In front of every page | Worker `justhodl-door` (`cloudflare/workers/justhodl-door`) |
| The same question on the data | `src/door-pass.js` in `justhodl-data-proxy` and `justhodl-ai-proxy` (one file, three copies; a test compares them) |
| Pages' own calls | `/_door/shim.js`, put first in every page by the Worker: calls to the proxies, the bucket and engine addresses go through `/_door/` on justhodl.ai |
| One-time code by e-mail | Lambda `justhodl-door-relay` (needs nothing from the sign-in service) |
| Engines and runner scripts | `import jh_pass` (`aws/shared/jh_pass.py`) |
| Off / watch / on | KV `door:mode`; workflow **Site sign-in door** |

**Locked out?** (1) "E-mail me a code" on the sign-in page. (2) GitHub → Actions → *Site sign-in door* → Run workflow → `off`.

**New work**
- An engine or script that reads justhodl.ai, a proxy or the bucket over the web: `import jh_pass`. Reading S3 with boto3 needs nothing.
- A browser proof: open the page with the cookie from `aws/ops/checks/door_browser.py`; send the pass only to our own addresses.
- A page that calls a new engine address: add its id to `ENGINES` in all three copies of `door-pass.js` (a test finds it), and give the engine the entry point `door_guard.lambda_function` (`aws/shared/door_guard.py`).

**The service secret** (`/justhodl/api-admin/token`) makes the door key, the pass and the bucket value. Changing it means, in one step:
re-run deploy-workers for all three Workers, write the bucket policy's value again, and everyone signs in again.
