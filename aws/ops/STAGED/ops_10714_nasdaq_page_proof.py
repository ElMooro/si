"""ops 10714 (watchlist task, read only): browser proof that nasdaq-datalink.html loads from the daily saved copy
(data/nasdaq-datalink.json) after the agent's public URL went to AWS_IAM in ops 10713."""
from pathlib import Path
import importlib.util
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => ({ status: (document.getElementById('sb') || {}).innerText || null,
  cats: document.querySelectorAll('#out h2.cat').length, cards: document.querySelectorAll('#out article.cd').length,
  out: ((document.getElementById('out') || {}).innerText || '').slice(0, 300) })"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    from ops_report import report
    A = load("ops_6846")
    with report("ops_10714_nasdaq_page_proof") as r:
        html = fetch(BASE + "/nasdaq-datalink.html?nocache=%d" % (time.time() * 1000))
        reads = '"/data/nasdaq-datalink.json"' in html
        old = "lambda-url" in html
        r.log("served page reads the saved copy: %s; still names the old address: %s" % (reads, old))
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs, reqs = [], []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            page.on("requestfailed", lambda q: reqs.append(q.url[:120]))
            page.on("response", lambda resp: reqs.append("%s %s" % (resp.status, resp.url[:120])) if "nasdaq" in resp.url and "html" not in resp.url else None)
            page.goto(BASE + "/nasdaq-datalink.html?nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = {}
            for _ in range(60):
                x = page.evaluate(LOOK)
                if x.get("cards") or "Unavailable" == (x.get("status") or "").strip():
                    break
                page.wait_for_timeout(500)
            r.log("page: status=%r sections=%s cards=%s" % (x.get("status"), x.get("cats"), x.get("cards")))
            r.log("nasdaq requests: %s" % reqs[:6])
            r.log("script errors: %s" % (errs[:4] or "none"))
            browser.close()
        good = reads and not old and (x.get("cards") or 0) >= 20
        (r.ok if good else r.fail)("NASDAQ Data Link page loads from the saved copy" if good else "page did not load as expected")


if __name__ == "__main__":
    main()
