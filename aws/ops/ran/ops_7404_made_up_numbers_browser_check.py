#!/usr/bin/env python3
"""ops 7404 - read-only browser check of the made-up-numbers fix (Khalid, 2026-12-11: "Fix the next three", item 3).
Opens the live pages in headless Chrome and checks they show real data and no invented values:
  sentiment.html - search fear index and trending count equal data/google-trends.json; six index rows render
  ofr.html, treasury-auctions.html, archive/macroeconomic-platform.html - no random numbers drawn for values
Math.random is wrapped before any page script runs and every call is counted with its caller line (a chart colour
pick in ofr.html is the one known, harmless use). Screenshots go to the private ops bucket. GET only; writes blocked."""
from pathlib import Path
import json
import subprocess
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report

SITE = "https://justhodl.ai/"
PRIVATE = "justhodl-ops-private-857687956942"
SHOTS = "ops/7404-made-up-numbers"
WRAP = """(()=>{const o=Math.random;window.__jhRand=[];Math.random=function(){const s=(new Error().stack||'').split('\\n')[2]||'';window.__jhRand.push(s.trim().slice(0,160));return o();};})();"""


def main():
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report("ops_7404_made_up_numbers_browser_check") as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1200])
            if not ok:
                fails.append(text)
        r.heading("7404 - made-up numbers: live pages in a browser")
        p = subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright==1.49.1"], capture_output=True, text=True)
        r.log("pip install playwright rc=%s %s" % (p.returncode, (p.stderr or "")[-300:]))
        from playwright.sync_api import sync_playwright
        doc = json.loads(urllib.request.urlopen(urllib.request.Request(SITE + "data/google-trends.json", headers={"User-Agent": "JustHodl-Ops/1.0", "Cache-Control": "no-cache"}), timeout=30).read())
        r.log("data/google-trends.json: version=%s generated=%s fear=%s trending=%s loaded=%s" % (
            doc.get("version"), doc.get("generated_at"), doc.get("market_fear_index"), doc.get("n_daily_trending"), doc.get("n_indices_loaded")))
        with sync_playwright() as pw:
            exe = next((x for x in ("/usr/bin/google-chrome", "/usr/bin/google-chrome-stable") if Path(x).exists()), None)
            if not exe:
                subprocess.run([sys.executable, "-m", "playwright", "install", "chromium"], capture_output=True, timeout=300)
            browser = pw.chromium.launch(executable_path=exe, headless=True)
            for name in ("sentiment.html", "ofr.html", "treasury-auctions.html", "archive/macroeconomic-platform.html"):
                r.section(name)
                ctx = browser.new_context(viewport={"width": 1440, "height": 1000})
                ctx.route("**/*", lambda route: route.abort() if route.request.method not in ("GET", "HEAD", "OPTIONS") else route.continue_())
                ctx.add_init_script(WRAP)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:200]))
                resp = page.goto(SITE + name + "?v=7404", wait_until="domcontentloaded", timeout=60000)
                check(resp is not None and resp.status == 200, "%s loads (HTTP %s)" % (name, resp and resp.status))
                page.wait_for_timeout(12000)
                if name == "sentiment.html":
                    try:
                        page.wait_for_function("()=>{const e=document.querySelector('#fearIdx');return e&&e.textContent.trim()!=='—';}", timeout=30000)
                    except Exception as e:
                        r.log("fear cell did not fill within 30s: %s" % str(e)[:120])
                # only random numbers drawn by the site's own scripts count (not the Cloudflare beacon or chart ids)
                rand = [c for c in page.evaluate("window.__jhRand||[]") if "justhodl.ai" in c]
                if name == "sentiment.html":
                    fear = page.locator("#fearIdx").inner_text().strip()
                    cnt = page.locator("#trendCount").inner_text().strip()
                    rows = page.locator("#indexBody").inner_text()
                    r.log("fear cell=%r trending cell=%r indices text=%r" % (fear, cnt, rows[:400]))
                    want = doc.get("market_fear_index")
                    try:
                        shown = float(fear.split()[0])
                    except (ValueError, IndexError):
                        shown = None
                    check(want is not None and shown is not None and abs(shown - float(want)) < 0.6,
                          "search fear index on the page (%s) matches the Google Trends doc (%s)" % (fear, want))
                    check(cnt.split()[0] == str(doc.get("n_daily_trending")), "trending count on the page (%s) matches the doc (%s)" % (cnt, doc.get("n_daily_trending")))
                    check(all(k in rows.lower() for k in ("crypto", "recession", "employment")), "index rows render")
                    html = page.content()
                    check("ohmu2l54" not in html and "fetchAgent(URLS.trends" not in html, "the page no longer calls google-trends-agent")
                if name in ("ofr.html", "archive/macroeconomic-platform.html"):
                    # the model and signal sections sit in tabs that are hidden until clicked, so read their text content
                    # ofr.html: a later page script retires the whole ML tab with a "Section retired" note (no numbers)
                    ids = ["ml-predictions", "tradingGrid"] if name == "ofr.html" else ["predictionsTable", "signalsTable", "tradingSignals"]
                    texts = page.evaluate("(ids)=>ids.map(i=>{const e=document.getElementById(i);return e?e.textContent:''})", ids)
                    r.log("model sections: %s" % [t.strip()[:160] for t in texts])
                    check(texts and all(("No model feeds this section" in t or "Section retired" in t) for t in texts), "the model/signal sections say plainly that nothing feeds them")
                    if name != "ofr.html":
                        vals = page.evaluate("()=>['vixPrediction1d','sp500Prediction1d','trendPrediction'].map(i=>(document.getElementById(i)||{}).textContent)")
                        check(all(v == "—" for v in vals), "the prediction boxes show no typed-in values (%s)" % vals)
                r.log("Math.random calls: %d %s" % (len(rand), sorted(set(rand))[:6]))
                if name == "ofr.html":
                    r.log("ofr.html random calls (expected: chart colour only): %s" % sorted(set(rand)))
                else:
                    check(not rand, "%s draws no random numbers in its own scripts" % name)
                r.log("page errors: %s" % errs[:5])
                png = page.screenshot(full_page=False)
                key = "%s/%s.png" % (SHOTS, name.replace("/", "_"))
                s3.put_object(Bucket=PRIVATE, Key=key, Body=png, ContentType="image/png", ServerSideEncryption="AES256")
                r.log("screenshot s3://%s/%s (%d bytes)" % (PRIVATE, key, len(png)))
                ctx.close()
            browser.close()
        (r.ok if not fails else r.fail)("clean" if not fails else "%d check(s) failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
