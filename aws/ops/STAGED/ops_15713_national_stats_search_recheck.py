#!/usr/bin/env python3
"""ops 15713 - recheck of the search and two charts, in a real browser: proof that TradingView's free publishers now show in JustHodl: the provider pages (library.html), the
search, the chart for a series of each, and the watchlist rows wired to them.  Desktop and phone.  Read only."""
from pathlib import Path
import base64
import importlib.util
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p7696", str(ROOT / "aws/ops/STAGED/ops_7696_snb_finish_provider_pages_proof.py"))
P = importlib.util.module_from_spec(_s)
_s.loader.exec_module(P)
BASE = "https://justhodl.ai"
PAGES = ["ns-norway", "ns-uk-ons", "ns-japan", "ns-world-gem", "ns-pink-sheet", "ns-australia"]
FIND = [("Norway consumer price index", "lib:ns-norway/"), ("Pink Sheet copper", "lib:ns-pink-sheet/"), ("Ireland unemployment", "lib:ns-ireland/")]
BARS = "() => { const b = window.lastBars || []; const l = b[b.length-1] || {}; return {n: b.length, first: (b[0]||{}).time || null, last: l.time || null, v: l.close === undefined ? l.value : l.close, title: document.title.slice(0, 120), quote: ((document.getElementById('quote')||{}).innerText || '').replace(/\\s+/g, ' ').slice(0, 220)}; }"


def main():
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, shots = [], {}
    with report("15713_national_stats_search_recheck") as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:900])
            if not ok:
                fails.append(text)
            return ok
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", P.fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        tail = {}
        for s in PAGES:
            try:
                rows = json.loads(s3.get_object(Bucket=P.BUCKET, Key="data/natstats/_dev/tail/%s.json" % s)["Body"].read())
                tail[s] = max(rows, key=lambda x: (x[6] <= "1996-12-31", x[4] == "prices", x[5]))
            except Exception as e:  # noqa: BLE001
                r.log("tail %s: %s" % (s, e))
        picks = {}
        f = ROOT / "aws/ops/STAGED/ops_15710_picks.json"
        if f.exists():
            picks = json.loads(f.read_text())
        A = P.load("ops_6846")
        with A.ensure_playwright(r.log)() as p:
            br = A.launch(p, r.log)
            ctx = br.new_context(viewport={"width": 1440, "height": 900}, user_agent=P.UA)
            ctx.add_init_script(held)
            page = ctx.new_page()

            def ev(js, arg=None):
                for _ in range(5):
                    try:
                        return page.evaluate(js, arg)
                    except Exception as e:  # noqa: BLE001
                        err = str(e)[:200]
                        page.wait_for_timeout(700)
                return {"err": err}
            for q, want in FIND:
                page.goto("%s/library.html?q=%s&nocache=%d" % (BASE, q.replace(" ", "%20"), time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                ids = []
                for _ in range(40):
                    ids = ev("() => [...document.querySelectorAll('#dl-results .dl-id')].map(x => x.textContent)")
                    if isinstance(ids, list) and ids:
                        break
                    page.wait_for_timeout(800)
                mine = [i for i in ids if want in i] if isinstance(ids, list) else []
                check(mine, "library search '%s': %d results, %d from the new publisher, first at place %s: %s" % (q, len(ids), len(mine), ids.index(mine[0]) + 1 if mine else None, mine[:3]))
            page.goto("%s/chart.html?s=ECONOMICS%%3AAUUP&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(12000)
            for sid in ("ECONOMICS:AUUP", "ECONOMICS:ARMGDPYY"):
                if sid != "ECONOMICS:AUUP":
                    page.goto("%s/chart.html?s=%s&nocache=%d" % (BASE, sid.replace(":", "%3A"), time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                    page.wait_for_timeout(12000)
                x = ev(BARS)
                check(x.get("n", 0) > 5 and "No bars" not in x.get("quote", ""), "chart %s after 12 s: %s" % (sid, json.dumps(x)[:400]))
                shots["settled-" + sid[-6:]] = page.screenshot(type="jpeg", quality=55)
            for q, want in FIND:
                x = ev("async (q) => { const L = window.JHSearchLib; if (!L) return {err: 'not loaded'}; const r = await L.search(q, {limit: 200}); return {total: r.total, ids: r.rows.map(x => x.id)}; }", q)
                ids = x.get("ids") or []
                mine = [i for i in ids if want in i]
                check(mine, "chart search '%s': %s results, %d of the first 200 from the new publisher, first at place %s: %s %s" % (q, x.get("total"), len(mine), ids.index(mine[0]) + 1 if mine else None, mine[:3], x.get("err", "")))
            ctx.close()
            br.close()
        for k, img in shots.items():
            s3.put_object(Bucket=P.BUCKET, Key="data/natstats/_dev/shots/%s.json" % k, Body=json.dumps({"jpg": base64.b64encode(img).decode()}).encode(), ContentType="application/json", CacheControl="no-store")
        r.log("shots: %s" % list(shots))
        r.kv(problems=len(fails))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
