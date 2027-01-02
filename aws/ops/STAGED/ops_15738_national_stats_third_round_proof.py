#!/usr/bin/env python3
"""ops 15738 - live proof in a real browser that TradingView's free publishers now show in JustHodl: the provider pages (library.html), the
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
PAGES = ["ns-ukraine", "ns-mongolia"]
FIND = [("Ukraine core consumer prices", "lib:ns-ukraine/"), ("Mongolia industrial output", "lib:ns-mongolia/")]
BARS = "() => { const b = window.lastBars || []; const l = b[b.length-1] || {}; return {n: b.length, first: (b[0]||{}).time || null, last: l.time || null, v: l.close === undefined ? l.value : l.close, title: document.title.slice(0, 120), quote: ((document.getElementById('quote')||{}).innerText || '').replace(/\\s+/g, ' ').slice(0, 220)}; }"


def main():
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, shots = [], {}
    with report("15738_national_stats_third_round_proof") as r:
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
        for n in ("ops_15723_ukraine_picks.json", "ops_15739_picks.json", "ops_15738_picks.json"):                 # third use: the last two rows, and two again
            picks.update({k: v for k, v in json.loads((ROOT / "aws/ops/STAGED" / n).read_text()).items() if k[10:] in ("UACIR", "MNMPRYY", "BRCOP", "DEBBS")})
        A = P.load("ops_6846")
        with A.ensure_playwright(r.log)() as p:
            br = A.launch(p, r.log)
            for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone", 390, 844, True)):
                ctx = br.new_context(viewport={"width": vw, "height": vh}, user_agent=P.UA, **({"is_mobile": True, "has_touch": True, "device_scale_factor": 2} if phone else {}))
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:160]))

                def ev(js, arg=None):
                    for _ in range(5):
                        try:
                            return page.evaluate(js, arg)
                        except Exception:  # noqa: BLE001
                            page.wait_for_timeout(700)
                    return {}

                def until(js, cond, secs):
                    x = ev(js) or {}
                    t = time.time()
                    while not cond(x) and time.time() - t < secs:
                        page.wait_for_timeout(700)
                        x = ev(js) or {}
                    return x
                for s in (PAGES[:2] if phone else PAGES):
                    page.goto("%s/library.html?p=%s&nocache=%d" % (BASE, s, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                    x = until(P.LOOK, lambda x: x.get("rows"), 60)
                    if check(x.get("rows", 0) > 0 and x.get("chart", 0) > 0 and not x.get("nan") and x.get("wide", 9) <= 0, "%s library %s: %s rows, %s chart links, %s categories, %s px off the side; %s" % (name, s, x.get("rows"), x.get("chart"), x.get("cats"), x.get("wide"), x.get("ids", [])[:2])):
                        page.click('#dl-list [data-view="0"]')
                        y = until(P.LOOK, lambda y: y.get("svg"), 45)
                        check(y.get("svg"), "%s library %s: View draws %s, years %s" % (name, s, x.get("firstId"), y.get("years")))
                    if s == "ns-ukraine":
                        shots["round3-" + name + "-library"] = page.screenshot(type="jpeg", quality=55)
                if not phone:
                    for q, want in FIND:
                        page.goto("%s/library.html?q=%s&nocache=%d" % (BASE, q.replace(" ", "%20"), time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                        if not until("() => ({v: (document.getElementById('dl-q')||{}).value, n: !!document.getElementById('dl-q')})", lambda x: x.get("n"), 40).get("v"):
                            page.fill("#dl-q", q)
                        x = until(P.LOOK, lambda x: x.get("results"), 60)
                        ids = ev("() => [...document.querySelectorAll('#dl-results .dl-id')].map(x => x.textContent)") or []
                        check(any(want in i for i in ids), "search '%s': %s results, first %s" % (q, x.get("results"), [i for i in ids if want in i][:2] or ids[:4]))
                want = [("lib:%s/%s" % (s, t[0]), t[1], t[7][-1]) for s, t in tail.items()][:2 if phone else 9]
                want += [(k, v["name"], None) for k, v in list(picks.items())[:2 if phone else 80]]
                for sid, nm, last in want:
                    page.goto("%s/chart.html?s=%s&nocache=%d" % (BASE, sid.replace("/", "%2F"), time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                    until(BARS, lambda x: x.get("n", 0) > 5, 60)
                    page.wait_for_timeout(2500)                                # the line under the chart is written last
                    x = ev(BARS) or {}
                    ok = x.get("n", 0) > 5 and (last is None or abs(float(x.get("v") or 0) - last[1]) <= abs(last[1]) * 1e-3 + 1e-6)
                    check(ok, "%s chart %s (%s): %s points from %s to %s, last %s%s | %s" % (name, sid, nm[:70], x.get("n"), x.get("first"), x.get("last"), x.get("v"), "" if last is None else ", publisher says %s on %s" % (last[1], last[0]), x.get("quote")))
                    if len(shots) < 6:
                        page.wait_for_timeout(1500)
                        shots["round3-%s-chart-%s" % (name, re.sub(r"\W+", "-", sid)[-24:])] = page.screenshot(type="jpeg", quality=55)
                check(not errs, "%s: no script error %s" % (name, errs[:3]))
                ctx.close()
            br.close()
        for k, img in shots.items():
            s3.put_object(Bucket=P.BUCKET, Key="data/natstats/_dev/shots/%s.json" % k, Body=json.dumps({"jpg": base64.b64encode(img).decode()}).encode(), ContentType="application/json", CacheControl="no-store")
        r.log("shots: %s" % list(shots))
        r.kv(problems=len(fails))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
