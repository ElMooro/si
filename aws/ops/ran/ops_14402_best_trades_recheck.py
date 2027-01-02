"""ops 14402 - best trades 1.0.1 rerun and second look at the page (Khalid, 2026-12-21 22:02 UTC: "Build all three", idea 1).

  0. waits for justhodl-best-trades 1.0.1, runs it once (the day's dated picks stay as first written).
  1. waits for the site to serve best-trades.html, jh-best-trades.js, GO TRADES and data/best-trades.json.
  2. in a real browser (desktop 1440, phone 390): the market banner on top, the list with the S&P 500 first and every trade's
     reasons, bad and good case and sell plan, the record chart in all three views, a past month's list, the methods table; the
     Buy checklist panel's first link and the GO catalog. Screenshots in SHOT blocks.
Changes nothing else.
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_14402_best_trades_recheck"
BASE = "https://justhodl.ai"

with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("0. engine 1.0.1")
    import boto3
    lam, s3 = boto3.client("lambda", region_name="us-east-1"), boto3.client("s3", region_name="us-east-1")
    state = lambda: json.loads(__import__("gzip").decompress(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/best-trades/_state.json")["Body"].read()))  # noqa: E731
    done, t0 = False, time.time()
    while time.time() - t0 < 40 * 60 and not done:
        cfg = lam.get_function(FunctionName="justhodl-best-trades")["Configuration"]
        if cfg["LastModified"][:16] > "2026-12-21T22:58" and cfg.get("LastUpdateStatus") in (None, "Successful"):
            lam.invoke(FunctionName="justhodl-best-trades", InvocationType="Event", Payload=b"{}")
            for _ in range(20):
                time.sleep(6)
                if state().get("version") == "1.0.1":
                    done = True
                    break
            break
        time.sleep(15)
    if not check(done, "engine 1.0.1 ran: %s" % json.dumps(state())[:500]):
        sys.exit(1)

    r.section("1. site serves the page and the engine's document")
    live = False
    want = (ROOT / "jh-best-trades.js").read_text()[-400:]
    for _ in range(80):
        try:
            if 'class="bt-list" data-jh-chrome' in p8040.get("/best-trades.html?x=%d" % time.time()) and want in p8040.get("/jh-best-trades.js?x=%d" % time.time()) \
                    and '"justhodl-best-trades"' in p8040.get("/data/best-trades.json?x=%d" % time.time()) \
                    and 'id: "TRADES"' in p8040.get("/jh-chart-bbgo.js?x=%d" % time.time()):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(15)
    if not check(live, "justhodl.ai serves best-trades.html, its script, GO TRADES and data/best-trades.json"):
        sys.exit(1)

    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            press = page.tap if phone else page.click
            r.section(name + " best-trades.html")
            page.goto("%s/best-trades.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if safe_eval(page, "() => document.body.getAttribute('data-bt-ready')"):
                    break
                page.wait_for_timeout(500)
            page.wait_for_timeout(2000)
            info = safe_eval(page, """() => {
                const q = (s) => document.querySelector(s), qa = (s) => document.querySelectorAll(s), rows = [].slice.call(qa('#bt-list .bt-row'));
                return {ready: document.body.getAttribute('data-bt-ready'), act: (q('.bt-act') || {}).textContent, say: ((q('#bt-banner') || {}).textContent || '').slice(0, 420), reads: qa('.bt-read').length,
                  rows: rows.map(x => x.getAttribute('data-t') + ' ' + (x.querySelector('.bt-rr') || {}).textContent), bars: qa('#bt-list .bt-bar').length, why: qa('#bt-list .bt-why li').length,
                  sell: [].filter.call(qa('#bt-list .bt-sell'), x => /Sell at the month end/.test(x.textContent)).length, note: (q('#bt-list-note') || {}).textContent,
                  verdict: (q('#bt-verdict') || {}).textContent, chart: qa('#bt-chart canvas').length, stats: qa('#bt-stats tbody tr').length, methods: qa('#bt-methods tbody tr').length,
                  next: qa('#bt-next .bt-card').length, past: qa('#bt-past tbody tr').length, months: qa('#bt-month option').length, grid: qa('#bt-grid tbody tr').length,
                  wide: document.documentElement.scrollWidth > window.innerWidth + 4, bg: getComputedStyle(document.body).backgroundColor};
            }""") or {}
            r.log("%s: %s" % (name, json.dumps(info)[:4000]))
            n = len(info.get("rows") or [])
            check(info.get("ready") == "1" and bool(info.get("act")) and info.get("reads", 0) >= 4 and n >= 9 and (info.get("rows") or [""])[0].startswith("SPY ") and info.get("bars") == n
                  and info.get("sell") == n - 1 and info.get("why", 0) >= 2 * n and info.get("chart") == 1 and info.get("stats") == 3 and info.get("methods", 0) >= 12 and info.get("next") == 5
                  and info.get("past", 0) >= 8 and info.get("months", 0) >= 360 and info.get("grid", 0) == 37,
                  "%s: banner, S&P 500 first, %d trades with reasons, cases and sell plans, record, methods, past lists" % (name, n - 1))
            badges = safe_eval(page, "() => document.querySelectorAll('#bt-list .jh-secbadge, #bt-verdict .jh-secbadge').length")
            check(badges == 0, "%s: no section numbers inside the list (%s)" % (name, badges))
            check(not info.get("wide"), "%s: the page fits the screen width" % name)
            for sec in ("top", "s-picks", "s-record", "s-past", "s-methods", "s-next", "s-how"):
                page.evaluate("(s) => { if (s === 'top') window.scrollTo(0, 0); else { const e = document.getElementById(s); if (e) e.scrollIntoView({block:'start'}); } }", sec)
                page.wait_for_timeout(400)
                shots["%s-%s" % (name, sec)] = page.screenshot(type="jpeg", quality=62)
            page.evaluate("() => { const e = document.querySelectorAll('#bt-list .bt-row')[5]; if (e) e.scrollIntoView({block:'start'}); }")
            page.wait_for_timeout(400)
            shots["%s-list-lower" % name] = page.screenshot(type="jpeg", quality=62)
            try:
                for v, sel in (("yoy", "#bt-chart canvas"), ("years", "#bt-chart table tbody tr"), ("lvl", "#bt-chart canvas")):
                    press("button[data-bt-view='%s']" % v, timeout=8000)
                    page.wait_for_timeout(600)
                    k = safe_eval(page, "() => document.querySelectorAll('%s').length" % sel)
                    check((k or 0) >= (31 if v == "years" else 1), "%s: record view %s draws (%s)" % (name, v, k))
                    page.evaluate("() => document.getElementById('s-record').scrollIntoView({block:'start'})")
                    page.wait_for_timeout(200)
                    shots["%s-record-%s" % (name, v)] = page.screenshot(type="jpeg", quality=62)
                page.select_option("#bt-month", "2008-09")
                page.wait_for_timeout(400)
                past = safe_eval(page, "() => document.getElementById('bt-past').textContent") or ""
                check("September 2008" in past and "S&P 500" in past, "%s: a past month opens: %s" % (name, past[:160]))
            except Exception as e:  # noqa: BLE001
                fails.append("%s: page press failed (%s)" % (name, str(e)[:200]))
            r.kv(**{"%s_errors" % name: errs[:6]})
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            if not phone:
                r.section("GO command on chart.html")
                page.goto("%s/chart.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                go = None
                for _ in range(40):
                    go = safe_eval(page, "() => window.jhBbGo && window.jhBbGo.catalog ? window.jhBbGo.catalog().filter(f => /^TR(ADES|REC)$/.test(f.id)).map(f => f.id + ' ' + f.href) : null")
                    if go:
                        break
                    page.wait_for_timeout(1000)
                check(bool(go) and len(go) == 2, "GO lists the best trades commands: %s" % go)
            ctx.close()
        br.close()

    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("best trades live: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("best trades live: banner, list, record, past lists, methods and GO, desktop and phone")
