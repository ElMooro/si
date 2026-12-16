#!/usr/bin/env python3
"""ops 8641 - rerun and live proof (8640 found tokenized stocks and dollar products on the boards; the engine now keeps
only coins CoinMarketCap lists as coins of their own) of justhodl-crypto-pressure 1.0.0, crypto-pressure.html and the new chart-pro volume
modes (Khalid, 2026-12-16 17:05 UTC: "i just want the volume to be perfect so i can view the wyckoff tape ... add an engine to
spot different crypto buying and selling and to measure that pressure ... which crypto is volume into and flowing out of. Which
is bought most which is sold most").

  1. waits for the deploy of commit 93ce632f; reads the new daily schedule and adds it to the bucket copy of
     config/schedule-manifest.json (backup to the private bucket first; nothing else in it changes).
  2. runs the engine (asynchronous invoke, polled in S3) and reads back what it wrote: coins, first day, the altcoin
     imbalance, the boards, BTC first.
  3. crypto-pressure.html in a real browser at desktop and phone width: every section draws, BTC first, black background,
     nothing off the side, no script error.
  4. chart-pro (the second chart) on BTCUSD and SPY: each volume mode (Vol, RVol, Buy/Sell, Delta/CVD) draws; Bitcoin uses
     the exact taker split, SPY is marked as an estimate; the main chart still has no chart-pro volume panel.
Screenshots go in the report (SHOT blocks). No presigned links or keys are printed.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_8641_crypto_pressure_rerun_and_proof"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-crypto-pressure", "justhodl-crypto-pressure-daily"
DOC = "data/crypto-pressure.json"
PUSHED = datetime(2026, 12, 16, 17, 49, 0, tzinfo=timezone.utc)
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()

LOOK = """() => { const n = s => document.querySelectorAll(s).length;
  const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; };
  const first = (sel) => { const r = document.querySelector(sel); return r ? r.getAttribute('data-s') : null; };
  return { status: (t('cp-status') || '').slice(0, 300), read: (t('cp-read') || '').slice(0, 700), tiles: n('#cp-tiles .cp-tile'),
    imb: n('#cp-imb path'), imbNote: (t('cp-imb-note') || '').slice(0, 300), gridRows: n('#cp-grid tr[data-s]'), gridFirst: first('#cp-grid tr[data-s]'),
    map: n('#cp-map .cp-tm'), benches: n('#cp-boards tr.bench'), boardRows: n('#cp-boards tr'), months: n('#cp-months tr'),
    yearsRows: n('#cp-years tr[data-s]'), yearsFirst: first('#cp-years tr[data-s]'), coin: n('#cp-coin path'), coinRect: n('#cp-coin rect'),
    coinYears: n('#cp-coin-years tr[data-y]'), coinNote: (t('cp-coin-note') || '').slice(0, 200), method: (t('cp-method') || '').length,
    bg: getComputedStyle(document.body).backgroundColor, htmlBg: getComputedStyle(document.documentElement).backgroundColor,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""

VOL_JS = """() => { try { const p = (window.State && State.activeChartPane) || 0, st = window.jhProVol && window.jhProVol.state(p);
  if (!st) return {none: true, vol: !!window.jhProVol}; const pane = document.querySelector('.jhv-pane'); const r = pane ? pane.getBoundingClientRect() : null;
  const b = Array.from(document.querySelectorAll('.jhv-pane button.mdb')).map(x => x.textContent.trim());
  return Object.assign({}, st, {paneH: r ? Math.round(r.height) : 0, buttons: b, tail: undefined}); } catch (e) { return {err: String(e).slice(0, 160)}; } }"""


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
    import boto3
    from ops_report import report
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        lam = boto3.client("lambda", region_name="us-east-1")
        s3 = boto3.client("s3", region_name="us-east-1")
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        r.section("1. deploy and schedule")
        ready = False
        while time.time() - T0 < 30 * 60:
            try:
                cfg = lam.get_function(FunctionName=FN)["Configuration"]
                at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    r.log("deployed %s, %s MB, %s s" % (cfg["LastModified"], cfg.get("MemorySize"), cfg.get("Timeout")))
                    ready = True
                    break
            except lam.exceptions.ResourceNotFoundException:
                pass
            time.sleep(30)
        if not check(ready, "the engine is deployed"):
            sys.exit(1)
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHED)
            check(sch.get("State") == "ENABLED", "schedule %s %s" % (sch.get("ScheduleExpression"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            r.warn("schedule not read: %s" % str(e)[:100])
        try:
            raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
            m = json.loads(raw)
            if SCHED in {x.get("name") for x in m.get("schedules") or []}:
                r.ok("bucket schedule manifest already lists %s" % SCHED)
            else:
                s3.put_object(Bucket=PRIV, Key="backups/crypto-pressure-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup backups/crypto-pressure-%s/ in the private bucket)" % (SCHED, stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

        r.section("2. first run")
        logs = boto3.client("logs", region_name="us-east-1")
        doc = None
        t1 = time.time()
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        while time.time() - t1 < 15 * 60:
            try:
                if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                    doc = json.loads(s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read())
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
            for e in ev[-40:]:
                msg = e["message"].strip()
                if msg.startswith("REPORT") or (msg and not msg.startswith(("START", "END", "INIT_START"))):
                    r.log("log: %s" % msg[:600])
        except Exception as e:  # noqa: BLE001
            r.log("logs not read: %s" % str(e)[:80])
        if not check(bool(doc), "the engine wrote %s" % DOC):
            sys.exit(1)
        coins = doc.get("coins") or []
        r.log("as of %s, first day %s, %d coins, source %s" % (doc.get("as_of"), doc.get("first_day"), len(coins), str(doc.get("source"))[:200]))
        r.log("read: %s" % doc.get("read"))
        r.log("agg: %s" % json.dumps(doc.get("agg"))[:900])
        r.log("notes: %s" % json.dumps(doc.get("notes"))[:900])
        b30 = (doc.get("boards") or {}).get("30d") or {}
        for k in ("bought", "sold", "flow_in", "flow_out"):
            r.log("30d %s: %s" % (k, json.dumps((b30.get(k) or [])[:6])[:500]))
        yrs = doc.get("agg_years") or {}
        for g in ("btc", "eth", "alt"):
            ys = (yrs.get(g) or []) if isinstance(yrs, dict) else []
            r.log("%s years: %s" % (g, json.dumps(ys[:2] + ys[-3:])[:600]))
        syms = [c.get("s") for c in coins]
        odd = [s for s in syms if s in ("RWUSD", "NVDAB", "SOXLB", "SOXSB", "USD1", "PAXG", "XAUT") or (s.endswith("B") and s[:-1] in ("SOXL", "SOXS", "NVDA", "TSLA", "AAPL", "MSTR", "QQQ", "SPY"))]
        check(not odd, "no tokenized stock, gold or dollar product among the coins (%s)" % odd)
        r.log("coins: %s" % " ".join(syms))
        check(len(coins) >= 60, "at least 60 coins (%d)" % len(coins))
        check(bool(coins) and coins[0].get("s") == "BTC", "Bitcoin is the first coin (%s)" % (coins[0].get("s") if coins else None))
        check(str(doc.get("first_day") or "9999") <= "2018-01-01", "history starts by 2017 (%s)" % doc.get("first_day"))
        check(not [c.get("s") for c in coins if c.get("s") in ("USDC", "FDUSD", "TUSD", "DAI", "WBTC")], "no stablecoins or wrapped coins")
        alt = (doc.get("agg") or {}).get("alt") or {}
        check(alt.get("net365") is not None and alt.get("vol30"), "the altcoin imbalance is filled (net 1y %s)" % alt.get("net365"))
        try:
            h = json.loads(s3.get_object(Bucket=BUCKET, Key="data/crypto-pressure/history.json")["Body"].read())
            rows = h.get("rows") or h.get("data") or []
            r.log("history: %d days, cols %s" % (len(rows), h.get("cols")))
            check(len(rows) > 2500, "history has more than 2,500 days (%d)" % len(rows))
            c = json.loads(s3.get_object(Bucket=BUCKET, Key="data/crypto-pressure/c/BTC.json")["Body"].read())
            cr = c.get("rows") or []
            r.log("BTC coin file: %d days, first %s, last %s" % (len(cr), cr[0] if cr else None, cr[-1] if cr else None))
            check(len(cr) > 2500, "Bitcoin's own file reaches back (%d days)" % len(cr))
        except Exception as e:  # noqa: BLE001
            check(False, "history files not read: %s" % str(e)[:160])

        r.section("3. the live page in a real browser")
        page_ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/crypto-pressure.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-crypto-pressure\.js[^"]*)"', html)
                js = fetch(BASE + (m.group(1) if m else "/jh-crypto-pressure.js") + ("&" if m and "?" in m.group(1) else "?") + "t=%d" % (time.time() * 1000))
                vjs = fetch(BASE + "/jh-chart-pro-vol.js?t=%d" % (time.time() * 1000))
                if 'id="cp-imb"' in html and "JHCryptoPressure" in js and "exactBS" in vjs:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves crypto-pressure.html and the new chart-pro volume script"):
            sys.exit(1)
        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page, js=LOOK):
                for _ in range(6):
                    try:
                        return page.evaluate(js)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(800)
                return {}

            def until(page, test, tries=80, step=500, js=LOOK):
                x = look(page, js)
                for _ in range(tries):
                    if test(x):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page, js)
                return x

            def snap(page, name, sel=None, quality=55):
                if sel:
                    page.evaluate("(s) => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); }", sel)
                    page.wait_for_timeout(500)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/crypto-pressure.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                x = until(page, lambda x: x.get("gridRows") and x.get("map") and x.get("coin"))
                r.log("%s: %s" % (label, json.dumps(x)[:2000]))
                check(x.get("gridFirst") == "BTC" and x.get("yearsFirst") == "BTC", "%s: Bitcoin is the first row of the grid and the years" % label)
                check((x.get("tiles") or 0) >= 4 and (x.get("imb") or 0) >= 2 and (x.get("gridRows") or 0) >= 40 and (x.get("map") or 0) >= 40
                      and (x.get("benches") or 0) == 6 and (x.get("months") or 0) >= 20 and (x.get("yearsRows") or 0) >= 20 and (x.get("coin") or 0) >= 2
                      and (x.get("coinYears") or 0) >= 8, "%s: tiles, imbalance, grid, map, 6 boards with BTC, months, years, coin tape all drawn" % label)
                check(x.get("bg") in ("rgb(0, 0, 0)", "rgba(0, 0, 0, 0)") and x.get("htmlBg") in ("rgb(0, 0, 0)", "rgba(0, 0, 0, 0)"), "%s: black background (%s / %s)" % (label, x.get("bg"), x.get("htmlBg")))
                check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (label, x.get("wide")))
                if label == "desktop":
                    snap(page, "01-desktop-top")
                    snap(page, "02-desktop-imbalance", "#s-imb")
                    page.evaluate("() => { const b = document.querySelector('#cp-imb-v [data-k]:last-child'); if (b) b.click(); }")
                    page.wait_for_timeout(500)
                    snap(page, "03-desktop-imbalance-change", "#s-imb")
                    snap(page, "04-desktop-grid", "#s-grid")
                    snap(page, "05-desktop-map", "#s-map")
                    snap(page, "06-desktop-boards", "#s-boards")
                    snap(page, "07-desktop-months", "#s-months")
                    snap(page, "08-desktop-years", "#s-years")
                    page.goto("%s/crypto-pressure.html?nocache=%d#c=SOL" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                    y = until(page, lambda x: x.get("coin") and "SOL" in (x.get("coinNote") or "") + (x.get("status") or ""), tries=40)
                    r.log("desktop #c=SOL: coin paths %s, note %s" % (y.get("coin"), y.get("coinNote")))
                    snap(page, "09-desktop-coin-SOL", "#s-coin")
                else:
                    snap(page, "21-phone-top", quality=50)
                    snap(page, "22-phone-imbalance", "#s-imb", quality=50)
                    snap(page, "23-phone-map", "#s-map", quality=50)
                    snap(page, "24-phone-boards", "#s-boards", quality=50)
                check(not errs, "%s: no script error%s" % (label, (": " + "; ".join(errs[:3])) if errs else ""))
                ctx.close()

            r.section("4. chart-pro volume modes")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
            for sym, crypto in (("BTCUSD", True), ("SPY", False)):
                page.goto("%s/chart-pro.html?s=%s&tf=1D&nocache=%d" % (BASE, sym, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                st = until(page, lambda x: isinstance(x, dict) and x.get("bars") and x.get("cons") and (not crypto or x.get("exact")), tries=120, step=700, js=VOL_JS)
                r.log("%s: %s" % (sym, json.dumps(st)[:900]))
                check(isinstance(st, dict) and st.get("bars") and (st.get("paneH") or 0) >= 80, "%s: the volume panel is there (%s px)" % (sym, st.get("paneH") if isinstance(st, dict) else None))
                check(len((st or {}).get("buttons") or []) >= 4, "%s: four mode buttons (%s)" % (sym, (st or {}).get("buttons")))
                if crypto:
                    check((st or {}).get("exact", 0) > 300, "%s: exact Binance taker days loaded (%s)" % (sym, (st or {}).get("exact")))
                for mode in ("vol", "rvol", "bs", "delta"):
                    page.evaluate("(m) => window.jhProVol.setMode(m)", mode)
                    page.wait_for_timeout(1500)
                    s2 = look(page, VOL_JS)
                    leg = (s2 or {}).get("legend") or ""
                    r.log("%s %s: mode %s parts %s est %s legend %s" % (sym, mode, s2.get("mode"), s2.get("parts"), s2.get("partsEst"), leg[:220]))
                    check(s2.get("mode") == mode, "%s: mode %s set" % (sym, mode))
                    if mode in ("bs", "delta"):
                        check((s2.get("parts") or 0) > 50, "%s %s: buy/sell parts drawn (%s)" % (sym, mode, s2.get("parts")))
                        check(s2.get("partsEst") is (not crypto), "%s %s: %s" % (sym, mode, "estimate marked" if not crypto else "exact taker split used"))
                        check(("est" in leg) if not crypto else ("exact" in leg), "%s %s: legend says where it comes from" % (sym, mode))
                    shots["%02d-chart-pro-%s-%s" % (30 + (0 if crypto else 10) + ("vol", "rvol", "bs", "delta").index(mode), sym, mode)] = page.screenshot(type="jpeg", quality=60)
                page.evaluate("() => window.jhProVol.setMode('vol')")
            check(not errs, "chart-pro: no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(9000)
            n = page.evaluate("() => document.querySelectorAll('.jhv-pane').length")
            check(n == 0, "the main chart has no chart-pro volume panel (%s)" % n)
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
        if not fails:
            r.ok("crypto buy/sell pressure live: %s/crypto-pressure.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
