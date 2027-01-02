#!/usr/bin/env python3
"""ops 8070 - justhodl-smart-money-heat 1.0.1 rerun, then the smart money heat maps on the live ETF holdings desk in a
real browser. Khalid, 2026-12-16: "From the etf holding desk i want the stock and etf concentration which are hold by
most managers ... Inflows between money market, bonds and stocks ... risk on or risk off ... buying ... selling ...
accumulating ... distributing ... just starting to accumulate. All of the above should be in heatmaps".

  0. waits for the 1.0.1 deploy, runs it once (asynchronous, polled in S3) and reads back the Fed years, risk, boards
  1. the site serves the page and jh-smart-money-heat.js
  2. desktop width: every tab clicked (risk, crowded stocks, crowded funds, buying and selling, every market) and the
     toggles (years flow/yoy, quarter/year, stocks/funds boards); tiles, rows and verdicts counted; no script error
  3. a phone's width
Screenshots kept in the report (SHOT blocks). Writes only what the engine's own run writes.
"""
from pathlib import Path
from datetime import datetime, timezone
import base64
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_8070_smart_money_heat_rerun_and_browser_proof"
BUCKET, FN, KEY = "justhodl-dashboard-live", "justhodl-smart-money-heat", "data/smart-money-heat.json"
PUSHED = datetime(2026, 12, 16, 2, 44, 30, tzinfo=timezone.utc)
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; };
  const n = s => document.querySelectorAll(s).length;
  const vis = id => { const e = document.getElementById(id); return !!(e && !e.hidden && e.offsetParent !== null); };
  const tips = s => [...document.querySelectorAll(s + ' [data-smh-tip]')].map(e => e.getAttribute('data-smh-tip').slice(0, 40));
  return { status: (t('smh-status') || '').slice(0, 400), risk: (t('smh-risk') || '').slice(0, 900), riskTiles: n('#smh-risk .ws-tile'),
    flowRows: n('#smh-flows tbody tr'), flowFirst: [...document.querySelectorAll('#smh-flows tbody tr')].slice(0, 3).map(r => r.innerText.replace(/\\s+/g, ' ').slice(0, 60)),
    yearsHead: [...document.querySelectorAll('#smh-years thead th')].map(e => e.innerText.trim()).slice(0, 4), yearsCols: n('#smh-years thead th'),
    yearsTitle: (document.querySelector('#smh-years thead th') || {}).innerText || '', yearsRows: n('#smh-years tbody tr'),
    quarters: n('#smh-quarters tbody tr'), mmf: (t('smh-mmf') || '').slice(0, 200),
    crowdStocks: tips('#smh-crowd-stocks'), etfOwned: n('#smh-etf-owned [data-smh-tip]'), gridStocks: n('#smh-grid-stocks tbody tr'),
    crowdFunds: tips('#smh-crowd-funds'), gridFunds: n('#smh-grid-funds tbody tr'),
    boards: [...document.querySelectorAll('#smh-boards [data-smh-board]')].map(b => [b.getAttribute('data-smh-board'), b.querySelectorAll('[data-smh-tip]').length, [...b.querySelectorAll('[data-smh-tip]')].slice(0, 3).map(e => e.getAttribute('data-smh-tip').slice(0, 30))]),
    markets: (t('smh-markets') || '').slice(0, 300), marketCells: n('#smh-markets td'),
    views: ['risk', 'stocks', 'funds', 'boards', 'markets'].filter(v => vis('smh-v-' + v)),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, hash: location.hash }; }"""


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
    A = load("ops_6846")
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 8070 - smart money heat maps: engine 1.0.1 rerun and the live desk in a real browser")
        r.section("0. engine rerun")
        ready = False
        while time.time() - T0 < 30 * 60:
            cfg = lam.get_function(FunctionName=FN)["Configuration"]
            at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                r.log("deployed %s" % cfg["LastModified"])
                ready = True
                break
            time.sleep(30)
        doc = None
        if check(ready, "the 1.0.1 deploy landed"):
            start = time.time()
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
            while time.time() - T0 < 45 * 60:
                try:
                    if s3.head_object(Bucket=BUCKET, Key=KEY)["LastModified"].timestamp() > start:
                        doc = json.loads(s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read())
                        break
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(20)
        if check(doc is not None and doc.get("version") == "1.0.1", "engine 1.0.1 wrote %s" % KEY):
            r.kv(seconds=doc["run_seconds"], as_of=doc["as_of"], missing=",".join(doc["missing"]) or "none")
            for x in doc["risk"]:
                r.log("risk %s %s %s: %s of every $100 to stocks vs size %s (%s)" % (x["w"], x["score"], x["verdict"], x.get("stocks_share"), x.get("stocks_size"), x.get("basis")))
            for row in doc["flows_years"]:
                ys = row["years"]
                r.log("z1 %s: %d years %s..%s; last 3: %s" % (row["cls"], len(ys), ys[0]["y"] if ys else None, ys[-1]["y"] if ys else None, json.dumps(ys[-3:])))
            check(any(row["cls"] == "Money market funds" and row["years"] and row["years"][0]["y"] == 1996 for row in doc["flows_years"]),
                  "money market fund flows by year from 1996")
            for k in ("stocks", "etfs"):
                for b, rows in doc["boards"][k].items():
                    r.log("board %s %s %d: %s" % (k, b, len(rows), ", ".join("%s(%s)" % (x["t"], x["score"]) for x in rows[:10])))
            check(all(x.get("size", 0) >= 2e9 for rows in doc["boards"]["stocks"].values() for x in rows), "stock boards hold no company under $2bn")

        r.section("1. the site serves the page")
        page_ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/etf-holdings-desk.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-smart-money-heat\.js[^"]*)"', html)
                js = fetch(BASE + (m.group(1) if m else "/jh-smart-money-heat.js") + ("&" if m and "?" in m.group(1) else "?") + "t=%d" % (time.time() * 1000))
                if 'id="smh-host"' in html and "JHSmartMoneyHeat" in js and "of every $100" in js:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves etf-holdings-desk.html with the heat map section and its script"):
            sys.exit(1)

        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page):
                for _ in range(6):
                    try:
                        return page.evaluate(LOOK)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(800)
                return {}

            def until(page, test, tries=60, step=500):
                x = look(page)
                for _ in range(tries):
                    if test(x):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page)
                return x

            def click(page, sel):
                page.evaluate("(s) => { const e = document.querySelector(s); if (e) { e.scrollIntoView({ block: 'center' }); e.click(); } }", sel)

            def snap(page, name, sel=None, quality=55):
                if sel:
                    page.evaluate("(s) => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); }", sel)
                    page.wait_for_timeout(500)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            r.section("2. desktop width, every tab")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/etf-holdings-desk.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: x.get("riskTiles") and x.get("flowRows"))
            r.log("status: %s" % x.get("status"))
            r.log("risk: %s" % x.get("risk"))
            check(x.get("riskTiles") == 4 and "of every $100" in (x.get("risk") or ""), "risk on / risk off tiles for a day, week, month and 3 months")
            check((x.get("flowRows") or 0) >= 30 and "Stocks" in (x.get("flowFirst") or [""])[0] and "S&P 500" in " ".join(x.get("flowFirst") or []),
                  "flow heat grid: %s rows, stocks first with the S&P 500 funds: %s" % (x.get("flowRows"), x.get("flowFirst")))
            check((x.get("yearsHead") or ["", ""])[1:2] == ["1996"] and (x.get("yearsRows") or 0) >= 3,
                  "Fed fund flow years start 1996: %s ... %s columns, %s rows" % (x.get("yearsHead"), x.get("yearsCols"), x.get("yearsRows")))
            r.log("quarters rows %s; money funds: %s" % (x.get("quarters"), x.get("mmf")))
            snap(page, "1-risk", "#s-heat")
            snap(page, "2-flows", "#smh-flows")
            snap(page, "3-years", "#smh-years")
            click(page, '[data-smh-years="yoy"]')
            y = until(page, lambda y: "year before" in (y.get("yearsTitle") or ""))
            check("year before" in (y.get("yearsTitle") or ""), "year-change view switches: %s" % y.get("yearsTitle"))
            snap(page, "4-years-yoy", "#smh-years")

            click(page, '[data-smh-view="stocks"]')
            y = until(page, lambda y: len(y.get("crowdStocks") or []) > 20)
            check(y.get("views") == ["stocks"] and len(y.get("crowdStocks") or []) >= 30 and (y.get("etfOwned") or 0) > 10,
                  "crowded stocks treemap: %d tiles, first %s; held by ETFs %s tiles; grid %s rows" % (len(y.get("crowdStocks") or []), (y.get("crowdStocks") or [])[:4], y.get("etfOwned"), y.get("gridStocks")))
            snap(page, "5-crowded-stocks", "#smh-v-stocks")
            click(page, '[data-smh-stocks="year"]')
            page.wait_for_timeout(600)
            snap(page, "6-crowded-stocks-year", "#smh-v-stocks")

            click(page, '[data-smh-view="funds"]')
            y = until(page, lambda y: len(y.get("crowdFunds") or []) > 20)
            check(y.get("views") == ["funds"] and len(y.get("crowdFunds") or []) >= 30,
                  "crowded funds treemap: %d tiles, first %s; grid %s rows" % (len(y.get("crowdFunds") or []), (y.get("crowdFunds") or [])[:4], y.get("gridFunds")))
            snap(page, "7-crowded-funds", "#smh-v-funds")

            click(page, '[data-smh-view="boards"]')
            y = until(page, lambda y: len(y.get("boards") or []) == 5)
            r.log("stock boards: %s" % json.dumps(y.get("boards")))
            check(len(y.get("boards") or []) == 5 and sum(b[1] for b in y["boards"]) > 40, "five stock boards: buying, selling, accumulating, distributing, just starting")
            snap(page, "8-boards-stocks", "#smh-v-boards")
            click(page, '[data-smh-board="funds"]')
            page.wait_for_timeout(800)
            y = look(page)
            r.log("fund boards: %s" % json.dumps(y.get("boards")))
            check(sum(b[1] for b in (y.get("boards") or [])) > 40, "five fund boards drawn")
            snap(page, "9-boards-funds", "#smh-v-boards")

            click(page, '[data-smh-view="markets"]')
            y = until(page, lambda y: (y.get("marketCells") or 0) > 20)
            check((y.get("marketCells") or 0) > 20 and "S&P 500" in (y.get("markets") or ""), "every market heat grid: %s cells, %s" % (y.get("marketCells"), (y.get("markets") or "")[:120]))
            snap(page, "10-markets", "#smh-v-markets")

            click(page, '[data-smh-view="stocks"]')
            page.wait_for_timeout(600)
            click(page, '#smh-crowd-stocks [data-smh-link]')
            y = until(page, lambda y: (y.get("hash") or "").startswith("#s="), tries=10)
            check((y.get("hash") or "").startswith("#s="), "a tile opens that stock on the desk: %s" % y.get("hash"))
            check(x.get("wide", 1) <= 0, "nothing off the side (%s px)" % x.get("wide"))
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/etf-holdings-desk.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: y.get("riskTiles"))
            check(y.get("wide", 1) <= 0, "on a phone nothing runs off the side (%s px)" % y.get("wide"))
            snap(page, "11-phone", "#s-heat", quality=50)
            click(page, '[data-smh-view="boards"]')
            page.wait_for_timeout(800)
            snap(page, "12-phone-boards", "#smh-v-boards", quality=50)
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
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
            r.ok("smart money heat maps work on the live site: %s/etf-holdings-desk.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
