#!/usr/bin/env python3
"""ops 8360 - first run and live proof of justhodl-asset-performance 1.0.0 (Khalid, 2026-12-16: "Create an engine that
tracks all the different asset class such as gold, bitcoin, ethereum, sp500, top stocks and etfs performance for the day,
week, month, quarter, half year and year. Make sure you use heatmaps for visuals").

  1. waits for the deploy, reads the new daily schedule, adds it to the bucket copy of config/schedule-manifest.json
     (backed up to the private bucket first; nothing else in it changes)
  2. runs the engine (asynchronous invoke, polled in S3; a second invoke if the first fill of the price bank ran out of
     time) and reads back what it wrote: coverage, symbols left out, leaders and laggards of every window
  3. asset-performance.html in a real browser at desktop and phone width: every section draws, the S&P 500 is the first
     row, black background, nothing off the side, no script error. Screenshots in the report (SHOT blocks).
Writes only what the engine's own run writes, plus the one manifest entry.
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

NAME = "ops_8360_asset_performance_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-asset-performance", "justhodl-asset-performance-daily"
DOC, HIST = "data/asset-performance.json", "data/asset-performance/history.json"
PUSHED = datetime(2026, 12, 16, 6, 7, 0, tzinfo=timezone.utc)   # 1.0.1: no bank-first shim, bank v2, split check
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()

LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; };
  const n = s => document.querySelectorAll(s).length;
  const first = s => { const r = document.querySelector(s + ' tbody tr'); return r ? r.getAttribute('data-s') : null; };
  return { status: (t('ap-status') || '').slice(0, 300), strip: n('#ap-strip .ap-kchip'), stripFirst: (document.querySelector('#ap-strip [data-s]') || {getAttribute: () => null}).getAttribute('data-s'),
    gridRows: n('#ap-grid tbody tr'), gridFirst: first('#ap-grid'), gridHead: [...document.querySelectorAll('#ap-grid thead th')].map(e => e.innerText.trim()).slice(0, 10),
    maps: [...document.querySelectorAll('#ap-maps .ap-mapcard')].map(c => [c.getAttribute('data-g'), c.querySelectorAll('.ap-tile').length]),
    lead: (t('ap-leaders') || '').slice(0, 700), leadRows: n('#ap-leaders .ap-lrow'),
    daysRows: n('#ap-days tbody tr'), daysFirst: first('#ap-days'),
    yearsRows: n('#ap-years tbody tr'), yearsFirst: first('#ap-years'), years1996: /\\b1996\\b/.test(t('ap-years') || ''),
    yoy: (t('ap-yoy') || '').slice(0, 300), yoySvg: n('#ap-yoy svg'), opts: n('#ap-yoy-sel option'),
    bg: getComputedStyle(document.body).backgroundColor, htmlBg: getComputedStyle(document.documentElement).backgroundColor,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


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
                stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                s3.put_object(Bucket=PRIV, Key="backups/asset-performance-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup backups/asset-performance-%s/ in the private bucket)" % (SCHED, stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

        r.section("2. first run")
        logs = boto3.client("logs", region_name="us-east-1")
        doc, start = None, time.time()
        for attempt in (1, 2):
            t1 = time.time()
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
            while time.time() - t1 < 13 * 60:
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
                        r.log("run %d log: %s" % (attempt, msg[:500]))
            except Exception as e:  # noqa: BLE001
                r.log("logs not read: %s" % str(e)[:80])
            if doc:
                break
            r.warn("run %d wrote no document in 13 minutes; running again (the bank keeps what the first run read)" % attempt)
        if not check(bool(doc), "the engine wrote data/asset-performance.json"):
            sys.exit(1)
        c = doc.get("coverage") or {}
        r.log("as of %s, %s of %s symbols read, %s s" % (doc.get("as_of"), c.get("read"), c.get("symbols"), doc.get("elapsed_seconds")))
        r.log("left out: %s" % c.get("left_out"))
        r.log("stale: %s" % c.get("stale"))
        r.log("notes: %s" % json.dumps(c.get("notes"))[:1500])
        check(doc["assets"][0]["s"] == "^GSPC", "the S&P 500 is the first asset")
        check((c.get("read") or 0) >= 0.85 * (c.get("symbols") or 1), "at least 85%% of symbols read (%s of %s)" % (c.get("read"), c.get("symbols")))
        spx = doc["assets"][0]
        r.log("S&P 500: last %s on %s, %s" % (spx.get("last"), spx.get("at"), json.dumps(spx.get("r"))))
        for g in doc["groups"]:
            r.log("group %s: %d assets, up today %s, median %s" % (g["id"], g["n"], (g.get("up") or {}).get("d"), json.dumps(g.get("median"))))
        r.heading("leaders and laggards")
        for k in ("d", "w", "m", "q", "h", "y", "ytd"):
            L = doc["leaders"][k]
            r.log("%s best: %s" % (k, ", ".join("%s %s%%" % (x["s"], x["v"]) for x in L["best"][:6])))
            r.log("%s worst: %s" % (k, ", ".join("%s %s%%" % (x["s"], x["v"]) for x in L["worst"][:6])))
        odd = ["%s %s" % (a["s"], a["r"].get("q")) for a in doc["assets"] if a.get("k") in ("stock", "fund", "index") and a["r"].get("q") is not None and abs(a["r"]["q"]) > 60]
        check(not odd, "no stock, fund or index moved more than 60%% in a quarter (a sign of an unadjusted split): %s" % odd)
        key = {a["s"]: a for a in doc["assets"]}
        for s in ("GCUSD", "SIUSD", "BTCUSD", "ETHUSD", "CLUSD", "TLT", "DX-Y.NYB"):
            a = key.get(s)
            r.log("%s: %s" % (s, json.dumps({"last": a.get("last"), "at": a.get("at"), "r": a.get("r"), "first": a.get("first")}) if a else "missing"))
        try:
            h = json.loads(s3.get_object(Bucket=BUCKET, Key=HIST)["Body"].read())
            starts = {x["s"]: x["from"] for x in h["rows"]}
            by96 = sorted(s for s, f in starts.items() if f <= "1996-01")
            r.log("month-end rows starting by 1996: %d of %d" % (len(by96), len(starts)))
            r.log("later starts: %s" % ", ".join("%s %s" % (s, f) for s, f in sorted(starts.items(), key=lambda kv: kv[1]) if f > "1996-01")[:2500])
            check(len(h["rows"]) >= 0.85 * len(doc["assets"]) and starts.get("^GSPC", "9999") <= "1996-01" and starts.get("GCUSD", "9999") <= "2001-12",
                  "month-end history: %d rows, S&P 500 from %s, gold from %s" % (len(h["rows"]), starts.get("^GSPC"), starts.get("GCUSD")))
        except Exception as e:  # noqa: BLE001
            check(False, "history not read: %s" % str(e)[:100])

        r.section("3. the live page in a real browser")
        page_ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/asset-performance.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-asset-performance\.js[^"]*)"', html)
                js = fetch(BASE + (m.group(1) if m else "/jh-asset-performance.js") + ("&" if m and "?" in m.group(1) else "?") + "t=%d" % (time.time() * 1000))
                if 'id="ap-maps"' in html and "JHAssetPerformance" in js:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves asset-performance.html and its script"):
            sys.exit(1)
        go = fetch(BASE + "/jh-chart-bbgo.js?t=%d" % (time.time() * 1000))
        check('"APMAP"' in go, "Bloomberg GO knows APMAP")
        A = load("ops_6846")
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

            def until(page, test, tries=80, step=500):
                x = look(page)
                for _ in range(tries):
                    if test(x):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page)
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
                page.goto("%s/asset-performance.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                x = until(page, lambda x: x.get("gridRows") and x.get("yoySvg") and x.get("yearsRows"))
                r.log("%s: %s" % (label, json.dumps(x)[:1800]))
                check(x.get("gridFirst") == "^GSPC" and x.get("daysFirst") == "^GSPC" and x.get("yearsFirst") == "^GSPC" and x.get("stripFirst") == "^GSPC",
                      "%s: the S&P 500 is the first row of every table" % label)
                check((x.get("gridRows") or 0) >= 10 and len(x.get("maps") or []) >= 9 and all(n > 0 for _, n in x.get("maps") or [[0, 0]]),
                      "%s: grid %s rows, %d heat maps with tiles: %s" % (label, x.get("gridRows"), len(x.get("maps") or []), x.get("maps")))
                check(x.get("years1996") and (x.get("yoySvg") or 0) >= 1, "%s: years since 1996 and the year-over-year chart" % label)
                check(x.get("bg") in ("rgb(0, 0, 0)", "rgba(0, 0, 0, 0)") and x.get("htmlBg") == "rgb(0, 0, 0)", "%s: black background (%s / %s)" % (label, x.get("bg"), x.get("htmlBg")))
                check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (label, x.get("wide")))
                if label == "desktop":
                    snap(page, "01-desktop-top")
                    snap(page, "02-desktop-maps", "#s-maps")
                    page.evaluate("() => { const b = document.querySelector('#ap-win2 button[data-k=\"y\"]'); if (b) b.click(); }")
                    page.wait_for_timeout(700)
                    snap(page, "03-desktop-maps-year", "#s-maps")
                    snap(page, "04-desktop-leaders", "#s-lead")
                    snap(page, "05-desktop-years", "#s-years")
                    snap(page, "06-desktop-yoy", "#s-yoy")
                else:
                    snap(page, "11-phone-top", quality=50)
                    snap(page, "12-phone-maps", "#s-maps", quality=50)
                    snap(page, "13-phone-grid", "#s-grid", quality=50)
                check(not errs, "%s: no script error%s" % (label, (": " + "; ".join(errs[:3])) if errs else ""))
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
            r.ok("asset performance heat maps live: %s/asset-performance.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
