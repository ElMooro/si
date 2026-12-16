#!/usr/bin/env python3
"""ops 8741 - first run and live proof of the chart's top market band (Khalid, 2026-12-16 18:02 + 18:03 UTC).

  1. waits for the deploy of justhodl-top-band 1.0.0; checks its daily schedule; adds the engine to the 5-minute session
     lane in the bucket copy of config/fanout-manifest.json that justhodl-scheduler reads (backup to the private bucket
     first; nothing else changes) and its schedule to the bucket copy of config/schedule-manifest.json.
  2. runs the engine (asynchronous invoke, polled in S3), reads back data/top-band.json: every item, what flashes,
     which quotes answered; then waits for the lane's own next run to rewrite it (market hours only).
  3. chart.html in a real browser at desktop and phone width: the band is above the chart, S&P 500 first, it moves,
     flashing items pulse, hover pauses, a click opens the symbol on the chart, no script error. Screenshots (SHOT).
Prints no key or link with a key.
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

NAME = "ops_8741_top_band_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-top-band", "justhodl-top-band-daily"
DOC = "data/top-band.json"
PUSHED = datetime(2026, 12, 16, 18, 25, 0, tzinfo=timezone.utc)
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()

LOOK = """() => { const b = document.getElementById('jh-topband');
  if (!b) return { band: false };
  const r = b.getBoundingClientRect(), st = document.getElementById('stage'), sr = st ? st.getBoundingClientRect() : null;
  const items = [...b.querySelectorAll('.tbrow:first-child .tbi')];
  const tr = b.querySelector('.tbtrack');
  return { band: true, hidden: b.hidden, h: Math.round(r.height), top: Math.round(r.top), stageTop: sr ? Math.round(sr.top) : null,
    above: sr ? r.bottom <= sr.top + 1 : null, n: items.length, first: items[0] ? items[0].innerText.replace(/\\s+/g, ' ') : null,
    ids: items.map(e => e.getAttribute('data-id')).slice(0, 80), flash: b.querySelectorAll('.tbrow:first-child .tbf').length,
    up: b.querySelectorAll('.tbrow:first-child .tbf-up').length, down: b.querySelectorAll('.tbrow:first-child .tbf-down').length,
    x: tr ? getComputedStyle(tr).transform : null, anim: tr && tr.getAnimations ? tr.getAnimations().map(a => a.playState).join(',') : null,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    gen: b.getAttribute('data-generated') }; }"""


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
        r.section("1. deploy, schedule, the 5-minute lane")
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
                s3.put_object(Bucket=PRIV, Key="backups/top-band-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup backups/top-band-%s/)" % (SCHED, stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])
        try:
            raw = s3.get_object(Bucket=BUCKET, Key="config/fanout-manifest.json")["Body"].read()
            m = json.loads(raw)
            ticks = m.get("ticks") or {}
            if FN in (ticks.get("session-5min") or []):
                r.ok("bucket fanout manifest already has %s in session-5min" % FN)
            else:
                s3.put_object(Bucket=PRIV, Key="backups/top-band-%s/fanout-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/fanout-manifest.json").read_text())
                ticks["session-5min"] = sorted(set((ticks.get("session-5min") or []) + [FN]))
                if isinstance(m.get("assignment"), dict):
                    m["assignment"][FN] = repo["assignment"][FN]
                lane = m.get("intraday_lane_2026_10_21")
                if isinstance(lane, dict):
                    lane["members"] = sorted(set((lane.get("members") or []) + [FN]))
                    lane["added_2026_12_16"] = repo["intraday_lane_2026_10_21"]["added_2026_12_16"]
                s3.put_object(Bucket=BUCKET, Key="config/fanout-manifest.json", Body=json.dumps(m, indent=1).encode(), ContentType="application/json")
                r.ok("bucket fanout manifest: %s added to session-5min (backup backups/top-band-%s/)" % (FN, stamp))
            back = json.loads(s3.get_object(Bucket=BUCKET, Key="config/fanout-manifest.json")["Body"].read())
            check(FN in back["ticks"]["session-5min"], "the scheduler's fanout manifest runs the band every 5 minutes in market hours (%d members)"
                  % len(back["ticks"]["session-5min"]))
        except Exception as e:  # noqa: BLE001
            check(False, "fanout manifest not updated: %s" % str(e)[:160])

        r.section("2. first run")
        logs = boto3.client("logs", region_name="us-east-1")
        doc = None
        for attempt in (1, 2):
            t1 = time.time()
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
            while time.time() - t1 < 5 * 60:
                try:
                    if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                        doc = json.loads(s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read())
                        break
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(10)
            time.sleep(5)
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
                for e in ev[-40:]:
                    msg = re.sub(r"apikey=[^&\s\"']+", "apikey=***", e["message"].strip())
                    if msg.startswith("REPORT") or (msg and not msg.startswith(("START", "END", "INIT_START"))):
                        r.log("run %d log: %s" % (attempt, msg[:500]))
            except Exception as e:  # noqa: BLE001
                r.log("logs not read: %s" % str(e)[:80])
            if doc:
                break
        if not check(bool(doc), "the engine wrote %s" % DOC):
            sys.exit(1)
        items = doc["items"]
        r.log("generated %s, %d items, %s s, quotes %s" % (doc.get("generated_at"), len(items), doc.get("elapsed_seconds"), json.dumps(doc.get("quotes"))))
        for x in items:
            r.log("%-14s %-34s %-26s %-30s %-5s flash %-5s as of %s | %s" % (x["id"][:14], x["label"][:34], str(x["val"])[:26], str(x.get("chg_txt"))[:30],
                                                                         x.get("dir"), x.get("flash"), x.get("as_of"), (x.get("tip") or "")[:220]))
        ids = [x["id"] for x in items]
        check(ids and ids[0] == "spx", "S&P 500 first")
        want = ["hsi", "n225", "ftse", "cac", "ibex", "aex", "em", "frontier", "bkx", "dxy", "us02y", "us10y", "us30y", "bill4w", "sofr",
                "btpbund", "hy_ytw", "fedbs", "fedbuy", "fedytd", "fedpace", "auction", "fails_deliver", "fails_receive"]
        miss = [k for k in want if k not in ids]
        check(not miss, "every asked-for line is in the band (missing: %s)" % miss)
        check(sum(1 for k in ids if k.startswith("stock_")) >= 4 and sum(1 for k in ids if k.startswith("etf_")) >= 4,
              "top stock and ETF gainers and losers")
        check(sum(1 for k in ids if k.startswith("flow_")) >= 4, "biggest ETF inflows and outflows")
        check(len((doc.get("quotes") or {}).get("missing") or []) <= 4, "live quotes answered (missing %s)" % (doc.get("quotes") or {}).get("missing"))
        r.log("flashing now: %s" % doc.get("flashing"))
        gen0 = doc.get("generated_at")
        ny = datetime.now(timezone.utc)
        from zoneinfo import ZoneInfo
        nyt = ny.astimezone(ZoneInfo("America/New_York"))
        if nyt.weekday() < 5 and 9 <= nyt.hour < 16 and nyt.minute < 45:
            t2 = time.time()
            lane_ok = False
            while time.time() - t2 < 11 * 60:
                time.sleep(30)
                try:
                    d2 = json.loads(s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read())
                    if d2.get("generated_at") != gen0:
                        lane_ok = True
                        r.log("the lane rewrote it at %s (%d items, flashing %s)" % (d2.get("generated_at"), d2.get("n"), d2.get("flashing")))
                        break
                except Exception:  # noqa: BLE001
                    pass
            check(lane_ok, "the 5-minute lane runs the engine on its own")
        else:
            r.log("outside New York market hours: the lane check is left for the next session")

        r.section("3. chart.html in a real browser")
        page_ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/chart.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-chart-topband\.js[^"]*)"', html)
                js = fetch(BASE + (m.group(1) if m else "/jh-chart-topband.js") + ("&" if m and "?" in m.group(1) else "?") + "t=%d" % (time.time() * 1000))
                if m and "JHTopBand" in js:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves chart.html with the band script"):
            sys.exit(1)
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

            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                x = look(page)
                for _ in range(60):
                    if x.get("band") and not x.get("hidden") and x.get("n"):
                        break
                    page.wait_for_timeout(500)
                    x = look(page)
                page.wait_for_timeout(2500)
                x = look(page)
                r.log("%s: %s" % (label, json.dumps(x)[:2500]))
                check(x.get("band") and not x.get("hidden") and (x.get("n") or 0) >= 30, "%s: the band shows %s items" % (label, x.get("n")))
                check((x.get("first") or "").startswith("S&P 500"), "%s: S&P 500 first (%s)" % (label, x.get("first")))
                check(x.get("above") is True and 16 <= (x.get("h") or 0) <= 30, "%s: the band sits right above the chart (%s px tall)" % (label, x.get("h")))
                check("running" in (x.get("anim") or ""), "%s: the band moves (%s)" % (label, x.get("anim")))
                check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (label, x.get("wide")))
                if label == "desktop":
                    shots["01-desktop-chart"] = page.screenshot(type="jpeg", quality=60)
                    b = page.query_selector("#jh-topband")
                    if b:
                        bb = b.bounding_box()
                        shots["02-desktop-band"] = page.screenshot(type="png", clip={"x": 0, "y": max(0, bb["y"] - 4), "width": 1440, "height": bb["height"] + 8})
                    page.hover("#jh-topband")
                    page.wait_for_timeout(600)
                    a1 = page.evaluate("() => document.querySelector('#jh-topband .tbtrack').getAnimations().map(a => a.playState).join(',')")
                    check("paused" in a1, "desktop: hover pauses the band (%s)" % a1)
                    page.evaluate("() => { const t = document.querySelector('#jh-topband .tbtrack'); t.getAnimations().forEach(a => { a.currentTime = 0; }); }")
                    page.wait_for_timeout(300)
                    shots["03-desktop-band-start"] = page.screenshot(type="png", clip={"x": 0, "y": max(0, bb["y"] - 4), "width": 1440, "height": bb["height"] + 8}) if b else b""
                    got = page.evaluate("""() => { const e = document.querySelector('#jh-topband .tbrow:first-child .tbi[data-id="bkx"]');
                        if (!e) return null; e.click(); return e.getAttribute('data-sym'); }""")
                    page.wait_for_timeout(4000)
                    after = page.evaluate("() => (document.title || '') + ' | ' + location.href")
                    r.log("clicked KBW Bank (%s): %s" % (got, after[:200]))
                    check(got and ("BKX" in after.upper()), "desktop: a click opens KBW Bank on the chart (%s)" % after[:160])
                    shots["04-desktop-after-click"] = page.screenshot(type="jpeg", quality=60)
                else:
                    shots["21-phone-chart"] = page.screenshot(type="jpeg", quality=55)
                check(not errs, "%s: no script error%s" % (label, (": " + "; ".join(errs[:3])) if errs else ""))
                ctx.close()
            browser.close()
        for k, img in shots.items():
            if not img:
                continue
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
        if not fails:
            r.ok("top market band live: %s/chart.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
