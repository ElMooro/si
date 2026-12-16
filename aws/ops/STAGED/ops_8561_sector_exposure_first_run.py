#!/usr/bin/env python3
"""ops 8561 - first run and live proof of justhodl-sector-exposure 1.0.0 and the sector tilt timing fix (Khalid,
2026-12-16: "Sector exposure Research needs visuals and heatmaps.").

  1. waits for the deploy; reads the new daily schedule and adds it to the bucket copy of config/schedule-manifest.json;
     moves justhodl-sector-tilt from tick 4hourly (18:06 UTC, before rotation's 18:38 write) to tick daily-eve (22:00
     UTC) in the bucket copy of config/fanout-manifest.json that justhodl-scheduler reads. Both bucket files are backed
     up to the private bucket first; nothing else in them changes.
  2. runs the engine (asynchronous invoke, polled in S3) and reads back what it wrote: rows, history starts, weights,
     rotation, turns, the read.
  3. sector-tilt.html in a real browser at desktop and phone width: every visual draws, the S&P 500 is the first row,
     black background, nothing off the side, no script error. Screenshots in the report (SHOT blocks).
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

NAME = "ops_8561_sector_exposure_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-sector-exposure", "justhodl-sector-exposure-daily"
DOC = "data/sector-exposure.json"
PUSHED = datetime(2026, 12, 16, 15, 50, 0, tzinfo=timezone.utc)
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()

LOOK = """() => { const n = s => document.querySelectorAll(s).length;
  const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; };
  const first = (sel) => { const r = document.querySelector(sel); return r ? r.getAttribute('data-s') : null; };
  const cv = document.getElementById('sx-mon');
  return { ready: document.getElementById('sx') && document.getElementById('sx').getAttribute('data-sx-ready'),
    read: (t('sx-read') || '').slice(0, 600), asof: t('sx-asof'), tiles: n('#sx-tiles .sx-tile'),
    gridRows: n('#sx-grid tr[data-s]'), gridFirst: first('#sx-grid tr[data-s]'), tm: n('#sx-tm .sx-box'),
    rot: n('#sx-rot svg circle[data-rot]'), years: n('#sx-years tr'), y96: /'96/.test(t('sx-years') || ''), yearsFirst: (document.querySelector('#sx-years tr.sx-b th') || {innerText: ''}).innerText,
    mon: cv ? cv.width : 0, rs: n('#sx-rs svg path'), corr: n('#sx-corr td'), risk: n('#sx-risk tr'), exp: (t('sx-exp') || '').slice(0, 300),
    oldSection: n('[data-sector-research="tilt"] table'),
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
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        r.section("1. deploy, schedule, tilt timing")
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
                s3.put_object(Bucket=PRIV, Key="backups/sector-exposure-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup backups/sector-exposure-%s/ in the private bucket)" % (SCHED, stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])
        try:
            raw = s3.get_object(Bucket=BUCKET, Key="config/fanout-manifest.json")["Body"].read()
            m = json.loads(raw)
            ticks = m.get("ticks") or {}
            r.log("bucket fanout 4hourly: %s" % ticks.get("4hourly"))
            if "justhodl-sector-tilt" in (ticks.get("4hourly") or []):
                s3.put_object(Bucket=PRIV, Key="backups/sector-exposure-%s/fanout-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/fanout-manifest.json").read_text())
                ticks["4hourly"] = [x for x in ticks["4hourly"] if x != "justhodl-sector-tilt"]
                ticks["daily-eve"] = sorted(set((ticks.get("daily-eve") or []) + ["justhodl-sector-tilt"]))
                if isinstance(m.get("assignment"), dict):
                    m["assignment"]["justhodl-sector-tilt"] = repo["assignment"]["justhodl-sector-tilt"]
                m["sector_tilt_2026_12_16"] = repo["sector_tilt_2026_12_16"]
                s3.put_object(Bucket=BUCKET, Key="config/fanout-manifest.json", Body=json.dumps(m, indent=1).encode(), ContentType="application/json")
                r.ok("bucket fanout manifest: sector tilt moved 4hourly -> daily-eve (backup backups/sector-exposure-%s/)" % stamp)
            else:
                r.ok("bucket fanout manifest: sector tilt already off 4hourly (daily-eve: %s)" % ("justhodl-sector-tilt" in (ticks.get("daily-eve") or [])))
            back = json.loads(s3.get_object(Bucket=BUCKET, Key="config/fanout-manifest.json")["Body"].read())
            check("justhodl-sector-tilt" in back["ticks"]["daily-eve"] and "justhodl-sector-tilt" not in back["ticks"]["4hourly"],
                  "the scheduler's fanout manifest runs sector tilt at 22:00 UTC, after rotation (18:38)")
        except Exception as e:  # noqa: BLE001
            check(False, "fanout manifest not updated: %s" % str(e)[:160])

        r.section("2. first run")
        logs = boto3.client("logs", region_name="us-east-1")
        doc = None
        for attempt in (1, 2):
            t1 = time.time()
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
            while time.time() - t1 < 10 * 60:
                try:
                    if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                        doc = json.loads(s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read())
                        break
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(15)
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
                for e in ev[-30:]:
                    msg = e["message"].strip()
                    if msg.startswith("REPORT") or (msg and not msg.startswith(("START", "END", "INIT_START"))):
                        r.log("run %d log: %s" % (attempt, msg[:600]))
            except Exception as e:  # noqa: BLE001
                r.log("logs not read: %s" % str(e)[:80])
            if doc:
                break
        if not check(bool(doc), "the engine wrote %s" % DOC):
            sys.exit(1)
        rows = doc["rows"]
        r.log("as of %s, %s s; notes %s" % (doc.get("as_of"), doc.get("elapsed_seconds"), json.dumps((doc.get("coverage") or {}).get("notes"))[:800]))
        r.log("read: %s" % doc.get("read"))
        check(rows[0]["s"] == "SPY" and len(rows) == 12, "S&P 500 first, 11 sectors (%d rows)" % len(rows))
        for x in rows:
            yrs = sorted(k for k, v in (x.get("years") or {}).items() if v is not None)
            r.log("%-4s %-24s w %s | q %s x %s | y %s x %s | years %s-%s | turn %s rot %s | pre %s | risk %s" % (
                x["s"], x.get("n"), x.get("w"), x["r"].get("q"), x["x"].get("q"), x["r"].get("y"), x["x"].get("y"),
                yrs[0] if yrs else "-", yrs[-1] if yrs else "-", x.get("turn"), x.get("rot"), json.dumps(x.get("pre")), json.dumps(x.get("risk"))))
        by = {x["s"]: x for x in rows}
        check((by["SPY"].get("years") or {}).get("1996") is not None and (by["XLK"].get("years") or {}).get("1996") is not None,
              "S&P 500 and technology reach 1996")
        check(abs(sum(x.get("w") or 0 for x in rows[1:]) - 100) < 0.5, "sector weights add to 100%%")
        stale = [x["s"] for x in rows if x.get("stale")]
        check(not stale, "no stale fund (%s)" % stale)
        odd = [x["s"] for x in rows if x["r"].get("q") is not None and abs(x["r"]["q"]) > 60]
        check(not odd, "no sector moved more than 60%% in 3 months (%s)" % odd)

        r.section("3. the live page in a real browser")
        page_ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/sector-tilt.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-sector-exposure-visuals\.js[^"]*)"', html)
                js = fetch(BASE + (m.group(1) if m else "/jh-sector-exposure-visuals.js") + ("&" if m and "?" in m.group(1) else "?") + "t=%d" % (time.time() * 1000))
                if 'id="sx"' in html and "JHSectorExposure" in js:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves sector-tilt.html with the visuals script"):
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
                page.goto("%s/sector-tilt.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                x = until(page, lambda x: x.get("ready") and x.get("gridRows") and x.get("rs"))
                r.log("%s: %s" % (label, json.dumps(x)[:2000]))
                check(x.get("gridFirst") == "SPY" and "S&P" in (x.get("yearsFirst") or ""), "%s: the S&P 500 is the first row" % label)
                check(x.get("gridRows") == 12 and (x.get("tm") or 0) >= 11 and (x.get("rot") or 0) >= 10 and x.get("y96") and (x.get("mon") or 0) > 300
                      and (x.get("rs") or 0) >= 1 and (x.get("corr") or 0) >= 100 and (x.get("tiles") or 0) >= 8,
                      "%s: grid, treemap, rotation, years since 1996, month map, RS chart, correlation, tiles all drawn" % label)
                check(x.get("bg") in ("rgb(0, 0, 0)", "rgba(0, 0, 0, 0)") and x.get("htmlBg") == "rgb(0, 0, 0)", "%s: black background (%s / %s)" % (label, x.get("bg"), x.get("htmlBg")))
                check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (label, x.get("wide")))
                if label == "desktop":
                    snap(page, "01-desktop-top", "#sx")
                    snap(page, "02-desktop-grid", "#sx-grid")
                    snap(page, "03-desktop-treemap", "#sx-tm-head")
                    page.evaluate("() => { const b = document.querySelector('#sx-tm .sx-box[data-tm]'); if (b) b.click(); }")
                    page.wait_for_timeout(600)
                    snap(page, "04-desktop-treemap-members", "#sx-tm-head")
                    snap(page, "05-desktop-rotation", "#sx-rot")
                    snap(page, "06-desktop-years", "#sx-years")
                    page.evaluate("() => { const b = document.querySelector('[data-ym=\"c\"]'); if (b) b.click(); }")
                    page.wait_for_timeout(500)
                    snap(page, "07-desktop-years-change", "#sx-years")
                    snap(page, "08-desktop-months", "#sx-mon-wrap")
                    snap(page, "09-desktop-rs", "#sx-rs-pick")
                    snap(page, "10-desktop-corr", "#sx-corr")
                    page.fill("input[name=XLK]", "10000")
                    page.fill("input[name=XLU]", "-5000")
                    page.wait_for_timeout(500)
                    e = look(page).get("exp") or ""
                    check("equivalent" in e and "$" in e, "desktop: your exposure draws from the form (%s)" % e[:160])
                    snap(page, "11-desktop-exposure", "#sx-exp")
                else:
                    snap(page, "21-phone-top", "#sx", quality=50)
                    snap(page, "22-phone-grid", "#sx-grid", quality=50)
                    snap(page, "23-phone-treemap", "#sx-tm-head", quality=50)
                    snap(page, "24-phone-rotation", "#sx-rot", quality=50)
                    snap(page, "25-phone-years", "#sx-years", quality=50)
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
            r.ok("sector exposure heat maps live: %s/sector-tilt.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
