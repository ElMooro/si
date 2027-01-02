#!/usr/bin/env python3
"""ops 8703 - recheck after 1.0.1 (episodes from 1990, turns view first year, capped %), same proof as 8702; of justhodl-fred-desk-heat 1.0.0 (Khalid, 2026-12-16: "add a heatmap to it and add
it to bloomberg go" for the Fed securities held outright desk, and "Same for ice boa").
  1. waits for the deploy; reads the new daily schedule and adds it to the bucket copy of config/schedule-manifest.json
     (backup to the private bucket first; nothing else in it changes).
  2. runs the engine (asynchronous invoke, polled in S3) and reads back data/soma-heat.json and data/bofa-heat.json:
     rows, first row, where each line's record starts, joins of the Fed's long record, missing lines, the reads.
  3. both desk pages in a real browser at desktop and phone width: the heat map is the first thing in the desk, every part
     draws, totals / US Corporate first, the desk's own cards are still there, nothing off the side, no script error;
     the GO list serves SOMAHM and BOFAHM. Screenshots in the report (SHOT blocks).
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

NAME = "ops_8703_fred_desk_heat_recheck"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-fred-desk-heat", "justhodl-fred-desk-heat-daily"
DOCS = {"soma": "data/soma-heat.json", "bofa": "data/bofa-heat.json"}
PAGES = {"soma": ("/securities-held-outright.html", "WSHOSHO", 20), "bofa": ("/ice-bofa-indices.html", "BAMLC0A0CM", 40)}
PUSHED = datetime(2026, 12, 16, 18, 19, 0, tzinfo=timezone.utc)
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()

LOOK = """() => { const n = s => document.querySelectorAll(s).length;
  const h = document.getElementById('fh'), body = document.getElementById('macro-body');
  const r = document.querySelector('#fh-grid tr[data-k]');
  const cv = id => { const c = document.getElementById(id); return c ? c.width : 0; };
  return { ready: h && h.getAttribute('data-fh-ready'), first: r && r.getAttribute('data-k'), rows: n('#fh-grid tr[data-k]'),
    top: !!(h && body && body.firstElementChild === h), tiles: n('#fh .fh-tile'), years: n('#fh-yr tr[data-k]'),
    y96: /\\b199[67]\\b/.test((document.getElementById('fh-yr') || {innerText: ''}).innerText),
    wk: n('#fh-wk tr[data-k]'), ep: n('#fh-ep tr'), pairs: n('#fh-pairs tr[data-p]'), dc: cv('fh-dc'), stress: cv('fh-stress'), mix: cv('fh-mix'),
    read: ((h && h.querySelector('.fh-read')) || {innerText: ''}).innerText.slice(0, 500),
    cards: n('#macro-body > :not(#fh)'),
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
                s3.put_object(Bucket=PRIV, Key="backups/fred-desk-heat-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup backups/fred-desk-heat-%s/ in the private bucket)" % (SCHED, stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

        r.section("2. first run")
        logs = boto3.client("logs", region_name="us-east-1")
        docs = {}
        for attempt in (1, 2):
            t1 = time.time()
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=json.dumps({"desk": "all"}).encode())
            while time.time() - t1 < 14 * 60 and len(docs) < 2:
                for k, key in DOCS.items():
                    if k in docs:
                        continue
                    try:
                        if s3.head_object(Bucket=BUCKET, Key=key)["LastModified"].timestamp() > t1:
                            docs[k] = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
                    except Exception:  # noqa: BLE001
                        pass
                time.sleep(15)
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
                for e in ev[-30:]:
                    msg = e["message"].strip()
                    if msg.startswith("REPORT") or (msg and not msg.startswith(("START", "END", "INIT_START"))):
                        r.log("run %d log: %s" % (attempt, msg[:900]))
            except Exception as e:  # noqa: BLE001
                r.log("logs not read: %s" % str(e)[:80])
            if len(docs) == 2:
                break
        check("soma" in docs, "the engine wrote %s" % DOCS["soma"])
        check("bofa" in docs, "the engine wrote %s" % DOCS["bofa"])
        if "soma" in docs:
            d = docs["soma"]
            r.log("soma as of %s; read: %s" % (d.get("as_of"), d.get("read")))
            r.log("soma missing lines: %s" % (d.get("missing"),))
            for x in d["rows"]:
                r.log("%-20s %-24s %s lvl %s share %s | 1W %s 13W %s 52W %s (%s%%) | start %s | joined %s | stale %s" % (
                    x["id"], x["s"], x["date"], x["lvl"], x.get("share"), x["d"].get("w1"), x["d"].get("w13"), x["d"].get("w52"), x["p"].get("w52"),
                    x.get("start"), json.dumps(x.get("joined")), x.get("stale")))
            r.log("episodes: %s" % json.dumps(d.get("episodes"))[:3000])
            check(d.get("version") == "1.0.1" and all(e["start"] >= "1990" for e in d.get("episodes") or []), "Fed holdings: 1.0.1, runs told from 1990 (%d runs)" % len(d.get("episodes") or []))
            check(d["rows"][0]["id"] == "WSHOSHO", "Fed holdings: the total is the first row")
            check(len(d["rows"]) >= 25, "Fed holdings: %d lines" % len(d["rows"]))
            tot = d["rows"][0]
            check(2000 < (tot.get("lvl") or 0) < 10000, "Fed holdings: total $%s bn on %s is a sane size" % (tot.get("lvl"), tot.get("date")))
            stale = [x["id"] for x in d["rows"] if x.get("stale")]
            check(not stale, "Fed holdings: no stale line (%s)" % stale)
        if "bofa" in docs:
            d = docs["bofa"]
            r.log("bofa as of %s; read: %s" % (d.get("as_of"), d.get("read")))
            r.log("bofa missing: %s" % (d.get("missing"),))
            for x in d["rows"]:
                o = x.get("oas") or {}
                r.log("%-45s %s oas %s bp 1M %s 1Y %s | rank %s 5y %s | start %s | ey %s | tr ytd %s 1Y %s | %s" % (
                    x["n"], o.get("date"), o.get("lvl"), (o.get("chg") or {}).get("m1"), (o.get("chg") or {}).get("y1"),
                    (x.get("rec") or {}).get("pct_all"), (x.get("rec") or {}).get("pct_5y"), (x.get("rec") or {}).get("start"),
                    (x.get("ey") or {}).get("lvl"), ((x.get("tr") or {}).get("r") or {}).get("ytd"), ((x.get("tr") or {}).get("r") or {}).get("y1"), x.get("state")))
            for p in d.get("pairs") or []:
                r.log("pair %s: %s bp, rank %s" % (p["n"], (p.get("gap") or {}).get("lvl"), (p.get("rec") or {}).get("pct_all")))
            check(d["rows"][0]["n"] == "US Corporate", "ICE BofA: US Corporate is the first row")
            check(len(d["rows"]) >= 40, "ICE BofA: %d indexes" % len(d["rows"]))
            ig = d["rows"][0].get("oas") or {}
            check(30 < (ig.get("lvl") or 0) < 700, "ICE BofA: US Corporate spread %s bp on %s is a sane size" % (ig.get("lvl"), ig.get("date")))

        r.section("3. the live pages in a real browser")
        page_ok = False
        for _ in range(45):
            try:
                ok = True
                for k, (path, _, _) in PAGES.items():
                    html = fetch(BASE + path + "?t=%d" % (time.time() * 1000))
                    m = re.search(r'src="(/jh-fred-heat\.js[^"]*)"', html)
                    js = fetch(BASE + (m.group(1) if m else "/jh-fred-heat.js") + ("&" if m and "?" in m.group(1) else "?") + "t=%d" % (time.time() * 1000))
                    ok = ok and bool(m) and "VERSION: '1.0.1'" in js and ("JHFredHeat.mount(window, '%s')" % k) in html
                go = fetch(BASE + "/jh-chart-bbgo.js?t=%d" % (time.time() * 1000))
                if ok and "SOMAHM" in go and "BOFAHM" in go:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves both desk pages with the heat map module, and GO lists SOMAHM and BOFAHM"):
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

            def until(page, test, tries=90, step=500):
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

            for kind, (path, first, least) in PAGES.items():
                for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                    ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                    page = ctx.new_page()
                    errs = []
                    page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                    page.goto("%s%s?nocache=%d#fh" % (BASE, path, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                    x = until(page, lambda x: x.get("ready") == "1" and x.get("rows") and x.get("dc"))
                    page.wait_for_timeout(2500)
                    x = look(page)
                    tag = "%s %s" % (kind, label)
                    r.log("%s: %s" % (tag, json.dumps(x)[:1500]))
                    check(x.get("ready") == "1" and x.get("first") == first and (x.get("rows") or 0) >= least, "%s: heat map drawn, %s first, %s rows" % (tag, first, x.get("rows")))
                    check(x.get("top") and (x.get("cards") or 0) >= 1, "%s: the heat map is first in the desk, the desk's cards still below (%s)" % (tag, x.get("cards")))
                    check((x.get("tiles") or 0) >= 8 and (x.get("years") or 0) >= least and x.get("y96") and (x.get("dc") or 0) > 200,
                          "%s: tiles, years since 1996 and the detail chart drawn" % tag)
                    if kind == "soma":
                        check((x.get("wk") or 0) >= least and (x.get("ep") or 0) >= 3 and (x.get("mix") or 0) > 100, "%s: last 26 weeks, buying/shrinking runs, composition chart" % tag)
                    else:
                        check((x.get("pairs") or 0) >= 4 and (x.get("stress") or 0) > 200, "%s: spread gaps and the stress map" % tag)
                    check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (tag, x.get("wide")))
                    pre = "%s-%s" % ("1" if kind == "soma" else "2", "d" if label == "desktop" else "p")
                    q = 55 if label == "desktop" else 50
                    snap(page, pre + "1-top", "#fh", q)
                    snap(page, pre + "2-grid", "#fh-grid", q)
                    if label == "desktop":
                        page.evaluate("() => { const b = document.querySelector('#fh-gbar button:nth-child(2)'); if (b) b.click(); }")
                        page.wait_for_timeout(500)
                        snap(page, pre + "3-grid-other-view", "#fh-grid", q)
                        page.evaluate("() => { const r = document.querySelectorAll('#fh-grid tr[data-k]')[4]; if (r) r.click(); }")
                        page.wait_for_timeout(600)
                    snap(page, pre + "4-detail", "#fh-dh", q)
                    if kind == "soma":
                        snap(page, pre + "5-weeks", "#fh-wk", q)
                    else:
                        snap(page, pre + "5-stress", "#fh-stress", q)
                    snap(page, pre + "6-years", "#fh-yr", q)
                    if label == "desktop":
                        page.evaluate("() => { const b = document.querySelector('#fh-ybar button[data-ym=\"acc\"]'); if (b) b.click(); }")
                        page.wait_for_timeout(500)
                        snap(page, pre + "7-years-turns", "#fh-yr", q)
                        snap(page, pre + "8-bottom", "#fh-mix" if kind == "soma" else "#fh-pairs", q)
                    check(not errs, "%s: no script error%s" % (tag, (": " + "; ".join(errs[:3])) if errs else ""))
                    ctx.close()
            browser.close()
        for k, img in sorted(shots.items()):
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
        if not fails:
            r.ok("heat maps live: %s/securities-held-outright.html#fh and %s/ice-bofa-indices.html#fh" % (BASE, BASE))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
