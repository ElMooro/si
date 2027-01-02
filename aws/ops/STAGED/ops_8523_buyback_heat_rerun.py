#!/usr/bin/env python3
"""ops 8523 - rerun and live proof of justhodl-buyback-heat 1.0.1 (broken FMP records before listing left out) (Khalid, 2026-12-16: "Buyback accounting research
needs a heatmap").

  1. waits for the deploy, checks the new daily schedule, adds it to the bucket copy of config/schedule-manifest.json
     (backed up to the private bucket first; nothing else in it changes); the function's async retries set to 0
  2. runs the engine (asynchronous invoke, polled in S3; a second invoke if the first FMP fill ran out of time) and reads
     back what it wrote: coverage, today's S&P 500 read, the S&P 500 row for every year since 1996, Fed Z.1 years
  3. buybacks.html in a real browser at desktop and phone width: every view draws, the S&P 500 comes first, the biggest
     company leads the list, a tile click opens its record, black background, nothing off the side, no script error.
     Screenshots in the report (SHOT blocks).
Writes only what the engine's own run writes, plus the one manifest entry.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_8523_buyback_heat_rerun"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-buyback-heat", "justhodl-buyback-heat-daily"
DOC, YEARS = "data/buyback-heat.json", "data/buyback-heat/years.json"
PUSHED = datetime(2026, 12, 16, 17, 2, 0, tzinfo=timezone.utc)
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()

LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; };
  const n = s => document.querySelectorAll(s).length;
  const vis = id => { const e = document.getElementById(id); return !!(e && !e.hidden && e.offsetParent !== null); };
  const firstRow = document.querySelector('#bh-list tbody tr');
  const yh = [...document.querySelectorAll('#bh-years thead th')].map(e => e.innerText.trim());
  const yFirst = document.querySelector('#bh-years tbody tr');
  return { read: (t('bh-read') || '').slice(0, 400), tiles: n('#bh-tiles > *, #bh-tiles .bh-k'), tilesText: (t('bh-tiles') || '').slice(0, 400),
    mapTiles: n('#bh-map .bh-tile'), listRows: n('#bh-list tbody tr'), listFirst: firstRow ? firstRow.getAttribute('data-bh-t') : null,
    years: vis('bh-v-years'), yearsHead: yh.slice(0, 4).concat(yh.slice(-2)), yearsRows: n('#bh-years tbody tr'),
    yearsFirst: yFirst ? yFirst.className + ' ' + yFirst.innerText.slice(0, 60) : null,
    yearsSp: yFirst ? [...yFirst.querySelectorAll('td')].slice(1, 14).map(e => e.innerText.trim()) : [],
    sectors: n('#bh-sectors tbody tr'), fedSvg: n('#bh-fed svg'), fed: (t('bh-fed') || '').slice(0, 300),
    detail: vis('bh-detail') ? (t('bh-detail') || '').slice(0, 400) : null, status: (t('bh-status') || '').slice(0, 300),
    rec: n('.rec-h'), bg: getComputedStyle(document.body).backgroundColor, htmlBg: getComputedStyle(document.documentElement).backgroundColor,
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
            lam.put_function_event_invoke_config(FunctionName=FN, MaximumRetryAttempts=0)
            r.ok("asynchronous retries set to 0")
        except Exception as e:  # noqa: BLE001
            r.warn("retries not set: %s" % str(e)[:100])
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
                s3.put_object(Bucket=PRIV, Key="backups/buyback-heat-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup backups/buyback-heat-%s/ in the private bucket)" % (SCHED, stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

        r.section("2. first run")
        logs = boto3.client("logs", region_name="us-east-1")
        doc = None
        for attempt in (1, 2):
            t1 = time.time()
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
            while time.time() - t1 < 16 * 60:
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
            r.warn("run %d wrote nothing in 16 minutes; running again (the FMP bank keeps what the first run read)" % attempt)
        if not check(bool(doc), "the engine wrote %s" % DOC):
            sys.exit(1)
        c = doc.get("coverage") or {}
        r.log("coverage: %s" % json.dumps(c)[:1500])
        r.log("elapsed %s s, notes: %s" % (doc.get("elapsed_seconds"), json.dumps(doc.get("notes"))[:800]))
        r.log("stamps: %s" % json.dumps(doc.get("stamps")))
        hl = doc.get("headline") or {}
        r.log("headline: %s" % json.dumps(hl)[:1500])
        check(doc.get("contract") == "buyback-heat.v1" and doc.get("version") == "1.0.1", "contract %s, version %s" % (doc.get("contract"), doc.get("version")))
        check((c.get("members") or 0) >= 480 and (c.get("companies_with_years") or 0) >= 480, "S&P 500 read: %s members, %s with years" % (c.get("members"), c.get("companies_with_years")))
        check((c.get("fmp") or 0) >= 400, "FMP yearly statements for %s members (%s calls)" % (c.get("fmp"), c.get("fmp_calls")))
        now = doc.get("now") or {}
        cols = now.get("cols") or []
        sp = now.get("sp500") or []
        if sp:
            mc = cols.index("mc")
            check(all((sp[i][mc] or 0) >= (sp[i + 1][mc] or 0) for i in range(len(sp) - 1)), "today's S&P 500 list runs largest first (%s first)" % sp[0][0])
        r.log("today S&P 500: %s" % json.dumps(hl.get("sp500"))[:1200])
        r.log("issuers %d, others %d, sectors %d" % (len(now.get("issuers") or []), len(now.get("others") or []), len(now.get("sectors") or [])))
        Y = doc.get("years") or {}
        ys, S = Y.get("years") or [], Y.get("sp500") or {}
        r.heading("S&P 500 by year (share count change by market value, % shrinking, % diluting, companies, payout, net $bn)")
        for i, y in enumerate(ys):
            g = lambda k: (S.get(k) or [None] * len(ys))[i]  # noqa: E731
            net = g("net")
            r.log("%s%s: mcw %s, median %s, shrinking %s%%, diluting %s%%, n %s, payout %s, net %s" % (
                y, "*" if (Y.get("partial") or [False] * len(ys))[i] else "", g("mcw"), g("median"), g("shrinking_pct"), g("diluting_pct"), g("n"), g("payout"),
                round(net / 1e9, 1) if isinstance(net, (int, float)) else None))
        i96 = ys.index(1996) if 1996 in ys else -1
        check(i96 >= 0 and (S.get("n") or [0] * len(ys))[i96] and S["n"][i96] >= 150, "1996 row counted from %s companies" % ((S.get("n") or [None])[i96] if i96 >= 0 else None))
        z = doc.get("z1") or {}
        r.log("Fed Z.1: through %s, last4 %s, prev4 %s" % (z.get("through"), z.get("last4"), z.get("prev4")))
        r.log("Fed Z.1 years: %s" % ", ".join("%s %s" % (a[0], a[1]) for a in (z.get("years") or [])[-31:]))
        check(len(z.get("years") or []) >= 40, "Fed Z.1 years since 1980: %d" % len(z.get("years") or []))
        try:
            yd = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key=YEARS)["Body"].read()))
            r.log("years doc: %d rows, years %s..%s, first rows %s" % (len(yd.get("rows") or []), (yd.get("years") or [None])[0], (yd.get("years") or [None])[-1], [x[0] for x in (yd.get("rows") or [])[:8]]))
            odd = []
            for k, row in enumerate(yd.get("rows") or []):
                ch = (yd.get("chg") or [])[k] or []
                big = [(yd["years"][j], v) for j, v in enumerate(ch) if isinstance(v, (int, float)) and abs(v) > 40]
                if big and row[4]:
                    odd.append("%s %s" % (row[0], big[:3]))
            ix = {row[0]: k for k, row in enumerate(yd.get("rows") or [])}
            for t in ("GOOGL", "NFLX", "META", "CRM", "ISRG", "AAPL", "JPM"):
                if t in ix:
                    r.log("%s: %s" % (t, ", ".join("%s %s" % (y, v) for y, v in zip(yd["years"], yd["chg"][ix[t]]) if y <= 2014)))
            g = yd["chg"][ix["GOOGL"]] if "GOOGL" in ix else []
            check(all(v is None for y, v in zip(yd["years"], g) if 2000 <= y <= 2004), "GOOGL's years before it listed are left out")
            r.log("S&P members with a year beyond +-40%% (left out of the averages): %d: %s" % (len(odd), "; ".join(odd[:40])))
        except Exception as e:  # noqa: BLE001
            check(False, "years doc not read: %s" % str(e)[:100])

        r.section("3. the live page in a real browser")
        page_ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/buybacks.html?t=%d" % (time.time() * 1000))
                js = fetch(BASE + "/jh-buyback-heat.js?t=%d" % (time.time() * 1000))
                if 'id="bh"' in html and "JHBuybackHeat" in js:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves buybacks.html with the heat map section and its script"):
            sys.exit(1)
        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        top = sp[0][0] if sp else None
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

            def click(page, sel):
                page.evaluate("(s) => { const b = document.querySelector(s); if (b) b.click(); }", sel)
                page.wait_for_timeout(700)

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
                page.goto("%s/buybacks.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                x = until(page, lambda x: x.get("mapTiles") and x.get("listRows"))
                r.log("%s today: %s" % (label, json.dumps(x)[:1800]))
                check((x.get("mapTiles") or 0) >= 400, "%s: S&P 500 heat map has %s tiles" % (label, x.get("mapTiles")))
                check(x.get("listFirst") == top, "%s: list starts with the largest company (%s, expected %s)" % (label, x.get("listFirst"), top))
                check(x.get("rec", 0) >= 1, "%s: the issuer records desk is still on the page" % label)
                check(x.get("bg") in ("rgb(0, 0, 0)", "rgba(0, 0, 0, 0)") and x.get("htmlBg") in ("rgb(0, 0, 0)", "rgba(0, 0, 0, 0)"), "%s: black background (%s / %s)" % (label, x.get("bg"), x.get("htmlBg")))
                check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (label, x.get("wide")))
                pre = "0" if label == "desktop" else "1"
                snap(page, pre + "1-%s-top" % label, "#bh")
                snap(page, pre + "2-%s-map" % label, "#bh-map")
                page.evaluate("() => { const g = document.querySelector('#bh-map .bh-tile'); if (g) g.dispatchEvent(new MouseEvent('click', {bubbles: true})); }")
                x = until(page, lambda x: x.get("detail"), tries=20)
                check(bool(x.get("detail")), "%s: a tile click opens the company record: %s" % (label, (x.get("detail") or "")[:200]))
                snap(page, pre + "3-%s-detail" % label, "#bh-detail")
                click(page, '[data-bh-view="years"]')
                x = until(page, lambda x: x.get("yearsRows"), tries=40)
                r.log("%s years: %s" % (label, json.dumps({k: x.get(k) for k in ("yearsHead", "yearsRows", "yearsFirst", "yearsSp")})))
                check(x.get("years") and any("1996" in h for h in x.get("yearsHead") or []) and "bh-sp" in (x.get("yearsFirst") or ""),
                      "%s: years since 1996 with the S&P 500 row first" % label)
                snap(page, pre + "4-%s-years" % label, "#bh-v-years")
                click(page, '[data-bh-mode="yoy"]')
                snap(page, pre + "5-%s-years-change" % label, "#bh-v-years")
                click(page, '[data-bh-view="sectors"]')
                x = until(page, lambda x: x.get("sectors"), tries=20)
                check((x.get("sectors") or 0) >= 8, "%s: sectors by year (%s rows)" % (label, x.get("sectors")))
                snap(page, pre + "6-%s-sectors" % label, "#bh-v-sectors")
                click(page, '[data-bh-view="fed"]')
                x = until(page, lambda x: x.get("fedSvg"), tries=20)
                check((x.get("fedSvg") or 0) >= 1, "%s: Fed chart drawn: %s" % (label, (x.get("fed") or "")[:160]))
                snap(page, pre + "7-%s-fed" % label, "#bh-v-fed")
                x = look(page)
                check((x.get("wide") or 0) <= 0, "%s: nothing off the side after every view (%s px)" % (label, x.get("wide")))
                check(not errs, "%s: no script error%s" % (label, (": " + "; ".join(errs[:3])) if errs else ""))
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
            r.ok("buyback heat maps live: %s/buybacks.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
