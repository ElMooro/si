#!/usr/bin/env python3
"""ops 10201 - first run and live proof of justhodl-crypto-deep-history 1.0.0 and the data proxy's deep join (Khalid, 2026-12-17:
"Why does eth history knly goes back to 2017 ? It should go farther than that.").

ops 10200 found the cause: Yahoo, the only older history joined under the bank, starts every older coin on 2017-11-09 (bitcoin and
litecoin on 2014-09-17). The new engine joins FMP, Bitfinex and the Coin Metrics bank below the bank, each checked to be the same coin.

  1. waits for the engine's deploy, sets no retries on async runs, checks the new daily schedule and adds it to the bucket copy of
     config/schedule-manifest.json (backup to the private bucket first; nothing else in it changes).
  2. runs the engine with {"full": true} (asynchronous invoke, polled in S3) and reads back every coin's first day.
  3. waits for the data proxy's deploy and asks /ohlc for each coin that went deeper: its first bar must now be the engine's first day.
  4. chart.html on ETH-USD daily at desktop and phone width, All history: the first bar is August 2015, no script error.
Screenshots go in the report (SHOT blocks). No presigned links or keys are printed.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_10201_crypto_deep_history_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-crypto-deep-history", "justhodl-crypto-deep-history-daily"
INDEX = "data/crypto-deep.json"
PUSHED = datetime(2026, 12, 17, 20, 30, 0, tzinfo=timezone.utc)
BASE, PROXY = "https://justhodl.ai", "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
# first daily bar the chart's proxy gave on Dec 17 (ops 10200), before this change
BEFORE = {"BTC": "2014-09-17", "ETH": "2017-11-09", "XRP": "2017-11-09", "LTC": "2014-09-17", "DOGE": "2017-11-09", "BNB": "2017-11-09",
          "ADA": "2017-11-09", "LINK": "2017-11-09", "XLM": "2017-11-09", "TRX": "2017-11-09", "BCH": "2017-11-09", "XMR": "2017-11-09",
          "ETC": "2017-11-09", "ZEC": "2017-11-09", "DASH": "2017-11-09", "NEO": "2017-11-09", "XTZ": "2017-11-09", "MANA": "2017-11-09"}
T0 = time.time()

CHART_JS = """() => { try { const b = window.lastBars || []; if (!b.length) return {n: 0, active: window.jhActive || null};
  const t = x => { let v = typeof x.time === 'object' ? Date.UTC(x.time.year, x.time.month - 1, x.time.day) / 1000 : +x.time; if (v > 1e12) v /= 1000; return new Date(v * 1000).toISOString().slice(0, 10); };
  return {n: b.length, first: t(b[0]), last: t(b[b.length - 1]), firstClose: b[0].close, active: window.jhActive || null, src: String(window.lastSource || '').slice(0, 200),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}; } catch (e) { return {err: String(e).slice(0, 160)}; } }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def get_json(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", "replace"))


def table(r, head, rows):
    r.lines.append("")
    r.lines.append("| " + " | ".join(head) + " |")
    r.lines.append("|" + "---|" * len(head))
    for row in rows:
        r.lines.append("| " + " | ".join("" if v is None else str(v) for v in row) + " |")
    r.lines.append("")


def day(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")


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
        while time.time() - T0 < 35 * 60:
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
            r.ok("async runs are not retried")
        except Exception as e:  # noqa: BLE001
            r.warn("retry setting not changed: %s" % str(e)[:120])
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
                s3.put_object(Bucket=PRIV, Key="backups/crypto-deep-history-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup backups/crypto-deep-history-%s/ in the private bucket)" % (SCHED, stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

        r.section("2. first run")
        logs = boto3.client("logs", region_name="us-east-1")
        idx = None
        t1 = time.time()
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=json.dumps({"full": True}).encode())
        while time.time() - t1 < 16 * 60:
            try:
                if s3.head_object(Bucket=BUCKET, Key=INDEX)["LastModified"].timestamp() > t1:
                    idx = json.loads(s3.get_object(Bucket=BUCKET, Key=INDEX)["Body"].read())
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
            for e in ev[-30:]:
                msg = e["message"].strip()
                if msg.startswith("REPORT") or (msg and not msg.startswith(("START", "END", "INIT_START"))):
                    r.log("log: %s" % msg[:600])
        except Exception as e:  # noqa: BLE001
            r.log("logs not read: %s" % str(e)[:80])
        if not check(bool(idx), "the engine wrote %s" % INDEX):
            sys.exit(1)
        coins = idx.get("coins") or []
        r.kv(coins=len(coins), deeper=idx.get("deeper"), built=idx.get("built_this_run"), left=idx.get("left"), errors=len(idx.get("errors") or {}))
        r.log("errors: %s" % json.dumps(idx.get("errors"))[:1200])
        table(r, ["coin", "first day now", "bank's first day", "days", "sources", "close-only days", "refused"],
                [[c.get("s"), c.get("first"), c.get("bank_first"), c.get("n"), ",".join(c.get("sources") or []), c.get("close_only_days"),
                  ",".join(c.get("refused") or [])] for c in coins])
        by = {c.get("s"): c for c in coins}
        check([c.get("s") for c in coins[:2]] == ["BTC", "ETH"], "Bitcoin then Ether lead the list")
        check(str((by.get("ETH") or {}).get("first") or "9999") <= "2015-08-31", "Ether reaches its first trading month, August 2015 (%s)" % (by.get("ETH") or {}).get("first"))
        check(str((by.get("BTC") or {}).get("first") or "9999") <= "2013-12-31", "Bitcoin reaches back past 2014 (%s)" % (by.get("BTC") or {}).get("first"))
        check((idx.get("deeper") or 0) >= 15, "at least 15 coins went deeper than the bank (%s)" % idx.get("deeper"))
        check(not idx.get("left"), "every coin was reached in one run (%s left)" % idx.get("left"))
        try:
            eth = json.loads(s3.get_object(Bucket=BUCKET, Key="data/crypto-deep/ETH.json")["Body"].read())
            r.log("ETH file: first %s, %s rows, by source %s, checks %s" % (eth.get("first"), eth.get("n"), eth.get("by_source"), json.dumps(eth.get("checks"))[:600]))
            r.log("ETH first rows: %s" % json.dumps((eth.get("rows") or [])[:3]))
        except Exception as e:  # noqa: BLE001
            check(False, "ETH file not read: %s" % str(e)[:120])

        r.section("3. the chart's data proxy")
        deep_live = False
        while time.time() - T0 < 60 * 60:
            try:
                d = get_json("%s/ohlc?ticker=ETH-USD&span=day&mult=1&days=12000&t=%d" % (PROXY, time.time()))
                if d.get("deep_first"):
                    deep_live = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(30)
        if not check(deep_live, "the proxy joins the deep file (ETH-USD answers deep_first)"):
            sys.exit(1)
        rows = []
        for sym in ["BTC", "ETH"] + sorted(s for s in BEFORE if s not in ("BTC", "ETH")) + sorted(s for s in by if s not in BEFORE):
            c = by.get(sym) or {}
            try:
                d = get_json("%s/ohlc?ticker=%s-USD&span=day&mult=1&days=12000&t=%d" % (PROXY, sym, time.time()))
                bars = d.get("bars") or []
                first = day(bars[0]["time"]) if bars else None
            except Exception as e:  # noqa: BLE001
                d, bars, first = {"source": "error " + str(e)[:60]}, [], None
            rows.append([sym, BEFORE.get(sym, "-"), first, c.get("first"), len(bars), str(d.get("source"))[:40], ",".join(d.get("deep_sources") or [])])
            if c.get("first") and c.get("bank_first") and c["first"] < c["bank_first"] and sym in BEFORE:
                check(bool(first) and first <= max(c["first"], "0") and first < BEFORE[sym],
                      "%s: the chart's first daily bar is now %s (was %s, engine %s)" % (sym, first, BEFORE[sym], c["first"]))
            time.sleep(0.3)
        table(r, ["coin", "first bar before", "first bar now", "engine first", "bars", "source", "deep sources"], rows)

        r.section("4. chart.html, ETH-USD daily, All history")
        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/chart.html?s=ETH-USD&tf=1d&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                x = {}
                for _ in range(120):
                    try:
                        x = page.evaluate(CHART_JS)
                    except Exception:  # noqa: BLE001
                        x = {}
                    if x.get("n") and x.get("first") and x["first"] < "2017-11-01":
                        break
                    page.wait_for_timeout(1000)
                try:
                    page.evaluate("() => { const b = document.querySelector(\"#rngbar [data-view='all']\"); if (b) { b.click(); return 1; } return 0; }")
                except Exception:  # noqa: BLE001
                    pass
                page.wait_for_timeout(3000)
                x = page.evaluate(CHART_JS)
                r.log("%s: %s" % (label, json.dumps(x)[:800]))
                check(x.get("active") in ("ETH-USD", "ETHUSD") and str(x.get("first") or "9999") <= "2015-08-31",
                      "%s: chart.html ETH daily starts %s (was 2017-11-09), %s bars" % (label, x.get("first"), x.get("n")))
                check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (label, x.get("wide")))
                shots["%s-eth-all-history" % label] = page.screenshot(type="jpeg", quality=60 if label == "desktop" else 50)
                if label == "desktop":
                    for sym in ("BTC-USD", "XRP-USD"):
                        page.goto("%s/chart.html?s=%s&tf=1d&nocache=%d" % (BASE, sym, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                        y = {}
                        for _ in range(90):
                            y = page.evaluate(CHART_JS)
                            if y.get("n") and y.get("first") and y["first"] < "2017-11-01" and y.get("active") == sym:
                                break
                            page.wait_for_timeout(1000)
                        page.evaluate("() => { const b = document.querySelector(\"#rngbar [data-view='all']\"); if (b) b.click(); return 1; }")
                        page.wait_for_timeout(2500)
                        y = page.evaluate(CHART_JS)
                        r.log("desktop %s: %s" % (sym, json.dumps(y)[:600]))
                        want = (by.get(sym.split("-")[0]) or {}).get("first") or "9999"
                        check(str(y.get("first") or "9999") <= want or str(y.get("first") or "9999") < BEFORE[sym.split("-")[0]],
                              "desktop: chart.html %s daily starts %s (engine %s, was %s)" % (sym, y.get("first"), want, BEFORE[sym.split("-")[0]]))
                        shots["desktop-%s-all-history" % sym] = page.screenshot(type="jpeg", quality=60)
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
            r.ok("full coin history live: %s/chart.html?s=ETH-USD" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
