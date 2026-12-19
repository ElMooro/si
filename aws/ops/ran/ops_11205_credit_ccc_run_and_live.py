"""ops 11205 - the credit spread trend on the CCC & lower spread, live (Khalid, 2026-12-19 14:37 UTC: "In the credit spread
trebd instead of baa use below CCC").

  1. waits for justhodl-quant-tools 1.2.1 (reads the warehouse copy of FRED BAMLH0A3HYC from 1996-12-31 through the site's
     resolver; FRED's API shows only recent years of ICE history) and runs it once (asynchronous invoke, polled in S3).
  2. reads back data/quant-tools/market.json: credit_series, the first day of the trend, today's spread and its read.
  3. chart.html in a real browser (desktop 1440 and phone 390): the Credit icon's hover names CCC, a real press draws the
     Credit pane with a CCC readout; quant-tools.html's tile and gauge name CCC. Screenshots in SHOT blocks.
Changes nothing else.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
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

NAME = "ops_11205_credit_ccc_run_and_live"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-quant-tools"
DOC = "data/quant-tools.json"
BASE = "https://justhodl.ai"
PUSHED = datetime(2026, 12, 19, 15, 5, 0, tzinfo=timezone.utc)
T0 = time.time()


def body(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


with report(NAME) as r:
    import boto3
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    r.section("1. deploy and run")
    ready = False
    while time.time() - T0 < 30 * 60:
        cfg = lam.get_function(FunctionName=FN)["Configuration"]
        at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
            r.log("deployed %s" % cfg["LastModified"])
            ready = True
            break
        time.sleep(30)
    if not check(ready, "the engine 1.2.1 is deployed"):
        sys.exit(1)
    logs = boto3.client("logs", region_name="us-east-1")
    doc = None
    t1 = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
    while time.time() - t1 < 14 * 60:
        try:
            if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                time.sleep(10)
                doc = body(s3, DOC)
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(15)
    try:
        ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
        for e in ev[-25:]:
            msg = e["message"].strip()
            if msg and not msg.startswith(("START", "END", "INIT_START")):
                r.log("log: %s" % msg[:700])
    except Exception as e:  # noqa: BLE001
        r.log("logs not read: %s" % str(e)[:80])
    if not check(bool(doc), "the engine wrote %s" % DOC):
        sys.exit(1)
    check(doc.get("version") == "1.2.1", "version %s" % doc.get("version"))
    r.log("input notes %s" % json.dumps((doc.get("coverage") or {}).get("input_notes"))[:1500])
    mk = body(s3, "data/quant-tools/market.json")
    cs = mk.get("credit_series") or {}
    first = next((mk["d"][i] for i, v in enumerate(mk.get("spread_vs_1y") or []) if v is not None), None)
    nw = (mk.get("now") or {}).get("credit") or {}
    r.log("credit_series %s, trend from %s, now %s" % (json.dumps(cs), first, json.dumps(nw)))
    check(cs.get("id") == "BAMLH0A3HYC" and (cs.get("from") or "9") <= "1997-01-05", "credit trend reads the CCC & lower spread from %s" % cs.get("from"))
    check(first is not None and first <= "1998-01-10", "the 1-year comparison starts %s" % first)
    check(nw.get("spread") is not None and nw["spread"] > 4, "today's CCC spread %s%%, vs its 1-year average %s, widening %s, %sth pct" % (nw.get("spread"), nw.get("vs_1y"), nw.get("widening"), nw.get("pct")))
    r.kv(ccc_spread=nw.get("spread"), vs_1y=nw.get("vs_1y"), widening=nw.get("widening"), pct=nw.get("pct"), as_of=mk.get("as_of"))

    r.section("2. site")
    live = False
    for _ in range(50):
        try:
            if 'VERSION="1.4.2"' in p8040.get("/jh-chart-quant.js") and '__jhFredUi = "1.5.5"' in p8040.get("/jh-fred-ui.js") \
                    and 'VERSION = "1.2.1"' in p8040.get("/jh-quant-tools.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves jh-chart-quant 1.4.2, jh-fred-ui 1.5.5 and jh-quant-tools 1.2.1"):
        sys.exit(1)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            page = br.new_context(**kw).new_page()
            page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(90):
                if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.JHQuant && document.querySelector('#legend .jhfu-qt'))") is True:
                    break
                page.wait_for_timeout(1000)
            page.wait_for_timeout(2500)
            tip = safe_eval(page, "() => (document.querySelector(\"#legend .jhfu-qt [data-q='ind:xcred']\")||{}).title||''") or ""
            check("CCC & lower" in tip and "Baa version" in tip, "%s: the Credit icon's hover names CCC and the Baa version: %s" % (name, tip[:300]))
            safe_eval(page, "() => window.jhToggleIndicator('xcred', false)")
            page.wait_for_timeout(800)
            try:
                (page.tap if phone else page.click)("#legend .jhfu-qt [data-q='ind:xcred']", timeout=8000)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: press failed %s" % (name, str(e)[:120]))
            rd = ""
            for _ in range(40):
                rd = safe_eval(page, "() => { const v = document.querySelector(\".osc[data-oid='xcred'] .osc-v\"); return v ? v.textContent + ' || ' + (v.title||'') : ''; }") or ""
                if rd and "loading" not in rd:
                    break
                page.wait_for_timeout(1000)
            check("CCC & lower" in rd and "Baa minus" not in rd.split(" || ")[0], "%s: Credit pane reads %s" % (name, rd[:400]))
            page.wait_for_timeout(1200)
            shots["%s-credit-pane" % name] = page.screenshot(type="jpeg", quality=58)
            if not phone:
                page.goto("%s/quant-tools.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                page.wait_for_timeout(9000)
                txt = safe_eval(page, "() => document.body.innerText") or ""
                check("CCC & lower high yield" in txt and "Baa corporate minus" not in txt, "quant-tools.html tile and gauge name CCC")
                el = page.query_selector("#s-gauges") or page.query_selector("#s-more")
                if el:
                    el.scroll_into_view_if_needed()
                    page.wait_for_timeout(1200)
                shots["quant-tools-ccc"] = page.screenshot(type="jpeg", quality=58)
        br.close()
    for k, v in shots.items():
        r.log("SHOT %s %s" % (k, base64.b64encode(v).decode()))
    r.kv(fails=fails[:20])
    if fails:
        r.fail("%d problems" % len(fails))
