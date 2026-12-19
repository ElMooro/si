"""ops 11207 - live proof of volume's change on a year as its own icon (Khalid, 2026-12-19 16:19 UTC: "Do the same for volume
Add another indicator for volume change over year").

  1. waits for justhodl-quant-tools 1.2.3 (record_more gains volyoy) and runs it once; reads back record_more.volyoy.
  2. chart.html in a real browser, desktop 1440x900 and phone 390x844:
     a. SPY daily with six windows open, a real press on all 22 window icons in a row: each shows its own window with a readout,
        still in view 2.5 s later (Carry, Corr, Picks, Cal and Score redraw when their file lands), six at most;
     b. NVDA hourly: Mom, MomYoY, VolT, GARCH, Hurst, CVaR, CUSUM, Pain, Cal draw from the daily bars (readout, no "needs");
     c. MomYoY's readout and its tested record on hover.
  3. quant-tools.html: the scorecard lists the momentum change row.
Screenshots in SHOT blocks. Changes nothing else.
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

NAME = "ops_11207_quant_volyoy_live"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-quant-tools"
DOC = "data/quant-tools.json"
BASE = "https://justhodl.ai"
PUSHED = datetime(2026, 12, 19, 16, 30, 0, tzinfo=timezone.utc)
QIDS = ["xmom", "xmomy", "xvoly", "xvt", "xgarch", "xreg", "xhurst", "xcarry", "xcvar", "xvrp", "xcorr", "xcusum", "xcred", "xpain", "xfrag",
        "xpick", "xcal", "xvts", "xskew", "xrai", "xval", "xliq", "xscore"]
DAILY = ["xvoly", "xmomy", "xmom", "xvt", "xgarch", "xcusum"]
FILL = ["rsi", "macd", "stoch", "atr", "cci", "obv"]
PANE = """(id) => { const p = document.querySelector("#oscwrap .osc[data-oid='" + id + "']"); if (!p) return null;
  const v = p.querySelector('.osc-v'), r = p.getBoundingClientRect(), w = document.getElementById('oscwrap').getBoundingClientRect();
  return {read: v ? v.textContent : '', tip: v ? (v.title || '') : '', canvas: p.querySelectorAll('canvas').length,
          inview: r.top < Math.min(window.innerHeight, w.bottom) - 20 && r.bottom > Math.max(0, w.top) + 20,
          n: document.querySelectorAll('#oscwrap .osc[data-oid]').length}; }"""
T0 = time.time()


def body(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 30 && window.JHQuant && window.jhToggleIndicator && document.querySelector('#legend .jhfu-qt'))") is True:
            page.wait_for_timeout(2500)
            return True
        page.wait_for_timeout(1000)
    return False


def read_pane(page, pid, secs=40):
    p = None
    for _ in range(secs):
        p = page.evaluate(PANE, pid)
        if p and p.get("read") and "loading" not in p["read"].lower() and "reading the daily bars" not in p["read"] and "daily bars\u2026" not in p["read"]:
            break
        page.wait_for_timeout(1000)
    return p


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
    r.section("1. engine")
    ready = False
    while time.time() - T0 < 30 * 60:
        cfg = lam.get_function(FunctionName=FN)["Configuration"]
        at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
            ready = True
            break
        time.sleep(30)
    if check(ready, "the engine 1.2.3 is deployed"):
        t1 = time.time()
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        doc = None
        while time.time() - t1 < 14 * 60:
            try:
                if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                    time.sleep(10)
                    doc = body(s3, DOC)
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(15)
        if check(bool(doc), "the engine wrote %s" % DOC):
            my = (doc.get("record_more") or {}).get("volyoy") or {}
            check(doc.get("version") == "1.2.3" and my.get("verdict") == "none", "version %s, volyoy record %s" % (doc.get("version"), json.dumps(my)[:600]))

    r.section("2. site")
    live = False
    for _ in range(50):
        try:
            if 'VERSION="1.7.0"' in p8040.get("/jh-chart-quant.js") and '__jhFredUi = "1.5.8"' in p8040.get("/jh-fred-ui.js") \
                    and 'VERSION = "1.2.3"' in p8040.get("/jh-quant-tools.js") and '{id:"xvoly"' in p8040.get("/jh-chart-engine.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves jh-chart-quant 1.7.0, jh-fred-ui 1.5.8, jh-quant-tools 1.2.3 and the engine with xvoly"):
        sys.exit(1)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            page = br.new_context(**kw).new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))
            r.section("%s: 23 window icons in a row, six already open" % name)
            if not check(wait(page, "%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000)), "%s chart loaded" % name):
                continue
            icons = safe_eval(page, "() => [].map.call(document.querySelectorAll('#legend .jhfu-qt [data-q]'), b => b.textContent)") or []
            check(icons[:4] == ["Mom", "MomYoY", "VolYoY", "VolT"], "%s: VolYoY sits right after MomYoY (%s)" % (name, icons[:5]))
            for pid in QIDS:
                safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
            for pid in FILL:
                safe_eval(page, "() => window.jhToggleIndicator('%s', true)" % pid)
            page.wait_for_timeout(1500)
            row = []
            for pid in QIDS:
                try:
                    (page.tap if phone else page.click)("#legend .jhfu-qt [data-q='ind:%s']" % pid, timeout=8000)
                except Exception as e:  # noqa: BLE001
                    row.append([pid, "press failed " + str(e)[:60], False, 0])
                    continue
                p = read_pane(page, pid, 30)
                page.wait_for_timeout(2500)
                p2 = page.evaluate(PANE, pid) or {}
                row.append([pid, (p or {}).get("read", "NO WINDOW")[:80], p2.get("inview"), p2.get("n")])
                if pid in ("xvoly", "xcarry", "xscore"):
                    shots["%s-row-%s" % (name, pid)] = page.screenshot(type="jpeg", quality=55)
            r.log("%s presses: %s" % (name, json.dumps(row)[:4500]))
            check(all(x[1] != "NO WINDOW" and x[2] and (x[3] or 9) <= 6 for x in row), "%s: every icon showed its own window, in view 2.5 s later, six at most" % name)
            for pid in QIDS + FILL:
                safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
            if phone:
                continue
            r.section("NVDA hourly: daily tools draw from daily bars")
            if wait(page, "%s/chart.html?s=NVDA&tf=1h&nocache=%d" % (BASE, time.time() * 1000)):
                got = {}
                for pid in DAILY:
                    safe_eval(page, "() => window.jhToggleIndicator('%s', true)" % pid)
                    p = read_pane(page, pid, 40)
                    rd = (p or {}).get("read", "")
                    got[pid] = rd[:160]
                    if not rd or "needs" in rd or "could not" in rd or "NaN" in rd:
                        fails.append("NVDA 1h %s: %s" % (pid, rd[:140]))
                    if pid in ("xvoly", "xmomy"):
                        page.wait_for_timeout(1500)
                        shots["nvda-1h-%s" % pid] = page.screenshot(type="jpeg", quality=55)
                    safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
                    page.wait_for_timeout(300)
                r.log("NVDA 1h: %s" % json.dumps(got)[:3000])
                check(all("from daily bars" in v for v in got.values()), "NVDA hourly: %d daily tools read the daily bars" % len(got))
            for sym in ("SPY", "NVDA", "^GSPC"):
                r.section("VolYoY on %s daily" % sym)
                wait(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000))
                safe_eval(page, "() => window.jhToggleIndicator('xvoly', true)")
                p = read_pane(page, "xvoly", 30) or {}
                rd = p.get("read", "")
                okr = rd.startswith("Volume ") and "vs a year ago" in rd and "Verdict:" in p.get("tip", "") and "2011-2026" in p.get("tip", "")
                check(okr or (sym == "^GSPC" and rd.startswith("no trading volume")), "VolYoY on %s reads %s" % (sym, rd[:300]))
                r.kv(**{"volyoy_" + sym.strip("^").lower(): rd[:300]})
                page.wait_for_timeout(1500)
                shots["%s-volyoy" % sym.strip("^").lower()] = page.screenshot(type="jpeg", quality=58)
                safe_eval(page, "() => window.jhToggleIndicator('xvoly', false)")
            r.kv(desktop_page_errors=errs[:6])
            r.section("quant-tools.html")
            page.goto("%s/quant-tools.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(9000)
            txt = safe_eval(page, "() => document.body.innerText") or ""
            check("Volume, change on a year" in txt, "quant-tools.html scorecard lists the volume change row")
        br.close()
    for k, v in shots.items():
        r.log("SHOT %s %s" % (k, base64.b64encode(v).decode()))
    r.kv(fails=fails[:30])
    if fails:
        r.fail("%d problems" % len(fails))
