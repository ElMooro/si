"""ops 7990 - first run of justhodl-stock-signals 1.0.0 and live proof of the Signals tab on chart.html (desktop and phone).

Khalid 2026-12-15 16:39 UTC: "You should analyze and audit chart-pro bcs you will find a lot of things that would improve my system
exponentially". chart-pro's per-stock engine signals (valuation band, analysts, Congress, insiders, cheap vs peers, deep value, best
setups, engine alerts, upcoming events) now come from one small file per stock, shown in a Signals tab beside the main chart and as
price lines and marks on it.

1. waits for the function to be Active, checks its daily schedule, runs it once (RequestResponse)
2. reads data/stock-signals.json and a few cards
3. waits until justhodl.ai serves the new chart files, then opens chart.html in a real browser at desktop and phone size, opens the
   Signals tab and checks the rows, the hooks the chart engine calls, the data menu entry and page errors; screenshots go in the report.
Read-only apart from the one engine run.
"""
import base64
import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BASE = "https://justhodl.ai"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-stock-signals"
SYMS = ["MU", "NVDA", "AAPL"]


def ensure_playwright(log):
    try:
        import playwright  # noqa: F401
    except Exception:  # noqa: BLE001
        log("installing playwright")
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright"], check=True)
    from playwright.sync_api import sync_playwright
    return sync_playwright


def launch(p, log):
    try:
        return p.chromium.launch(channel="chrome", headless=True)
    except Exception as e:  # noqa: BLE001
        log("chrome channel unavailable (%s); installing chromium" % type(e).__name__)
        subprocess.run([sys.executable, "-m", "playwright", "install", "chromium", "--with-deps"], check=False)
        return p.chromium.launch(headless=True)


def fetch(url):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 jh-ops", "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        return resp.read().decode("utf-8", "replace")


TAB_JS = """() => {
  const rows = [...document.querySelectorAll('#jh-dp details.sg-s summary')].map(s => s.innerText.replace(/\\s+/g, ' ').trim().slice(0, 160));
  const notes = [...document.querySelectorAll('#jh-dp .dp-body .note')].map(n => n.innerText.slice(0, 200));
  const ly = [...document.querySelectorAll('#jh-dp [data-sig-layer]')].map(b => b.getAttribute('data-sig-layer') + (b.classList.contains('on') ? '+' : '-'));
  const btn = !!document.querySelector('#dtabs button[data-d=sig]');
  const menu = !!(window.JHDockMore && window.JHDockMore.MENU.some(s => s[1].some(i => i[0] === 'sig')));
  const head = document.querySelector('#jh-dp .dp-hd button[data-t=sig]');
  return {rows, notes: notes.slice(-3), layers: ly, tabButton: btn, menu, panelTab: !!head, bodyLen: (document.querySelector('#jh-dp .dp-body') || {innerText: ''}).innerText.length};
}"""


def main():
    import boto3
    from ops_report import report
    fails = []
    shots = {}
    with report("ops_7990_stock_signals_first_light_proof") as r:
        r.heading("ops 7990 - stock signals first run and live chart proof")
        lam = boto3.client("lambda", region_name="us-east-1")
        s3 = boto3.client("s3", region_name="us-east-1")
        r.section("1. the engine")
        state = None
        for i in range(60):
            try:
                c = lam.get_function_configuration(FunctionName=FN)
                state = (c.get("State"), c.get("LastUpdateStatus"))
                if state == ("Active", "Successful"):
                    break
            except lam.exceptions.ResourceNotFoundException:
                state = ("missing", None)
            time.sleep(20)
        r.kv(function_state=str(state))
        if state != ("Active", "Successful"):
            r.fail("function not ready")
            sys.exit(1)
        r.kv(memory=c.get("MemorySize"), timeout=c.get("Timeout"), description=c.get("Description", "")[:120])
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name="justhodl-stock-signals-daily")
            r.kv(schedule=sch.get("ScheduleExpression"), schedule_state=sch.get("State"))
        except Exception as e:  # noqa: BLE001
            fails.append("schedule")
            r.warn("schedule: %s" % str(e)[:200])
        out = None
        for attempt in range(3):
            t0 = time.time()
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
            body = resp["Payload"].read().decode()
            r.log("run %d: %.0f s, error=%s, %s" % (attempt + 1, time.time() - t0, resp.get("FunctionError"), body[:1500]))
            try:
                out = json.loads(body)
            except Exception:  # noqa: BLE001
                out = None
            if out and out.get("ok"):
                break
            time.sleep(20)
        if not (out and out.get("ok")):
            r.fail("engine run did not finish")
            sys.exit(1)
        r.section("2. what it wrote")
        idx = json.loads(s3.get_object(Bucket=BUCKET, Key="data/stock-signals.json")["Body"].read())
        r.kv(stocks=idx.get("n_stocks"), upcoming=idx.get("n_upcoming"), written=json.dumps(idx.get("written")), not_counted=", ".join(idx.get("not_counted") or []))
        for k, v in (idx.get("lists") or {}).items():
            r.log("list %-17s %4d  first: %s" % (k, v.get("n", 0), ", ".join(v.get("tickers", [])[:10])))
        for k, v in (idx.get("sources") or {}).items():
            r.log("source %-21s %-7s n=%-6s as_of %s%s" % (k, v.get("status"), v.get("n"), v.get("as_of"), " (" + v["feed_status"] + ")" if v.get("feed_status") else ""))
        for t in SYMS:
            try:
                cd = json.loads(s3.get_object(Bucket=BUCKET, Key="data/stock-signals/t/%s.json" % t)["Body"].read())
                r.log("%s: %s | lines %d marks %d upcoming %d | %s" % (t, json.dumps(cd.get("count")), len(cd.get("lines") or []), len(cd.get("marks") or []),
                                                                   len(cd.get("upcoming") or []), " / ".join(s["line"][:70] for s in cd.get("signals") or [])))
            except Exception as e:  # noqa: BLE001
                fails.append("card " + t)
                r.warn("card %s: %s" % (t, str(e)[:160]))
        r.section("3. live site")
        live = False
        for i in range(60):
            try:
                js = fetch("%s/jh-chart-signals.js?t=%d" % (BASE, time.time()))
                en = fetch("%s/jh-chart-engine.js?t=%d" % (BASE, time.time()))
                if "jhSignalLines" in js and "window.jhSignalLines(active, tf, kind)" in en:
                    live = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        r.kv(site_serves_new_files=live)
        if not live:
            r.fail("justhodl.ai does not serve the new chart files yet")
            sys.exit(1)
        sp = ensure_playwright(r.log)
        with sp() as p:
            br = launch(p, r.log)
            for label, vp, mobile in (("desktop", {"width": 1440, "height": 900}, False), ("phone", {"width": 390, "height": 844}, True)):
                ctx = br.new_context(viewport=vp, is_mobile=mobile, has_touch=mobile, device_scale_factor=2 if mobile else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:200]))
                for t in (SYMS if label == "desktop" else SYMS[:1]):
                    page.goto("%s/chart.html?s=%s&nocache=%d" % (BASE, t, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                    ready = False
                    for _ in range(90):
                        if page.evaluate("() => !!(window.JHSignals && window.jhDockPlus && window.jhSignalLines && (window.lastBars||[]).length && String(window.jhActive||'').toUpperCase().endsWith('%s'))" % t):
                            ready = True
                            break
                        page.wait_for_timeout(1000)
                    if not ready:
                        fails.append("%s %s not ready" % (label, t))
                        r.warn("%s %s: chart or module not ready" % (label, t))
                        continue
                    page.wait_for_timeout(5000)
                    if not mobile:
                        try:
                            page.keyboard.press("Shift+H")
                        except Exception:  # noqa: BLE001
                            pass
                    hooks = page.evaluate("() => { const a = window.jhActive; return {active: a, lines: window.jhSignalLines(a, '1d', 'candles'), marks: window.jhSignalMarks(window.lastBars, a, '1d', 'candles').length, last: (window.lastBars[window.lastBars.length-1]||{}).close}; }")
                    page.evaluate("() => window.jhDockPlus.open('sig')")
                    tab = None
                    for _ in range(30):
                        tab = page.evaluate(TAB_JS)
                        if tab["rows"] or "No JustHodl engine" in " ".join(tab["notes"]):
                            break
                        page.wait_for_timeout(1000)
                    r.log("%s %s: last %s, lines %s, marks %s" % (label, t, hooks.get("last"), json.dumps([(l["title"], l["px"]) for l in hooks.get("lines") or []]), hooks.get("marks")))
                    r.log("%s %s tab: button %s, menu %s, layers %s, rows %d" % (label, t, tab["tabButton"], tab["menu"], ",".join(tab["layers"]), len(tab["rows"])))
                    for row in tab["rows"]:
                        r.log("    " + row)
                    for n in tab["notes"]:
                        r.log("    note: " + n)
                    if not tab["rows"]:
                        fails.append("%s %s no rows" % (label, t))
                    if t == "MU" and not hooks.get("lines"):
                        fails.append("%s MU no lines" % label)
                    if not mobile and not tab["menu"]:
                        fails.append("menu entry")
                    page.wait_for_timeout(1500)
                    shots["%s-%s" % (label, t)] = page.screenshot(type="jpeg", quality=60)
                    if t == "MU" and not mobile:
                        page.evaluate("() => window.jhDockPlus.close()")
                        page.wait_for_timeout(1500)
                        shots["%s-%s-chart" % (label, t)] = page.screenshot(type="jpeg", quality=60)
                mine = [e for e in errs if "signal" in e.lower() or "jhSignal" in e]
                r.log("%s page errors: %d (%d from the signals file) %s" % (label, len(errs), len(mine), errs[:4]))
                if mine:
                    fails.append("%s page errors" % label)
                ctx.close()
            br.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), problem_list="; ".join(fails), screenshots=len(shots))
        if fails:
            r.warn("problems: " + "; ".join(fails))
        else:
            r.ok("stock signals engine ran, the Signals tab and chart lines work live on desktop and phone")
    sys.exit(0)


if __name__ == "__main__":
    main()
