"""ops 8042 - read-only live proof: EURUSD and gold futures are current again on both charts.

ops 8041 found the data proxy /yf-ohlc served old warehouse copies with no age check: EURUSD=X ended 2026-10-02, GC=F 2026-12-11,
^VIX 2026-09-04, while Yahoo had today. Commit 1644ccbf adds stale-tail.js: a daily read whose bank is behind gets Yahoo's newer
days when Yahoo agrees with the bank on the days both have. Coordinator ask 2026-12-15 19:58 UTC: close both gaps, on the main
chart too. This checks:
  1. the deployed Worker answers /yf-ohlc for the stale symbols to a current day, and names the tail;
  2. symbols that were already current, and a stock, are unchanged;
  3. the main chart (chart.html window.jhKlines) and chart-pro draw EURUSD and gold futures to a current day.
Read-only.
"""
import json
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_8042_fx_gold_tail_proof"
BASE = "https://justhodl.ai"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
STALE = ["EURUSD=X", "GC=F", "^VIX"]
STEADY = ["USDJPY=X", "AUDUSD=X", "DX-Y.NYB", "SPY"]
MAIN = ["EURUSD", "EURUSD=X", "FX:EURUSD", "GC=F", "COMEX:GC1!", "TVC:GOLD", "VIX", "CL1!"]
PRO = ["FX:EURUSD", "EURUSD", "COMEX:GC1!", "GC1!", "TVC:GOLD", "VIX", "NYMEX:CL1!"]


def day(t):
    if isinstance(t, (int, float)):
        return datetime.fromtimestamp(t / 1000 if t > 1e12 else t, timezone.utc).strftime("%Y-%m-%d")
    return str(t)[:10]


def recent():
    now = datetime.now(timezone.utc)
    back = 1 if now.weekday() != 0 else 3
    return (now - timedelta(days=back)).strftime("%Y-%m-%d")


def proxy(sym):
    url = PROXY + "/yf-ohlc?symbol=" + urllib.request.quote(sym) + "&range=1y&interval=1d&nocache=%d" % (time.time() * 1000)
    try:
        d = json.loads(urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=40).read().decode())
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)[:120]}
    bars = d.get("bars") or []
    last = bars[-1] if bars else None
    out = {"n": len(bars), "last": day(last.get("time") if isinstance(last, dict) else last[0]) if last else None,
           "close": last.get("close") if isinstance(last, dict) else None}
    out.update({k: v for k, v in d.items() if k != "bars" and (k.startswith("tail") or k in ("source", "warehouse_key"))})
    return out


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


sys.path.insert(0, str(ROOT / "aws" / "ops" / "STAGED"))
import importlib.util  # noqa: E402
_spec = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(p8040)


def main():
    fails = []
    want = recent()
    with report(NAME) as r:
        r.section("1. data proxy /yf-ohlc, symbols that were stale")
        deployed = False
        for _ in range(40):  # the Worker deploy may still be running
            res = proxy("EURUSD=X")
            if (res.get("last") or "") >= want:
                deployed = True
                break
            time.sleep(30)
        r.kv(wanted_last_day_at_least=want, worker_serves_tail=deployed)
        for s in STALE:
            res = proxy(s)
            r.log("%-10s %s" % (s, json.dumps(res)))
            if (res.get("last") or "") < want:
                fails.append("%s still ends %s" % (s, res.get("last")))
        r.section("2. symbols that were already current, unchanged")
        for s in STEADY:
            res = proxy(s)
            r.log("%-10s %s" % (s, json.dumps(res)))
            if (res.get("last") or "") < want:
                fails.append("%s ends %s" % (s, res.get("last")))
            if res.get("tail_added"):
                r.warn("%s got a tail though it was current" % s)
        sp = ensure_playwright(r.log)
        with sp() as p:
            br = launch(p, r.log)
            ctx = br.new_context(viewport={"width": 1440, "height": 900})
            page = ctx.new_page()
            page.goto("%s/chart.html?s=SPY" % BASE, wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(7000)
            page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if p8040.safe_eval(page, "() => typeof window.jhKlines === 'function'") is True:
                    break
                page.wait_for_timeout(1000)
            r.section("3. main chart (window.jhKlines)")
            for s in MAIN:
                res = p8040.safe_eval(page, p8040.MAIN_JS, s)
                r.log("main %-12s %s" % (s, json.dumps(res)))
                if s in ("EURUSD", "FX:EURUSD", "GC=F", "COMEX:GC1!") and (res.get("last") or "") < want:
                    fails.append("main chart %s ends %s" % (s, res.get("last")))
            r.section("4. chart-pro")
            page.goto("%s/chart-pro.html?s=NVDA&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            if p8040.wait_pro(page, r.log, "pro", True):
                page.wait_for_timeout(6000)
                for s in PRO:
                    res = p8040.draw(page, s)
                    cap = res.get("cap") or {}
                    r.log("pro  %-12s %s · opens %s" % (s, p8040.short(res), res.get("vr")))
                    if s in ("FX:EURUSD", "COMEX:GC1!") and (cap.get("last") or "") < want:
                        fails.append("chart-pro %s ends %s" % (s, cap.get("last")))
            else:
                fails.append("chart-pro never ready")
            ctx.close()
            br.close()
        r.kv(failures=fails)
        if fails:
            r.fail("; ".join(fails))
            sys.exit(1)


main()
