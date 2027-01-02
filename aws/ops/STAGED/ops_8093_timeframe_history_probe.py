"""ops 8093 - read-only probe: every time frame on the main chart and on chart-pro, how far back and how current each goes.

Khalid, 2026-12-16 04:53 UTC: "4h time frame doesnt show full history it stops at 27 oct 26. 3m, m, w , D time frames work good but
i dont think all thebother onrle work".
For SPY, NVDA, BTC and EURUSD on chart.html: switch to each of the chart's intervals and record the number of bars, the first and last
bar, and the source line the chart reports. On chart-pro: the same for each interval button. Also the raw answers of the data
proxy's intraday routes for SPY, to see which source can give longer intraday history. Read-only.
"""
import importlib.util
import json
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_spec = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(p8040)

NAME = "ops_8093_timeframe_history_probe"
BASE = "https://justhodl.ai"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
TFS = ["1m", "3m", "5m", "15m", "30m", "45m", "1h", "2h", "4h", "12h", "1d", "2d", "3d", "5d", "1w", "2w", "1M", "3M"]
SYMS = ["SPY", "NVDA", "BTCUSD", "EURUSD"]

READ_JS = """(t) => {
  const ev = window.jhChartEvidence, d = window.lastBars || [];
  const iso = (x) => { if (x == null) return null; const n = typeof x === 'number' ? x : Date.parse(x) / 1000; return new Date(n * 1000).toISOString().slice(0, 16); };
  return {ev: ev ? {sym: ev.symbol, tf: ev.interval, src: String(ev.source || '').slice(0, 140)} : null, n: d.length,
          first: d.length ? iso(d[0].time) : null, last: d.length ? iso(d[d.length - 1].time) : null,
          src: String(window.lastSource || '').slice(0, 160)};
}"""


def fetch(url):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "justhodl-ops"})
        with urllib.request.urlopen(req, timeout=40) as r:
            return r.status, r.read()
    except Exception as e:  # noqa: BLE001
        return getattr(e, "code", 0), str(e).encode()[:200]


def bars_summary(raw):
    try:
        d = json.loads(raw)
    except Exception:  # noqa: BLE001
        return "not json: %s" % raw[:120]
    bars = d.get("bars") or d.get("results") or d.get("ohlc") or d.get("data") or []
    if not isinstance(bars, list) or not bars:
        return "keys %s, no bars, %s" % (list(d)[:8], json.dumps(d)[:200])
    def t(b):
        x = b.get("time") or b.get("t") if isinstance(b, dict) else b[0]
        if isinstance(x, (int, float)):
            x = x / 1000 if x > 1e12 else x
            return time.strftime("%Y-%m-%d %H:%M", time.gmtime(x))
        return str(x)
    return "%d bars %s -> %s; src %s" % (len(bars), t(bars[0]), t(bars[-1]), str(d.get("source") or d.get("src") or d.get("via") or "")[:80])


def main():
    with report(NAME) as r:
        r.section("1. data proxy intraday routes for SPY")
        for path in ["/yf-ohlc?symbol=SPY&range=2y&interval=60m", "/yf-ohlc?symbol=SPY&range=730d&interval=1h",
                     "/yf-ohlc?symbol=SPY&range=max&interval=60m", "/yf-ohlc?symbol=SPY&range=60d&interval=15m",
                     "/yf-ohlc?symbol=SPY&range=60d&interval=5m", "/yf-ohlc?symbol=SPY&range=7d&interval=1m",
                     "/yf-ohlc?symbol=BTC-USD&range=2y&interval=60m",
                     "/ohlc?ticker=SPY&mult=4&span=hour&days=1500", "/ohlc?ticker=SPY&mult=1&span=hour&days=730",
                     "/ohlc?ticker=SPY&mult=15&span=minute&days=90", "/ohlc?ticker=NVDA&mult=4&span=hour&days=1500"]:
            st, raw = fetch(PROXY + path)
            r.log("%s -> %s %s" % (path, st, bars_summary(raw) if st == 200 else raw[:160]))

        sp = p8040.ensure_playwright(r.log)
        table = []
        with sp() as p:
            br = p8040.launch(p, r.log)
            ctx = br.new_context(viewport={"width": 1440, "height": 900})
            page = ctx.new_page()
            r.section("2. main chart, every interval")
            for sym in SYMS:
                page.goto("%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                for _ in range(60):
                    if p8040.safe_eval(page, "() => !!(window.jhSetTf && (window.lastBars||[]).length)") is True:
                        break
                    page.wait_for_timeout(1000)
                for tf in TFS:
                    p8040.safe_eval(page, "(t) => { window.jhSetTf(t); return true; }", tf)
                    res, prev, stable = None, None, 0
                    for _ in range(45):
                        page.wait_for_timeout(1000)
                        res = p8040.safe_eval(page, READ_JS, tf)
                        if isinstance(res, dict) and res.get("ev") and res["ev"].get("tf") == tf:
                            key = (res["n"], res["first"], res["last"])
                            stable = stable + 1 if key == prev else 0
                            prev = key
                            if stable >= 2:
                                break
                    res = res if isinstance(res, dict) else {}
                    row = {"chart": "main", "sym": sym, "tf": tf, "n": res.get("n"), "first": res.get("first"), "last": res.get("last"),
                           "src": (res.get("ev") or {}).get("src") or res.get("src"), "evtf": (res.get("ev") or {}).get("tf")}
                    table.append(row)
                    r.log(json.dumps(row))

            r.section("3. chart-pro, every interval button")
            page.goto("%s/chart-pro.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            if p8040.wait_pro(page, r.log, "pro", True):
                page.wait_for_timeout(4000)
                p8040.draw(page, "SPY")
                labels = p8040.safe_eval(page, "() => [...document.querySelectorAll('#tf-bar .tf-btn[data-span]')].map(b => b.textContent.trim())") or []
                for lab in labels:
                    p8040.safe_eval(page, "(l) => { const b = [...document.querySelectorAll('#tf-bar .tf-btn[data-span]')].find(x => x.textContent.trim() === l); if (b) b.click(); return true; }", lab)
                    res, prev, stable = None, None, 0
                    for _ in range(40):
                        page.wait_for_timeout(1000)
                        res = p8040.safe_eval(page, """() => { const p = State.activeChartPane || 0, H = (State._charts || {})[p]; if (!H || !H.series) return null;
                          const d = H.series.data(); const iso = (x) => { const n = typeof x === 'number' ? x : (typeof x === 'object' ? Date.UTC(x.year, x.month - 1, x.day) / 1000 : Date.parse(x) / 1000); return new Date(n * 1000).toISOString().slice(0, 16); };
                          const m = document.getElementById('nch-meta-' + p);
                          return {n: d.length, first: d.length ? iso(d[0].time) : null, last: d.length ? iso(d[d.length - 1].time) : null, tf: JSON.stringify(State.tf), meta: m ? m.textContent.slice(0, 160) : null}; }""")
                        if isinstance(res, dict):
                            key = (res["n"], res["first"], res["last"])
                            stable = stable + 1 if key == prev else 0
                            prev = key
                            if stable >= 3:
                                break
                    row = {"chart": "pro", "sym": "SPY", "tf": lab, "n": (res or {}).get("n"), "first": (res or {}).get("first"), "last": (res or {}).get("last"),
                           "src": (res or {}).get("meta"), "evtf": (res or {}).get("tf")}
                    table.append(row)
                    r.log(json.dumps(row))
            ctx.close()
            br.close()
        r.section("4. table")
        for row in table:
            r.log("%-5s %-7s %-4s n=%-6s %s -> %s | %s" % (row["chart"], row["sym"], row["tf"], row["n"], row["first"], row["last"], (row["src"] or "")[:90]))
        r.ok("probe done: %d rows" % len(table))


if __name__ == "__main__":
    main()
