"""ops 8011 - READ-ONLY: daily bars exactly as chart.html reads them, for the chart pattern rebuild.

Khalid 2026-12-15 21:08 UTC: the desktop chart's pattern indicator "missed very clear obvious double tops, double
bottoms"; he wants only the clear ones (Darvas box, Wyckoff accumulation / distribution / spring / upthrust, double
tops / bottoms, head and shoulders both ways, price ceiling, price floor), researched and tested on past charts.
This loads https://justhodl.ai/chart.html in a real browser and asks the chart's own loader (window.jhKlines(sym,'1d'))
for full daily history of a fixed basket (S&P 500 first), so the detector is tested on the very bars the chart draws.
Writes aws/ops/reports/8011-pattern-bars.json.gz (columns per symbol: day number, open, high, low, close, volume).
Writes nothing public.
"""
from pathlib import Path
import gzip
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
_spec = importlib.util.spec_from_file_location("ops6846", str(ROOT / "aws" / "ops" / "STAGED" / "ops_6846_sp500_chart_route_audit.py"))
A = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(A)

SYMS = ["^GSPC", "SPY", "QQQ", "IWM", "DIA", "^NDX", "^DJI",
        "AAPL", "MSFT", "NVDA", "AMZN", "META", "GOOGL", "TSLA", "NFLX", "AMD", "INTC", "CSCO", "ORCL", "IBM", "ADBE", "CRM",
        "AVGO", "QCOM", "TXN", "MU", "JPM", "BAC", "GS", "WFC", "C", "MS", "XOM", "CVX", "COP", "SLB", "OXY", "JNJ", "PFE",
        "MRK", "UNH", "LLY", "ABBV", "KO", "PEP", "WMT", "COST", "HD", "LOW", "MCD", "NKE", "SBUX", "DIS", "BA", "CAT", "DE",
        "GE", "F", "GM", "T", "VZ", "GLD", "SLV", "USO", "TLT", "XLF", "XLE", "XLK", "SMH", "XLU", "XLV", "XHB", "KRE", "EEM",
        "EWZ", "FXI", "GDX", "BTC-USD", "SMCI", "PLTR", "SHOP", "ROKU", "ZM", "PYPL", "BABA", "COIN"]

LOAD = r"""async (sym) => {
  try {
    const r = await Promise.race([Promise.resolve(window.jhKlines(sym, '1d')), new Promise((res) => setTimeout(() => res('__to'), 45000))]);
    if (r === '__to') return { sym, err: 'timeout' };
    const b = Array.isArray(r) ? r : (r && (r.bars || r.data || r.d)) || [];
    const day = (v) => { if (v && typeof v === 'object') return Math.round(Date.UTC(v.year, v.month - 1, v.day) / 86400000);
      if (typeof v === 'number') return Math.floor((v < 1e11 ? v : v / 1000) / 86400); return Math.floor(Date.parse(String(v)) / 86400000); };
    const rd = (x) => (x == null || !isFinite(x)) ? null : Number(Number(x).toPrecision(7));
    const o = { sym, n: b.length, src: window.jhChartEvidence && window.jhChartEvidence.source || null, t: [], o: [], h: [], l: [], c: [], v: [] };
    for (const x of b) { o.t.push(day(x.time)); o.o.push(rd(x.open)); o.h.push(rd(x.high)); o.l.push(rd(x.low)); o.c.push(rd(x.close)); o.v.push(x.volume == null ? null : Math.round(x.volume)); }
    return o;
  } catch (e) { return { sym, err: String(e && e.message || e).slice(0, 200) }; } }"""


def main():
    from ops_report import report
    with report("ops_8011_chart_pattern_bars") as r:
        out, short = {}, []
        sp = A.ensure_playwright(r.log)
        with sp() as p:
            br = A.launch(p, r.log)
            page = br.new_page(viewport={"width": 1440, "height": 900})
            page.goto("%s/chart.html?nocache=%d" % (A.BASE, int(time.time())), wait_until="domcontentloaded", timeout=120000)
            for _ in range(120):
                if page.evaluate("() => typeof window.jhKlines === 'function'"):
                    break
                page.wait_for_timeout(1000)
            page.wait_for_timeout(5000)
            for s in SYMS:
                res = page.evaluate(LOAD, s)
                if res.get("err") or res.get("n", 0) < 300:
                    short.append([s, res.get("err"), res.get("n")])
                    r.log("%s: %s" % (s, res.get("err") or ("only %s bars" % res.get("n"))))
                    continue
                out[s] = res
                r.log("%s: %d bars from day %d to %d" % (s, res["n"], res["t"][0], res["t"][-1]))
            br.close()
        dest = ROOT / "aws" / "ops" / "reports" / "8011-pattern-bars.json.gz"
        dest.write_bytes(gzip.compress(json.dumps({"note": "Daily bars as chart.html's window.jhKlines(sym,'1d') returned them on %s; t = days since 1970-01-01." % time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime()), "bars": out}, separators=(",", ":")).encode(), 9))
        r.kv(symbols_saved=len(out), symbols_short=len(short), file_bytes=dest.stat().st_size, short=json.dumps(short))
    if len(out) < 40:
        sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    main()
