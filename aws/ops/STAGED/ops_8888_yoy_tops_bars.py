"""ops 8888 - READ-ONLY: daily bars exactly as chart.html reads them, for tuning the year-ago views on the RS line against Bitcoin tops.

Khalid 2026-12-21 16:36 UTC: "I think the change over a year ago and yoy % needs to.be tunning against history bcs they are supposed to market bitcoin top perfectly".
Writes aws/ops/reports/8888-yoy-tops-bars.json.gz. Writes nothing public.

(Based on ops 8011:

Khalid 2026-12-15 21:08 UTC: the desktop chart's pattern indicator "missed very clear obvious double tops, double
bottoms"; he wants only the clear ones (Darvas box, Wyckoff accumulation / distribution / spring / upthrust, double
tops / bottoms, head and shoulders both ways, price ceiling, price floor), researched and tested on past charts.
This loads https://justhodl.ai/chart.html in a real browser and asks the chart's own loader (window.jhKlines(sym,'1d'))
for full daily history of a fixed basket (S&P 500 first), so the detector is tested on the very bars the chart draws.
Writes aws/ops/reports/8888-yoy-tops-bars.json.gz (columns per symbol: day number, open, high, low, close, volume).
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

SYMS = ["BTC-USD", "ETH-USD", "^GSPC", "SPY", "QQQ", "^NDX", "LTC-USD", "XRP-USD", "GLD", "NVDA", "TSLA", "COIN", "MSTR", "AAPL"]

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
    with report("ops_8888_yoy_tops_bars") as r:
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
        dest = ROOT / "aws" / "ops" / "reports" / "8888-yoy-tops-bars.json.gz"
        dest.write_bytes(gzip.compress(json.dumps({"note": "Daily bars as chart.html's window.jhKlines(sym,'1d') returned them on %s; t = days since 1970-01-01." % time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime()), "bars": out}, separators=(",", ":")).encode(), 9))
        import base64 as _b64
        _b = _b64.b64encode(dest.read_bytes()).decode()
        r.lines.append("<!-- DATA 8888-yoy-tops-bars.json.gz %d bytes" % dest.stat().st_size)
        for _i in range(0, len(_b), 3000):
            r.lines.append(_b[_i:_i + 3000])
        r.lines.append("DATA-END -->")
        r.kv(symbols_saved=len(out), symbols_short=len(short), file_bytes=dest.stat().st_size, short=json.dumps(short))
    if "BTC-USD" not in out or "SPY" not in out:
        sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    main()
