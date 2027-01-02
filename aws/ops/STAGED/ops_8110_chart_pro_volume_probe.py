"""ops 8110 - read-only: is chart-pro's (the second chart's) volume right? (Khalid, Dec 16 15:12 UTC: "On the second chart i want you to
update the volume as bloomberg have it. I feel like theb volume on the second chart isnt accurate").

Opens chart-pro.html on SPY, AAPL, NVDA, QQQ and BTCUSD on 1D and 1W, records the volume bars it draws (the histogram's data), and
compares each finished day and week with Yahoo's consolidated volume (and Nasdaq's for the stocks, Coinbase's for Bitcoin). Read-only.
"""
import importlib.util
import json
import statistics
import sys
import time
import urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_s.loader.exec_module(p8040)
NAME = "ops_8110_chart_pro_volume_probe"
BASE = "https://justhodl.ai"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131 Safari/537.36", "Accept": "application/json"}

HOOK = """() => {
  if (window.__vhook) return true;
  const oc = NativeChart.createChart;
  NativeChart.createChart = function () {
    const ch = oc.apply(this, arguments), o = ch.addHistogramSeries;
    ch.addHistogramSeries = function (opts) {
      const s = o.apply(this, arguments), sd = s.setData;
      s.setData = function (d) {
        try { if (opts && opts.priceFormat && opts.priceFormat.type === 'volume') window.__vol = {sym: State.activeTicker, tf: JSON.parse(JSON.stringify(State.tf || {})),
          rows: (d || []).map(x => [typeof x.time === 'object' ? x.time.year + '-' + String(x.time.month).padStart(2, '0') + '-' + String(x.time.day).padStart(2, '0') : typeof x.time === 'number' ? new Date(x.time * 1000).toISOString().slice(0, 10) : String(x.time), x.value, x.color]), opts: JSON.parse(JSON.stringify(opts))}; } catch (e) {}
        return sd.apply(this, arguments);
      };
      return s;
    };
    return ch;
  };
  window.__vhook = true; return true;
}"""


def get_json(url, headers=None):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers or UA), timeout=40) as r:
            return json.loads(r.read().decode())
    except Exception as e:  # noqa: BLE001
        return {"_error": str(e)[:160]}


def yahoo(sym, interval):
    d = get_json("https://query1.finance.yahoo.com/v8/finance/chart/%s?range=2y&interval=%s" % (sym, interval))
    try:
        res = d["chart"]["result"][0]
        ts, q = res["timestamp"], res["indicators"]["quote"][0]
        gmt = res["meta"].get("gmtoffset", 0)
        return {datetime.fromtimestamp(t + gmt, tz=timezone.utc).strftime("%Y-%m-%d"): (q["volume"][i], q["close"][i]) for i, t in enumerate(ts) if q["volume"][i] is not None}
    except Exception:  # noqa: BLE001
        return {}


def nasdaq(sym, cls):
    frm = (datetime.now(timezone.utc) - timedelta(days=120)).strftime("%Y-%m-%d")
    d = get_json("https://api.nasdaq.com/api/quote/%s/historical?assetclass=%s&fromdate=%s&limit=100" % (sym, cls, frm))
    out = {}
    try:
        for row in d["data"]["tradesTable"]["rows"]:
            m, dd, y = row["date"].split("/")
            out["%s-%s-%s" % (y, m, dd)] = float(row["volume"].replace(",", ""))
    except Exception:  # noqa: BLE001
        pass
    return out


def coinbase():
    d = get_json("https://api.exchange.coinbase.com/products/BTC-USD/candles?granularity=86400")
    out = {}
    if isinstance(d, list):
        for t, lo, hi, op, cl, v in d:
            out[datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%d")] = (v, cl)
    return out


def compare(ours, ref, label, scale_close=False, skip_last=True):
    keys = sorted(k for k in ours if k in ref)
    if skip_last and keys:
        keys = keys[:-1]
    keys = keys[-60:]
    rat = []
    worst = []
    for k in keys:
        rv = ref[k][0] if isinstance(ref[k], tuple) else ref[k]
        if scale_close:
            rv = rv * ref[k][1]
        if not rv:
            continue
        x = ours[k] / rv
        rat.append(x)
        worst.append((abs(x - 1), k, round(ours[k]), round(rv)))
    worst.sort(reverse=True)
    if not rat:
        return "%s: no shared bars" % label
    within = sum(1 for x in rat if abs(x - 1) <= 0.02)
    return "%s: %d shared, median ours/ref %.3f, within 2%%: %d, worst %s" % (label, len(rat), statistics.median(rat), within, worst[:4])


with report(NAME) as r:
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        ctx = br.new_context(viewport={"width": 1600, "height": 900})
        page = ctx.new_page()
        for sym, ysym, ncls in (("SPY", "SPY", "etf"), ("AAPL", "AAPL", "stocks"), ("NVDA", "NVDA", "stocks"), ("QQQ", "QQQ", "etf"), ("BTCUSD", "BTC-USD", None)):
            for tf, yint in (("1D", "1d"), ("1W", "1wk")):
                r.section("%s %s" % (sym, tf))
                page.goto("%s/chart-pro.html?s=%s&tf=%s&nocache=%d" % (BASE, sym, tf, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                if not p8040.wait_pro(page, r.log, sym, True):
                    continue
                p8040.safe_eval(page, HOOK)
                p8040.safe_eval(page, "(s) => { window.__vol = null; ChartController.loadTicker(s); return true; }", sym)
                v = None
                for _ in range(60):
                    page.wait_for_timeout(1000)
                    v = p8040.safe_eval(page, "() => window.__vol")
                    if isinstance(v, dict) and v.get("rows"):
                        page.wait_for_timeout(2500)
                        v = p8040.safe_eval(page, "() => window.__vol")
                        break
                if not isinstance(v, dict) or not v.get("rows"):
                    r.warn("no volume drawn: %s" % v)
                    continue
                meta = p8040.safe_eval(page, "() => (document.getElementById('nch-meta-' + (State.activeChartPane || 0)) || {}).textContent || ''")
                rows = v["rows"]
                r.log("drawn %d volume bars %s..%s, tf %s, source: %s" % (len(rows), rows[0][0], rows[-1][0], v.get("tf"), str(meta)[:140]))
                r.log("last 8: %s" % [(x[0], round(x[1] or 0)) for x in rows[-8:]])
                zeros = sum(1 for x in rows[-250:] if not x[1])
                r.log("zero-volume bars in the last 250: %d" % zeros)
                ours = {x[0]: float(x[1] or 0) for x in rows}
                yv = yahoo(ysym, yint)
                if tf == "1W":
                    # Yahoo labels weeks by Monday too
                    pass
                r.log(compare(ours, yv, "vs Yahoo %s" % yint))
                if ncls and tf == "1D":
                    r.log(compare(ours, nasdaq(sym, ncls), "vs Nasdaq"))
                if sym == "BTCUSD" and tf == "1D":
                    cb = coinbase()
                    r.log(compare(ours, cb, "vs Coinbase coins"))
                    r.log(compare(ours, cb, "vs Coinbase dollars (coins x close)", scale_close=True))
                    # where in history do units jump?
                    vals = [x[1] or 0 for x in rows]
                    jumps = [(rows[i][0], round(vals[i - 1]), round(vals[i])) for i in range(1, len(vals)) if vals[i - 1] > 0 and vals[i] > 0 and (vals[i] / vals[i - 1] > 50 or vals[i - 1] / vals[i] > 50)]
                    r.log("100x-style jumps between neighbouring bars: %s" % jumps[:10])
                    yr = {}
                    for x in rows:
                        yr.setdefault(x[0][:4], []).append(x[1] or 0)
                    r.log("median volume by year: %s" % {k: round(statistics.median(v2)) for k, v2 in sorted(yr.items())})
        ctx.close()
        br.close()
    r.ok("probe done")
