"""ops 7643 - READ-ONLY: do the chart routes of empty watchlist rows draw bars, and do the US rows ops 7641 missed have data?

Khalid 2026-12-12 21:23 UTC: "Make sure you have all my watchlists imported and all the data inside them work properly.
They might be named differently or under a different ticker".
ops 7641/7642 showed: a row's price only tries the id, the bare symbol and futures forms (jh-tv-watchlist.js barCands); the
route the chart itself uses for the id (jhWatchlistRoute: worldbank:, imf:, FRED:, cboeindex:, yahoo-style listings ...) is
never tried, so ~2,900 rows stay blank though a click may chart them. And the US listings ops 7641 counted as empty were
asked six at a time; asked one at a time (ops 7642) common stocks answer in about a second.
This op, on https://justhodl.ai/chart.html in a fresh browser (not signed in):
  1. calls jhKlines on a sample of 5 routes per route kind (aws/ops/STAGED/ops_7643_inputs.json "routes");
  2. calls jhKlines one at a time on every US stock/fund row ops 7641 counted as empty (618), and PROXY /quotes for them.
Writes nothing.
"""
from pathlib import Path
import importlib.util
import json
import sys
import time
import urllib.parse

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
_spec = importlib.util.spec_from_file_location("ops6846", str(ROOT / "aws" / "ops" / "STAGED" / "ops_6846_sp500_chart_route_audit.py"))
A = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(A)
BASE, PROXY = A.BASE, A.PROXY
INPUTS = json.loads((ROOT / "aws" / "ops" / "STAGED" / "ops_7643_inputs.json").read_text())

KL = r"""async (t) => { const t0 = Date.now(); const day = (b) => { if (!b) return null; let v = b.time; if (v && typeof v === 'object') return v.year + '-' + String(v.month).padStart(2, '0') + '-' + String(v.day).padStart(2, '0');
  if (typeof v === 'number') return new Date(v * (v < 1e11 ? 1000 : 1)).toISOString().slice(0, 10); return String(v).slice(0, 10); };
  try { const p = (window.JHChartExpr && window.JHChartExpr.isExpr && window.JHChartExpr.isExpr(t)) ? window.JHChartExpr.evaluate(t) : window.jhKlines(t, '1d');
  const r = await Promise.race([Promise.resolve(p), new Promise(res => setTimeout(() => res('__to'), 45000))]);
  if (r === '__to') return [t, 'timeout', 0, null, Date.now() - t0]; const b = Array.isArray(r) ? r : r && (r.bars || r.data || r.d) || null;
  return [t, b && b.length ? 'bars' : 'empty', b ? b.length : 0, b && b.length ? day(b[b.length - 1]) : null, Date.now() - t0]; }
  catch (e) { return [t, 'threw ' + String(e && e.message || e).slice(0, 60), 0, null, Date.now() - t0]; } }"""


def main():
    from ops_report import report
    with report("ops_7643_watchlist_route_bars") as r:
        r.heading("ops 7643 - chart routes of empty watchlist rows, and the US rows one at a time (read-only)")
        routes, us = INPUTS["routes"], INPUTS["us"]
        if not routes or not us:
            r.fail("inputs missing")
            sys.exit(1)
        live = {}
        tick = [u.split(":")[1] for u in us]
        for k in range(0, len(tick), 50):
            try:
                live.update(A.get(PROXY + "/quotes?tickers=" + urllib.parse.quote(",".join(tick[k:k + 50])), 60).get("tickers") or {})
            except Exception as exc:  # noqa: BLE001
                r.warn("quotes batch %d: %s" % (k, exc))
        sp = A.ensure_playwright(r.log)
        out = {"routes": [], "us": []}
        with sp() as p:
            br = A.launch(p, r.log)
            page = br.new_page(viewport={"width": 1440, "height": 900})
            page.goto("%s/chart.html?nocache=%d" % (BASE, int(time.time())), wait_until="domcontentloaded", timeout=120000)
            for _ in range(90):
                if page.evaluate("() => typeof window.jhKlines === 'function'"):
                    break
                page.wait_for_timeout(1000)
            page.wait_for_timeout(5000)
            r.section("1. routes the chart uses for empty rows")
            for rid, route in routes:
                res = page.evaluate(KL, route)
                out["routes"].append([rid] + res)
                r.log("%-28s -> %-44s %s %d %s %d ms" % (rid[:28], route[:44], res[1], res[2], res[3], res[4]))
            r.section("2. US stock and fund rows, one at a time")
            t0 = time.time()
            for n, u in enumerate(us):
                if time.time() - t0 > 40 * 60:
                    r.warn("time cap at %d" % n)
                    break
                res = page.evaluate(KL, u.split(":")[1])
                lq = live.get(u.split(":")[1]) or {}
                out["us"].append([u] + res + [lq.get("price") or lq.get("last") or lq.get("p")])
            st = {}
            for x in out["us"]:
                key = (x[2], bool(x[6]))
                st[str(key)] = st.get(str(key), 0) + 1
            r.log("US rows: %d tried; (bars?, live price?) -> %s" % (len(out["us"]), st))
            r.log("no bars and no live price: %s" % [x[0] for x in out["us"] if x[2] != "bars" and not x[6]][:80])
            r.log("bars but stale (last bar before 2026-11-01): %s" % [(x[0], x[4]) for x in out["us"] if x[2] == "bars" and (x[4] or "") < "2026-11-01"][:60])
            br.close()
        A.embed(r, "routebars", out)
        r.kv(routes=len(out["routes"]), routes_with_bars=sum(1 for x in out["routes"] if x[2] == "bars"), us=len(out["us"]),
             us_bars=sum(1 for x in out["us"] if x[2] == "bars"), us_live=sum(1 for x in out["us"] if x[6]))


if __name__ == "__main__":
    main()
