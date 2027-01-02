"""ops 7681 - READ-ONLY diagnosis: why watchlist rows with a World Bank / BIS / FRED route still show no value.

Khalid 2026-12-12 21:23 UTC asked that every symbol in his imported watchlists show working data. ops 7643 drew bars for
worldbank:/bisfx:/fred: routes with window.jhKlines one call at a time, but ops 7644 found the same kind of rows blank
in the watchlist panel ("no bars under worldbank:..."). This op, on https://justhodl.ai/chart.html (fresh browser,
not signed in), calls jhKlines and JHChartCatalog.klines on a few routes before and after opening one list, and logs
the /series responses the page receives (status only). Writes nothing.
"""
from pathlib import Path
import importlib.util
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
_spec = importlib.util.spec_from_file_location("ops6846", str(ROOT / "aws" / "ops" / "STAGED" / "ops_6846_sp500_chart_route_audit.py"))
A = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(A)
BASE = A.BASE

ROUTES = ["worldbank:TM.VAL.MRCH.XD.WD:JP", "worldbank:SL.UEM.TOTL.ZS:BH", "worldbank:BN.CAB.XOKA.GD.ZS:FR",
          "bisfx:XDR:EUR:D", "fred:BPBLTT01USQ188S", "FRED:WALCL"]
IDS = ["ECONOMICS:JPIPRI", "ECONOMICS:USCBBS", "ECONOMICS:EUCBBS", "FX_IDC:XDREUR", "NASDAQ:BKX", "NASDAQ:KRX", "ECONOMICS:FRCAG"]
DIAG = r"""async (routes) => { const out = [];
  for (const t of routes) { const t0 = Date.now(); let a = null, b = null;
    try { const r = await window.jhKlines(t, '1d'); a = Array.isArray(r) ? ('array ' + r.length) : (r ? ('obj ' + Object.keys(r).join(',')) : String(r)); } catch (e) { a = 'throw ' + String(e).slice(0, 120); }
    try { const c = window.JHChartCatalog && await window.JHChartCatalog.klines(t, '1d', true); b = c ? ((c.d ? c.d.length : '?') + ' | ' + String(c.src || '').slice(0, 160)) : String(c); } catch (e) { b = 'throw ' + String(e).slice(0, 120); }
    out.push([t, a, b, Date.now() - t0]); }
  return out; }"""
ROUTEOF = r"""(ids) => ids.map(id => { let r = null; try { r = typeof window.jhWatchlistRoute === 'function' ? window.jhWatchlistRoute(id) : 'no router'; } catch (e) { r = 'throw ' + String(e).slice(0, 100); } return [id, r]; })"""
MODS = r"""() => ({series: typeof window.JHObservationSeries, cache: typeof window.JHObservationCache, catalog: typeof window.JHChartCatalog, expr: typeof window.JHChartExpr})"""
OPENLIST = r"""(name) => { const W = window.JHTvWatchlist; W.show(); const L = W.lists().filter(x => x.name.indexOf(name) === 0)[0]; if (!L) return null; W.open(L.id); return L; }"""
CELLS = r"""() => Array.from(document.querySelectorAll('#jhwl .wl-row[data-id]')).slice(0, 15).map(r => { const c = r.querySelector('.wl-c[data-k="last"]') || r.querySelector('.wl-c');
  return [r.getAttribute('data-id'), c ? (c.textContent || '').trim() : '', c ? (c.getAttribute('title') || '').slice(0, 90) : '']; })"""


def main():
    from ops_report import report
    with report("ops_7681_watchlist_route_diag") as r:
        r.heading("ops 7681 - why routed watchlist rows stay blank (read-only)")
        sp = A.ensure_playwright(r.log)
        with sp() as p:
            br = A.launch(p, r.log)
            page = br.new_page(viewport={"width": 1440, "height": 1000})
            errors, series = [], []
            page.on("pageerror", lambda e: errors.append(str(e)[:200]))
            def onresp(resp):
                u = resp.url
                if "/series?" in u or "/bars" in u or "worldbank" in u.lower():
                    series.append((time.strftime("%H:%M:%S"), resp.status, u.split("?")[0][-40:] + "?" + u.split("?", 1)[1][:80] if "?" in u else u[-90:]))
            page.on("response", onresp)
            page.on("requestfailed", lambda q: series.append((time.strftime("%H:%M:%S"), "FAILED " + str(q.failure)[:60], q.url[-110:])) if ("/series?" in q.url) else None)
            page.goto("%s/chart.html?nocache=%d" % (BASE, int(time.time())), wait_until="domcontentloaded", timeout=120000)
            for _ in range(90):
                if page.evaluate("() => typeof window.jhKlines === 'function' && !!(window.JHTvWatchlist && window.JHTvWatchlist.lists)"):
                    break
                page.wait_for_timeout(1000)
            page.wait_for_timeout(8000)
            r.log("modules: %s" % page.evaluate(MODS))
            for row in page.evaluate(ROUTEOF, IDS):
                r.log("route %-22s -> %s" % (row[0], row[1]))
            r.log("series responses during load: %d; first: %s" % (len(series), series[:6]))
            n0 = len(series)
            for row in page.evaluate(DIAG, ROUTES):
                r.log("before list %-34s jhKlines=%s | catalog=%s | %d ms" % tuple(row))
            r.log("series responses for those calls: %s" % series[n0:n0 + 14])
            L = page.evaluate(OPENLIST, "Country Import Prices")
            r.log("opened %s" % (L and L.get("name")))
            n1 = len(series)
            page.wait_for_timeout(40000)
            r.log("series responses while the list loads (40 s): %d; statuses %s" % (len(series) - n1, sorted(set(str(x[1]) for x in series[n1:]))))
            r.log("  sample: %s" % series[n1:n1 + 12])
            for c in page.evaluate(CELLS):
                r.log("  row %s" % c)
            for row in page.evaluate(DIAG, ROUTES[:3]):
                r.log("after list %-34s jhKlines=%s | catalog=%s | %d ms" % tuple(row))
            r.kv(series_total=len(series), page_errors=len(errors))
            r.log("page errors: %s" % errors[:4])
            br.close()


if __name__ == "__main__":
    main()
