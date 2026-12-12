"""ops 7642 - READ-ONLY: do watchlist rows that ops 7641 counted as empty really show no price on the live chart page?

Khalid 2026-12-12 21:23 UTC: "Make sure you have all my watchlists imported and all the data inside them work properly."
ops 7641 found 1,437 of 1,521 NASDAQ rows and 218 of 279 NYSE rows with neither a /quote price nor chart bars, which does
not match what the page shows for common stocks. This op measures, on https://justhodl.ai/chart.html in a fresh browser
(not signed in, so nothing is saved to any account):
  1. PROXY /quote?ids= with the venue id and the bare ticker, and PROXY /quotes?tickers= (the live price path), for a sample;
  2. window.jhKlines(ticker, '1d') one at a time, with the time it took and the proxy responses it caused;
  3. the real watchlist panel: open the copied lists "Real Estate" and "Banking Sector", let the page load the rows the way
     it does for him, and read each row's last-price cell.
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
SAMPLE = ["NASDAQ:AAL", "NASDAQ:AAOI", "NASDAQ:AAXJ", "NASDAQ:ADP", "NYSE:ABBV", "NYSE:A", "NYSE:AMT", "NYSE:ADM",
          "AMEX:AEMB", "AMEX:AGOV", "NASDAQ:AAPL", "AMEX:SPY", "NASDAQ:QQQ"]
LISTS = ["Real Estate", "Banking Sector"]

KL = r"""async (t) => { const t0 = Date.now(); try { const r = await Promise.race([Promise.resolve(window.jhKlines(t, '1d')), new Promise(res => setTimeout(() => res('__to'), 60000))]);
  if (r === '__to') return [t, 'timeout', 0, Date.now() - t0]; const b = Array.isArray(r) ? r : r && (r.bars || r.data || r.d) || null; return [t, b && b.length ? 'bars' : 'empty', b ? b.length : 0, Date.now() - t0]; }
  catch (e) { return [t, 'threw ' + String(e && e.message || e).slice(0, 80), 0, Date.now() - t0]; } }"""
OPENLIST = r"""(name) => { const W = window.JHTvWatchlist; W.show(); const L = W.lists().filter(x => x.name.indexOf(name) === 0)[0]; if (!L) return null; W.open(L.id); return L; }"""
CELLS = r"""() => Array.from(document.querySelectorAll('#jhwl .wl-row[data-id]')).map(r => { const c = r.querySelector('.wl-c[data-k="last"]') || r.querySelector('.wl-c');
  return [r.getAttribute('data-id'), c ? (c.textContent || '').trim() : '', c ? (c.getAttribute('title') || '') : '']; })"""
SCROLL = r"""() => { const b = document.querySelector('#jhwl .wl-body') || document.querySelector('#jhwl [class*=body]'); if (!b) return -1; b.scrollTop += 400; return b.scrollTop; }"""


def main():
    from ops_report import report
    with report("ops_7642_watchlist_rows_live") as r:
        r.heading("ops 7642 - are the empty watchlist rows really empty on the live page (read-only)")
        r.section("1. proxy answers for a sample")
        try:
            q1 = A.get(PROXY + "/quote?ids=" + urllib.parse.quote(",".join(SAMPLE)), 90).get("quotes") or {}
            q2 = A.get(PROXY + "/quote?ids=" + urllib.parse.quote(",".join(s.split(":")[1] for s in SAMPLE)), 90).get("quotes") or {}
            q3 = A.get(PROXY + "/quotes?tickers=" + urllib.parse.quote(",".join(s.split(":")[1] for s in SAMPLE)), 90).get("tickers") or {}
        except Exception as exc:  # noqa: BLE001
            r.fail("proxy unreachable: %s" % exc)
            sys.exit(1)
        for s in SAMPLE:
            t = s.split(":")[1]
            a, b, c = q1.get(s) or {}, q2.get(t) or {}, q3.get(t) or {}
            r.log("%-12s /quote venue ok=%s %s | /quote bare ok=%s %s | /quotes last=%s" % (s, a.get("ok"), a.get("last_date") or a.get("error", ""), b.get("ok"), b.get("last_date") or b.get("error", ""), c.get("price") or c.get("last") or c.get("p")))
        sp = A.ensure_playwright(r.log)
        with sp() as p:
            br = A.launch(p, r.log)
            page = br.new_page(viewport={"width": 1440, "height": 1000})
            errors, bad = [], {}
            page.on("pageerror", lambda e: errors.append(str(e)[:200]))
            page.on("response", lambda resp: (resp.status >= 400 and "workers.dev" in resp.url) and bad.__setitem__(resp.url.split("?")[0].split(".dev")[-1] + " " + str(resp.status), bad.get(resp.url.split("?")[0].split(".dev")[-1] + " " + str(resp.status), 0) + 1))
            page.goto("%s/chart.html?nocache=%d" % (BASE, int(time.time())), wait_until="domcontentloaded", timeout=120000)
            for _ in range(90):
                if page.evaluate("() => typeof window.jhKlines === 'function' && !!(window.JHTvWatchlist && window.JHTvWatchlist.lists)"):
                    break
                page.wait_for_timeout(1000)
            page.wait_for_timeout(5000)
            r.section("2. the chart loader, one ticker at a time")
            for s in SAMPLE[:10]:
                t, st, n, ms = page.evaluate(KL, s.split(":")[1])
                r.log("jhKlines(%s): %s, %d bars, %d ms" % (t, st, n, ms))
            r.section("3. the real watchlist panel")
            for name in LISTS:
                L = page.evaluate(OPENLIST, name)
                if not L:
                    r.warn("list %s not found among %d lists" % (name, len(page.evaluate("() => window.JHTvWatchlist.lists()"))))
                    continue
                for k in range(16):
                    page.wait_for_timeout(5000)
                    page.evaluate(SCROLL)
                rows = page.evaluate(CELLS)
                priced = [x for x in rows if x[1] and x[1] not in ("—", "…")]
                r.log("%s: %d rows in panel, %d show a price; empty: %s" % (L["name"][:40], len(rows), len(priced), [(x[0], x[1], x[2][:60]) for x in rows if x not in priced][:12]))
                r.log("  priced sample: %s" % priced[:8])
            r.log("proxy responses >= 400: %s" % dict(sorted(bad.items(), key=lambda kv: -kv[1])[:12]))
            r.log("page errors: %d %s" % (len(errors), errors[:4]))
            br.close()


if __name__ == "__main__":
    main()
