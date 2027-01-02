"""ops 7644 - READ-ONLY live proof: after commit 0df80a2f do the watchlist rows that were blank now show data?

Khalid 2026-12-12 21:23 UTC: "Make sure you have all my watchlists imported and all the data inside them work properly.
They might be named differently or under a different ticker".
0df80a2f changed jh-tv-watchlist.js: a row's price now tries the route the chart itself uses for the id (World Bank, IMF,
FRED, OECD ... codes behind TradingView ECONOMICS: ids), stops borrowing a same-named instrument from another exchange,
and tops up lists from newer TradingView captures. This op, on https://justhodl.ai/chart.html in a fresh browser (not
signed in, so the lists seed from data/tv-watchlists.json): checks the served script is the new one, opens five of his
lists whose rows were blank in ops 7641, lets the rows load, and counts rows with a price. Writes nothing.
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

# name prefix, rows blank in ops 7641 (of rows)
LISTS = [("Country Import Prices", 59), ("Central Bank Balance Sheet", 89), ("Current Account to GDP", 26),
         ("Special Drawing Rights", 57), ("Banking Sector", 129)]
OPENLIST = r"""(name) => { const W = window.JHTvWatchlist; W.show(); const L = W.lists().filter(x => x.name.indexOf(name) === 0)[0]; if (!L) return null; W.open(L.id); return L; }"""
CELLS = r"""() => Array.from(document.querySelectorAll('#jhwl .wl-row[data-id]')).map(r => { const c = r.querySelector('.wl-c[data-k="last"]') || r.querySelector('.wl-c');
  return [r.getAttribute('data-id'), c ? (c.textContent || '').trim() : '', c ? (c.getAttribute('title') || '') : '']; })"""
SCROLL = r"""() => { const b = document.querySelector('#jhwl .wl-body') || document.querySelector('#jhwl [class*=body]'); if (!b) return -1; b.scrollTop += 400; return b.scrollTop; }"""
NEWJS = r"""async () => { const s = Array.from(document.scripts).map(x => x.src).filter(x => x.indexOf('jh-tv-watchlist.js') >= 0)[0];
  if (!s) return 'no script tag'; const t = await (await fetch(s, {cache: 'no-store'})).text(); return (t.indexOf('function topUpTV') >= 0 ? 'new' : 'old') + ' ' + s.split('/').pop(); }"""


def main():
    from ops_report import report
    with report("ops_7644_watchlist_panel_proof") as r:
        r.heading("ops 7644 - live proof: blank watchlist rows after 0df80a2f (read-only)")
        sp = A.ensure_playwright(r.log)
        total_rows = total_priced = 0
        with sp() as p:
            br = A.launch(p, r.log)
            page = br.new_page(viewport={"width": 1440, "height": 1000})
            errors = []
            page.on("pageerror", lambda e: errors.append(str(e)[:200]))
            ver = "?"
            for attempt in range(12):
                page.goto("%s/chart.html?nocache=%d" % (BASE, int(time.time())), wait_until="domcontentloaded", timeout=120000)
                for _ in range(90):
                    if page.evaluate("() => typeof window.jhKlines === 'function' && !!(window.JHTvWatchlist && window.JHTvWatchlist.lists)"):
                        break
                    page.wait_for_timeout(1000)
                ver = page.evaluate(NEWJS)
                r.log("served watchlist script: %s" % ver)
                if ver.startswith("new"):
                    break
                page.wait_for_timeout(60000)
            if not ver.startswith("new"):
                r.fail("the site still serves the old watchlist script")
                sys.exit(1)
            page.wait_for_timeout(8000)
            r.log("lists in the panel: %d; TradingView capture noted: %s" % (len(page.evaluate("() => window.JHTvWatchlist.lists()")), page.evaluate("() => (window.JHTvWatchlist._data() || {}).tvAt || null")))
            for name, before in LISTS:
                L = page.evaluate(OPENLIST, name)
                if not L:
                    r.warn("list %s not found" % name)
                    continue
                for k in range(18):
                    page.wait_for_timeout(5000)
                    page.evaluate(SCROLL)
                rows = [x for x in page.evaluate(CELLS) if not x[0].startswith("###")]
                priced = [x for x in rows if x[1] and x[1] not in ("—", "…", "-")]
                total_rows += len(rows)
                total_priced += len(priced)
                r.log("%s: %d rows, %d show a value now (blank before: %d)" % (L["name"][:40], len(rows), len(priced), before))
                r.log("  sample with value: %s" % [(x[0], x[1]) for x in priced[:6]])
                r.log("  still blank: %s" % [(x[0], x[1], x[2][:50]) for x in rows if x not in priced][:12])
            r.kv(rows=total_rows, priced=total_priced)
            r.log("page errors: %d %s" % (len(errors), errors[:4]))
            br.close()


if __name__ == "__main__":
    main()
