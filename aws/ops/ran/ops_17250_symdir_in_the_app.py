"""ops 17250 - READ-ONLY: with the symbol engine on again, the chart as his app opens it: economic charts, symbol search, watchlist prices, on a desktop and a phone screen.
Throwaway browser storage.  Public: names and counts only."""
from pathlib import Path
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
CHARTS = ["fred:UNRATE", "fred:DGS10", "ecb:EXR:D.USD.EUR.SP00.A", "SPY"]
ROWS = ["AMEX:SPY", "NASDAQ:NVDA", "TVC:DXY", "fred:DGS10", "fred:UNRATE", "NYSE:KMT", "AMEX:EWN", "TVC:US10Y"]


def main():
    from ops_report import report
    import door_browser as D
    spec = importlib.util.spec_from_file_location("ops_6846", next((ROOT / "aws/ops").glob("*/ops_6846_*.py")))
    A = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(A)
    bad = 0
    with report("ops_17250_symdir_in_the_app") as r:
        r.heading("ops 17250 - the symbol engine in the app")
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)
            for name, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 412, "height": 900})):
                ctx = browser.new_context(viewport=vp)
                ctx.add_cookies([D.cookie()])
                ctx.route("**/*", D.as_the_app())
                page, seen, errs = ctx.new_page(), [], []

                def note(q, seen=seen):
                    if any(k in q.url for k in ("/series?", "/quote?", "/symsearch?")):
                        try:
                            saved = '"saved_copy":true' in q.text().replace(" ", "")
                        except Exception:  # noqa: BLE001
                            saved = None
                        seen.append((q.url.split("?")[0].rsplit("/", 1)[-1], q.status, saved))
                page.on("requestfinished", lambda q: note(q.response()) if q.response() else None)
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:140]))
                for sid in CHARTS:
                    t = time.time()
                    page.goto("https://justhodl.ai/chart.html?s=%s&n=%d" % (sid, time.time()), wait_until="domcontentloaded", timeout=90000)
                    n = 0
                    for _ in range(40):
                        page.wait_for_timeout(500)
                        try:
                            n = page.evaluate("() => (window.lastBars || []).length")
                        except Exception:  # noqa: BLE001
                            n = 0
                        if n > 50:
                            break
                    bad += n <= 50
                    (r.ok if n > 50 else r.fail)("%s chart %s: %s readings in %.1f s" % (name, sid, n, time.time() - t))
                page.evaluate("() => { window.jhOpenSearch(''); return 1; }")
                for q, want in (("nvidia", "NVDA"), ("us10y", "US10Y"), ("euro area unemployment", "unemployment")):
                    page.locator("#jhus input").first.fill(q)
                    text = ""
                    for _ in range(30):
                        page.wait_for_timeout(500)
                        text = page.inner_text("#jhus")
                        if want.lower() in text.lower():
                            break
                    page.wait_for_timeout(2500)
                    ok = want.lower() in text.lower()
                    bad += not ok
                    (r.ok if ok else r.fail)("%s search %s: %s" % (name, q, " / ".join(x for x in text.split("\n") if want.lower() in x.lower())[:140]))
                page.keyboard.press("Escape")
                got = page.evaluate("ids => { const w = window.JHTvWatchlist; if (!w) return 'no watchlist'; w.addMany(ids); w.show(); return 'ok'; }", ROWS)
                rows = []
                for _ in range(40):
                    page.wait_for_timeout(500)
                    rows = page.evaluate("() => [...document.querySelectorAll('.wl-row')].map(x => x.innerText.replace(/\\s+/g, ' ').trim())")
                    if sum(any(c.isdigit() for c in x.split(" ", 1)[-1]) for x in rows) >= len(ROWS):
                        break
                full = [x for x in rows if sum(ch.isdigit() for ch in x) >= 4]
                ok = got == "ok" and len(full) >= len(ROWS) - 1
                bad += not ok
                (r.ok if ok else r.fail)("%s watchlist: %s, %d of %d rows with figures: %s" % (name, got, len(full), len(rows), json.dumps(rows[:10])[:700]))
                tally = {}
                for k in seen:
                    tally[k] = tally.get(k, 0) + 1
                r.log("%s answers (road, code, saved copy): %s; page errors %s" % (name, sorted(((*k, n) for k, n in tally.items()), key=str), errs[:3]))
                ctx.close()
            browser.close()
        (r.ok if not bad else r.warn)("%d checks not passed" % bad)


if __name__ == "__main__":
    main()
