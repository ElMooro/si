"""ops 17013 - a list typed on the old My Portfolio page shows on the Portfolio page (Khalid 2026-12-28 14:15 UTC: "Fold the 9").
Three made-up lines are put in a throw-away browser only; nothing is saved anywhere else and no holding of his is read."""
from pathlib import Path
import base64
import importlib.util
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
BASE = "https://justhodl.ai"
OLD = json.dumps([{"tk": "AAPL", "sh": 10, "pr": 150}, {"tk": "BTC", "sh": 0.05, "pr": None}, {"tk": "NVDA", "sh": None, "pr": None}])
READ = """() => { const h = document.getElementById('s-shares'), t = h ? h.innerText : ''; return {ready: h && h.getAttribute('data-ms-ready'), rows: h ? [].map.call(h.querySelectorAll('tr[data-ms]'), r => r.innerText.replace(/\\s+/g, ' ')) : [],
  first: ((h && h.querySelector('tbody tr')) || {}).innerText || '', line: ((h && h.querySelector('[data-ms-line]')) || {}).textContent || '', msg: ((h && h.querySelector('[data-ms-msg]')) || {}).textContent || '', bad: /NaN|undefined|\\[object/.test(t),
  wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, url: location.pathname + location.search, name: (document.getElementById('po-books') || {}).value || '', mix: [].map.call(document.querySelectorAll('#po-hold [data-s]'), e => e.getAttribute('data-s')), kept: localStorage.getItem('jh_my_portfolio') !== null}; }"""


def main():
    from ops_report import report
    import door_browser as D
    spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws" / "ops" / "STAGED").glob("ops_6846_*.py")))
    A = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(A)
    fails, pics = [], {}
    with report("ops_17013_my_shares_proof") as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1200])
            if not ok:
                fails.append(t)
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)
            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                ctx = browser.new_context(viewport=vp)
                ctx.add_cookies([D.cookie()])
                ctx.route("**/*", D.as_the_app())
                ctx.add_init_script("if (location.hostname === 'justhodl.ai' && !localStorage.getItem('jh_my_portfolio')) localStorage.setItem('jh_my_portfolio', %s);" % json.dumps(OLD))
                page, errs = ctx.new_page(), []
                page.on("pageerror", lambda e: errs.append(str(e)[:160]))

                def wait(test, secs=30):
                    x = {}
                    for _ in range(secs * 2):
                        page.wait_for_timeout(500)
                        try:
                            x = page.evaluate(READ)
                            if test(x):
                                return x, True
                        except Exception:  # noqa: BLE001 - the page is still changing
                            pass
                    return x, False
                try:
                    page.goto(BASE + "/my-portfolio.html", wait_until="commit", timeout=60000)
                except Exception:  # noqa: BLE001
                    pass
                x, ok = wait(lambda x: x["ready"] == "3" and "Reading" not in " ".join(x["rows"]) and x["line"].count("$") >= 2)
                check(ok and x["url"].startswith("/portfolio-engine.html") and "S&P 500" in x["first"] and not x["bad"] and x["wide"] <= 0 and x["kept"], "%s old address, old list: %s" % (label, json.dumps(x, ensure_ascii=False)))
                page.evaluate("() => { document.getElementById('s-shares').scrollIntoView(); window.scrollBy(0, -60); }")
                page.wait_for_timeout(500)
                pics[label + "-shares"] = page.screenshot(type="jpeg", quality=55)
                page.click("[data-ms-use]")
                x, ok = wait(lambda x: x["name"] == "My shares" and "AAPL" in x["mix"], 40)
                check(ok and "BTC" in x["mix"] and "NVDA" not in x["mix"], "%s used as the mix: %s" % (label, json.dumps({k: x.get(k) for k in ("name", "mix", "msg")}, ensure_ascii=False)))
                pics[label + "-mix"] = page.screenshot(type="jpeg", quality=55)
                page.goto(BASE + "/portfolio-engine.html?add=MSFT", wait_until="domcontentloaded", timeout=60000)
                x, ok = wait(lambda x: x["ready"] == "4")
                check(ok, "%s added from a ticker menu: %s" % (label, x.get("rows")))
                page.click('[data-ms-del="NVDA"]')
                page.goto(BASE + "/portfolio-engine.html", wait_until="domcontentloaded", timeout=60000)
                x, ok = wait(lambda x: x["ready"] == "3")
                check(ok and not any(s.startswith("NVDA") for s in x["rows"]) and not errs, "%s a line taken out stays out: %s %s" % (label, x.get("rows"), errs[:2]))
                ctx.close()
            browser.close()
        for n, b in pics.items():
            r.lines += ["<!-- SHOT %s" % n, base64.b64encode(b).decode(), "SHOT-END -->"]
        r.log("problems: %d" % len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
