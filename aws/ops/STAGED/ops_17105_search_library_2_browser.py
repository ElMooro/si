"""ops 17105 - the search box on data.html and on the chart answers from the search library 2.0 files, in a real browser (read only)."""
from pathlib import Path
import gzip
import importlib.util
import json
import sys
import urllib.request

HERE = Path(__file__).resolve()
sys.path.insert(0, str(HERE.parents[1]))
sys.path.insert(0, str(HERE.parents[1] / "checks"))
ASK = [("us10y", "US10Y"), ("unemployment rate", "UNRATE"), ("gold", "XAU"), ("babila", "babila"), ("italy 10y", "IT10Y")]


def main():
    from ops_report import report
    import jh_pass
    import door_browser as D
    spec = importlib.util.spec_from_file_location("ops_6846", next(HERE.parent.glob("ops_6846_*.py")))
    A = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(A)
    bad = []
    with report("ops_17105_search_library_2_browser") as r:
        for path in ("data/search-lib/v2/manifest.json?t=1", "data/search-lib/v2/a/top/u.json?g=x"):       # the lookup's second way in
            u = "https://justhodl-data-proxy.raafouis.workers.dev/" + path
            try:
                q = urllib.request.urlopen(urllib.request.Request(u, headers=dict(jh_pass.headers(u), **{"User-Agent": "JustHodl-Ops/1.0"})), timeout=40)
                b = q.read()
                d = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
                r.ok("data proxy answers %s: %d keys" % (path, len(d)))
            except Exception as e:  # noqa: BLE001
                bad.append(path)
                r.fail("data proxy %s: %s" % (path, type(e).__name__))
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)
            for name, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 412, "height": 900})):
                ctx = browser.new_context(viewport=vp)
                ctx.add_cookies([D.cookie()])
                ctx.route("**/*", D.as_the_app())
                page = ctx.new_page()
                page.set_default_timeout(25000)
                seen = []
                page.on("response", lambda q: "data/search-lib/" in q.url and seen.append((q.status, q.url.split("data/search-lib/")[1])))
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:160]))
                for place, url, box, out, opener in (
                        ("data.html", "https://justhodl.ai/data.html", "#jds-q", "#jds-out", None),
                        ("chart", "https://justhodl.ai/chart.html", "#jhus input", "#jhus", "() => { window.jhOpenSearch(''); return 1; }")):
                    page.goto(url, wait_until="domcontentloaded", timeout=90000)
                    page.wait_for_timeout(9000 if opener else 5000)
                    try:
                        if opener:
                            page.evaluate(opener)
                        page.wait_for_selector(box, timeout=20000)
                    except Exception as e:  # noqa: BLE001
                        n = page.evaluate("() => [location.href, document.title, document.querySelectorAll('#jh-data-search, #jds-q, #jhus').length, typeof window.JHDataSearch, typeof window.jhOpenSearch, document.body.innerText.length, document.body.innerText.slice(0, 300)]")
                        r.fail("%s %s: no search box (%s): %s; page errors %s" % (name, place, type(e).__name__, json.dumps(n)[:700], errs[:3]))
                        bad.append(place)
                        continue
                    for q, want in ASK:
                        page.locator(box).first.fill(q)
                        text = ""
                        for _ in range(20):
                            page.wait_for_timeout(500)
                            text = page.inner_text(out)
                            if want.lower() in text.lower():
                                break
                        ok = want.lower() in text.lower()
                        (r.ok if ok else r.fail)("%s %s, %s: %s" % (name, place, q, " / ".join(t for t in text.split("\n") if want.lower() in t.lower())[:160]))
                        if not ok:
                            bad.append(q)
                v2 = [s for s in seen if s[1].startswith("v2/")]
                r.log("%s: %d index files, %d of them from 2.0, answers other than 200: %s" % (name, len(seen), len(v2), [s for s in seen if s[0] != 200][:4]))
                if not v2 or any(x[0] != 200 for x in v2):
                    bad.append("files " + name)
                ctx.close()
            browser.close()
        if not bad:
            r.ok("search works on 2.0")
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
