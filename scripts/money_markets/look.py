"""Pictures of money-markets.html drawn from the documents in a folder; the pictures stay in the folder: python3 look.py <folder with data/> <pictures>"""
import http.server
import json
import os
import sys
import threading
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CLIP = """() => ({wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, clip: [...document.querySelectorAll('svg.mk-svg,svg.mk-lad,svg.mk-grid')].map(s => { const b = s.getBoundingClientRect(); return [s.id, [...s.querySelectorAll('text')].filter(x => { const c = x.getBoundingClientRect(); return c.right > b.right + 1 || c.left < b.left - 1 || c.top < b.top - 1 || c.bottom > b.bottom + 1; }).map(x => x.textContent)]; }).filter(x => x[1].length)})"""


def main(data, out):
    from playwright.sync_api import sync_playwright
    os.makedirs(out, exist_ok=True)

    class H(http.server.SimpleHTTPRequestHandler):
        def __init__(self, *a, **k):
            super().__init__(*a, directory=str(ROOT), **k)

        def translate_path(self, path):
            p = path.split("?")[0]
            return str(Path(data) / p.lstrip("/")) if p.startswith("/data/money-markets") else super().translate_path(path)

        def log_message(self, *a):
            pass
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 8765), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    bad = 0
    with sync_playwright() as p:
        br = p.chromium.launch()
        for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
            page, errs = br.new_context(viewport=vp).new_page(), []
            page.on("pageerror", lambda e: errs.append(str(e)[:300]))
            page.goto("http://127.0.0.1:8765/money-markets.html", wait_until="domcontentloaded")
            page.wait_for_selector("html[data-mk-ready]", timeout=30000, state="attached")
            page.wait_for_timeout(1500)
            fit = page.evaluate(CLIP)
            print(label, page.get_attribute("html", "data-mk-ready"), json.dumps(fit), errs)
            bad += len(errs) + (fit["wide"] > 1) + len(fit["clip"])
            page.evaluate("() => { const h = document.querySelector('header'); if (h) h.style.position = 'static'; }")
            for i in page.evaluate("() => [...document.querySelectorAll('section')].filter(s => !s.hidden).map(s => s.id)"):
                b = page.locator("#" + i).screenshot(type="jpeg", quality=70)
                Path(out, "%s-%s.jpg" % (label, i)).write_bytes(b)
        br.close()
    return bad


if __name__ == "__main__":
    sys.exit(1 if main(sys.argv[1], sys.argv[2]) else 0)
