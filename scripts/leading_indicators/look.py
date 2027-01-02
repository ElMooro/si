"""Pictures of leading-indicators.html drawn from made-up documents (no real figure in them), on the runner: python3 look.py <folder> <pictures>"""
import base64
import http.server
import json
import os
import sys
import threading
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))
CLIP = """() => ({wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, clip: [...document.querySelectorAll('svg.li-svg')].map(s => { const b = s.getBoundingClientRect(); return [s.id, [...s.querySelectorAll('text')].filter(x => { const c = x.getBoundingClientRect(); return c.right > b.right + 1 || c.left < b.left - 1 || c.top < b.top - 1 || c.bottom > b.bottom + 1; }).map(x => x.textContent)]; }).filter(x => x[1].length)})"""


def main(data, out):
    from playwright.sync_api import sync_playwright
    import fake
    os.makedirs(out, exist_ok=True)
    for k, d in fake.documents()[0].items():
        f = Path(data, k)
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(json.dumps(d))

    class H(http.server.SimpleHTTPRequestHandler):
        def __init__(self, *a, **k):
            super().__init__(*a, directory=str(ROOT), **k)

        def translate_path(self, path):
            p = path.split("?")[0]
            return str(Path(data) / p.lstrip("/")) if p.startswith("/data/leading-indicators") else super().translate_path(path)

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
            page.goto("http://127.0.0.1:8765/leading-indicators.html", wait_until="domcontentloaded")
            page.wait_for_selector("html[data-li-ready]", timeout=30000, state="attached")
            page.wait_for_timeout(1200)
            page.evaluate("() => { document.querySelector('header').style.position = 'static'; }")
            errs += page.evaluate("() => window.__liErr || []")
            fit = page.evaluate(CLIP)
            print(label, page.get_attribute("html", "data-li-ready"), json.dumps(fit), errs)
            bad += len(errs) + (fit["wide"] > 1) + len(fit["clip"])
            for i in page.evaluate("() => [...document.querySelectorAll('section')].filter(s => !s.hidden).map(s => s.id)"):
                b = page.locator("#" + i).screenshot(type="jpeg", quality=45)
                Path(out, "%s-%s.jpg" % (label, i)).write_bytes(b)
                t = base64.b64encode(b).decode()                 # made-up figures only, so they may stand in the open log
                for k in range(0, len(t), 30000):
                    print("PIC %s-%s %s" % (label, i, t[k:k + 30000]))
        br.close()
    return bad


if __name__ == "__main__":
    sys.exit(1 if main(sys.argv[1], sys.argv[2]) else 0)
