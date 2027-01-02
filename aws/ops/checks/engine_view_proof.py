"""Live proof of the engine pictures (jh-engine-view.js) in a real browser, for ops 16200-16259.

    from engine_view_proof import prove
    prove("ops_16200_...", "why", ["accumulation", ...])

Opens every page on justhodl.ai at desktop width (and the first few at phone width), waits for the view and reads back
what it drew.  The pictures go in the report as one sheet, encrypted to the session's certificate: this repository is
public and the site is not meant to be."""
from pathlib import Path
import base64
import importlib.util
import io
import json
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
BASE = "https://justhodl.ai"
CERT = """-----BEGIN CERTIFICATE-----
MIIEFTCCAn2gAwIBAgIUDwUuI/Zog/8bgppmUcZOIovxwj0wDQYJKoZIhvcNAQEL
BQAwGjEYMBYGA1UEAwwPb3BzLXZpZXdzLXByb29mMB4XDTI2MTIyMzE4MTA1OVoX
DTI3MDMyMzE4MTA1OVowGjEYMBYGA1UEAwwPb3BzLXZpZXdzLXByb29mMIIBojAN
BgkqhkiG9w0BAQEFAAOCAY8AMIIBigKCAYEAvQlWz6u5KpOaXk1He7CyUVtWLhkN
nzPfusFdE67IyYTfLQ7l+kzvIhHQDLPZmJngpDspD1K/JLAoijNta1x4KUPdopWj
3vbZYrFa3Thkry6EuYFT4w8YukfOVglpyOcymlg29XfRGcBOHxAVu2z/pUzXJoc/
lrG1PROVg0GVCk9yriBMQlh9rTV8npC5SIvohILCQBApI9furzRFNORoQZwplIwq
uAAeQFMPGeBbV3GU+1fIymAfCPfvJ8pXmpTRP40PQ521Svlcli2uUS9N7DGB0AyW
rfC+iYvciBnnYaeYqlgx084t3LUUX4RqkcsDIuVA2z/29Ec4C7LesS5muZMXNQuR
oabG2re7OI6N1KOx/Riywa617hLn28pxp7LBvKkIj2pXbgWvE7IysJPsPRGMoCp4
6D7KMCHkSa8qs42lVmhQesnQ9yf8LUpBwk4VIpz2T5W0sxEwXwHavJxpoa2Zufsk
zLcTlObKpa1x6GJWK+S+6YEeq2EcFq9AlgfjAgMBAAGjUzBRMB0GA1UdDgQWBBR3
G/aK57ddHQeZj7VC50mQUCQNQTAfBgNVHSMEGDAWgBR3G/aK57ddHQeZj7VC50mQ
UCQNQTAPBgNVHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUAA4IBgQAo2ZQuPEu5
O9ezO6Y1RlQYjLkllmeUTfYnJdyiMzZh5LwZ0ZpAorYkNJlPu/8iXvWCrvq5cvuh
gAIjQDqLY51Kfum2eF4GkqJqpp9XNtVH45EYPZ7aKwgvZ3OYc23zcaDsuPUbvwID
rEDnuz8+DtCwmnX+wciWn7VUeHMqCn28zonGl7/dn8UD1xRK/ZhfhEotkskiJrOB
ObXS7cSJ4FaHDinrIYlVAQW8rFetd/7G71dpgTHu6RRPH7o3CLU2TDmHKOxfQ9W9
sRgoeC0+nO6C65zlwFvqk5La6Knoq9E67ZjUSs+0Kw5MFtL1uoAzeIOj59TVFyfI
iGta/co7zUFumHeiRdR+xnT01u8U+5alQDH9KGvn3DF0lxM+Ex2pkq8DL/7ZdNy9
SmIZlbHHKkPaRY/eKFbO1tpID0E/+2H2TxzRiMrWQ9sKDigNhh4QZZ7XnczB1Y8V
ocgirSxAPMPemzIdtJe6fRqqTQd1OSnktfN8zc9J5fkc4SEpxh85OeU=
-----END CERTIFICATE-----
"""
STATE = """() => { const v = window.__jhEngineView || {}, h = document.querySelector('.jev'), T = h ? [...h.querySelectorAll('text,p,h2,h3,b')].map(e => e.textContent).join(' ') : '';
  return {status: v.status, error: v.error, panels: (v.panels || []).length, marks: h ? h.querySelectorAll('svg circle,svg rect,svg path,svg line').length : 0, y: h ? Math.round(h.getBoundingClientRect().top + scrollY) : null,
    bad: (T.match(/NaN|undefined|Infinity|\\[object/g) || []).length, wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, late: !!(h && h.querySelector('.jev-late'))}; }"""


def seal(raw):
    with tempfile.TemporaryDirectory() as d:
        cert, plain = Path(d) / "c.pem", Path(d) / "p.bin"
        cert.write_text(CERT)
        plain.write_bytes(raw)
        return subprocess.run(["openssl", "cms", "-encrypt", "-aes256", "-binary", "-outform", "PEM", "-in", str(plain), str(cert)], check=True, capture_output=True, text=True).stdout


def sheet(pics, cols=3, width=620):
    from PIL import Image
    ims = []
    for name, raw in pics:
        im = Image.open(io.BytesIO(raw)).convert("RGB")
        w = width if im.width > 700 else 300
        ims.append(im.resize((w, int(im.height * w / im.width)), Image.LANCZOS))
    hs, pos = [0] * cols, []
    for im in ims:
        c = hs.index(min(hs))
        pos.append((c * (width + 12), hs[c]))
        hs[c] += im.height + 12
    out = Image.new("RGB", (cols * (width + 12), max(hs)), (70, 70, 70))
    for im, at in zip(ims, pos):
        out.paste(im, at)
    b = io.BytesIO()
    out.save(b, "JPEG", quality=72)
    return b.getvalue()


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def prove(name, title, pages, phone=4, wait=1500):
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "pillow"], check=False)
    from ops_report import report
    from door_browser import as_the_app, cookie
    t0, fails, pics = time.time(), [], []
    with report(name) as r:
        r.log(title)
        A = load("ops_6846")
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)

            def open_one(pg, vp, label):
                ctx = browser.new_context(viewport=vp)
                try:
                    ctx.add_cookies([cookie()])
                    ctx.route("**/*", as_the_app())
                except Exception as e:  # noqa: BLE001
                    r.log("door pass: %s" % str(e)[:120])
                page = ctx.new_page()
                errs, st = [], {}
                page.on("pageerror", lambda e: errs.append(str(e)[:140]))
                try:
                    page.goto("%s/%s.html?n=%d" % (BASE, pg, time.time()), wait_until="domcontentloaded", timeout=60000)
                    for _ in range(40):
                        page.wait_for_timeout(1000)
                        try:
                            st = page.evaluate(STATE)
                        except Exception:  # noqa: BLE001  (the site's menu reloads a brand-new browser once)
                            continue
                        if st.get("status") and not any(w in st["status"] for w in ("waiting", "loading")):
                            break
                    page.wait_for_timeout(1500)
                    st = page.evaluate(STATE)
                    el = page.query_selector(".jev")
                    if el and st.get("status") == "drawn":
                        pics.append((pg + label, el.screenshot(type="jpeg", quality=80)))
                except Exception as e:  # noqa: BLE001
                    st["threw"] = str(e)[:160]
                ctx.close()
                return st, errs
            want = '__jhEngineViewHook'
            while time.time() - t0 < wait:                       # the site serves the hook and the kit names every page
                ctx = browser.new_context()
                try:
                    ctx.add_cookies([cookie()])
                    ctx.route("**/*", as_the_app())
                    a = ctx.request.get("%s/jh-engine-pages.js?n=%d" % (BASE, time.time())).text()
                    b = ctx.request.get("%s/jh-engine-view.js?n=%d" % (BASE, time.time())).text()
                    if want in a and all(pg in b for pg in pages):
                        break
                except Exception:  # noqa: BLE001
                    pass
                finally:
                    ctx.close()
                time.sleep(15)
            for i, pg in enumerate(pages):
                for label, vp in (("", {"width": 1440, "height": 900}),) + ((("-phone", {"width": 390, "height": 844}),) if i < phone else ()):
                    st, errs = open_one(pg, vp, label)
                    ok = st.get("status") == "drawn" and st.get("panels", 0) >= 1 and st.get("marks", 0) > 5 and not st.get("bad") and (st.get("wide") or 0) <= 1
                    (r.ok if ok else r.fail)("%s%s: %s" % (pg, label, json.dumps(st)))
                    if errs:
                        r.log("  page errors: %s" % errs[:3])
                    if not ok:
                        fails.append(pg + label)
            browser.close()
        r.section("Pictures (sealed)")
        if pics:
            r.log("SHEET\n" + seal(sheet(pics)))
        (r.ok if not fails else r.fail)("%d of %d page views drawn" % (len(pics), len(pages) + min(phone, len(pages))))
    if fails:
        sys.exit(1)
