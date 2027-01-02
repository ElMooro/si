"""builds the page's documents from live sources on the runner, serves the page over main's own files, and looks at it: desktop, laptop and phone"""
import functools, http.server, json, os, shutil, subprocess, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright"], check=True)
OUT, SITE = os.environ["OUT"], "main"
sys.path.insert(0, "lab/src")
import boto3, lambda_function as L, qq_build as B
t = time.time(); s3 = boto3.client("s3"); today = time.strftime("%Y-%m-%d", time.gmtime())
got, kept = L.gather(s3, today)
doc, hist, phone = B.build(today, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), got, kept)
print("built", round(time.time() - t, 1), "kept", kept, doc["now"]["line"], doc["next"]["name"])
os.makedirs(SITE + "/data/qe-qt", exist_ok=True)
for k, x in (("qe-qt", doc), ("qe-qt/history", hist), ("qe-qt/phone", phone)): json.dump(x, open("%s/data/%s.json" % (SITE, k), "w")); json.dump(x, open("%s/%s.json" % (OUT, k.replace("/", "-")), "w"))
for f in os.listdir("lab/site"): shutil.copy("lab/site/" + f, SITE)
class H(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *a): pass
srv = http.server.ThreadingHTTPServer(("127.0.0.1", 8123), functools.partial(H, directory=SITE)); threading.Thread(target=srv.serve_forever, daemon=True).start()
from playwright.sync_api import sync_playwright
STATE = """() => { const w = document.querySelector('.wrap'), n = s => document.querySelectorAll(s).length, out = [];
 document.querySelectorAll('svg.qq-svg').forEach(s => { const b = s.getBoundingClientRect(); s.querySelectorAll('text').forEach(x => { const c = x.getBoundingClientRect(); if (c.right > b.right + 1 || c.left < b.left - 1) out.push(s.id + ':' + x.textContent); }); });
 const wide = [...document.querySelectorAll('.wrap *')].filter(e => !e.closest('.qq-scroll') && !e.closest('svg') && e.getBoundingClientRect().right > innerWidth + 1).slice(0, 5).map(e => e.id || e.className || e.tagName);
 return {ready: document.documentElement.getAttribute('data-qq-ready'), side: document.documentElement.scrollWidth - document.documentElement.clientWidth, wide, clip: out.slice(0, 8), bad: w.innerText.match(/undefined|NaN|\\bnull\\b|\\[object|Infinity/g), dash: w.innerText.match(/.{12}[\\u2013\\u2014].{12}/g), rows: [...document.querySelectorAll('.qq-scroll')].map(e => e.id + ' ' + e.querySelectorAll('tbody tr').length), h: document.body.scrollHeight}; }"""
def look(job):
    name, vp, mob = job; o = []
    with sync_playwright() as p:
        b = p.chromium.launch(channel="chrome"); c = b.new_context(viewport=vp, is_mobile=mob, has_touch=mob, device_scale_factor=1.5 if mob else 1); g = c.new_page(); errs = []
        g.on("pageerror", lambda e: errs.append(str(e)[:200])); g.goto("http://127.0.0.1:8123/qe-qt.html", wait_until="load")
        for _ in range(60):
            if g.evaluate("document.documentElement.getAttribute('data-qq-ready')"): break
            time.sleep(.25)
        time.sleep(1.5); o.append((name, g.evaluate(STATE), errs))
        ids = g.evaluate("[...document.querySelectorAll('section[id]')].map(e => e.id)")
        for i, s in enumerate(ids):
            g.evaluate("i => document.getElementById(i).scrollIntoView()", s); time.sleep(.15); g.screenshot(path="%s/%s-%02d-%s.png" % (OUT, name, i, s))
            h = g.evaluate("i => document.getElementById(i).getBoundingClientRect().height", s)
            if h > vp["height"] and s in ("s-next", "s-hist", "s-now", "s-signs", "s-qt", "s-prog"):
                g.evaluate("v => scrollBy(0, v)", vp["height"] - 90); time.sleep(.15); g.screenshot(path="%s/%s-%02d-%s-b.png" % (OUT, name, i, s))
        n = 0
        for el in range(g.locator(".qq-chip").count()):
            g.locator(".qq-chip").nth(el).evaluate("e => e.click()"); n += 1
            q = g.evaluate(STATE)
            if q["clip"] or q["bad"] or q["side"] > 0: o.append(("chip", el, q["clip"], q["bad"], q["side"]))
        o.append(("pressed", n, errs))
        if not mob:
            for s, k in (("#qq-own", .7), ("#qq-y", .75)):
                g.locator(s).scroll_into_view_if_needed(); bb = g.locator(s).bounding_box(); g.mouse.move(bb["x"] + bb["width"] * k, bb["y"] + bb["height"] * (.4 if s == "#qq-own" else .72)); time.sleep(.1); o.append(("tip", s, g.evaluate("document.getElementById('qq-tip').innerText")))
            g.screenshot(path="%s/%s-tip.png" % (OUT, name))
        b.close()
    return o
with ThreadPoolExecutor(3) as ex:
    for o in ex.map(look, [("desk", {"width": 1440, "height": 900}, False), ("lap", {"width": 1100, "height": 700}, False), ("phone", {"width": 390, "height": 800}, True)]): print(*o, sep="\n")
