# the page as it would be: the new engine on today's sources (nothing written), the page from site/, pictures on a desktop and two phones
import sys, json, os, threading, http.server, urllib.parse; sys.path[:0] = ["si/aws/lambdas/justhodl-risk-on-off/source", "si/aws/shared", "si/scripts/watch_barometers"]
import lambda_function as E, feeds
from datetime import datetime, timezone
kept = {}
def put(s3, key, doc, public=True): kept[key] = doc; return len(json.dumps(doc))
E.put_json = put
R = feeds.Reader(); R.online = True; clp = [(str(a)[:10], 1 / float(v)) for a, v in R.L.fetch_series("bisfx:CLP:USD:D")["obs"] if v]; R.close(); print("clp", clp[0], clp[-1], len(clp))
old = E.Sources.kept
E.Sources.kept = lambda s, n, m, once=False: clp if n == "before-CLP" else old(s, n, m, once)
r = E.run({}, datetime.now(timezone.utc)); print(json.dumps(r, default=str)[:3500], flush=True)
rv = E.get_json(E.client(), "data/regime-verdict.json")
M = {"/" + k: v for k, v in kept.items()}; M["/data/regime-verdict.json"] = rv; M["/data/risk-on-off/lists.json"] = json.load(open("site/lists.json"))
class H(http.server.SimpleHTTPRequestHandler):
    def __init__(s, *a, **k): super().__init__(*a, directory=os.path.abspath("si"), **k)
    def log_message(s, *a): pass
    def do_GET(s):
        p = urllib.parse.urlparse(s.path).path
        if p in M: b, t = json.dumps(M[p]).encode(), "application/json"
        elif os.path.exists("site" + p) and p != "/": b, t = open("site" + p, "rb").read(), "text/html" if p.endswith("html") else "text/javascript"
        elif p.startswith("/data/"): s.send_error(404); return
        else: return super().do_GET()
        s.send_response(200); s.send_header("content-type", t); s.end_headers(); s.wfile.write(b)
S = http.server.ThreadingHTTPServer(("127.0.0.1", 8377), H); threading.Thread(target=S.serve_forever, daemon=True).start()
from playwright.sync_api import sync_playwright
with sync_playwright() as p:
    b = p.chromium.launch()
    for w, h, n in ((1440, 900, "d"), (390, 844, "p"), (360, 780, "s")):
        c = b.new_context(viewport={"width": w, "height": h}); g = c.new_page(); er = []; g.on("pageerror", lambda e: er.append(str(e)[:200]))
        g.goto("http://127.0.0.1:8377/risk-on-off.html", wait_until="domcontentloaded"); g.wait_for_function("document.documentElement.getAttribute('data-ro-ready')==='1'", timeout=30000); g.wait_for_timeout(1500)
        o = g.evaluate("""()=>({err:window.__roErr||[],sw:document.documentElement.scrollWidth,w:innerWidth,words:['ro-status','ro-crises-sub','ro-crises-words','ro-crises-honest','ro-lists-sub','ro-lists-words','ro-record-words','ro-record-honest','ro-against','ro-flip-words','ro-past-sub'].map(i=>document.getElementById(i).textContent)})""")
        if n != "d": o.pop("words")
        print(n, er, json.dumps(o, ensure_ascii=False, indent=0), flush=True)
        for s in ("now", "crises", "flip", "votes", "lists", "map", "past", "record", "method"):
            if n == "s" and s not in ("now", "crises", "lists"): continue
            g.evaluate("s=>document.getElementById('s-'+s).scrollIntoView()", s); g.wait_for_timeout(250); g.screenshot(path="out/d/%s-%s.jpg" % (n, s), type="jpeg", quality=62)
            if s in ("crises", "lists") and n != "s": g.mouse.wheel(0, h - 120); g.wait_for_timeout(250); g.screenshot(path="out/d/%s-%s2.jpg" % (n, s), type="jpeg", quality=62)
        c.close()
    b.close()
