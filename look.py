import sys, os, json, gzip, io, threading, http.server, functools, time, traceback, importlib
from datetime import datetime, timezone
sys.path[:0] = ["si/aws/lambdas/justhodl-risk-on-off/source", "si/aws/shared"]
import boto3
real = boto3.client("s3"); os.makedirs("site", exist_ok=True)
class Shadow:
    """reads the bucket, writes only here"""
    o = {}
    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.o[Key])} if Key in self.o else real.get_object(Bucket=Bucket, Key=Key)
    def put_object(self, Bucket, Key, Body, **kw):
        Body = Body if isinstance(Body, bytes) else Body.encode(); self.o[Key] = Body
        if Key.startswith("data/"):
            os.makedirs(os.path.dirname("site/" + Key), exist_ok=True); open("site/" + Key, "wb").write(gzip.decompress(Body) if Body[:2] == b"\x1f\x8b" else Body)
        return {}
    def __getattr__(self, n):
        assert n in ("exceptions", "head_object"), n
        return getattr(real, n)
sh = Shadow()
import lambda_function as L
r = L.run({}, datetime.now(timezone.utc), sh); print(json.dumps(r)[:4000])
d = json.load(open("site/data/risk-on-off.json"))
for m in d["metrics"]: print(m["id"], "votes" if m["votes"] else "shown", m["vote"], m["since"], m["value"], m["line"], m["day"], m["from"], m["moves"])
print(json.dumps(d["record"])); print(json.dumps(d["spells"][:5]))
for n in [x for x in sys.modules if x.startswith("ro_") or x == "lambda_function"]: del sys.modules[n]
sys.path[0] = "si/aws/lambdas/justhodl-regime-verdict/source"
try:
    import lambda_function as V
    V.s3 = lambda: sh
    print(json.dumps(V.lambda_handler({}))[:1500]); v = json.load(open("site/data/regime-verdict.json")); a = v["axes"][0]
    print(json.dumps({k: a[k] for k in a if k not in ("legs", "before")})[:3000]); print({k: x for k, x in a["before"].items() if k != "legs"}); print(json.dumps(v["record"])[:3000])
except Exception: traceback.print_exc()
for f in os.listdir("page"): open("site/" + f, "wb").write(open("page/" + f, "rb").read())
for f in ("jh-design.js", "jh-nav-drawer.js", "sidebar.js"): open("site/" + f, "w").close()
H = functools.partial(http.server.SimpleHTTPRequestHandler, directory="site"); H.log_message = lambda *a: None
class Q(http.server.SimpleHTTPRequestHandler):
    def __init__(s, *a): super().__init__(*a, directory="site")
    def log_message(s, *a): pass
threading.Thread(target=http.server.ThreadingHTTPServer(("127.0.0.1", 8123), Q).serve_forever, daemon=True).start()
from playwright.sync_api import sync_playwright
with sync_playwright() as p:
    b = p.chromium.launch()
    for w, h, n in ((1440, 900, "d"), (360, 780, "p")):
        g = b.new_page(viewport={"width": w, "height": h}); er = []
        g.on("pageerror", lambda e: er.append(str(e))); g.on("console", lambda m: er.append(m.text) if m.type == "error" else None)
        g.goto("http://127.0.0.1:8123/risk-on-off.html"); g.wait_for_selector('html[data-ro-ready="1"][data-ro-one]', timeout=30000); time.sleep(.5)
        print(n, g.evaluate("()=>({err:window.__roErr||0,over:document.documentElement.scrollWidth-innerWidth,H:document.documentElement.scrollHeight,bad:(document.body.innerText.match(/NaN|undefined|Infinity|null/g)||[]).length})"), er)
        for s in ("now", "flip", "votes", "one", "map", "past", "assets", "record", "others", "method"): g.query_selector("#s-" + s).screenshot(path="out/%s-%s.png" % (n, s))
        g.evaluate("()=>JHRiskOnOff.open('hy')"); time.sleep(1); g.query_selector("#s-one").screenshot(path="out/%s-one2.png" % n)
        if n == "d": print(g.inner_text("body")[:9000])
        if os.path.exists("site/regime-verdict.html"):
            g.goto("http://127.0.0.1:8123/regime-verdict.html"); time.sleep(3); g.screenshot(path="out/%s-regime.png" % n, full_page=False)
