import http.server,threading,os,sys,json,time
from playwright.sync_api import sync_playwright
R=os.path.abspath("main"); F=os.path.abspath("serve")
class H(http.server.SimpleHTTPRequestHandler):
    def translate_path(s,p):
        p=p.split("?")[0].split("#")[0]; q=(F+p if not os.path.exists("page"+p) else "page"+p)
        return q if os.path.exists(q) else R+p
    def log_message(s,*a): pass
srv=http.server.ThreadingHTTPServer(("127.0.0.1",8123),H); threading.Thread(target=srv.serve_forever,daemon=True).start()
rows=json.load(open(F+"/data/explosive.json")); import random
def quotes(route):
    from urllib.parse import urlparse,parse_qs
    ts=parse_qs(urlparse(route.request.url).query)["tickers"][0].split(",")
    route.fulfill(status=200,headers={"access-control-allow-origin":"*"},content_type="application/json",body=json.dumps({"tickers":{t:{"dayClose":100*(1+random.Random(t).gauss(0,.04)),"prevClose":100,"updatedTs":1798650000000} for t in ts}}))
with sync_playwright() as p:
    b=p.chromium.launch(executable_path=os.environ.get("CH") or None)
    for nm,w,h in (("d",1440,900),("p",390,844)):
        c=b.new_context(viewport={"width":w,"height":h},device_scale_factor=1); pg=c.new_page(); errs=[]
        pg.on("pageerror",lambda e:errs.append(str(e))); pg.on("console",lambda m:errs.append(m.text) if m.type=="error" else None)
        pg.route("**/quotes?**",quotes)
        for z in ("jh-design","jh-nav-drawer","sidebar"): pg.route("**/"+z+".js*",lambda r:r.fulfill(status=200,content_type="text/javascript",body=""))
        pg.goto("http://127.0.0.1:8123/explosive.html"+(sys.argv[1] if len(sys.argv)>1 else ""),wait_until="domcontentloaded")
        for i in range(40):
            if pg.evaluate("document.body.getAttribute('data-xp-ready')||document.body.getAttribute('data-xp-error')"): break
            time.sleep(.25)
        time.sleep(1.5)
        print(nm,pg.evaluate("[document.body.getAttribute('data-xp-ready'),document.body.getAttribute('data-xp-live'),document.documentElement.scrollWidth,innerWidth,document.body.scrollHeight]"),errs[:6])
        pg.screenshot(path="shots/%s.png"%nm,full_page=True)
        pg.click("#xp-kind [data-k=etf]"); pg.click("#xp-mk [data-k='stock:yoy']"); pg.fill("#xp-q","SPY" if nm=="p" else "CVNA"); pg.click("#xp-form button"); pg.click("#xp-tk [data-k=etf]"); time.sleep(1.2)
        pg.screenshot(path="shots/%s2.png"%nm,full_page=True)
        pg.click("#xp-kind [data-k=geared]"); time.sleep(.5); pg.screenshot(path="shots/%s3.png"%nm)
        print(errs[:5])
    b.close()
