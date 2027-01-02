import sys,os,threading,http.server,pathlib,time
H_=os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0,H_+"/src")
from common import *
import jh_pass, lambda_function as F
from playwright.sync_api import sync_playwright
class Keep:
    """reads go through, writes stay here"""
    def __init__(s): s.put={}
    def get_object(s,**k): return s3.get_object(**k)
    def put_object(s,Bucket,Key,Body,**k): s.put[Key]=Body
K=Keep(); t=time.time(); out,_=F.run(K,pause=0.05); print("engine",round(time.time()-t,1),out.get("turn"))
OWN={"/"+k:v for k,v in K.put.items()}; open(OUT+"/liquidity-turn.json","wb").write(K.put[F.TURN_OUT])
MAIN=pathlib.Path("main").resolve(); SITE=pathlib.Path(H_)/"site"
class H(http.server.SimpleHTTPRequestHandler):
    def __init__(self,*a,**k): super().__init__(*a,directory=str(MAIN),**k)
    def do_GET(self):
        p=self.path.split("?")[0]
        if p=="/jh-landing.js": b=b""; ct="text/javascript"
        elif p in OWN: b=OWN[p]; ct="application/json"
        elif p.startswith("/data/"):
            try: b=raw(p[1:]); ct="application/json"
            except Exception: self.send_error(404); return
        elif (SITE/p.lstrip("/")).is_file(): b=(SITE/p.lstrip("/")).read_bytes(); ct=self.guess_type(p)
        else: return super().do_GET()
        self.send_response(200); self.send_header("Content-Type",ct); self.send_header("Content-Length",str(len(b))); self.end_headers(); self.wfile.write(b)
    def log_message(self,*a): pass
http.server.ThreadingHTTPServer.handle_error=lambda *a:None
srv=http.server.ThreadingHTTPServer(("127.0.0.1",8765),H); threading.Thread(target=srv.serve_forever,daemon=True).start()
FIT="()=>{const e=document.getElementById('liquidity-turn');return {wide:document.documentElement.scrollWidth-document.documentElement.clientWidth,h:e.offsetHeight,out:[...e.querySelectorAll('*')].filter(x=>{if(x.closest('.lt-wide'))return false;const b=x.getBoundingClientRect();return b.width&&b.right>innerWidth+1}).length,over:[.2,.5,.95].map(f=>{const b=document.getElementById('lt-chart').getBoundingClientRect();const t=document.elementFromPoint(b.left+b.width*f,Math.min(innerHeight-5,b.top+60));return t&&!e.contains(t)?(t.id||t.className||t.tagName)+'':''})}}"
with sync_playwright() as p:
    br=p.chromium.launch()
    for lab,vp in (("d",{"width":1440,"height":900}),("l",{"width":1180,"height":760}),("p",{"width":390,"height":844})):
        c=br.new_context(viewport=vp); page=c.new_page(); errs=[]; page.on("pageerror",lambda e:errs.append(str(e)[:200]))
        page.goto("http://127.0.0.1:8765/liquidity.html#liquidity-turn",wait_until="domcontentloaded",timeout=40000)
        page.wait_for_selector("#liquidity-turn[data-lt-ready]",timeout=40000,state="attached"); page.wait_for_timeout(3500)
        page.evaluate("document.getElementById('lt-chart').scrollIntoView({block:'center'})"); page.wait_for_timeout(300)
        print(lab,page.get_attribute("#liquidity-turn","data-lt-ready"),page.evaluate(FIT),errs)
        page.locator("#liquidity-turn").screenshot(path=OUT+"/lt-%s.jpg"%lab,type="jpeg",quality=80)
        if lab!="l":
            page.click("#lt-bar [data-view=yoy]"); page.click("#lt-bar [data-under=spx]"); page.click("#lt-bar [data-range='10']"); page.wait_for_timeout(300)
            page.locator("#lt-chart").screenshot(path=OUT+"/lt-%s-yoy.jpg"%lab,type="jpeg",quality=75)
            page.click("#lt-bar [data-view=value]"); page.wait_for_timeout(200); page.locator("#lt-chart").screenshot(path=OUT+"/lt-%s-spx.jpg"%lab,type="jpeg",quality=75)
        c.close()
    br.close()
