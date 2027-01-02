import sys,os,threading,http.server,pathlib,time
H_=os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0,H_+"/src")
from common import *
import lambda_function as F
from playwright.sync_api import sync_playwright
t=time.time(); doc,hist,days=F.run(s3,write=False); print("level",doc["level"],time.time()-t)
OWN={"/data/crisis-alarm.json":doc,"/data/crisis-alarm/history.json":hist,**{"/data/crisis-alarm/day/%s.json"%d:x for d,x in days.items()}}
MAIN=pathlib.Path("main").resolve(); SITE=pathlib.Path(H_)/"site"
class H(http.server.SimpleHTTPRequestHandler):
    def __init__(self,*a,**k): super().__init__(*a,directory=str(MAIN),**k)
    def do_GET(self):
        p=self.path.split("?")[0]
        if p=="/jh-landing.js": b=b""; ct="text/javascript"
        elif p in OWN: b=json.dumps(OWN[p]).encode(); ct="application/json"
        elif p.startswith("/data/"):
            try: b=raw(p[1:]); ct="application/json"
            except Exception: self.send_error(404); return
        elif (SITE/p.lstrip("/")).is_file(): b=(SITE/p.lstrip("/")).read_bytes(); ct=self.guess_type(p)
        elif p.endswith(".html") and (MAIN/p.lstrip("/")).is_file():
            b=(MAIN/p.lstrip("/")).read_bytes(); ct="text/html; charset=utf-8"
            if b"/jh-nav-drawer.js" not in b: b=b.replace(b"</head>",b'<script src="/jh-nav-drawer.js" defer></script></head>',1)
        else: return super().do_GET()
        self.send_response(200); self.send_header("Content-Type",ct); self.send_header("Content-Length",str(len(b))); self.end_headers(); self.wfile.write(b)
    def log_message(self,*a): pass
http.server.ThreadingHTTPServer.handle_error=lambda *a:None
srv=http.server.ThreadingHTTPServer(("127.0.0.1",8765),H); threading.Thread(target=srv.serve_forever,daemon=True).start()
pages=[x for x in sys.argv[1:]] or ["crisis-alarm.html"]
FIT="()=>({wide:document.documentElement.scrollWidth-document.documentElement.clientWidth,clip:[...document.querySelectorAll('svg.ch')].map(s=>{const b=s.getBoundingClientRect();return [...s.querySelectorAll('text')].filter(x=>{const c=x.getBoundingClientRect();return c.right>b.right+1||c.left<b.left-1||c.bottom>b.bottom+1}).map(x=>x.textContent)}).flat()})"
BOX="()=>{const e=document.getElementById('jh-crisis-alarm');if(!e)return null;const b=e.getBoundingClientRect();const over=[];for(const [fx,fy] of [[.1,.5],[.5,.5],[.9,.5]]){const t=document.elementFromPoint(b.left+b.width*fx,b.top+b.height*fy);if(t&&!e.contains(t)&&t!==e)over.push((t.id||t.className||t.tagName)+'')}const s=getComputedStyle(e);return {level:e.dataset.level,x:Math.round(b.left),y:Math.round(b.top+scrollY),w:Math.round(b.width),h:Math.round(b.height),pw:innerWidth,pos:s.position,anim:s.animationName,over}}"
from concurrent.futures import ThreadPoolExecutor
def part(pp):
    out=[]
    with sync_playwright() as p:
        br=p.chromium.launch()
        for pg in pp:
            for lab,vp in (("d",{"width":1440,"height":900}),("p",{"width":390,"height":844})):
                c=br.new_context(viewport=vp); page=c.new_page(); errs=[]; page.on("pageerror",lambda e:errs.append(str(e)[:200]))
                nm=pg.replace("/","_").replace("?","_").replace("=","_").replace(".html","")
                try:
                    page.goto("http://127.0.0.1:8765/"+pg,wait_until="domcontentloaded",timeout=40000)
                    if pg.startswith("crisis-alarm"):
                        page.wait_for_selector("html[data-ca-ready]",timeout=30000,state="attached"); page.wait_for_timeout(1800)
                        out.append((pg,lab,page.get_attribute("html","data-ca-ready"),page.evaluate(FIT),errs)); page.screenshot(path=OUT+"/%s-%s.jpg"%(nm,lab),type="jpeg",quality=72,full_page=True)
                    else:
                        try: page.wait_for_selector("#jh-crisis-alarm",timeout=16000)
                        except Exception: pass
                        page.wait_for_timeout(2500); out.append((pg,lab,page.evaluate(BOX),[e for e in errs][:2])); page.screenshot(path=OUT+"/%s-%s.jpg"%(nm,lab),type="jpeg",quality=60)
                except Exception as e: out.append((pg,lab,"FAIL",repr(e)[:200]))
                c.close()
        br.close()
    return out
n=6; chunks=[pages[i::n] for i in range(n) if pages[i::n]]
with ThreadPoolExecutor(n) as ex:
    for r in ex.map(part,chunks):
        for x in r: print(json.dumps(x))
