import sys,os,json,gzip,threading,http.server,subprocess,runpy
subprocess.run("python3 -m pip install -q playwright && python3 -m playwright install --with-deps chromium >/dev/null 2>&1",shell=True,check=True)
import common
D="/tmp/fgdata"; os.makedirs(D+"/data/fallen-giants/t",exist_ok=True)
runpy.run_path("lab/e1.py",run_name="x")
O=common.OUT
doc=json.load(open(O+"/doc.json")); docs=json.load(gzip.open(O+"/docs.json.gz"))
json.dump(doc,open(D+"/data/fallen-giants.json","w")); [json.dump(v,open(D+"/data/fallen-giants/t/%s.json"%k,"w")) for k,v in docs.items()]
open(D+"/data/fallen-giants/record.json","w").write(open("lab/record.json").read())
class H(http.server.SimpleHTTPRequestHandler):
    def translate_path(s,path):
        p=path.split("?")[0].lstrip("/")
        for r in (D,"lab/site","main"):
            f=os.path.join(r,p)
            if os.path.isfile(f): return os.path.abspath(f)
        return "/nonexistent"
    def log_message(s,*a): pass
threading.Thread(target=http.server.ThreadingHTTPServer(("127.0.0.1",8765),H).serve_forever,daemon=True).start()
from playwright.sync_api import sync_playwright
CLIP="""() => ({wide: document.documentElement.scrollWidth-document.documentElement.clientWidth, clip:[...document.querySelectorAll('svg.fg-svg')].map(s=>{const b=s.getBoundingClientRect();return [s.parentNode.id,[...s.querySelectorAll('text')].filter(x=>{const c=x.getBoundingClientRect();return c.right>b.right+1||c.left<b.left-1||c.top<b.top-1||c.bottom>b.bottom+1}).map(x=>x.textContent)]}).filter(x=>x[1].length)})"""
with sync_playwright() as p:
    br=p.chromium.launch()
    for label,vp in (("desktop",{"width":1440,"height":900}),("phone",{"width":390,"height":844})):
        pg=br.new_context(viewport=vp).new_page(); errs=[]
        pg.on("pageerror",lambda e:errs.append(str(e)[:300]))
        pg.goto("http://127.0.0.1:8765/fallen-giants.html",wait_until="domcontentloaded")
        try: pg.wait_for_selector("body[data-fg-ready],body[data-fg-error]",timeout=30000,state="attached")
        except Exception as e: print("not ready",errs,str(e)[:200])
        pg.wait_for_timeout(1500)
        print(label,pg.get_attribute("body","data-fg-ready"),pg.get_attribute("body","data-fg-error"),json.dumps(pg.evaluate(CLIP)),errs)
        pg.evaluate("()=>{document.querySelectorAll('header,.jh-top,#jh-topbar').forEach(h=>h.style.position='static')}")
        for i in ("s-top","s-news","s-list","s-one","s-breadth","s-test","s-method"):
            try: pg.locator("#"+i).screenshot(path=O+"/%s-%s.jpg"%(label,i),type="jpeg",quality=72)
            except Exception as e: print(i,str(e)[:200])
        for g in ("sig","grow","val","qual","fall"):
            pg.evaluate("g=>document.querySelector('#fg-groups [data-k='+g+']').click()",g); pg.wait_for_timeout(150)
            pg.locator("#fg-table").screenshot(path=O+"/%s-t-%s.jpg"%(label,g),type="jpeg",quality=70)
        for t in ("UPS","TGT","BA"):
            pg.evaluate("t=>{location.hash='t='+t}",t); pg.wait_for_selector("#fg-one[data-one='%s']"%t,timeout=9000)
            for k in ("3:px","all:yoy") if t!="BA" else ("all:px",):
                pg.evaluate("k=>document.querySelector('#fg-range [data-k=\"'+k+'\"]').click()",k); pg.wait_for_timeout(150)
                pg.locator("#fg-one").screenshot(path=O+"/%s-%s-%s.jpg"%(label,t,k.replace(":","_")),type="jpeg",quality=70)
        print(label,"after",json.dumps(pg.evaluate(CLIP)),errs)
    br.close()
