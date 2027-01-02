"""the daily run and the test on the real bank, kept private, and the page drawn from them"""
import sys,os,subprocess,shutil,json,threading,http.server,time
R=os.path.abspath("main"); os.makedirs(R+"/scripts/khalid_bases",exist_ok=True)
for f in os.listdir("lab/kb"): shutil.copy("lab/kb/"+f,R+"/scripts/khalid_bases/")
for f in os.listdir("lab/site"): shutil.copy("lab/site/"+f,R+"/")
OUT=os.environ["OUT"]; W=open("lab/what").read().split()
shim='''import sys; sys.path.insert(0,%r)
import kb_store, os, json
def put(self,key,doc,private=False):
    b=json.dumps(doc,separators=(",",":"),allow_nan=False,ensure_ascii=False,default=lambda o:o.item()).encode(); f=%r+"/site/"+key; os.makedirs(os.path.dirname(f),exist_ok=True); open(f,"wb").write(b); self.c.put_object(Bucket=kb_store.BUCKET,Key="khalid-base-bank/v1/lab/"+key,Body=b,CacheControl="no-store"); return len(b)
kb_store.Store.put=put
'''%(R+"/scripts/khalid_bases",OUT)
def go(m): return subprocess.Popen([sys.executable,"-W","ignore","-u","-c",shim+"import %s as m; m.main()"%m])
ps=[go(m) for m in ("run","record") if m in W]
rc=[p.wait() for p in ps]; print("rc",rc)
if "look" in W:
    import boto3; s3=boto3.client("s3",region_name="us-east-1")
    for k in ("data/khalid-bases.json","data/khalid-bases/charts.json","data/khalid-bases/record.json","data/khalid.json"):
        f=OUT+"/site/"+k
        if os.path.exists(f): continue
        for q in ("khalid-base-bank/v1/lab/"+k,k):
            try: b=s3.get_object(Bucket="justhodl-dashboard-live",Key=q)["Body"].read(); break
            except Exception as e: b=None
        if b: os.makedirs(os.path.dirname(f),exist_ok=True); open(f,"wb").write(b)
    subprocess.run("pip install -q playwright && python3 -m playwright install --with-deps chromium >/dev/null",shell=True,check=True)
    class H(http.server.SimpleHTTPRequestHandler):
        def __init__(s,*a,**k): super().__init__(*a,directory=R,**k)
        def translate_path(s,p):
            p=p.split("?")[0]; f=OUT+"/site"+p
            return f if p.startswith("/data/") else super().translate_path(p)
        def log_message(s,*a): pass
    srv=http.server.ThreadingHTTPServer(("127.0.0.1",8765),H); threading.Thread(target=srv.serve_forever,daemon=True).start()
    from playwright.sync_api import sync_playwright
    with sync_playwright() as p:
        br=p.chromium.launch()
        for lab,vp in (("desktop",{"width":1440,"height":900}),("phone",{"width":390,"height":844})):
            pg=br.new_context(viewport=vp).new_page(); er=[]; pg.on("pageerror",lambda e:er.append(str(e)[:300])); pg.on("console",lambda m:er.append(m.text[:200]) if m.type=="error" else None)
            pg.goto("http://127.0.0.1:8765/khalid.html",wait_until="domcontentloaded")
            try: pg.wait_for_selector("#k-bases-host[data-kb-charts]",timeout=25000,state="attached")
            except Exception as e: print(lab,"not ready",str(e)[:200])
            pg.wait_for_timeout(2500); pg.screenshot(path=OUT+"/%s-0.png"%lab)
            print(lab,pg.evaluate("()=>({h:location.href,ready:document.querySelector('#k-bases-host')?.dataset.kbReady,wide:document.documentElement.scrollWidth-innerWidth,sec:[...document.querySelectorAll('.k-section')].filter(s=>!s.hidden).map(s=>s.id)})"),er[:8])
            m=pg.evaluate("()=>{const m=document.getElementById('main');return [m.scrollHeight,m.clientHeight]}")
            for i in range(1,min(7,m[0]//m[1]+1)):
                pg.evaluate("i=>{const m=document.getElementById('main');m.style.scrollBehavior='auto';m.scrollTop=i*m.clientHeight*0.95}",i); pg.wait_for_timeout(300); pg.screenshot(path=OUT+"/%s-%d.png"%(lab,i))
            pg.evaluate("()=>{document.getElementById('main').scrollTop=0;document.querySelector('[data-kb-st=base]').click()}"); pg.wait_for_timeout(500); pg.screenshot(path=OUT+"/%s-base.png"%lab)
        br.close()
