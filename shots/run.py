"""the new pages on a local copy: pictures, clicks, errors"""
import sys,time,json,subprocess,os,threading,http.server,functools,gzip
O=sys.argv[1]
import boto3
x=boto3.client('s3',region_name='us-east-1').get_object(Bucket='justhodl-ai-857687956942',Key='watch-barometers/v1/lab-key.pem')['Body'].read()
open('/tmp/k.pem','wb').write(gzip.decompress(x) if x[:2]==b'\x1f\x8b' else x)
subprocess.run('openssl cms -decrypt -binary -inform DER -in shots/site.sealed -inkey /tmp/k.pem -out /tmp/s.tgz && tar xzf /tmp/s.tgz -C .',shell=True,check=True)
class Q(http.server.SimpleHTTPRequestHandler):
    def log_message(self,*a): pass
sv=http.server.ThreadingHTTPServer(('127.0.0.1',8123),Q); threading.Thread(target=sv.serve_forever,daemon=True).start()
from playwright.sync_api import sync_playwright
S='http://127.0.0.1:8123'; sh,big,bl=json.load(open('tags.json'))
with sync_playwright() as p:
    b=p.chromium.launch(channel='chrome')
    def page(w,h,url,name,ready=None,full=True,act=None,touch=False):
        c=b.new_context(viewport={'width':w,'height':h},has_touch=touch); g=c.new_page(); errs=[]
        g.on('pageerror',lambda e:errs.append(str(e)[:300])); t=time.time(); r=g.goto(S+url,wait_until='load',timeout=60000)
        if ready:
            try: g.wait_for_selector(ready,timeout=25000)
            except Exception: errs.append('not ready')
        g.wait_for_timeout(900); x=None
        try: x=act(g) if act else None
        except Exception as e: errs.append('act '+str(e)[:400])
        g.screenshot(path=O+'/'+name+'.png',full_page=full); print(name,r.status,round(time.time()-t,1),'overflow',g.evaluate('document.documentElement.scrollWidth-innerWidth'),errs[:5],x,flush=True); c.close()
    page(1440,1400,'/barometers.html','board','[data-wb-ready]',False)
    for t in ('SPPR','CHIL','GINF','KOR',sh): page(1440,900,'/barometers.html#l='+t,t,'[data-wb-ready="%s"]'%t)
    def big_(g):
        g.click('#t-view [data-k="rib"]'); t=g.evaluate("(()=>{const b=document.getElementById('t-rib');const s=performance.now();for(let i=0;i<30;i++){b.scrollTop=i*300;b.onscroll()}return performance.now()-s})()"); g.locator('#t-rib canvas').click(position={'x':500,'y':200}); g.wait_for_timeout(300); g.click('#t-val [data-k="w"]'); g.wait_for_timeout(200); return round(t),g.inner_text('#t-one h3')
    page(1440,900,'/barometers.html#l='+big,'big','[data-wb-ready="%s"]'%big,True,big_)
    page(1440,900,'/barometers.html#l=SWAN','SWAN-tiles','[data-wb-ready="SWAN"]',True,lambda g:(g.click('#t-view [data-k="tiles"]'),g.locator('.wb-tile').nth(3).click(),g.wait_for_timeout(400))[2])
    page(1440,900,'/barometers.html#l='+bl,'blank','[data-wb-ready="%s"]'%bl)
    for t in ('SPPR','GINF'): page(390,844,'/barometers.html#l='+t,'m-'+t,'[data-wb-ready="%s"]'%t)
    page(390,1600,'/barometers.html','m-board','[data-wb-ready]',False)
    def drag(g):
        L=lambda: g.eval_on_selector_all('#wr-chart [data-wr-l]','a=>a.slice(0,8).map(x=>x.querySelector("b").textContent)')
        a=L(); q=g.locator('#wr-chart [data-wr-l]').nth(0).bounding_box(); z=g.locator('#wr-chart [data-wr-l]').nth(4).bounding_box(); u=g.url
        g.mouse.move(q['x']+15,q['y']+15); g.mouse.down(); 
        for i in range(1,13): g.mouse.move(q['x']+15,q['y']+15+(z['y']-q['y']+8)*i/12)
        g.screenshot(path=O+'/dragging.png'); g.mouse.up(); g.wait_for_timeout(500); c=L(); same=g.url==u
        g.reload(); g.wait_for_selector('#wr-chart .wr-l',timeout=20000); d=L()
        g.locator('#wr-chart [data-wr-l]').nth(1).focus(); g.keyboard.press('Alt+ArrowUp'); g.wait_for_timeout(200); e=L()
        k0=g.eval_on_selector_all('#wr-chart [data-wr-g]','a=>a.slice(0,5).map(x=>x.dataset.wrG)'); g.locator('#wr-chart [data-wr-g]').nth(2).focus(); g.keyboard.press('Alt+ArrowUp'); k1=g.eval_on_selector_all('#wr-chart [data-wr-g]','a=>a.slice(0,5).map(x=>x.dataset.wrG)')
        g.locator('#wr-chart [data-wr-g="ALL"]').click(); g.wait_for_timeout(400); g.screenshot(path=O+'/panel.png'); g.click('[data-wr-usual]'); f=L()
        return a,c,'page stayed',same,d,e,f,k0,k1
    html='<!DOCTYPE html><body style="margin:0;background:#000"><div id="rrail" style="position:fixed;right:0;top:0;bottom:0;width:44px;display:flex;flex-direction:column"></div><script src="/jh-watch-rail.js"></script>'
    open('railtest.html','w').write(html)
    page(1000,800,'/railtest.html','rail','#wr-chart .wr-l',False,drag)
