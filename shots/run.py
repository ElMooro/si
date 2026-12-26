"""the live pages as the app sees them: pictures, clicks, errors"""
import sys,time,json
O=sys.argv[1]; sys.path.insert(0,'aws/ops/checks')
from door_browser import cookie,as_the_app
from playwright.sync_api import sync_playwright
S='https://justhodl.ai'
with sync_playwright() as p:
    b=p.chromium.launch(channel='chrome')
    def page(w,h,url,name,ready=None,full=True,act=None):
        c=b.new_context(viewport={'width':w,'height':h}); c.add_cookies([cookie()]); c.route('**/*',as_the_app()); g=c.new_page(); errs=[]
        g.on('pageerror',lambda e:errs.append(str(e)[:200])); t=time.time(); r=g.goto(S+url,wait_until='load',timeout=60000)
        if ready:
            try: g.wait_for_selector(ready,timeout=25000)
            except Exception: errs.append('not ready')
        g.wait_for_timeout(900); x=None
        try: x=act(g) if act else None
        except Exception as e: errs.append('act '+str(e)[:300])
        g.screenshot(path=O+'/'+name+'.png',full_page=full); print(name,r.status,round(time.time()-t,1),'overflow',g.evaluate('document.documentElement.scrollWidth-innerWidth'),errs[:4],x,flush=True); c.close()
    page(1440,1200,'/barometers.html','board','[data-wb-ready]',False,lambda g:g.evaluate("[document.querySelectorAll('.wb-card').length,document.getElementById('wb-status').textContent]"))
    page(1440,900,'/barometers.html#l=SPPR','SPPR','[data-wb-ready="SPPR"]')
    page(1440,900,'/barometers.html#l=KOR','KOR','[data-wb-ready="KOR"]')
    page(390,844,'/barometers.html#l=GINF','m-GINF','[data-wb-ready="GINF"]')
    page(390,844,'/barometers.html','m-board','[data-wb-ready]',False)
    for q in ('alarm-board','crisis-score','decisions','regime-verdict','combined-score','buy-check','carry-trade','vol-desk','quant-tools','systematic-flows','regime-board','return-outlook','earnings-growth','smart-money-footprints','ciss'):
        page(1440,1100,'/%s.html'%q,'e-'+q,'h1',False,lambda g:(g.wait_for_timeout(2500),g.evaluate("(()=>{const e=document.querySelector('.jh-we');if(!e)return null;e.scrollIntoView({block:'center'});return e.innerText.replace(/\\s+/g,' ').slice(0,170)})()"))[1])
    page(390,844,'/alarm-board.html','m-alarm','h1',False,lambda g:(g.wait_for_timeout(2500),g.evaluate("(()=>{const e=document.querySelector('.jh-we');if(e)e.scrollIntoView({block:'center'});return !!e})()"))[1])
    def rail(g):
        L=lambda: g.eval_on_selector_all('#wr-chart [data-wr-l]','a=>a.slice(0,8).map(x=>x.querySelector("b").textContent)')
        a=L(); q=g.locator('#wr-chart [data-wr-l]').nth(0).bounding_box(); z=g.locator('#wr-chart [data-wr-l]').nth(4).bounding_box()
        g.mouse.move(q['x']+15,q['y']+15); g.mouse.down()
        for i in range(1,13): g.mouse.move(q['x']+15,q['y']+15+(z['y']-q['y']+8)*i/12)
        g.mouse.up(); g.wait_for_timeout(500); c=L(); g.reload(); g.wait_for_selector('#wr-chart .wr-l',timeout=30000); g.wait_for_timeout(800); return a,c,L()
    page(1440,900,'/chart.html','rail','#wr-chart .wr-l',False,rail)
