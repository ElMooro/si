import sys,os,json,subprocess; O=sys.argv[1]; sys.path.insert(0,'aws/ops/checks')
from door_browser import cookie,headers_for
from playwright.sync_api import sync_playwright
from urllib.parse import urlparse
S='https://justhodl.ai'; SITE='/tmp/site'; P=json.load(open('shots/plan.json'))
if P.get('build'):
    q=subprocess.run([sys.executable,'shots/build.py',SITE],capture_output=True,text=True); print(q.__repr__()[-1500:],flush=True)
    if q.returncode: sys.exit(1)
MIME={'.html':'text/html; charset=utf-8','.js':'application/javascript; charset=utf-8','.json':'application/json'}
def go(route):
    u=urlparse(route.request.url)
    if u.netloc=='justhodl.ai':
        p=u.path.lstrip('/')
        f=SITE+'/'+p if p.startswith('data/watch-barometers') else p if p in P['files'] else ''
        if f and os.path.isfile(f): return route.fulfill(status=200,body=open(f,'rb').read(),headers={'content-type':MIME[os.path.splitext(f)[1]]})
    x=headers_for(route.request.url,False); route.continue_(headers={**route.request.headers,**x}) if x else route.continue_()
if P.get('sweep'):
    sys.path.insert(0,'shots'); import sweep,asyncio; asyncio.run(sweep.main(P,S,O,cookie,headers_for)); 
with sync_playwright() as p:
    b=p.chromium.launch(channel='chrome')
    if P.get('chart'):
        sys.path.insert(0,'shots'); import chart
        def ctx(b,vp): c=b.new_context(viewport={'width':vp[0],'height':vp[1]}); c.add_cookies([cookie()]); c.route('**/*',go); return c
        chart.run(b,ctx,S)
    for vp in P['sizes']:
        c=b.new_context(viewport={'width':vp[0],'height':vp[1]}); c.add_cookies([cookie()]); c.route('**/*',go); g=c.new_page(); er=[]; g.on('pageerror',lambda e:er.append(str(e)[:200])); g.on('console',lambda m:er.append(m.text[:500]) if 'watchlist lines' in m.text else None)
        for s in P['shots']:
            if s.get('only') and vp[0] not in s['only']: continue
            n='%s-%d'%(s['n'],vp[0])
            try:
                er.clear(); g.goto('about:blank'); g.goto(S+s['u'],wait_until='load',timeout=60000)
                if s.get('ready'): g.wait_for_selector(s['ready'],timeout=30000)
                g.wait_for_timeout(s.get('wait',900))
                for js in s.get('js',[]): r=g.evaluate(js); print(n,'js',str(r)[:3000]); g.wait_for_timeout(s.get('after',500))
                if s.get('full'): g.screenshot(path=O+'/'+n+'.png',full_page=True,clip={'x':0,'y':0,'width':vp[0],'height':min(s['full'],g.evaluate('document.documentElement.scrollHeight'))})
                else: g.screenshot(path=O+'/'+n+'.png')
                print(n,'over',g.evaluate('document.documentElement.scrollWidth-innerWidth'),'errors',er[:3],flush=True)
            except Exception as e: print(n,'ERR',str(e)[:900],er[:3],flush=True); g.screenshot(path=O+'/err-'+n+'.png')
        c.close()
