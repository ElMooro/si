import asyncio,json,os
from playwright.async_api import async_playwright
async def main(P,S,O,cookie,headers_for):
    for vp in P.get('sweep_sizes',[[1440,900]]): await one(P,S,O,cookie,headers_for,vp)
async def one(P,S,O,cookie,headers_for,vp,W=10):
    out=[]; q=list(P['sweep'])
    async with async_playwright() as p:
        b=await p.chromium.launch(channel='chrome')
        T={}
        async def go(route):
            path=route.request.url.split('?')[0].split('justhodl.ai/',1)[-1]
            if 'justhodl.ai/' in route.request.url and path in P['files'] and os.path.isfile(path): return await route.fulfill(status=200,body=open(path,'rb').read(),headers={'content-type':'application/javascript; charset=utf-8'})
            if path=='data/watch-barometers/topics.json':
                if not T:
                    r=await route.fetch(headers={**route.request.headers,**(headers_for(route.request.url,False) or {})}); T['d']=await r.json(); T['d']['pages']=json.load(open('shots/pages.json'))
                return await route.fulfill(status=200,body=json.dumps(T['d']),headers={'content-type':'application/json'})
            x=headers_for(route.request.url,False)
            await (route.continue_(headers={**route.request.headers,**x}) if x else route.continue_())
        async def work():
            while q:
                n=q.pop(0); c=await b.new_context(viewport={'width':vp[0],'height':vp[1]}); await c.add_cookies([cookie()]); await c.route('**/*',go); g=await c.new_page(); er=[]; g.on('pageerror',lambda e:er.append(str(e)[:140])); r={'p':n}
                try:
                    await g.goto(S+'/'+n+'.html',wait_until='domcontentloaded',timeout=40000)
                    try: await g.wait_for_selector('[data-jh-we]',timeout=20000,state='attached')
                    except Exception: r['no']=1
                    await g.wait_for_timeout(4200)
                    r.update(await g.evaluate("""()=>{const e=document.querySelector('.jh-we');const q=e&&e.getBoundingClientRect();return {over:document.documentElement.scrollWidth-innerWidth,h:q?Math.round(q.height):null,top:q?Math.round(q.top+scrollY):null,url:location.pathname,t:e?e.innerText.slice(0,90):null,s:(x=>x&&x.offsetHeight?[Math.round(x.getBoundingClientRect().top),Math.round(x.offsetHeight)]:null)(document.querySelector('.jh-we-top'))}}"""))
                    await g.screenshot(path=O+'/p-%s-%d.jpg'%(n,vp[0]),type='jpeg',quality=45)
                except Exception as e: r['err']=str(e)[:160]
                r['er']=er[:2]; out.append(r); await c.close()
        await asyncio.gather(*[work() for _ in range(W)])
    json.dump(out,open(O+'/sweep-%d.json'%vp[0],'w'))
    print('sweep',vp,len(out),'no panel',[(r['p'],r.get('url')) for r in out if r.get('no')][:60],'\nerr',[(r['p'],r['err'][:60]) for r in out if r.get('err')][:20],'\nover',[(r['p'],r['over']) for r in out if r.get('over',0)>2][:40],'\npageerrors',[(r['p'],r['er']) for r in out if r['er']][:20],flush=True)
