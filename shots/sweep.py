import asyncio,json,os
from playwright.async_api import async_playwright
async def main(P,S,O,cookie,headers_for,W=8):
    out=[]; q=list(P['sweep']); vp=P.get('sweep_size',[1440,900])
    async with async_playwright() as p:
        b=await p.chromium.launch(channel='chrome')
        async def go(route):
            x=headers_for(route.request.url,False)
            await (route.continue_(headers={**route.request.headers,**x}) if x else route.continue_())
        async def work():
            while q:
                n=q.pop(0); c=await b.new_context(viewport={'width':vp[0],'height':vp[1]}); await c.add_cookies([cookie()]); await c.route('**/*',go); g=await c.new_page(); er=[]; g.on('pageerror',lambda e:er.append(str(e)[:140])); r={'p':n}
                try:
                    await g.goto(S+'/'+n+'.html',wait_until='domcontentloaded',timeout=40000)
                    try: await g.wait_for_selector('[data-jh-we]',timeout=20000,state='attached')
                    except Exception: r['no']=1
                    await g.wait_for_timeout(700)
                    r.update(await g.evaluate("""()=>{const e=document.querySelector('.jh-we');const q=e&&e.getBoundingClientRect();return {over:document.documentElement.scrollWidth-innerWidth,h:q?Math.round(q.height):null,top:q?Math.round(q.top+scrollY):null,url:location.pathname,t:e?e.innerText.slice(0,90):null}}"""))
                except Exception as e: r['err']=str(e)[:160]
                r['er']=er[:2]; out.append(r); await c.close()
        await asyncio.gather(*[work() for _ in range(W)])
    json.dump(out,open(O+'/sweep-%d.json'%vp[0],'w'))
    print('sweep',vp,len(out),'no panel',[(r['p'],r.get('url')) for r in out if r.get('no')][:60],'\nerr',[(r['p'],r['err'][:60]) for r in out if r.get('err')][:20],'\nover',[(r['p'],r['over']) for r in out if r.get('over',0)>2][:40],'\npageerrors',[(r['p'],r['er']) for r in out if r['er']][:20],flush=True)
