"""every page of the site as he sees it: what on it reads like "buy this". c1 <shard> <of>"""
from common import *
import asyncio, glob, re, sys, time
sys.path[:0]=["main/aws/ops/checks","main/aws/ops"]
from door_browser import cookie, headers_for
from playwright.async_api import async_playwright
i,n=int(sys.argv[1]),int(sys.argv[2])
pages=sorted(os.path.basename(p) for p in glob.glob("main/*.html"))[i::n]
JS=r"""()=>{const V=/\b(strong buy|buy|buys|buying|lean(?:ing)? buy|accumulate|overweight|go long|long|enter now|ready|actionable|top picks?|picks?|ideas?|opportunit\w*|setups?|candidates?|add to|own)\b/i;
const out=[];const seen=new Set();const w=document.createTreeWalker(document.body,NodeFilter.SHOW_TEXT);let t;
while(t=w.nextNode()){const s=t.nodeValue.replace(/\s+/g,' ').trim();if(!s||s.length>400||!V.test(s))continue;const e=t.parentElement;if(!e||/^(SCRIPT|STYLE|NOSCRIPT|TEMPLATE)$/.test(e.tagName))continue;
const r=e.getBoundingClientRect();if(r.width<2||r.height<2)continue;if(e.closest('nav,aside,#jh-nav,.jh-drawer,[id^=jh-side]'))continue;
const k=e.tagName+'|'+s.slice(0,90);if(seen.has(k))continue;seen.add(k);const row=e.closest('tr,li,.card,.row');out.push([e.tagName.toLowerCase(),(e.className&&e.className.baseVal===undefined?e.className:'').slice(0,40),s.slice(0,140),row&&row!==e?row.innerText.replace(/\s+/g,' ').slice(0,90):'']);if(out.length>=140)break;}
return {title:document.title,h:[...document.querySelectorAll('h1,h2,h3')].map(x=>x.innerText.trim().slice(0,90)).filter(Boolean).slice(0,40),len:document.body.innerText.length,out}}"""
async def main():
    res={}
    async with async_playwright() as p:
        b=await p.chromium.launch(channel="chrome"); ctx=await b.new_context(viewport={"width":1440,"height":900}); await ctx.add_cookies([cookie()])
        async def go(route):
            x=headers_for(route.request.url)
            if route.request.resource_type in ("image","media","font"): return await route.abort()
            await route.continue_(headers={**route.request.headers,**x})
        await ctx.route("**/*",lambda route:go(route))
        sem=asyncio.Semaphore(6)
        async def one(u):
            async with sem:
                pg=await ctx.new_page()
                try:
                    await pg.goto("https://justhodl.ai/"+u,wait_until="domcontentloaded",timeout=25000); await pg.wait_for_timeout(7000)
                    res[u]=await asyncio.wait_for(pg.evaluate(JS),12); res[u]["url"]=pg.url.split("justhodl.ai")[-1]
                except Exception as e: res[u]={"err":type(e).__name__+str(e)[:80]}
                finally: 
                    try: await asyncio.wait_for(pg.close(),8)
                    except Exception: pass
        await asyncio.gather(*[one(u) for u in pages]); await b.close()
    json.dump(res,open(OUT+"/pages.json","w")); print(len(res),"errors",[ (k,v["err"]) for k,v in res.items() if v.get("err")][:20])
t=time.time(); asyncio.run(main()); print(time.time()-t)
