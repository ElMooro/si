"""home, launcher, khalid and a few pages, live: q2 page,page"""
from common import *
import asyncio, sys
sys.path[:0]=["main/aws/ops/checks","main/aws/ops","main/aws/shared"]
from door_browser import cookie, headers_for
from playwright.async_api import async_playwright
async def main():
    async with async_playwright() as p:
        b=await p.chromium.launch(channel="chrome")
        for w,h in ((1440,1800),(390,844)):
            ctx=await b.new_context(viewport={"width":w,"height":h},device_scale_factor=1 if w>500 else 2); await ctx.add_cookies([cookie()])
            async def go(route): await route.continue_(headers={**route.request.headers,**headers_for(route.request.url)})
            await ctx.route("**/*",lambda r:go(r))
            for u in sys.argv[1].split(","):
                pg=await ctx.new_page(); await pg.goto("https://justhodl.ai/"+u,wait_until="domcontentloaded",timeout=30000); await pg.wait_for_timeout(13000); n=u.split(".")[0] or "home"
                await pg.screenshot(path=OUT+"/%s-%d.png"%(n,w))
                if w>500: print("##",u,pg.url,await pg.evaluate(r"""()=>{const V=/\b(strong buy|buy now|buys?|buying|accumulate|ready to buy|actionable|top picks?|favor)\b/i,o=[],s=new Set(),w=document.createTreeWalker(document.body,NodeFilter.SHOW_TEXT);let t;while(t=w.nextNode()){const x=t.nodeValue.replace(/\s+/g,' ').trim(),e=t.parentElement;if(!x||!V.test(x)||s.has(x)||/SCRIPT|STYLE/.test(e.tagName))continue;const r=e.getBoundingClientRect();if(r.width<2||e.closest('nav,aside'))continue;s.add(x);o.push(x.slice(0,140));}return o.slice(0,40)}"""))
                await pg.close()
            await ctx.close()
        await b.close()
asyncio.run(main())
