"""copp-rule.html before or after it is live: q1 [live]"""
from common import *
import asyncio, re, sys
sys.path[:0]=["main/aws/ops/checks","main/aws/ops","main/aws/shared"]
from door_browser import cookie, headers_for
from playwright.async_api import async_playwright
live="live" in sys.argv
async def main():
    async with async_playwright() as p:
        b=await p.chromium.launch(channel="chrome")
        for name,w,h in (("desk",1440,900),("phone",390,844)):
            ctx=await b.new_context(viewport={"width":w,"height":h},device_scale_factor=1 if w>500 else 2); await ctx.add_cookies([cookie()])
            async def go(route):
                u=route.request.url; m=re.search(r"justhodl\.ai/((?:copp-rule\.html|jh-copp-rule\.js|jh-copp-gate\.js))",u)
                if m and not live: return await route.fulfill(status=200,content_type="text/html; charset=utf-8" if u.split("?")[0].endswith("html") else "application/javascript; charset=utf-8",body=open("main/"+m.group(1)).read())
                await route.continue_(headers={**route.request.headers,**headers_for(u)})
            await ctx.route("**/*",lambda r:go(r))
            pg=await ctx.new_page(); errs=[]; pg.on("pageerror",lambda e:errs.append(str(e)[:200]))
            await pg.goto("https://justhodl.ai/copp-rule.html#t=NVDA",wait_until="domcontentloaded",timeout=30000)
            for _ in range(60):
                try: r=await pg.evaluate("document.documentElement.getAttribute('data-cr-ready')")
                except Exception as e: r=None; print("moved to",pg.url.split("?")[0])
                if r: break
                await pg.wait_for_timeout(500)
            await pg.wait_for_timeout(3500)
            print(name,r,errs,await pg.evaluate("""()=>({over:document.documentElement.scrollWidth-innerWidth,ask:document.getElementById('cr-a').innerText,say:document.getElementById('cr-say').innerText,test:document.getElementById('cr-test-say').innerText,cr:document.getElementById('cr-cr-say').innerText,late:document.getElementById('cr-late-say').innerText,buys:document.getElementById('cr-buys').innerText,op:document.getElementById('cr-op-say').innerText,last:document.getElementById('cr-op-last').innerText,bad:(document.querySelector('main').innerText.match(/undefined|NaN|null/g)||[]).length,h:document.querySelector('main').scrollHeight,nums:[...document.querySelectorAll('h2')].map(x=>x.innerText)})"""))
            await pg.screenshot(path=OUT+"/%s-full.png"%name,full_page=True)
            await pg.screenshot(path=OUT+"/%s.png"%name)
            await ctx.close()
        await b.close()
asyncio.run(main())
