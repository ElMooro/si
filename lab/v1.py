import time,json,sys
from common import *
import jh_pass, door_browser as D
from playwright.sync_api import sync_playwright
FIT="()=>{const e=document.getElementById('liquidity-turn'),b=document.getElementById('lt-chart').getBoundingClientRect();return {wide:document.documentElement.scrollWidth-document.documentElement.clientWidth,tiles:e.querySelectorAll('.lt-tile,.lt-tiles>*').length,turns:e.querySelectorAll('#lt-turns tbody tr').length,crises:e.querySelectorAll('#lt-crises tbody tr').length,bad:(e.innerText.match(/undefined|NaN|\\bnull\\b/g)||[]).length,over:[.2,.5,.95].map(f=>{const t=document.elementFromPoint(b.left+b.width*f,b.top+120);return t&&!e.contains(t)?(t.id||t.className||t.tagName)+'':''}),top:Math.round(e.getBoundingClientRect().top+scrollY)}}"
UA="Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
with sync_playwright() as p:
    br=p.chromium.launch()
    for lab,vp in (("desktop",{"width":1440,"height":1000}),("phone",{"width":390,"height":844})):
        c=br.new_context(viewport=vp,user_agent=UA,device_scale_factor=1 if lab=="desktop" else 2); c.add_cookies([D.cookie()]); c.route("**/*",D.as_the_app())
        page=c.new_page(); errs=[]; page.on("pageerror",lambda e:errs.append(str(e)[:200]))
        page.goto("https://justhodl.ai/liquidity.html?n=%d#liquidity-turn"%time.time(),wait_until="domcontentloaded",timeout=60000)
        page.wait_for_selector("#liquidity-turn[data-lt-ready]",timeout=40000,state="attached"); page.wait_for_timeout(5000)
        print(lab,"opens at y",page.evaluate("Math.round(document.getElementById('liquidity-turn').getBoundingClientRect().top)"))
        page.mouse.move(vp["width"]*.55,vp["height"]-200); page.wait_for_timeout(300); page.screenshot(path=OUT+"/live-%s-open.png"%lab)
        print(lab,"panel after it",page.evaluate("()=>{const a=document.getElementById('liquidity-turn'),b=document.getElementById('jh-we');return b?!!(a.compareDocumentPosition(b)&4):null}"))
        page.evaluate("document.getElementById('lt-chart').scrollIntoView({block:'center'})"); page.wait_for_timeout(300)
        print(lab,page.get_attribute("#liquidity-turn","data-lt-ready"),page.evaluate(FIT),errs)
        n=0
        for s in page.query_selector_all("#lt-bar button"):
            s.click(); page.wait_for_timeout(120); n+=1
        page.click("#liquidity-turn summary"); page.wait_for_timeout(200); print("pressed",n,"record rows",page.evaluate("document.querySelectorAll('#lt-record tbody tr').length"),"after",page.evaluate(FIT)["bad"],errs)
        page.click("#liquidity-turn summary"); page.click("#lt-bar [data-view=value]"); page.click("#lt-bar [data-under=liq]"); page.click("#lt-bar [data-range='0']"); page.wait_for_timeout(400)
        page.add_style_tag(content="nav,header,.jh-nav,#jh-nav-drawer,[style*='position: fixed'],.topnav{position:static!important}")
        page.set_viewport_size({"width":vp["width"],"height":1600 if lab=="desktop" else 3300}); page.wait_for_timeout(600)
        page.evaluate("document.getElementById('liquidity-turn').scrollIntoView()"); page.wait_for_timeout(400)
        page.locator("#liquidity-turn").screenshot(path=OUT+"/live-%s.png"%lab)
        if lab=="desktop":
            a=page.get_attribute("#liquidity-turn a[href*=chart]","href"); print("chart link",a)
            q=c.new_page(); q.goto("https://justhodl.ai"+a,wait_until="domcontentloaded",timeout=60000); q.wait_for_timeout(15000); q.screenshot(path=OUT+"/live-chart.png"); q.close()
            go=page.evaluate("async()=>{const t=await (await fetch('/jh-chart-bbgo.js?n='+Date.now())).text(),u=await (await fetch('/jh-tool-cats.js?n='+Date.now())).text();return [t.includes('LIQTURN'),u.includes('#liquidity-turn')]}"); print("GO and icon live",go)
        c.close()
    br.close()
