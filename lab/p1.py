"""the buy pages with the switch on them, before or after it is live. p1 <shard> <of> [live] [only,only]"""
from common import *
import asyncio, glob, re, sys, time
sys.path[:0]=["main/aws/ops/checks","main/aws/ops","main/aws/shared"]
from door_browser import cookie, headers_for
from playwright.async_api import async_playwright
import copp_gate as G, copp_gate_docs as D
i,n=int(sys.argv[1]),int(sys.argv[2]); live=len(sys.argv)>3 and sys.argv[3]=="live"; only=(sys.argv[4].split(",") if len(sys.argv)>4 else [])
js=open("main/jh-copp-gate.js").read()
rx=re.search(r"PAGES = /\^\\/\(([^)]*)\)",js).group(1).split("|")
pages=sorted(p for p in rx if os.path.exists("main/%s.html"%p)); print("no page:",[p for p in rx if not os.path.exists("main/%s.html"%p)]) if i==0 else None
pages=[p for p in pages if not only or p in only][i::n]
gate=G.Gate(json.loads(raw(G.KEY)),json.loads(raw(G.NAMES)))
JS=r"""()=>{const V=/\b(strong buy|buy now|buys?|buying|lean(?:ing)? buy|accumulate|overweight|go long|ready to buy|actionable|top picks?)\b/i;
const out=[],seen=new Set(),w=document.createTreeWalker(document.body,NodeFilter.SHOW_TEXT);let t;
while(t=w.nextNode()){const s=t.nodeValue.replace(/\s+/g,' ').trim();if(!s||s.length>300||!V.test(s))continue;const e=t.parentElement;if(!e||/^(SCRIPT|STYLE|NOSCRIPT|TEMPLATE|OPTION)$/.test(e.tagName))continue;
const r=e.getBoundingClientRect();if(r.width<2||r.height<2)continue;if(e.closest('nav,aside,#jh-nav,.jh-drawer,[id^=jh-side],#jh-crisis-alarm,#jh-copp-bar'))continue;
const k=e.tagName+'|'+s.slice(0,60);if(seen.has(k))continue;seen.add(k);const row=e.closest('tr,li,.card,.row');out.push([e.tagName.toLowerCase(),s.slice(0,110),row&&row!==e?row.innerText.replace(/\s+/g,' ').slice(0,70):'']);if(out.length>=40)break;}
const b=document.getElementById('jh-copp-bar'),a=document.getElementById('jh-crisis-alarm');const q=x=>{if(!x)return null;const r=x.getBoundingClientRect();return [Math.round(r.left),Math.round(r.top+scrollY),Math.round(r.width),Math.round(r.height)]};
return {bar:q(b),alarm:q(a),txt:b&&b.innerText,marks:document.querySelectorAll('[data-cm]').length,names:b&&b.getAttribute('data-names'),over:document.documentElement.scrollWidth-innerWidth,watched:[...document.querySelectorAll("*")].filter(e=>e.__jhcw&&/watch/i.test(e.textContent)).slice(0,6).map(e=>[e.textContent.slice(0,60),e.title.slice(0,50)]),watch:[...document.querySelectorAll('*')].filter(e=>e.__jhcw&&/watch/i.test(e.textContent)).length,out}}"""
async def main():
    res={}
    async with async_playwright() as p:
        b=await p.chromium.launch(channel="chrome")
        for wide in (True,False):
            ctx=await b.new_context(viewport={"width":1440,"height":900} if wide else {"width":390,"height":844},device_scale_factor=1 if wide else 2); await ctx.add_cookies([cookie()])
            async def go(route):
                u=route.request.url; x=headers_for(u)
                if route.request.resource_type in ("media","font"): return await route.abort()
                m=re.search(r"/(data/[^?]+\.json)",u)
                if m and m.group(1) in D.DOCS and not live:
                    try: return await route.fulfill(status=200,content_type="application/json",headers={"access-control-allow-origin":"*"},body=(lambda b:__import__("gzip").decompress(b) if b[:2]==b"\x1f\x8b" else b)(D.body(m.group(1),raw(m.group(1)),gate)))
                    except Exception as e: print("doc",m.group(1),type(e).__name__)
                await route.continue_(headers={**route.request.headers,**x})
            await ctx.route("**/*",lambda route:go(route))
            sem=asyncio.Semaphore(5)
            async def one(u):
                async with sem:
                    pg=await ctx.new_page(); errs=[]; pg.on("pageerror",lambda e:errs.append(str(e)[:100])); k=u+("" if wide else "@phone")
                    try:
                        await pg.goto("https://justhodl.ai/%s.html"%u,wait_until="domcontentloaded",timeout=25000); await pg.wait_for_timeout(2500)
                        if not live: await pg.evaluate("s=>{if(!window.JHCoppGate)(0,eval)(s)}",js)
                        await pg.wait_for_timeout(7500)
                        res[k]=await asyncio.wait_for(pg.evaluate(JS),15); res[k]["errs"]=errs[:3]; await pg.screenshot(path=OUT+"/%s.png"%k.replace("@","-"))
                    except Exception as e: res[k]={"err":type(e).__name__+str(e)[:80]}
                    finally:
                        try: await asyncio.wait_for(pg.close(),8)
                        except Exception: pass
            await asyncio.gather(*[one(u) for u in pages]); await ctx.close()
        await b.close()
    json.dump(res,open(OUT+"/pages.json","w"))
    for k,v in res.items():
        if "err" in v: print("!!",k,v["err"]); continue
        if "@" in k: print("  ",k,"bar",v["bar"],"over",v["over"]) if not v["bar"] or v["over"]>2 or v["bar"][1]>700 else None; continue
        print("#",k,"bar",v["bar"],"alarm",v["alarm"],"marks",v["marks"],"names",v["names"],"watch",v["watch"],"over",v["over"],v["errs"] or "",v["watched"]); [print("     ",x) for x in v["out"][:9]]
t=time.time(); asyncio.run(main()); print(round(time.time()-t))
