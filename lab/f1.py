import sys, re, json, os
sys.argv=["screens.py","x"]
src=open("mobile/test/screens.py").read(); src=src[:src.index("with sync_playwright() as p:")].replace('OUT = Path(__file__).resolve().parents[1] / "out" / "screens"','OUT = Path(%r)'%os.environ["OUT"])
exec(compile(src,"screens","exec"))
with sync_playwright() as p:
    b=p.chromium.launch(args=["--enable-features=OverlayScrollbar"]); k=Phone(b,"owner",(412,892)); k.sign_in("owner@example.com"); price(k)
    k.tab("Numbers"); k.p.wait_for_timeout(2500); k.shot("calls",2); print(k.p.evaluate("()=>document.querySelector('.tab.on').innerText.slice(0,1500)"))
    try:
        t=k.p.locator(".tab.on").get_by_text("Best trades").first; t.scroll_into_view_if_needed(); t.evaluate("(e)=>(e.closest('button,.row,.tile,.card')||e).click()"); k.p.wait_for_timeout(2500); k.shot("best",1); print("BEST",k.p.evaluate("()=>([...document.querySelectorAll('.sheet')].pop()||document.querySelector('.tab.on')).innerText.slice(0,900)")); k.back()
    except Exception as e: print("best",type(e).__name__,str(e)[:200])
    k.tab("Markets"); k.p.wait_for_timeout(1500); k.p.locator(".tab.on .chip",has_text="Stocks").first.evaluate("(e)=>e.click()"); k.p.locator(".tab.on .io").nth(12).wait_for()
    k.p.locator(".tab.on .card .row").nth(2).evaluate("(e)=>e.click()"); r=k.p.locator(".sheet [data-rule]"); r.wait_for(timeout=30000); r.scroll_into_view_if_needed(); k.shot("stock",1.5); print("RULE",r.inner_text())
    b.close()
print("bad",bad,"notes",notes)
