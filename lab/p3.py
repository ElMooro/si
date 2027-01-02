import sys, re, json, os
sys.argv=["screens.py","x"]
src=open("mobile/test/screens.py").read(); src=src[:src.index("with sync_playwright() as p:")].replace('OUT = Path(__file__).resolve().parents[1] / "out" / "screens"','OUT = Path(%r)'%os.environ["OUT"])
exec(compile(src,"screens","exec"))
import boto3
red=boto3.client("s3",region_name="us-east-1").get_object(Bucket="justhodl-dashboard-live",Key="data/crisis-alarm/day/2008-09-15.json")["Body"].read()
import gzip
red=(gzip.decompress(red) if red[:2]==b"\x1f\x8b" else red).decode()
Q="()=>{const c=[...document.querySelectorAll('.sheet .ca[data-level],.tab.on .ca[data-level]')].pop();if(!c)return null;const b=c.getBoundingClientRect(),n=document.querySelector('.next.lead');return {level:c.dataset.level,text:c.innerText,h:Math.round(b.height),y:Math.round(b.top),side:c.scrollWidth-c.clientWidth,anim:getComputedStyle(c).animationName,lead:n&&Math.round(n.getBoundingClientRect().bottom),bar:Math.round(document.querySelector('nav.bar').getBoundingClientRect().top)}}"
with sync_playwright() as p:
    b=p.chromium.launch(args=["--enable-features=OverlayScrollbar"])
    for who,size in (("owner",(412,892)),("small",(360,720))):
        k=Phone(b,who,size); k.sign_in("owner@example.com"); price(k); k.p.locator(".tab.on .ca[data-level]").first.wait_for(); k.p.locator(".next.lead").wait_for(); k.shot("today",2); print(json.dumps(k.p.evaluate(Q),ensure_ascii=False))
        if who=="owner":
            k.tab("Markets"); k.p.locator(".tab.on .io").nth(5).wait_for(); k.shot("hot",1); print(json.dumps(k.p.evaluate(Q),ensure_ascii=False))
            k.p.locator(".tab.on .chip",has_text="Stocks").first.evaluate("(e)=>e.click()"); k.p.locator(".tab.on .io").nth(12).wait_for(); k.shot("stocks",1); print(json.dumps(k.p.evaluate(Q),ensure_ascii=False))
            k.p.locator(".tab.on .card .row").nth(2).evaluate("(e)=>e.click()"); k.p.locator(".sheet .ca[data-level]").wait_for(); k.p.locator(".sheet .ca[data-level]").scroll_into_view_if_needed(); k.shot("stock",1.5); print(json.dumps(k.p.evaluate(Q),ensure_ascii=False)); k.back()
            k.tab("Numbers"); k.shot("calls",2); print(json.dumps(k.p.evaluate(Q),ensure_ascii=False))
        k.c.route(re.compile(r"crisis-alarm\.json"),lambda r:r.fulfill(body=red,content_type="application/json",headers={"access-control-allow-origin":"*"}))
        k.tab("Today"); k.p.evaluate("()=>document.dispatchEvent(new Event('visibilitychange'))"); k.p.wait_for_timeout(1500)
        if (k.p.evaluate(Q) or {}).get("level")!="3":
            k.p.reload(); k.bars(); price(k); k.p.wait_for_timeout(2500)
        k.shot("red",1); print(json.dumps(k.p.evaluate(Q),ensure_ascii=False)); k.c.close()
    b.close()
print("bad",bad,"notes",notes)
