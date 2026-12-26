import sys,json,gzip,boto3
from playwright.sync_api import sync_playwright
x=boto3.client('s3',region_name='us-east-1').get_object(Bucket='justhodl-dashboard-live',Key='data/watch-barometers.json')['Body'].read(); d=gzip.decompress(x) if x[:2]==b'\x1f\x8b' else x
H='<!doctype html><meta charset=utf-8><style>'+open('shots/shell.css').read()+'</style><body><aside id="rightbar"><div id="wr-bar" class="wr-bar"></div></aside><aside id="wr-panel" class="wr-panel" hidden></aside><script>'+open('shots/rail.js').read()+'</script><script>window.D='+d.decode().replace('</','<\\/')+';window.jhWatchRail=JHWatchRail.mount({bar:document.querySelector("#wr-bar"),panel:document.querySelector("#wr-panel"),load:()=>Promise.resolve(D),open:(h)=>{window.opened=h},width:()=>{}})</script>'
with sync_playwright() as p:
    b=p.chromium.launch(channel='chrome'); c=b.new_context(viewport={'width':1024,'height':720})
    c.route('**/*',lambda r:r.fulfill(body=H,content_type='text/html')); g=c.new_page()
    T=lambda:g.eval_on_selector_all('#wr-bar [data-wr-l]','a=>a.slice(0,5).map(x=>x.dataset.wrL)')
    for top in (False,True):
        g.goto('http://t.test/'); g.wait_for_selector('#wr-bar [data-wr-l]',state='attached'); g.locator('#wr-bar [data-wr-g="CR"]').click(); g.locator('#wr-panel [data-wr-close]').click()
        if top: g.evaluate("document.getElementById('wr-bar').scrollTop=0"); g.wait_for_timeout(300)
        q=g.locator('#wr-bar [data-wr-l]').nth(0).bounding_box(); z=g.locator('#wr-bar [data-wr-l]').nth(3).bounding_box(); a=T()
        g.mouse.move(q['x']+14,q['y']+14); g.mouse.down()
        for i in range(1,11): g.mouse.move(q['x']+14,q['y']+14+(z['y']-q['y']+8)*i/10)
        g.mouse.up(); g.wait_for_timeout(500); e=T(); print('scrolled back' if top else 'as in the test',q,e==a,e[0]==a[1] and e[3]==a[0])
