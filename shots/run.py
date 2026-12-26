import sys,time,json,gzip
O=sys.argv[1]; sys.path.insert(0,'aws/ops/checks')
import boto3
x=boto3.client('s3',region_name='us-east-1').get_object(Bucket='justhodl-dashboard-live',Key='data/regime-board/history.json')['Body'].read(); d=json.loads(gzip.decompress(x) if x[:2]==b'\x1f\x8b' else x)
sh=lambda v:(type(v).__name__,len(v) if hasattr(v,'__len__') else v, (v[0],v[-1]) if isinstance(v,list) and v else list(v)[:6] if isinstance(v,dict) else None)
print({k:sh(v) for k,v in d.items()}); print({k:sh(v) for k,v in list(d['readings'].items())[:3]}, 'nfci' in d['readings'])
from door_browser import cookie,as_the_app
from playwright.sync_api import sync_playwright
S='https://justhodl.ai'
with sync_playwright() as p:
    b=p.chromium.launch(channel='chrome'); c=b.new_context(viewport={'width':1440,'height':900}); c.add_cookies([cookie()]); c.route('**/*',as_the_app()); g=c.new_page()
    g.goto(S+'/chart.html',wait_until='load',timeout=60000); g.wait_for_selector('#wr-chart .wr-l',timeout=30000,state='attached')
    L=lambda: g.eval_on_selector_all('#wr-chart [data-wr-l]','a=>a.slice(0,6).map(x=>x.querySelector("b").textContent)')
    a=L(); g.mouse.move(1436,450); g.wait_for_timeout(900); q=g.locator('#wr-chart [data-wr-l]').nth(0).bounding_box(); z=g.locator('#wr-chart [data-wr-l]').nth(4).bounding_box(); print(q,z); g.screenshot(path=O+'/rail0.png')
    g.mouse.move(q['x']+15,q['y']+15); g.mouse.down()
    for i in range(1,13): g.mouse.move(q['x']+15,q['y']+15+(z['y']-q['y']+8)*i/12)
    g.screenshot(path=O+'/rail1.png'); g.mouse.up(); g.wait_for_timeout(500); e=L(); g.reload(); g.wait_for_selector('#wr-chart .wr-l',timeout=30000,state='attached'); g.wait_for_timeout(900); print(a,e,L(),g.url)
