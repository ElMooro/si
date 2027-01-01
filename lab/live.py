import sys, json, time, os
from pathlib import Path
OUT = Path(sys.argv[1]); OUT.mkdir(parents=True, exist_ok=True)
sys.path[:0] = ['aws/ops/checks', 'aws/shared']
import jh_pass, door_browser as DOOR, urllib.request, boto3
from botocore.config import Config
from playwright.sync_api import sync_playwright
def text(n):
    u = 'https://justhodl.ai/%s?n=%d' % (n, time.time()); return urllib.request.urlopen(urllib.request.Request(u, headers={'User-Agent': 'Mozilla/5.0 jh-ops', 'Cache-Control': 'no-cache'}), timeout=40).read().decode('utf-8', 'replace')
t0 = time.time(); ok = False
while time.time() - t0 < 900:
    try: ok = "'yc:' + yc[1]" in text('jh-compare-graphs.js') and 'JHChartTools' in text('jh-chart-tools.js') and 'CGRAPH' in text('jh-chart-bbgo.js')
    except Exception as e: print(str(e)[:80])
    if ok: break
    time.sleep(10)
print('site serves it', ok, int(time.time() - t0))
L = boto3.client('lambda', config=Config(read_timeout=600, retries={'max_attempts': 0})); S = boto3.client('s3')
if 'engine' in open('lab/job').read():
    import io, zipfile
    for i in range(80):
        f = L.get_function(FunctionName='justhodl-world-curves'); z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(f['Code']['Location']).read()))
        if b'def whole_curves' in z.read('wc_build.py') + z.read('lambda_function.py'): break
        time.sleep(12)
    print('engine in place', i); r = L.invoke(FunctionName='justhodl-world-curves', Payload=b'{}'); print(r.get('FunctionError'), r['Payload'].read()[:600])
    o = S.list_objects_v2(Bucket='justhodl-dashboard-live', Prefix='data/world-curves/y/'); print('country files', len(o.get('Contents', [])), sum(x['Size'] for x in o.get('Contents', [])), str(max(x['LastModified'] for x in o['Contents'])) if o.get('Contents') else None)
with sync_playwright() as p:
    b = p.chromium.launch(channel='chrome', headless=True); errs = []
    def ctx_(w, h, phone=False):
        c = b.new_context(viewport={'width': w, 'height': h}, is_mobile=phone, has_touch=phone, device_scale_factor=2 if phone else 1); c.add_cookies([DOOR.cookie()]); c.route('**/*', DOOR.as_the_app()); return c
    def ready(pg, n=20):
        for i in range(n * 4):
            try:
                if pg.evaluate("document.documentElement.getAttribute('data-cg-ready')") == 'true': return i / 4
            except Exception: pass
            pg.wait_for_timeout(250)
        return 'not ready'
    say = "JSON.stringify({chips:[...document.querySelectorAll('#cg-chips .chip')].map(x=>x.innerText.replace(/\\s+/g,' ')),bad:document.querySelectorAll('#cg-chips .bad').length,charts:document.querySelectorAll('#cg-charts .cv').length,rows:document.querySelectorAll('#cg-fig tbody tr').length,first:(document.querySelector('#cg-fig tbody th')||{}).textContent,pairs:document.querySelectorAll('#cg-pairs tbody tr').length,say:(document.getElementById('cg-say')||{}).innerText,wide:document.documentElement.scrollWidth-document.documentElement.clientWidth,broken:(document.querySelector('.wrap').innerText.match(/undefined|NaN|Infinity|\\[object/g)||[]).length})"
    c = ctx_(1440, 900); pg = c.new_page(); pg.on('pageerror', lambda e: errs.append(str(e)[:200]))
    for h in ['r-fed', 'r-tech', 'r-nvda', 'r-curves', 'r-uscurve', 'r-bulls', 'r-sales', 'r-yields', 'l=side&y=own&r=10y&g=px:%5EGSPC&g=sr:UNRATE&g=yc:DE:10Y']:
        pg.goto('about:blank'); pg.goto('https://justhodl.ai/compare-graphs.html#' + h, wait_until='domcontentloaded'); w = ready(pg); pg.wait_for_timeout(700); print(h, w, pg.evaluate(say)); pg.screenshot(path=str(OUT / ('L-' + h[:9].replace('=', '') + '.png')))
    pg.goto('https://justhodl.ai/chart.html?s=AAPL', wait_until='domcontentloaded')
    for i in range(40):
        pg.wait_for_timeout(500)
        if pg.evaluate("!!document.getElementById('jt-chip')"): break
    pg.wait_for_timeout(3000); pg.mouse.move(1438, 420); pg.wait_for_timeout(1200); pg.screenshot(path=str(OUT / 'L-chart0.png')); pg.mouse.move(600, 500); pg.wait_for_timeout(600)
    pg.click('#jt-chip'); pg.wait_for_timeout(5000); pg.screenshot(path=str(OUT / 'L-chart1.png')); print('panel', pg.evaluate("[JHChartTools.now(), document.querySelector('#jt-panel iframe').src]"))
    pg.evaluate("JHChartTools.close()")
    c2 = ctx_(390, 844, True); ph = c2.new_page(); ph.on('pageerror', lambda e: errs.append('phone ' + str(e)[:200]))
    for h in ['r-tech', 'r-curves', 'r-nvda']:
        ph.goto('about:blank'); ph.goto('https://justhodl.ai/compare-graphs.html#' + h, wait_until='domcontentloaded'); w = ready(ph); ph.wait_for_timeout(700); print('phone', h, w, ph.evaluate(say)); ph.screenshot(path=str(OUT / ('P-' + h + '.png')))
    print('errors', errs[:8]); b.close()
