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
L = boto3.client('lambda', config=Config(read_timeout=600, retries={'max_attempts': 0})); S = boto3.client('s3')
if 'engine' in open('lab/job').read():
    import io, zipfile
    for i in range(70):
        f = L.get_function(FunctionName='justhodl-econ-calendar'); z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(f['Code']['Location']).read()))
        if b'def keep_weeks' in z.read('lambda_function.py'): break
        time.sleep(12)
    print('engine in place', i); r = L.invoke(FunctionName='justhodl-econ-calendar', Payload=b'{}'); print(r.get('FunctionError'), r['Payload'].read()[:700])
    x = json.loads(S.get_object(Bucket='justhodl-dashboard-live', Key='data/econ-calendar/index.json')['Body'].read()); print('weeks', x['weeks']); print('countries', x['countries'])
while time.time() - t0 < 1500:
    try: ok = 'jt' and "id: 'maps'" in text('jh-chart-tools.js') and 'data-jhpx-home' in text('compare-graphs.html') and 'JHMarketCalendar' in text('jh-market-calendar.js')
    except Exception as e: err = str(e)[:80]
    if ok: break
    time.sleep(10)
print('site serves it', ok, int(time.time() - t0))
with sync_playwright() as p:
    b = p.chromium.launch(channel='chrome', headless=True); errs = []
    def ctx_(w, h, phone=False):
        c = b.new_context(viewport={'width': w, 'height': h}, is_mobile=phone, has_touch=phone, device_scale_factor=2 if phone else 1); c.add_cookies([DOOR.cookie()]); c.route('**/*', DOOR.as_the_app()); return c
    def ready(pg, k, n=25):
        for i in range(n * 4):
            try:
                if pg.evaluate("document.documentElement.getAttribute('%s')" % k): return i / 4
            except Exception: pass
            pg.wait_for_timeout(250)
        return 'not ready'
    say = "JSON.stringify({mm:document.documentElement.getAttribute('data-mm-ready'),mc:document.documentElement.getAttribute('data-mc-ready'),land:[...document.querySelectorAll('#mm-map path.c')].filter(x=>x.getAttribute('fill')!=='#1a1c22').length,list:document.querySelectorAll('#mm-list tbody tr').length,first:(document.querySelector('#mm-list tbody tr,#mc-list tbody tr:nth-child(2)')||{}).innerText,days:(document.getElementById('mc-days')||{}).innerText,px:(document.getElementById('jhpx-btn')||{}).className,wide:document.documentElement.scrollWidth-document.documentElement.clientWidth,broken:(document.querySelector('.wrap').innerText.match(/undefined|NaN|Infinity|\\[object/g)||[]).length})"
    for phone in (False, True):
        c = ctx_(390 if phone else 1440, 844 if phone else 900, phone); pg = c.new_page(); pg.on('pageerror', lambda e: errs.append(str(e)[:200]))
        for u, k in [('macro-maps.html#' + m, 'data-mm-ready') for m in (['inflation', 'rate', 'gdp', 'jobless', 'yield10', 'slope', 'real', 'debt', 'deficit', 'current', 'size', 'percapita', 'people', 'mood'] if not phone else ['inflation'])] + [('market-calendar.html#' + m, 'data-mc-ready') for m in ('economy', 'earnings', 'dividends', 'listings', 'splits')] + [('compare-graphs.html#r-nvda', 'data-cg-ready')]:
            pg.goto('about:blank'); pg.goto('https://justhodl.ai/' + u, wait_until='domcontentloaded'); w = ready(pg, k); pg.wait_for_timeout(600); print('phone' if phone else 'desk', u, w, pg.evaluate(say)[:600])
            if u.split('#')[1] in ('inflation', 'rate', 'economy', 'earnings', 'r-nvda'): pg.screenshot(path=str(OUT / (('P-' if phone else 'L-') + u.split('#')[1] + '.png')))
        if not phone:
            pg.goto('https://justhodl.ai/market-calendar.html#economy', wait_until='domcontentloaded'); ready(pg, 'data-mc-ready'); pg.click('#mc-next'); pg.wait_for_timeout(1500); print('next week', pg.evaluate(say)[:500]); pg.screenshot(path=str(OUT / 'L-next.png'))
            pg.goto('https://justhodl.ai/chart.html?s=AAPL', wait_until='domcontentloaded')
            for i in range(40):
                pg.wait_for_timeout(500)
                if pg.evaluate("!!window.JHChartTools"): break
            pg.evaluate("JHChartTools.open('maps')"); pg.wait_for_timeout(5000); pg.screenshot(path=str(OUT / 'L-chart-maps.png')); pg.evaluate("JHChartTools.open('calendar')"); pg.wait_for_timeout(4000); pg.screenshot(path=str(OUT / 'L-chart-cal.png'))
    print('errors', errs[:8]); b.close()
