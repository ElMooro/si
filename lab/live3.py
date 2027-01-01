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
    for i in range(90):
        try: f = L.get_function(FunctionName='justhodl-screen-pack'); break
        except Exception as e: time.sleep(12)
    time.sleep(20); print('engine in place', i); r = L.invoke(FunctionName='justhodl-screen-pack', Payload=b'{}'); print(r.get('FunctionError'), r['Payload'].read()[:900])
while time.time() - t0 < 1500:
    try: ok = "id: 'inds'" in text('jh-chart-tools.js') and 'JHNewsFlow' in text('jh-news-flow.js') and 'JHFundScreener' in text('jh-fund-screener.js')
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
                if pg.evaluate("(document.documentElement.getAttribute('%s')||'no')!=='no'" % k): return i / 4
            except Exception: pass
            pg.wait_for_timeout(250)
        return 'not ready'
    say = "JSON.stringify({r:['mm','mc','fs','is','nf'].map(k=>document.documentElement.getAttribute('data-'+k+'-ready')),say:(document.getElementById('is-say')||document.getElementById('nf-say')||document.getElementById('fs-count')||{}).textContent,note:(document.getElementById('is-after')||document.getElementById('nf-note')||{}).textContent,rows:document.querySelectorAll('table tbody tr,.it').length,first:((document.querySelector('tbody tr')||document.querySelector('.it')||{}).innerText||'').slice(0,90),px:(document.getElementById('jhpx-btn')||{}).className,row:(document.querySelector('.jh-tool-row')||{}).innerText,wide:document.documentElement.scrollWidth-document.documentElement.clientWidth,broken:(document.querySelector('.wrap').innerText.match(/undefined|NaN|Infinity|\\[object/g)||[]).length})"
    K = {'fund-screener': 'data-fs-ready', 'indicator-screener': 'data-is-ready', 'news-flow': 'data-nf-ready', 'market-calendar': 'data-mc-ready', 'macro-maps': 'data-mm-ready'}
    for phone in (False, True):
        c = ctx_(390 if phone else 1440, 844 if phone else 900, phone); pg = c.new_page(); pg.on('pageerror', lambda e: errs.append(str(e)[:200]))
        L_ = ['fund-screener.html#all', 'fund-screener.html#income', 'fund-screener.html#money-in', 'indicator-screener.html#golden', 'indicator-screener.html#squeeze', 'news-flow.html?s=AAPL#chart', 'news-flow.html?s=BTCUSDT#chart', 'news-flow.html#watchlist', 'news-flow.html#market', 'market-calendar.html#economy', 'market-calendar.html#earnings', 'macro-maps.html#rate', 'macro-maps.html#jobless', 'macro-maps.html#yield10', 'market-calendar.html#dividends']
        for u in (L_ if not phone else L_[1:2] + L_[3:4] + L_[5:6] + L_[9:10] + L_[-1:]):
            pg.goto('about:blank'); pg.goto('https://justhodl.ai/' + u, wait_until='domcontentloaded'); w = ready(pg, K[u.split('.')[0]]); pg.wait_for_timeout(2500); print('phone' if phone else 'desk', u, w, pg.evaluate(say)[:900]); pg.screenshot(path=str(OUT / (('P-' if phone else 'L-') + u.replace('.html', '').replace('#', '-').replace('?', '-').replace('=', '-') + '.png')))
        if not phone:
            pg.goto('https://justhodl.ai/indicator-screener.html#dip', wait_until='domcontentloaded'); ready(pg, 'data-is-ready'); pg.select_option('#is-set', 'all'); pg.wait_for_timeout(7000); print('all names', pg.evaluate(say)[:500])
            pg.goto('https://justhodl.ai/chart.html?s=AAPL', wait_until='domcontentloaded')
            for i in range(40):
                pg.wait_for_timeout(500)
                if pg.evaluate("!!window.JHChartTools"): break
            for t in ('maps', 'calendar', 'funds', 'inds', 'news'):
                pg.evaluate("JHChartTools.open('%s')" % t); pg.wait_for_timeout(6000); pg.screenshot(path=str(OUT / ('L-chart-%s.png' % t))); print('beside', t, pg.evaluate("document.querySelector('#jt-panel iframe').contentDocument.body.innerText.replace(/\\s+/g,' ').slice(0,160)"))
    print('errors', errs[:8]); b.close()
