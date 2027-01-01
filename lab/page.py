import sys, json, time, mimetypes
from pathlib import Path
OUT = Path(sys.argv[1]); OUT.mkdir(parents=True, exist_ok=True)
sys.path.insert(0, 'aws/ops/checks')
import door_browser as DOOR
from playwright.sync_api import sync_playwright
Q = ["apple","AAPL","gold","unemployment","10 year yield","bitcoin","nasdaq","euro","germany 10 year","cpi","S&P 500","vix","fed balance sheet","TLT","crude oil","china m2","CCC","dollar index","japan","copper"]
MINE = ['compare-graphs.html','jh-compare-core.js','jh-compare-graphs.js','jh-chart-tools.js','jh-chart-bbgo.js']
def mine(ctx):
    def one(route):
        n = route.request.url.split('?')[0].split('#')[0].rsplit('/',1)[1]
        route.fulfill(path='lab/'+n, content_type='text/html' if n.endswith('html') else 'application/javascript')
    for m in MINE: ctx.route('**/'+m+'*', one)
with sync_playwright() as p:
    b = p.chromium.launch(channel='chrome', headless=True); errs = []
    def ctx_(w, h, phone=False):
        c = b.new_context(viewport={'width': w, 'height': h}, is_mobile=phone, has_touch=phone, device_scale_factor=2 if phone else 1); c.add_cookies([DOOR.cookie()]); c.route('**/*', DOOR.as_the_app()); mine(c); return c
    ctx = ctx_(1440, 900); pg = ctx.new_page(); pg.on('pageerror', lambda e: errs.append(str(e)[:200]))
    def ready(pg, n=25):
        for i in range(n * 4):
            try:
                if pg.evaluate("document.documentElement.getAttribute('data-cg-ready')") == 'true': return i / 4
            except Exception: pass
            pg.wait_for_timeout(250)
        return 'not ready'
    o = {}; t = time.time()
    pg.goto('https://justhodl.ai/compare-graphs.html', wait_until='domcontentloaded'); print('start', ready(pg)); pg.wait_for_timeout(1500); pg.screenshot(path=str(OUT/'p0.png'))
    for q in Q:
        try: o[q] = pg.evaluate("(q) => Promise.race([JHSearchLib.search(q, {limit: 12}).then(r => r.rows), new Promise(r => setTimeout(() => r('slow'), 7000))])", q)
        except Exception as e: o[q] = str(e)[:200]
        if isinstance(o[q], list): o[q] = [dict(r, cg=pg.evaluate('(i) => JHCompareGraphs.idOf(i)', r['id'])) for r in o[q]]
    json.dump(o, open(OUT/'search.json','w'))
    # the first answer of each search is opened: does it draw?
    res = {}
    for q in Q:
        r = o[q][0] if isinstance(o[q], list) and o[q] else None
        if not r: continue
        pg2 = ctx.new_page(); pg2.goto('https://justhodl.ai/compare-graphs.html?panel=1&add=' + __import__('urllib.parse').parse.quote(r['id'], safe=''), wait_until='domcontentloaded'); w = ready(pg2, 15)
        res[q] = [r['id'], r['cg'], w, pg2.evaluate("[...document.querySelectorAll('#cg-chips > *')].map(x => x.innerText.replace(/\\s+/g,' ')).join(' | ')"), pg2.evaluate("(document.getElementById('cg-note')||{}).innerText||''")[:160]]; print(res[q]); pg2.close()
        if time.time() - t > 120: break
    json.dump(res, open(OUT/'opened.json','w'))
    for i in ['DE10Y','JP10Y','GB10Y','FR10Y','BTC.D','TOPIX','FRED:DGS10','US10Y']:
        try: print(i, pg.evaluate("(i) => fetch('https://justhodl-data-proxy.raafouis.workers.dev/series?id=' + encodeURIComponent(i)).then(r => r.json()).then(d => [d.unit, d.freq, (d.obs||[]).length, (d.obs||[])[0], (d.obs||[]).slice(-1)[0], d.provider_name])", i))
        except Exception as e: print(i, str(e)[:120])
    for h in ['r-fed','r-tech','r-then','r-assets','r-ccc','r-sales','r-nvda','r-gold','r-yields','r-btc','r-jobs','r-bulls']:
        pg.goto('about:blank'); pg.goto('https://justhodl.ai/compare-graphs.html#' + h, wait_until='domcontentloaded'); w = ready(pg, 15); pg.wait_for_timeout(400)
        print(h, w, pg.evaluate("[...document.querySelectorAll('#cg-chips > *')].map(x => x.innerText.replace(/\\s+/g,' ')).join(' | ')")); pg.screenshot(path=str(OUT/(h+'.png')))
    pg.goto('https://justhodl.ai/chart.html?s=NVDA', wait_until='domcontentloaded'); pg.wait_for_timeout(9000)
    pg.evaluate("window.JHChartTools && JHChartTools.open('compare')"); pg.wait_for_timeout(6000); pg.screenshot(path=str(OUT/'p1.png'))
    c2 = ctx_(390, 844, True); ph = c2.new_page()
    for n, h in enumerate(['', '#l=stack&y=own&r=5y&g=px:%5EGSPC&g=co:AAPL:revenue:q&g=sr:DGS10']):
        ph.goto('https://justhodl.ai/compare-graphs.html' + h, wait_until='domcontentloaded'); ready(ph, 12); ph.wait_for_timeout(1200); ph.screenshot(path=str(OUT/f'm{n}.png'))
        if n == 0: ph.goto('about:blank')
    print('page errors', errs[:8]); b.close()
