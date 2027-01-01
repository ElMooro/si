import sys, json
from pathlib import Path
OUT = Path(sys.argv[1]); sys.path.insert(0, 'aws/ops/checks')
import door_browser as DOOR
from playwright.sync_api import sync_playwright
SITE = {'/whats-hot.html': 'whats-hot.html', '/jh-whats-hot.js': 'jh-whats-hot.js', '/': 'index.html', '/index.html': 'index.html'}
LIVE = Path('lab/live').exists()
def mine(c):
    def one(route):
        u = route.request.url.split('?')[0].split('#')[0].replace('https://justhodl.ai', ''); f = SITE[u]; b = open('lab/site/' + f, encoding='utf-8').read()
        if f.endswith('html'): b = b.replace('<head>', '<head><script src="/_door/shim.js"></script>', 1)
        route.fulfill(body=b, content_type='text/html; charset=utf-8' if f.endswith('html') else 'application/javascript; charset=utf-8')
    for m in SITE: c.route('https://justhodl.ai' + m, one); c.route('https://justhodl.ai' + m + '?*', one)
with sync_playwright() as p:
    b = p.chromium.launch(channel='chrome', headless=True); errs = []
    def ctx(w, h, phone=False):
        c = b.new_context(viewport={'width': w, 'height': h}, is_mobile=phone, has_touch=phone, device_scale_factor=2 if phone else 1, color_scheme='dark'); c.add_cookies([DOOR.cookie()]); c.route('**/*', DOOR.as_the_app())
        if not LIVE: mine(c)
        return c
    def ready(pg, js, n=25):
        for i in range(n * 4):
            try:
                if pg.evaluate(js): return i / 4
            except Exception: pass
            pg.wait_for_timeout(250)
        return 'not ready'
    for tag, w, h, ph in (('d', 1600, 900, False), ('m', 390, 844, True)):
        c = ctx(w, h, ph); pg = c.new_page(); pg.on('pageerror', lambda e: errs.append(str(e)[:200]))
        pg.goto('https://justhodl.ai/whats-hot.html', wait_until='domcontentloaded'); print(tag, 'page', ready(pg, "document.body.dataset.whLine==='1'")); pg.wait_for_timeout(1500)
        pg.screenshot(path=str(OUT / (tag + '-page.png')), full_page=True); pg.screenshot(path=str(OUT / (tag + '-top.png')))
        for s in ('s-money', 's-talk'):
            pg.evaluate("i => document.getElementById(i).scrollIntoView()", s); pg.wait_for_timeout(400); pg.screenshot(path=str(OUT / f'{tag}-{s}.png'))
        pg.click('#wh-span [data-v="m"]'); pg.click('#wh-by [data-v="funds"]'); pg.click('#wh-tk [data-v="jump"]'); pg.wait_for_timeout(300); pg.screenshot(path=str(OUT / (tag + '-pressed.png')), full_page=True)
        print('wide', pg.evaluate("[document.documentElement.scrollWidth, innerWidth]"), pg.evaluate("(document.body.innerText.match(/undefined|NaN|null|\\[object/g)||[]).length"))
        if not ph:
            pg = c.new_page(); pg.on('pageerror', lambda e: errs.append('home ' + str(e)[:200])); pg.goto('https://justhodl.ai/', wait_until='domcontentloaded'); print('home', ready(pg, "document.getElementById('hd-hot')&&document.getElementById('hd-hot').dataset.whReady==='1'")); pg.wait_for_timeout(6000); pg.screenshot(path=str(OUT / 'home.png'))
            pg.evaluate("window.JHBBGO&&0"); print('icon', pg.evaluate("fetch('/jh-tool-cats.js',{cache:'no-store'}).then(r=>r.text()).then(t=>t.includes('t-hot'))"), 'go', pg.evaluate("fetch('/jh-chart-bbgo.js',{cache:'no-store'}).then(r=>r.text()).then(t=>t.includes('HOTSAY'))"))
            print(pg.evaluate("(()=>{const r=document.getElementById('hd-hot').getBoundingClientRect();return [r.top,r.bottom,innerHeight]})()"))
    print('errors', errs[:8]); b.close()
