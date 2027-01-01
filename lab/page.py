import sys, json, time, os
from pathlib import Path
OUT = Path(sys.argv[1]); OUT.mkdir(parents=True, exist_ok=True)
sys.path[:0] = ['aws/ops/checks', 'aws/shared']
import door_browser as DOOR
from playwright.sync_api import sync_playwright
J = open('lab/job').read(); LOCAL = 'page' in J; MINE = {f.name: f for f in Path('lab/files').iterdir()} if LOCAL else {}
SAY = "JSON.stringify({r:['ready','drawn','bad'].map(k=>document.documentElement.getAttribute('data-lz-'+k)),cards:[...document.querySelectorAll('.lz')].map(a=>a.innerText.replace(/\\s+/g,' ')),wide:document.documentElement.scrollWidth-document.documentElement.clientWidth,tall:document.documentElement.scrollHeight,last:Math.round(document.querySelector('.lz:last-child').getBoundingClientRect().bottom),win:innerHeight,cut:[...document.querySelectorAll('.lz small')].filter(s=>s.scrollWidth>s.clientWidth+1).map(s=>s.textContent),floats:[...document.querySelectorAll('body>*')].filter(e=>getComputedStyle(e).position==='fixed'&&e.offsetHeight&&e.offsetWidth).map(e=>(e.id||e.className)+' '+e.offsetWidth+'x'+e.offsetHeight)})"
with sync_playwright() as p:
    b = p.chromium.launch(channel='chrome', headless=True); errs = []
    def ctx_(w, h, phone=False):
        c = b.new_context(viewport={'width': w, 'height': h}, is_mobile=phone, has_touch=phone, device_scale_factor=2 if phone else 1, timezone_id='America/Chicago'); c.add_cookies([DOOR.cookie()]); c.route('**/*', DOOR.as_the_app())
        for n, f in MINE.items():
            t = f.read_text()
            if n.endswith('html'): t = t.replace('<head>', '<head><script src="/_door/shim.js"></script>', 1)
            c.route('**/' + n + '*', (lambda t, n: lambda r: r.fulfill(body=t, content_type='text/html' if n.endswith('html') else 'application/javascript'))(t, n))
        return c
    def ready(pg, n=25):
        t = time.time()
        while time.time() - t < n:
            try:
                if pg.evaluate("document.documentElement.getAttribute('data-lz-ready')") == 'true': return round(time.time() - t, 1)
            except Exception: pass
            pg.wait_for_timeout(150)
        return 'not ready'
    for name, w, h, ph in (('desk', 1440, 900, 0), ('laptop', 1060, 640, 0), ('wide', 1920, 1040, 0), ('phone', 390, 844, 1)):
        c = ctx_(w, h, bool(ph)); pg = c.new_page(); pg.on('pageerror', lambda e: errs.append(str(e)[:200])); reads = []
        pg.on('response', lambda r: reads.append([r.url.split('justhodl.ai')[-1][:60], r.status, int(r.headers.get('content-length') or 0)]) if '/data/' in r.url else None)
        pg.goto('https://justhodl.ai/launcher.html', wait_until='domcontentloaded'); t = ready(pg); pg.wait_for_timeout(1500); print(name, t, pg.evaluate(SAY)); print(reads)
        pg.screenshot(path=str(OUT / (name + '.png')), full_page=bool(ph))
        if name == 'desk':
            pg.evaluate("document.getElementById('lz-map').focus()"); pg.keyboard.press('ArrowRight'); pg.keyboard.press('ArrowDown'); pg.wait_for_timeout(500); print('keys', pg.evaluate("document.activeElement.id")); pg.screenshot(path=str(OUT / 'focus.png'))
            pg.evaluate("document.querySelectorAll('.lz:after');const s=document.createElement('style');s.textContent='.lz canvas{opacity:1!important;filter:none!important}.lz:after,.lz-i,.lz b,.lz small,.lz time{display:none!important}';document.head.appendChild(s)"); pg.wait_for_timeout(500); pg.screenshot(path=str(OUT / 'bare.png'))
            pg.keyboard.press('Enter'); pg.wait_for_timeout(2500); print('enter opens', pg.url)
            if 'targets' in J:
                # every card is pressed in a tab of its own, all at once
                T = []
                for i in range(12):
                    q = c.new_page(); q.goto('https://justhodl.ai/launcher.html', wait_until='commit'); q.wait_for_selector('.lz:nth-child(%d)' % (i + 1)); a = q.locator('.lz').nth(i); n = a.get_attribute('id'); a.click(no_wait_after=True); T.append((n, q))
                pg.wait_for_timeout(9000)
                for n, q in T: q.bring_to_front(); q.wait_for_timeout(700); print(n, q.url, '|', q.title()[:80]); q.screenshot(path=str(OUT / ('T-' + n + '.jpg')), type='jpeg', quality=60); q.close()
            if 'home' in J:
                for n, u in (('home', '/'), ('go', '/bb-go.html')): pg.goto('https://justhodl.ai' + u, wait_until='domcontentloaded'); pg.wait_for_timeout(9000); pg.screenshot(path=str(OUT / ('now-' + n + '.png')))
        c.close()
    print('errors', errs[:8]); b.close()
