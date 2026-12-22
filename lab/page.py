import http.server, threading, os, functools, time, json
from playwright.sync_api import sync_playwright
os.chdir(os.path.join(os.path.dirname(__file__), '..'))
log = open('lab/out/log.txt', 'w')
class H(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        p = self.path.split('?')[0]
        if p.startswith('/data/portfolio-engine'):
            f = 'lab/data/' + p[1:].replace('/', '__')
            if os.path.exists(f):
                b = open(f, 'rb').read(); self.send_response(200); self.send_header('Content-Type', 'application/json'); self.send_header('Content-Length', str(len(b))); self.end_headers(); self.wfile.write(b); return
        super().do_GET()
srv = http.server.ThreadingHTTPServer(('127.0.0.1', 8080), H); threading.Thread(target=srv.serve_forever, daemon=True).start()
def say(*a): print(*a, file=log, flush=True); print(*a)
with sync_playwright() as p:
    b = p.chromium.launch()
    for name, vp, mob in (('desk', {'width': 1440, 'height': 1000}, False), ('phone', {'width': 390, 'height': 844}, True)):
        c = b.new_context(viewport=vp, device_scale_factor=1 if not mob else 1.5, is_mobile=mob, has_touch=mob); g = c.new_page(); errs = []
        g.on('pageerror', lambda e: errs.append('ERR ' + str(e)[:300])); g.on('console', lambda m: errs.append('CON ' + m.text[:200]) if m.type == 'error' else None)
        t = time.time(); g.goto('http://127.0.0.1:8080/portfolio-engine.html')
        for _ in range(60):
            if g.evaluate("document.body.getAttribute('data-po-test')"): break
            g.wait_for_timeout(250)
        say(name, 'ready', g.evaluate("[document.body.getAttribute('data-po-ready'),document.body.getAttribute('data-po-test')]"), round(time.time() - t, 1), 's')
        g.wait_for_timeout(900)
        say(name, 'wide', g.evaluate("[document.documentElement.scrollWidth, innerWidth]"))
        say(name, 'tiles', g.inner_text('#po-tiles').replace('\n', ' | ')[:700]); say(name, 'say', g.inner_text('#po-say')); say(name, 'ideas', g.inner_text('#po-ideas').replace('\n', ' | ')[:900])
        H0 = g.evaluate("document.documentElement.scrollHeight"); say(name, 'height', H0)
        step = 2000 if not mob else 1700
        g.set_viewport_size({'width': vp['width'], 'height': step})
        for i in range(0, min(14, H0 // step + 1)):
            g.evaluate("window.scrollTo(0,%d)" % (i * step)); g.wait_for_timeout(120); g.screenshot(path='lab/out/%s_%02d.jpg' % (name, i), type='jpeg', quality=62)
        g.evaluate("window.scrollTo(0,0)")
        g.click("button[data-goal=aggressive]"); g.click("button[data-from=sug]"); g.wait_for_timeout(700); say(name, 'aggr', g.inner_text('#po-tiles').replace('\n', ' | ')[:300])
        t = time.time(); g.click('#po-opt'); g.wait_for_timeout(300)
        for _ in range(80):
            if not g.evaluate("document.getElementById('po-opt').disabled"): break
            g.wait_for_timeout(100)
        say(name, 'opt', g.inner_text('#po-msg'), round(time.time() - t, 1), g.inner_text('#po-total'))
        g.fill('#po-name', 'Test mix'); g.click('#po-save'); say(name, 'save', g.inner_text('#po-msg'), g.evaluate("localStorage.getItem('jh-portfolio-mix')")[:200])
        g.click("button[data-idea='0']") if g.query_selector("button[data-idea='0']") else None; g.wait_for_timeout(700); say(name, 'idea', g.inner_text('#po-msg'))
        for v in ('yoy', 'years'): g.click("button[data-view=%s]" % v); g.wait_for_timeout(200); g.locator('#s-test').screenshot(path='lab/out/%s_%s.jpg' % (name, v), type='jpeg', quality=60)
        g.evaluate("document.querySelector('#s-scen details').open=true"); g.click('#po-custgo'); g.wait_for_timeout(500); g.locator('#po-scen').screenshot(path='lab/out/%s_custom.jpg' % name, type='jpeg', quality=62)
        say(name, 'errors', json.dumps(errs[:12]))
        c.close()
    b.close()
