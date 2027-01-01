import sys, os, json, time
from pathlib import Path
sys.path.insert(0, 'aws/ops/checks')
import door_browser as DOOR
from playwright.sync_api import sync_playwright
OUT = Path(sys.argv[1]); plan = json.load(open('lab/look.json'))
with sync_playwright() as p:
    b = p.chromium.launch(channel='chrome', headless=True)
    for v, size in (('d', (1440, 900)), ('p', (390, 844))):
        ctx = b.new_context(viewport=dict(width=size[0], height=size[1]), is_mobile=v == 'p', has_touch=v == 'p')
        ctx.add_cookies([DOOR.cookie()]); ctx.route('**/*', DOOR.as_the_app())
        for name, url in plan[v]:
            pg = ctx.new_page(); bad = []
            pg.on('pageerror', lambda e: bad.append(str(e)[:120]))
            try:
                pg.goto('https://justhodl.ai/' + url, wait_until='domcontentloaded', timeout=60000); time.sleep(plan.get('wait', 9))
                pg.screenshot(path=str(OUT / f'{name}-{v}.png'))
                print(v, name, 'ok', pg.title()[:80], bad[:3])
            except Exception as e: print(v, name, 'ERR', str(e)[:160])
            pg.close()
        ctx.close()
    b.close()
