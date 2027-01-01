import sys, os, json, time
from pathlib import Path
sys.path.insert(0, 'aws/ops/checks')
import door_browser as DOOR
from playwright.sync_api import sync_playwright
OUT = Path(sys.argv[1])
Q = ["apple","AAPL","gold","unemployment","10 year yield","bitcoin","nasdaq","euro","germany 10 year","cpi","S&P 500","vix","fed balance sheet","TLT","crude oil","china m2","CCC","dollar index","japan","copper"]
with sync_playwright() as p:
    b = p.chromium.launch(channel='chrome', headless=True)
    ctx = b.new_context(); ctx.add_cookies([DOOR.cookie()]); ctx.route('**/*', DOOR.as_the_app())
    pg = ctx.new_page(); pg.goto('https://justhodl.ai/chart.html?s=SPY', wait_until='domcontentloaded'); time.sleep(6)
    for i in range(40):
        try:
            if pg.evaluate('() => !!window.JHSearchLib'): break
        except Exception: pass
        time.sleep(1)
    print('ready', i, pg.url)
    r = pg.evaluate("""async (qs) => { const o = {cats: JHSearchLib.CATS}; for (const q of qs) { try { o[q] = (await JHSearchLib.search(q, {limit: 12})).rows; } catch (e) { o[q] = String(e); } } o.pop = {}; for (const c of o.cats) { try { o.pop[c[0]] = (await JHSearchLib.popular(c[0], 12)).map(x => [x.id, x.sym, x.name]); } catch (e) {} } return o; }""", Q)
    json.dump(r, open(OUT / 'search.json', 'w'))
    b.close()
