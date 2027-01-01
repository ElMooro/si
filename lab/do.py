import sys, os, json, time
from pathlib import Path
OUT = Path(sys.argv[1])
if 'wc' in open('lab/job').read():
    sys.path[:0] = ['lab/wc', 'aws/shared']
    import lambda_function as F
    from datetime import datetime, timezone
    (OUT / 's3/data/world-curves/y').mkdir(parents=True, exist_ok=True)
    def put(s3, key, doc, encoded=True, age=600):
        if key.startswith('data/world-curves/y/'): (OUT / 's3' / key).write_text(json.dumps(doc, separators=(',', ':')))
        import gzip; return len(gzip.compress(json.dumps(doc).encode(), 1))
    F.put_json = put
    try: print(json.dumps(F.run({}, datetime.now(timezone.utc)), default=str)[:9000])
    except Exception as e:
        import traceback; traceback.print_exc(limit=-3)
sys.path.insert(0, 'aws/ops/checks')
import door_browser as DOOR
from playwright.sync_api import sync_playwright
Q = ["apple","AAPL","gold","unemployment","10 year yield","bitcoin","nasdaq","euro","germany 10 year","cpi","S&P 500","vix","fed balance sheet","TLT","crude oil","china m2","CCC","dollar index","japan","copper"]
with sync_playwright() as p:
    b = p.chromium.launch(channel='chrome', headless=True)
    ctx = b.new_context(); ctx.add_cookies([DOOR.cookie()]); ctx.route('**/*', DOOR.as_the_app())
    pg = ctx.new_page(); pg.goto('https://justhodl.ai/chart.html?s=SPY', wait_until='domcontentloaded')
    for i in range(40):
        try:
            if pg.evaluate('() => !!window.JHSearchLib'): break
        except Exception: pass
        time.sleep(1)
    time.sleep(5); o = {}
    try: o['cats'] = pg.evaluate('() => JHSearchLib.CATS')
    except Exception as e: print('cats', str(e)[:300])
    for q in Q:
        try: o[q] = pg.evaluate("(q) => Promise.race([JHSearchLib.search(q, {limit: 12}).then(r => r.rows), new Promise(r => setTimeout(() => r('slow'), 9000))])", q)
        except Exception as e: o[q] = str(e)[:200]; print(q, str(e)[:200])
    json.dump(o, open(OUT / 'search.json', 'w'))
    b.close()
