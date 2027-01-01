"""Ticker views page 1.2.1 check (no engine run): Start of day's book section set ready only after its rows are drawn; desktop read it too
early in ops 15175. Was: Ticker views 1.1.0 (justhodl-ticker-views): run once (adds comparable companies from the SEC ratios bank), read back, then the symbol
page's "Every engine" and "Peers" tabs and Start of day's book section on desktop and phone through the site door as the app.
dossier.html is a folded page (it forwards to symbol.html), which is why 1.0.0's check never found its sections."""
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402

FN = "justhodl-ticker-views"
SINCE = datetime(2027, 1, 1, 18, 29, tzinfo=timezone.utc)
BASE = "https://justhodl.ai"
TAB = ("() => { const b = document.body.getAttribute('data-tv-ready'); if (b === 'error') return JSON.stringify({error: (document.getElementById('tv-one') || {}).textContent});"
       " if (!document.querySelector('#sp-tabs [data-t=views]')) return JSON.stringify({wait: 'no tab yet'}); if (b !== '1') return null;"
       " const o = document.getElementById('tv-one'); return JSON.stringify({t: document.body.getAttribute('data-tv-ticker'), rows: o.querySelectorAll('tr[data-tv-k]').length,"
       " m: o.querySelectorAll('tr[data-tv-m]').length, peers: o.querySelectorAll('tr[data-tv-peer]').length, head: (o.querySelector('p') || {}).textContent,"
       " nan: /NaN|undefined/.test(o.innerText), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")
BOOK = ("() => { const h = document.getElementById('tv-book'); if (!h) return JSON.stringify({wait: 'no section yet'}); const b = document.body.getAttribute('data-tv-ready');"
        " if (b === 'error') return JSON.stringify({error: h.textContent}); if (b !== '1') return null;"
        " return JSON.stringify({rows: h.querySelectorAll('tr[data-tv-b]').length, text: h.innerText.slice(0, 160), nan: /NaN|undefined/.test(h.innerText),"
        " wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}); }")
MIX = json.dumps({"name": "check", "books": {"check": [["SPY", 40], ["NVDA", 20], ["MSFT", 20], ["GLD", 20]]}})

with report("ops_15177_ticker_views_book_proof") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=320, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    time.sleep(60)           # the site build of the 1.2.1 script is done by the time this runs (the lane runs one script at a time)
    fails = []
    _s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
    p8040 = importlib.util.module_from_spec(_s)
    _src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
    exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
    safe_eval = p8040.safe_eval
    sp = p8040.ensure_playwright(r.log)

    def look(page, url, js, name, tries=16):
        got = None
        for attempt in range(tries):
            page.goto("%s%s%snocache=%d" % (BASE, url, "&" if "?" in url else "?", time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(50):
                got = safe_eval(page, js)
                if got and '"wait"' not in got:
                    break
                page.wait_for_timeout(400)
            if got and '"wait"' not in got and '"error"' not in got:
                return json.loads(got)
            r.log("%s: not there yet (%s, %s)" % (name, page.title()[:60], (got or "")[:160]))
            time.sleep(30)
        return json.loads(got) if got and '"wait"' not in got else {}

    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for dev, kw in (("desktop", {"viewport": {"width": 1440, "height": 1000}}), ("phone", {"viewport": {"width": 390, "height": 844}, "is_mobile": True, "has_touch": True, "device_scale_factor": 2})):
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            ctx.add_init_script("try{localStorage.setItem('jh-portfolio-mix', %s)}catch(e){}" % json.dumps(MIX))
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            v = look(page, "/start-of-day.html#s-book-views", BOOK, dev + " book", tries=12)
            r.log("%s book %s" % (dev, json.dumps(v)[:400]))
            good = v.get("rows", 0) >= 4 and not v.get("nan")
            (r.ok if good else r.fail)("%s: Start of day, every engine on each of 4 holdings: %s rows" % (dev, v.get("rows")))
            if not good:
                fails.append(dev + " book")
            if (v.get("wide") or 0) > 4:
                r.warn("%s: Start of day %s px wider than the screen" % (dev, v.get("wide")))
            if errs:
                r.warn("%s page errors %s" % (dev, errs[:3]))
            ctx.close()
        br.close()
    if fails:
        r.fail("; ".join(fails))
        sys.exit(1)
    r.ok("the book on Start of day live")
