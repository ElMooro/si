#!/usr/bin/env python3
"""ops 19925 - read only: the options page's trades of the day, the holders page's wording and the rebuilt on-chain page, live at desktop and phone width. Khalid, 2026-12-31 22:52 UTC:
"Add all the popular crypto tools and all the crypto data from all the top crypto paltforms that my system dont have"."""
from pathlib import Path
import json
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))
sys.path.insert(0, str(ROOT / "aws/ops/checks"))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402

PAGES = [("crypto-options", "#x-tape tr", "#s-tape"), ("crypto-holders", ".jc-read", ".jc-read"), ("onchain", ".wrap .dial", ".wrap"), ("crypto-exchanges", "#x-read li:nth-child(4)", "#x-read")]

with report("ops_19925_crypto_options_onchain_look") as r:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright"], check=True)
    subprocess.run([sys.executable, "-m", "playwright", "install", "--with-deps", "chromium"], check=True, stdout=subprocess.DEVNULL)
    from playwright.sync_api import sync_playwright
    bad = 0
    with sync_playwright() as p:
        b = p.chromium.launch()
        for w in (1440, 390):
            for name, want, show in PAGES:
                ctx = b.new_context(viewport={"width": w, "height": 900})
                ctx.add_cookies([DOOR.cookie()])
                ctx.route("**/*", DOOR.as_the_app())
                pg = ctx.new_page()
                err = []
                pg.on("pageerror", lambda e: err.append(str(e)[:150]))
                try:
                    pg.goto("https://justhodl.ai/%s.html" % name, wait_until="domcontentloaded", timeout=45000)
                    pg.wait_for_selector(want, timeout=30000)
                    pg.wait_for_timeout(3500)
                    wide = pg.evaluate("document.documentElement.scrollWidth-innerWidth")
                    text = pg.evaluate("s=>document.querySelector(s).innerText", show)
                    ok = not err and wide <= 0 and not any(x in text for x in ("NaN", "undefined", "Loading"))
                    r.log("%s %s %d wide %d rows %d err %s :: %s" % ("OK" if ok else "FAIL", name, w, wide, pg.evaluate("s=>document.querySelectorAll(s).length", want), err, json.dumps(text[:1500 if w == 1440 else 120], ensure_ascii=False)))
                except Exception as e:  # noqa: BLE001
                    ok = False
                    r.log("FAIL %s %d %s %s" % (name, w, str(e)[:200], err))
                bad += not ok
                ctx.close()
        b.close()
    assert not bad
