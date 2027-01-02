#!/usr/bin/env python3
"""ops 18909 - ai-progress.html#code scrolled down: the menu button no longer covers the J of JustHodl (his photo, Dec 28).  Reads only; no key and no computer's name is printed."""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "ops" / "checks")]
NAME, BASE = "ops_18909_menu_button_beside_the_name", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"


def main():
    from ops_report import report
    import boto3
    import gzip
    import door_browser as D
    spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
    A = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(A)
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1200])
            if not ok:
                fails.append(t)
        b = boto3.client("s3", region_name="us-east-1").get_object(Bucket="justhodl-dashboard-live", Key="data/code-ai.json")["Body"].read()
        d = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        desk = d.get("desk") or {}
        check(desk and not (set(desk) - {"day", "open", "on", "computers", "speed", "asof", "got", "all"}) and not isinstance(desk.get("computers"), list), "the page's file counts computers and names none: %s" % sorted(desk))
        r.log("desk %s; web rules %d; to read %d; news %d" % (json.dumps(desk), len(d.get("web") or []), len(d.get("reading") or []), len(d.get("news") or [])))
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)
            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                ctx.add_cookies([D.cookie()])
                ctx.route("**/*", D.as_the_app())
                page, errs = ctx.new_page(), []
                page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                page.goto("%s/ai-progress.html?n=%d#code" % (BASE, time.time()), wait_until="domcontentloaded", timeout=90000)
                for _ in range(45):
                    try:
                        if page.evaluate("() => document.documentElement.getAttribute('data-cd-ready')") == "1":
                            break
                    except Exception as ex:  # noqa: BLE001  the page moved while we asked
                        r.log(str(ex)[:120])
                    page.wait_for_timeout(1000)
                page.wait_for_timeout(2500)
                s = page.evaluate("() => { const t = i => ((document.getElementById(i) || {}).innerText || '').slice(0, 1100); return {ready: document.documentElement.getAttribute('data-cd-ready'), home: t('c-home'), read: t('c-read'), wide: document.documentElement.scrollWidth - innerWidth, bad: (document.getElementById('ap-cd').innerText.match(/undefined|NaN|\\[object/g) || []).length}; }")
                check(s["ready"] == "1" and s["wide"] <= 0 and not s["bad"] and not errs, "%s: whole, no sideways scroll, no script error %s" % (label, errs))
                check("ractice" in s["home"], "%s, practice at home: %s" % (label, s["home"]))
                r.log("%s, web: %s" % (label, s["read"]))
                page.evaluate("() => scrollTo(0, 700)")
                page.wait_for_timeout(700)
                z = page.evaluate("() => { const b = document.getElementById('sb_btn').getBoundingClientRect(), n = document.querySelector('header .brand').getBoundingClientRect(); return [b.right, n.left, n.top, b.bottom]; }")
                check(label == "phone" or z[1] >= z[0], "%s: the name starts after the button %s" % (label, z))
                shots[label] = page.screenshot(type="jpeg", quality=55, clip={"x": 0, "y": 0, "width": min(vp["width"], 1000), "height": 420})
                ctx.close()
            browser.close()
        for k, img in shots.items():
            t = base64.b64encode(img).decode()
            r.lines += ["<!-- SHOT %s %d bytes" % (k, len(img))] + [t[i:i + 3000] for i in range(0, len(t), 3000)] + ["SHOT-END -->"]
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
