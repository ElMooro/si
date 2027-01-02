#!/usr/bin/env python3
"""ops 7900 - read only, re-runnable: pictures of the heat maps and most used engine pages on justhodl.ai.

Khalid, 2026-12-14: "All heatmaps and almost all pages of engines need major iux design improvements bcs they look
like crap". This run records how each page looks (desktop 1440 wide, and a phone 390 wide for a few), the page's
background colour, the body font, whether anything runs off the side, and any script error. Run before the redesign
(TAG=before) and after it (later ops call run("after")) so the two can be compared.

Pictures are kept in the report (SHOT blocks). Nothing is written, nothing is invoked.
"""
from pathlib import Path
import base64
import importlib.util
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
HEAT = ["universe-heatmap.html", "market-map.html", "heatmap.html", "global-macro.html", "regime-map.html",
        "correlation.html", "cross-asset.html", "signal-orthogonality.html", "global-cycle.html", "crypto/"]
FAVS = ["floor.html", "earnings.html", "hot-money.html", "global-flows.html", "repo.html", "plumbing.html",
        "why.html", "smart-money-footprints.html", "unemployment.html", "industry-cycle.html"]
PHONE = ["heatmap.html", "market-map.html", "floor.html", "earnings.html"]
LOOK = """() => { const cs = getComputedStyle(document.body); const h = getComputedStyle(document.documentElement);
  return { bg: cs.backgroundColor, hbg: h.backgroundColor, font: cs.fontFamily.slice(0, 80), color: cs.color,
    jhds: document.documentElement.classList.contains('jhds'), tables: document.querySelectorAll('table').length,
    canv: document.querySelectorAll('canvas').length, svgs: document.querySelectorAll('svg').length,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    text: (document.body.innerText || '').replace(/\\s+/g, ' ').slice(0, 120) }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def run(tag, name, pages=None, phone=None, wait_for=None, strict=False, extra=None):
    """tag names the pictures; wait_for = (path, marker) the site must serve before pictures are taken;
    strict = fail on script errors / overflow (the after run)."""
    from ops_report import report
    A = load("ops_6846")
    pages = pages or (HEAT + FAVS)
    phone = PHONE if phone is None else phone
    fails, shots = [], {}
    with report(name) as r:
        def check(ok, text, hard=True):
            (r.ok if ok else (r.fail if (hard and strict) else r.warn))(str(text)[:1500])
            if not ok and hard and strict:
                fails.append(text)
            return ok

        r.heading("%s - pictures of the heat maps and most used pages (%s, read only)" % (name, tag))
        if wait_for:
            ok = False
            for _ in range(30):
                try:
                    ok = wait_for[1] in fetch(BASE + "/" + wait_for[0] + "?t=%d" % (time.time() * 1000))
                except Exception as e:  # noqa: BLE001
                    r.log("not yet: %s" % str(e)[:160])
                if ok:
                    break
                time.sleep(20)
            if not check(ok, "the site serves %s with %r" % wait_for):
                sys.exit(1)
        ref_js = fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", ref_js) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def shoot(pg, width, height, dpr, label):
                ctx = browser.new_context(viewport={"width": width, "height": height}, user_agent=UA, device_scale_factor=dpr)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                try:
                    page.goto("%s/%s?nocache=%d" % (BASE, pg, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                except Exception as e:  # noqa: BLE001
                    check(False, "%s %s: did not open: %s" % (pg, label, str(e)[:160]))
                    ctx.close()
                    return
                page.wait_for_timeout(9000)
                x = {}
                for _ in range(6):
                    try:
                        x = page.evaluate(LOOK)
                        break
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(700)
                r.log("%s %s: bg %s / html %s, font %s, text colour %s, design kit %s, %s tables, %s canvases, %s svgs" % (
                    pg, label, x.get("bg"), x.get("hbg"), x.get("font"), x.get("color"), x.get("jhds"), x.get("tables"),
                    x.get("canv"), x.get("svgs")))
                check(x.get("wide", 1) <= 0, "%s %s: nothing off the side (%s px)" % (pg, label, x.get("wide")))
                check(not errs, "%s %s: no script error%s" % (pg, label, (": " + "; ".join(errs[:3])) if errs else ""))
                try:
                    key = "%s-%s-%s" % (tag, label, pg.replace(".html", "").replace("/", "") or "home")
                    shots[key] = page.screenshot(type="jpeg", quality=55, full_page=False)
                    sel = (extra or {}).get("%s %s" % (pg, label))
                    # more pictures: a CSS selector scrolled into view, or "js:<code>" run first (e.g. a click on a view
                    # switch); a list takes one picture per step, saved as key-2, key-3, ...
                    for i, step in enumerate(sel if isinstance(sel, list) else ([sel] if sel else [])):
                        if step.startswith("js:"):
                            page.evaluate(step[3:])
                        else:
                            page.evaluate("s => { const e = document.querySelector(s); if (e) e.scrollIntoView({block: 'start'}); }", step)
                        page.wait_for_timeout(900)
                        if step.startswith("js:"):
                            y = page.evaluate(LOOK)
                            check(y.get("wide", 1) <= 0, "%s %s after step %d: nothing off the side (%s px)" % (pg, label, i + 1, y.get("wide")))
                        shots[key + "-%d" % (i + 2)] = page.screenshot(type="jpeg", quality=55, full_page=False)
                    if sel:
                        check(not errs, "%s %s: no script error after the extra steps%s" % (pg, label, (": " + "; ".join(errs[:3])) if errs else ""))
                except Exception as e:  # noqa: BLE001
                    r.log("picture of %s failed: %s" % (pg, str(e)[:120]))
                ctx.close()

            r.section("desktop, 1440 wide")
            for pg in pages:
                shoot(pg, 1440, 900, 1, "desk")
            r.section("phone, 390 wide")
            for pg in phone:
                shoot(pg, 390, 844, 2, "phone")
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for j in range(0, len(b64), 3000):
                r.lines.append(b64[j:j + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), pages=len(pages), screenshots=len(shots))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    run("before", "ops_7900_design_shots")
