#!/usr/bin/env python3
"""ops 8022 - read only, re-runnable: Bloomberg GO first in the side bar, Command Center opens GO, GO favourites.

Khalid, 2026-12-15: "bloomberg go should at the top page of my sidebar and when i click on command center it should
take me back to bloomberg go main page again and not to sign in page. Also bloomberg should allow me to favorite the
ones i want and be able to color tag them with the same colors available on my side menu bar"

  1. the site serves the new side bar script and GO page
  2. on an engine page: the blue COMMAND CENTER link goes to /bb-go.html; the side bar opens with GO pinned on top,
     and its five colours are the app's five
  3. on the GO page: star REPO red and the chart function GP blue; Favourites shows them (red first), the colour
     filter works, the stars survive a reload and sit in the side bar's Favorites with their colours; taking a star
     off removes it
  4. a phone's width: side bar with GO on top, a tap stars a command, nothing off the side

Runs in a fresh browser with no account, so nothing of Khalid's is touched. Pictures are kept in the report.
"""
from pathlib import Path
import base64
import gzip
import importlib.util
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_8022_go_sidebar_favourites_live_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
APP_HEX = ["rgb(255, 45, 85)", "rgb(255, 143, 31)", "rgb(255, 234, 0)", "rgb(61, 255, 90)", "rgb(31, 180, 255)"]
FAVS = """() => { const g = id => [...document.querySelectorAll('#favgrid .fn')].map(b => b.getAttribute('data-fn'));
  const tile = (sel) => { const b = document.querySelector(sel); return b ? { on: b.classList.contains('on'), tagged: b.classList.contains('tagged'),
    tag: getComputedStyle(b).getPropertyValue('--tag').trim(), star: (b.querySelector('.st') || {}).textContent } : null; };
  let ls = {}; try { ls = { favs: JSON.parse(localStorage.getItem('jh_favs') || '[]'), tags: JSON.parse(localStorage.getItem('jh_tags') || '{}') }; } catch (e) {}
  return { fav: g(), n: (document.getElementById('favn') || {}).textContent, hint: (document.getElementById('favhint') || {}).style ? document.getElementById('favhint').style.display : '?',
    chips: [...document.querySelectorAll('#fchips button')].map(b => b.innerText.trim()), repo: tile('#g-rates-credit-plumbing [data-fn="REPO"]'),
    gp: tile('[data-fn="GP"]'), pick: (document.getElementById('pick') || {}).style ? document.getElementById('pick').style.display : '', ls: ls,
    nav: !!window.jhNav, wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""
DRAWER = """() => { const g = document.getElementById('jhnav-groups'); const first = g && g.firstElementChild;
  const fav = [...document.querySelectorAll('.jhnav-favgroup .jhnav-item')].map(a => ({ href: a.getAttribute('href'),
    t: (a.querySelector('.jhnav-t') || {}).textContent, dots: [...a.querySelectorAll('.jhtag-d')].map(d => getComputedStyle(d).backgroundColor) }));
  const go = document.querySelector('.jhnav-go');
  const r = go ? go.getBoundingClientRect() : null;
  return { firstClass: first ? first.className : '', firstHref: first ? first.getAttribute('href') : '', goText: go ? go.innerText : '',
    goTop: r ? Math.round(r.top) : -1, goVisible: !!(r && r.width > 0 && r.top >= 0 && r.bottom <= innerHeight), fav: fav,
    colors: window.jhNav ? jhNav.colors().map(c => c.key + ' ' + c.hex) : [],
    chipDots: [...document.querySelectorAll('#jhnav-tagfilter .jhtag-d')].map(d => getComputedStyle(d).backgroundColor),
    open: !!document.querySelector('.jhnav-drawer.jhnav-open') }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"), None) or next((ROOT / "aws" / "ops" / "ran").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        raw = resp.read()
    return (gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw).decode("utf-8", "replace")


def main():
    from ops_report import report
    A = load("ops_6846")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 8022 - GO first in the side bar, Command Center opens GO, GO favourites (read only)")
        r.section("1. the site serves the new side bar and GO page")
        ok = False
        for _ in range(45):
            try:
                page = fetch(BASE + "/bb-go.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-nav-drawer\.js[^"]*)"', page)
                drawer = fetch(BASE + (m.group(1) if m else "/jh-nav-drawer.js") + ("&" if m and "?" in m.group(1) else "?") + "t=%d" % (time.time() * 1000))
                ok = "id='g-fav'" in page and 'class="jhc-cc" href="/bb-go.html"' in drawer and "window.jhNav" in drawer and "jhnav-go" in drawer
            except Exception as e:  # noqa: BLE001
                r.log("not yet: %s" % str(e)[:160])
            if ok:
                break
            time.sleep(20)
        if not check(ok, "the site serves the new side bar script and GO page"):
            sys.exit(1)

        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def snap(page, key, sel=None):
                try:
                    if sel:
                        el = page.query_selector(sel)
                        if el:
                            el.scroll_into_view_if_needed()
                            page.wait_for_timeout(400)
                    shots[key] = page.screenshot(type="jpeg", quality=50)
                except Exception as e:  # noqa: BLE001
                    r.log("picture %s failed: %s" % (key, str(e)[:120]))

            def ev(page, js):
                for _ in range(6):
                    try:
                        return page.evaluate(js)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(700)
                return {}

            def open_drawer(page):
                for _ in range(30):
                    if page.query_selector(".jhnav-handle") and page.query_selector("#jhnav-groups .jhnav-go"):
                        break
                    page.wait_for_timeout(500)
                page.click(".jhnav-handle")
                page.wait_for_timeout(700)
                return ev(page, DRAWER)

            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))

            r.section("2. an engine page: Command Center and the side bar")
            page.goto("%s/repo.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            href = None
            for _ in range(40):
                page.wait_for_timeout(500)
                href = page.evaluate("() => { const a = document.querySelector('#jh-chrome .jhc-cc'); return a ? a.getAttribute('href') : null; }")
                if href:
                    break
            check(href == "/bb-go.html", "the blue COMMAND CENTER link points at %s" % href)
            d = open_drawer(page)
            r.log("side bar: %s" % {k: d.get(k) for k in ("firstClass", "firstHref", "goText", "goTop", "colors", "chipDots")})
            check("jhnav-go" in (d.get("firstClass") or "") and d.get("firstHref") == "/bb-go.html", "Bloomberg GO is the first entry in the side bar")
            check(d.get("goVisible"), "it shows at the top without scrolling (top %s px)" % d.get("goTop"))
            check(d.get("chipDots") == APP_HEX, "the side bar's five colour chips are the app's five (%s)" % d.get("chipDots"))
            snap(page, "01-sidebar-go-top")
            page.keyboard.press("Escape")
            page.wait_for_timeout(400)
            page.click("#jh-chrome .jhc-cc")
            try:
                page.wait_for_url(re.compile(r"/bb-go\.html"), timeout=30000)
                check(True, "a click on COMMAND CENTER opens Bloomberg GO (%s)" % page.url)
            except Exception as e:  # noqa: BLE001
                check(False, "COMMAND CENTER click: %s (%s)" % (str(e)[:120], page.url))
            for _ in range(40):
                page.wait_for_timeout(400)
                if ev(page, "() => document.querySelectorAll('#board .fn').length") > 300:
                    break
            page.wait_for_timeout(1500)
            snap(page, "02-command-center-lands-on-go")

            r.section("3. starring and colour-tagging on the GO page")
            x = ev(page, FAVS)
            check(x.get("nav"), "the GO page reaches the side bar's store")
            check(x.get("fav") == [] and x.get("hint") != "none", "a fresh browser starts with no favourites and a hint")
            page.click('#g-rates-credit-plumbing [data-fn="REPO"] .st')
            page.wait_for_timeout(400)
            check(ev(page, FAVS).get("pick") == "block", "the star opens the colour picker")
            snap(page, "03-picker")
            page.click('#pick [data-pc="red"]')
            page.wait_for_timeout(500)
            gp = page.query_selector('#g-chart [data-fn="GP"]') or page.query_selector('#g-equity [data-fn="GP"]') or page.query_selector('[data-fn="GP"]')
            gp.click(button="right")
            page.wait_for_timeout(400)
            page.click('#pick [data-pc="blue"]')
            page.wait_for_timeout(600)
            x = ev(page, FAVS)
            r.log("after starring: %s" % {k: x.get(k) for k in ("fav", "n", "chips", "repo", "gp", "ls")})
            check(x.get("fav") == ["REPO", "GP"], "Favourites shows REPO (red) before GP (blue): %s" % x.get("fav"))
            check((x.get("repo") or {}).get("on") and (x.get("repo") or {}).get("star") == "★", "REPO's star is filled on its own group's tile")
            check(((x.get("repo") or {}).get("tag") or "").lower() == "#ff2d55", "REPO carries the red tag (%s)" % (x.get("repo") or {}).get("tag"))
            ls = x.get("ls") or {}
            check("/repo.html" in (ls.get("favs") or []) and (ls.get("tags") or {}).get("/repo.html") == ["red"], "REPO is kept in the side bar's own favourites as red")
            check("/chart.html?fn=GP" in (ls.get("favs") or []) and (ls.get("tags") or {}).get("/chart.html?fn=GP") == ["blue"], "GP is kept as blue")
            snap(page, "04-favourites-top")
            page.click('#fchips [data-ff="blue"]')
            page.wait_for_timeout(400)
            check(ev(page, FAVS).get("fav") == ["GP"], "the blue chip shows only blue favourites")
            snap(page, "05-filter-blue")
            page.click('#fchips [data-ff=""]')
            page.wait_for_timeout(300)
            page.reload(wait_until="domcontentloaded")
            for _ in range(40):
                page.wait_for_timeout(400)
                if ev(page, "() => document.querySelectorAll('#favgrid .fn').length") >= 2:
                    break
            check(ev(page, FAVS).get("fav") == ["REPO", "GP"], "the stars and colours survive a reload")
            d = open_drawer(page)
            r.log("side bar favourites: %s" % d.get("fav"))
            fav = {f.get("href"): f for f in d.get("fav") or []}
            check("/repo.html" in fav and fav["/repo.html"].get("dots") == [APP_HEX[0]], "REPO sits in the side bar's Favorites with a red dot")
            check("/chart.html?fn=GP" in fav and "GP" in (fav["/chart.html?fn=GP"].get("t") or "") and fav["/chart.html?fn=GP"].get("dots") == [APP_HEX[4]],
                  "GP sits there as 'GP <GO> on the chart' with a blue dot")
            check("jhnav-here" in (d.get("firstClass") or ""), "on the GO page the side bar marks GO as where you are")
            snap(page, "06-sidebar-favourites")
            page.keyboard.press("Escape")
            page.wait_for_timeout(400)
            page.click('#favgrid [data-fn="REPO"]', button="right")
            page.wait_for_timeout(400)
            page.click('#pick [data-pc="x"]')
            page.wait_for_timeout(500)
            x = ev(page, FAVS)
            check(x.get("fav") == ["GP"] and "/repo.html" not in ((x.get("ls") or {}).get("favs") or []), "taking REPO's star off removes it everywhere")
            check(not errs, "no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("4. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2, has_touch=True, is_mobile=True)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
            page.goto("%s/bb-go.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(40):
                page.wait_for_timeout(400)
                if ev(page, "() => document.querySelectorAll('#board .fn').length") > 300:
                    break
            page.tap('#g-leaders-strength [data-fn="LEAD"] .st')
            page.wait_for_timeout(400)
            snap(page, "10-phone-picker")
            page.tap('#pick [data-pc="orange"]')
            page.wait_for_timeout(500)
            x = ev(page, FAVS)
            check(x.get("fav") == ["LEAD"], "a tap stars LEAD on a phone (%s)" % x.get("fav"))
            check(x.get("wide", 1) <= 0, "nothing off the side on a phone (%s px)" % x.get("wide"))
            snap(page, "11-phone-favourites")
            d = open_drawer(page)
            check("jhnav-go" in (d.get("firstClass") or "") and d.get("goVisible"), "the phone side bar opens with GO on top")
            snap(page, "12-phone-sidebar")
            check(not errs, "on a phone no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()
            browser.close()

        for k in sorted(shots):
            img = shots[k]
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for j in range(0, len(b64), 3000):
                r.lines.append(b64[j:j + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(screenshots=len(shots), problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
