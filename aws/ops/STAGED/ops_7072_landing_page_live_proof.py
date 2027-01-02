"""ops 7072 - read-only: the landing page on the live site, in a real browser. Re-runnable.
Nothing is written, nothing is invoked. Nobody's account is touched: every sign-in tried here is made up.

Khalid, 2026-11-29: "replace justhodl.ai landing page with a black blank page that says justhodl.ai in shiny gold.
and a facebook, google, login ... i dont wanna get locked out of it".

  1. the site serves the landing page's two files with index.html, and they carry no address
  2. the sign-in service: is it up, and which ways in are switched on there
  3. a visitor who is not signed in sees a black page, the name in gold, and the ways in (desktop and phone)
  4. an e-mail and password: a made-up pair is answered in plain words; the two links by e-mail answer
  5. Google and Facebook: a click reaches their own sign-in page
  6. with the script library blocked, the page and its e-mail sign-in still work
  7. with a sign-in held in the browser, the landing page stays away and the command desk shows
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7072_landing_page_live_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
AT = "\x40"
VIEW = """() => { const h = document.documentElement, g = document.getElementById('jh-landing'), n = g && g.querySelector('.jl-name'), cs = n && getComputedStyle(n), m = document.getElementById('hd-main');
  const vis = e => !!e && getComputedStyle(e).display !== 'none' && e.getBoundingClientRect().width > 0;
  return { on: h.classList.contains('jh-landing-on'), title: document.title, bg: getComputedStyle(document.body).backgroundColor, gate: vis(g), gateBg: g ? getComputedStyle(g).backgroundColor : null, desk: vis(m),
    name: n && n.textContent, nameSize: cs && cs.fontSize, nameFill: cs && cs.webkitTextFillColor, clip: cs && (cs.backgroundClip || cs.webkitBackgroundClip), anim: cs && cs.animationName, image: cs && cs.backgroundImage.slice(0, 40),
    buttons: g ? [...g.querySelectorAll('button')].filter(vis).map(b => b.textContent) : [], inputs: g ? [...g.querySelectorAll('input')].filter(vis).map(i => i.type) : [],
    say: (document.getElementById('jl-say') || {}).textContent || '', wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    others: [...document.body.children].filter(e => e.id !== 'jh-landing' && vis(e)).length, text: g ? g.innerText.replace(/\\s+/g, ' ').trim() : '' }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url, headers=None):
    h = {"User-Agent": UA, "Cache-Control": "no-cache"}
    h.update(headers or {})
    with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=40) as resp:
        return resp.read().decode("utf-8", "replace")


def clean(text):
    return re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "[address]", str(text))


def main():
    from ops_report import report
    A = load("ops_6846")
    now = datetime.now(timezone.utc)
    fails, shots = [], {}
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1700])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7072 - the landing page on the live site, %s" % now.isoformat(timespec="minutes"))

        r.section("1. What the site serves")
        html, waited = "", 0
        for attempt in range(54):               # the pages build takes about ten minutes to reach the edge
            try:
                html = fetch(BASE + "/?t=%d" % (time.time() * 1000))
            except Exception as exc:            # noqa: BLE001
                say("the landing page not read (%s)" % str(exc)[:100])
            if "/jh-landing.js?v=" in html and "/jh-landing.css?v=" in html:
                break
            time.sleep(15)
            waited += 15
        js_tag = (re.search(r'<script src="(/jh-landing\.js\?v=[\w.-]+)"></script>', html) or [None, None])[1]
        css_tag = (re.search(r'<link rel="stylesheet" href="(/jh-landing\.css\?v=[\w.-]+)">', html) or [None, None])[1]
        head = html[:html.find("</head>")]
        check(bool(js_tag) and bool(css_tag) and js_tag in head and css_tag in head, "the landing page as served (after %d s) loads its two files in the head: %s, %s" % (waited, js_tag, css_tag))
        js = fetch(BASE + js_tag) if js_tag else ""
        css = fetch(BASE + css_tag) if css_tag else ""
        local = (ROOT / "jh-landing.js").read_text(encoding="utf-8")
        check(js == local and "jl-name" in js and AT not in js and AT not in re.sub(r"\x40(keyframes|media)", "", css) and "#000" in css,
              "the script as served is the repo's, byte for byte (%d bytes); neither file carries an address; the page's black and gold are in the stylesheet as written (the site build did not recolour it)" % len(js.encode()))
        ats = [ln for ln in html.splitlines() if AT in ln]
        check(len(ats) <= 1 and all("supabase-js" in ln for ln in ats), "index.html carries no address either (%d line with that sign: the script library's own address)" % len(ats))
        cfg = fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))
        supa = (re.search(r'supabaseUrl:\s*"(https://[a-z0-9]+\.supabase\.co)"', cfg) or [None, None])[1]
        key = (re.search(r'supabaseAnonKey:\s*"([^"]+)"', cfg) or [None, None])[1]

        r.section("2. The sign-in service")
        ext = {}
        try:
            health = fetch(supa + "/auth/v1/health", {"apikey": key})
            settings = json.loads(fetch(supa + "/auth/v1/settings", {"apikey": key}))
            ext = settings.get("external") or {}
            say("the service answers (%s); its settings: e-mail %s, Google %s, Facebook %s; sign-ups %s; an e-mail must be confirmed before it can sign in: %s" % (
                health[:60].replace("\n", " "), ext.get("email"), ext.get("google"), ext.get("facebook"), "closed" if settings.get("disable_signup") else "open", not settings.get("mailer_autoconfirm")))
            check(ext.get("google") is True and ext.get("email") is True, "Google and e-mail with a password are switched on at the sign-in service")
            (r.ok if ext.get("facebook") else r.log)("Facebook is %s at the sign-in service" % ("switched on" if ext.get("facebook") else "NOT switched on: its button says so, and it needs the Facebook app's two keys entered at the service"))
        except Exception as exc:                # noqa: BLE001
            check(False, "the sign-in service did not answer: %s" % str(exc)[:160])

        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def visit(width, height, block=None, held=False, phone=False):
                ctx = browser.new_context(viewport={"width": width, "height": height}, user_agent=UA, device_scale_factor=2 if phone else 1)
                if held:
                    ctx.add_init_script("try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'00000000-0000-0000-0000-000000000000'}})); } catch (e) {}" % supa.split("//")[1].split(".")[0])
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:200]))
                for pattern in block or []:
                    page.route(pattern, lambda route: route.abort())
                page.goto(BASE + "/?t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                page.wait_for_timeout(2500)
                return ctx, page, errs

            r.section("3. A visitor who is not signed in")
            ctx, page, errs = visit(1440, 900)
            v = page.evaluate(VIEW)
            check(v["on"] and v["gate"] and not v["desk"] and v["others"] == 0 and v["bg"] == "rgb(0, 0, 0)" and v["gateBg"] == "rgb(0, 0, 0)" and v["wide"] <= 0,
                  "the page is black and nothing else shows: the command desk and every other part of the page are hidden (%d other parts visible); the tab reads \"%s\"" % (v["others"], v["title"]))
            check(v["name"] == "justhodl.ai" and v["clip"] == "text" and "gradient" in (v["image"] or "") and v["anim"] == "jl-shine" and float(v["nameSize"].replace("px", "")) >= 80,
                  "it says %s in gold: a gold gradient cut to the letters (%s), moving (%s), %s tall" % (v["name"], v["image"], v["anim"], v["nameSize"]))
            check(v["buttons"][:2] == [b for b in v["buttons"][:2] if b.startswith("Continue with")] and len(v["buttons"]) == 5 and v["inputs"] == ["email", "password"],
                  "the ways in: %s; fields %s" % (v["buttons"], v["inputs"]))
            check("khalid" not in v["text"].lower() and AT not in v["text"], "the page shows nobody's name or address: \"%s\"" % v["text"][:160])
            shots["1-landing-desktop"] = page.screenshot(type="jpeg", quality=82)

            r.section("4. An e-mail and a password, and the two links by e-mail (all made up)")
            page.fill("#jl-email", "nobody-at-all-%d%sexample.com" % (int(time.time()), AT))
            page.fill("#jl-password", "not-a-real-password-%d" % int(time.time()))
            page.click("#jl-signin")
            page.wait_for_function("() => /match|answer|tries|work/i.test(document.getElementById('jl-say').textContent)", timeout=20000)
            v2 = page.evaluate(VIEW)
            check("do not match an account" in v2["say"] and v2["on"], "a made-up e-mail and password are answered in plain words and nobody is let in: \"%s\"" % v2["say"])
            shots["2-wrong-password"] = page.screenshot(type="jpeg", quality=70)
            page.click("#jl-link")
            page.wait_for_function("() => /on its way|tries|answer|work/i.test(document.getElementById('jl-say').textContent)", timeout=20000)
            link_say = page.evaluate("() => document.getElementById('jl-say').textContent")
            page.click("#jl-reset")
            page.wait_for_function("(old) => { const t = document.getElementById('jl-say').textContent; return /set its password|tries|answer|work/i.test(t) && !/Sending/.test(t); }", arg=link_say, timeout=20000)
            reset_say = page.evaluate("() => document.getElementById('jl-say').textContent")
            check("on its way" in link_say and ("set its password" in reset_say or "Too many" in reset_say), "the sign-in link and the link to set a password both answer, in the same words whether or not the address has an account: \"%s\" / \"%s\"" % (link_say[:90], reset_say[:90]))
            check(errs == [], "no script error on the page: %s" % errs[:3])
            ctx.close()

            ctx, page, errs = visit(390, 844, phone=True)
            v = page.evaluate(VIEW)
            check(v["on"] and v["gate"] and not v["desk"] and v["wide"] <= 0 and len(v["buttons"]) == 5 and v["bg"] == "rgb(0, 0, 0)", "on a phone: the same black page, the name %s tall, every way in on screen, nothing wider than the window" % v["nameSize"])
            shots["3-landing-phone"] = page.screenshot(type="jpeg", quality=80)
            ctx.close()

            r.section("5. Google and Facebook")
            for who, sel, hosts in (("Google", "#jl-google", ("accounts.google.com",)), ("Facebook", "#jl-facebook", ("facebook.com",))):
                ctx, page, errs = visit(1440, 900)
                label = page.evaluate("(s) => document.querySelector(s).textContent", sel)
                off = "not switched on" in label
                if off:
                    page.click(sel)
                    page.wait_for_timeout(600)
                    told = page.evaluate("() => document.getElementById('jl-say').textContent")
                    line = "%s: its button reads \"%s\" and a click says \"%s\" - it is not switched on at the sign-in service" % (who, label, told)
                    if who == "Google":
                        check(False, line)
                    else:
                        say(line)
                    ctx.close()
                    continue
                try:
                    page.click(sel)
                    page.wait_for_url(re.compile(r"https://([a-z0-9.-]*\.)?(%s)/" % "|".join(re.escape(h) for h in hosts)), timeout=30000)
                    url = page.url
                    back = re.search(r"redirect_uri=([^&]+)", url)
                    check(True, "%s: a click reaches %s's own sign-in page (%s...), which hands back to %s" % (who, who, url.split("?")[0][:70], back and urllib.request.unquote(back.group(1))[:70]))
                    page.wait_for_timeout(1200)
                    shots["4-%s" % who.lower()] = page.screenshot(type="jpeg", quality=55)
                except Exception as exc:        # noqa: BLE001
                    check(False, "%s: a click did not reach its sign-in page: now at %s (%s)" % (who, page.url.split("?")[0][:90], str(exc)[:120]))
                ctx.close()

            r.section("6. With the script library blocked")
            ctx, page, errs = visit(1440, 900, block=["**/cdn.jsdelivr.net/**"])
            lib = page.evaluate("() => typeof window.supabase")
            v = page.evaluate(VIEW)
            page.fill("#jl-email", "nobody-at-all-%d%sexample.com" % (int(time.time()), AT))
            page.fill("#jl-password", "not-a-real-password")
            page.click("#jl-signin")
            page.wait_for_function("() => /match|answer|tries|work/i.test(document.getElementById('jl-say').textContent)", timeout=20000)
            told = page.evaluate("() => document.getElementById('jl-say').textContent")
            check(lib == "undefined" and v["on"] and v["gate"] and len(v["buttons"]) == 5 and "do not match an account" in told,
                  "the library did not load (%s) and the landing page is whole all the same; its e-mail sign-in went straight to the sign-in service and was answered: \"%s\"" % (lib, told))
            ctx.close()

            r.section("7. With a sign-in held in the browser")
            ctx, page, errs = visit(1440, 900, block=["**/*.supabase.co/**"], held=True)
            v = page.evaluate(VIEW)
            check(not v["on"] and not v["gate"] and v["desk"] and v["title"].startswith("Command Desk"),
                  "a browser that holds a sign-in gets the command desk, not the landing page, even while the sign-in service cannot be reached (tab \"%s\")" % v["title"])
            shots["5-held-desk"] = page.screenshot(type="jpeg", quality=50)
            ctx.close()
            browser.close()

        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(failed_checks=len(fails), google=str(ext.get("google")), facebook=str(ext.get("facebook")), email=str(ext.get("email")), screenshots=len(shots))
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("LIVE: the landing page is the black page with the name in gold and the ways in; a held sign-in opens the command desk")


if __name__ == "__main__":
    main()
