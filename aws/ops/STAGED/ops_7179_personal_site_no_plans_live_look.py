"""ops 7179 - read-only: the personal-use statement on the landing page, and no plans anywhere, on the live site in a
real browser. Re-runnable. Nothing is written, nothing is invoked, nobody's account is touched.

Khalid, 2026-12-02: "This isnt a public website. This a personal website for personal use. Put that on the landing
page and go ahead and remove all the different plans we had put in place".

  1. the site serves the changed files as the repo has them (waits for the Pages deploy)
  2. a visitor who is not signed in: the landing page says it under the name, on a desktop and on a phone
  3. the old plans page says "No plans"; nothing on it sells or starts a checkout
  4. no page's navigation links to a plans page: the pages edited, and the two whose files other work holds
  5. the sign-in script asks nobody for a plan; the welcome, terms and privacy pages name no plan or payment
  6. with a sign-in held in the browser the command desk opens as before
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7179_personal_site_no_plans_live_look"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
SAY = "This is a personal website for personal use. It is not a public website."
AT = "\x40"
LANDING = """() => { const h = document.documentElement, g = document.getElementById('jh-landing'), n = g && g.querySelector('.jl-name'), p = document.getElementById('jl-personal'), w = document.getElementById('jl-ways');
  const vis = e => !!e && getComputedStyle(e).display !== 'none' && e.getBoundingClientRect().width > 0, box = e => e ? e.getBoundingClientRect() : null, cs = p && getComputedStyle(p);
  const nb = box(n), pb = box(p), wb = box(w);
  return { on: h.classList.contains('jh-landing-on'), gate: vis(g), say: p ? p.textContent : null, shown: vis(p), size: cs && cs.fontSize, color: cs && cs.color, align: cs && cs.textAlign,
    below: !!(nb && pb) && pb.top >= nb.bottom - 2, above: !!(pb && wb) && pb.bottom <= wb.top + 2, inside: !!pb && pb.left >= 0 && pb.right <= window.innerWidth + 1,
    lines: pb && cs ? Math.round(pb.height / parseFloat(cs.lineHeight)) : null, wide: h.scrollWidth - h.clientWidth,
    buttons: g ? [...g.querySelectorAll('button')].filter(vis).length : 0, text: g ? g.innerText.replace(/\\s+/g, ' ').trim() : '' }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=40) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    from ops_report import report
    A = load("ops_6846")
    now = datetime.now(timezone.utc)
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7179 - a personal website, no plans: the live site in a real browser, %s (read-only)" % now.isoformat(timespec="minutes"))

        r.section("1. What the site serves")
        marks = {"jh-landing.js": (["jl-personal", SAY], []), "jh-landing.css": ([".jl-personal"], []), "auth.js": (["hasAccess(feature) { return true; }"], ["/plan/self", "ENTITLEMENTS"]),
                 "sidebar.js": (['a[href="/pricing.html"],a[href="pricing.html"]'], ['"pricing.html", ']), "jh-footer.js": ([], ["pricing"]), "pricing.html": (["No plans", SAY], ["create-checkout"]),
                 "settings.html": (["Appearance"], ["billing-btn", "pricing.html"]), "welcome.html": (["A personal website"], ["EARLY ACCESS"]), "terms.html": (["No plans, no payments"], []),
                 "about.html": ([], ["pricing.html"]), "my-portfolio.html": ([], ["pricing.html"])}
        waited, behind = 0, list(marks)
        while True:
            behind = []
            for name, (must, gone) in marks.items():
                try:
                    body = fetch("%s/%s?t=%d" % (BASE, name, time.time() * 1000))
                    if any(m not in body for m in must) or any(g in body for g in gone):
                        behind.append(name)
                except Exception as exc:        # noqa: BLE001
                    behind.append("%s (%s)" % (name, type(exc).__name__))
            if not behind or waited >= 900:
                break
            time.sleep(30)
            waited += 30
        check(not behind, "after %d s the site serves the changed files: %s" % (waited, "all %d of them" % len(marks) if not behind else "NOT yet " + ", ".join(behind)))
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        html = fetch("%s/?t=%d" % (BASE, time.time() * 1000))
        check("/jh-landing.js?v=20261202a" in html and "/jh-landing.css?v=20261202a" in html, "the home page asks for the new landing files (v=20261202a)")
        js = fetch(BASE + "/jh-landing.js?v=20261202a")
        check('<p class="jl-personal" id="jl-personal">' + SAY + "</p>" in js and AT not in js, "the landing script as served carries the statement, and no address")

        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def visit(path, width=1440, height=900, held=False, phone=False, wait=2500):
                ctx = browser.new_context(viewport={"width": width, "height": height}, user_agent=UA, device_scale_factor=2 if phone else 1)
                if held:
                    ctx.add_init_script("try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:160]))
                page.goto("%s%s%st=%d" % (BASE, path, "&" if "?" in path else "?", time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                page.wait_for_timeout(wait)
                return ctx, page, errs

            r.section("2. A visitor who is not signed in")
            for label, size in (("desktop", (1440, 900, False)), ("phone", (390, 844, True))):
                ctx, page, errs = visit("/", size[0], size[1], phone=size[2])
                v = page.evaluate(LANDING)
                check(v["on"] and v["gate"] and v["say"] == SAY and v["shown"] and v["below"] and v["above"] and v["inside"] and v["wide"] <= 0 and v["buttons"] == 5,
                      "%s: the landing page says \"%s\" under the name and above the ways in (%s, %s, %s line%s, centred: %s); the five ways in are still there; nothing runs off the side" % (
                          label, v["say"], v["size"], v["color"], v["lines"], "" if v["lines"] == 1 else "s", v["align"] == "center"))
                check(not errs, "%s: the page threw no error %s" % (label, errs[:2]))
                shots["1-landing-" + label] = page.screenshot(type="jpeg", quality=84)
                ctx.close()

            r.section("3. The old plans page")
            ctx, page, errs = visit("/pricing.html")
            v = page.evaluate("""() => { const t = document.body.innerText; return { h1: (document.querySelector('h1') || {}).textContent, title: document.title,
              cards: document.querySelectorAll('.plan, .plan-cta, .billing-toggle, [data-plan]').length, dollars: (t.match(/\\$\\s?\\d/g) || []).length,
              words: ['Upgrade', 'per month', '/mo', 'Annual', 'Monthly', 'Subscribe', 'checkout', 'Early access'].filter(w => t.toLowerCase().includes(w.toLowerCase())), text: t.replace(/\\s+/g, ' ').slice(0, 400),
              links: document.querySelectorAll('a[href*="pricing.html"]').length }; }""")
            check(v["h1"] == "No plans" and SAY in v["text"] and v["cards"] == 0 and v["dollars"] == 0 and not v["words"] and v["links"] == 0 and not errs,
                  "it reads \"%s\" (tab: %s): no plan card, no price, no checkout word %s, no error %s. It says: %s" % (v["h1"], v["title"], v["words"], errs[:2], v["text"][:230]))
            shots["2-no-plans"] = page.screenshot(type="jpeg", quality=70)
            ctx.close()

            r.section("4. No navigation leads to a plans page")
            for path in ("/chart-pro.html", "/classic-dashboard.html", "/directory.html", "/about.html", "/my-portfolio.html", "/track-public.html", "/welcome.html", "/settings.html", "/contact.html"):
                ctx, page, errs = visit(path, wait=5000)
                v = page.evaluate("""() => ({ links: document.querySelectorAll('a[href*="pricing.html"]').length, pricing: [...document.querySelectorAll('a')].filter(a => /^\\s*Pricing\\s*$/.test(a.textContent)).length,
                  words: ['Manage Subscription', 'Upgrade to Pro', 'Change plan', 'Current plan', 'FREE RIGHT NOW'].filter(w => document.body.innerText.includes(w)), side: !!document.getElementById('sb_root') })""")
                mine = [e for e in errs if "sidebar" in e.lower() or "pricing" in e.lower() or "getTier" in e or "hasAccess" in e]
                check(v["links"] == 0 and v["pricing"] == 0 and not v["words"] and not mine,
                      "%s: links to a plans page %d, a link called Pricing %d, plan words %s, errors of ours %s (sidebar drawn: %s)" % (path, v["links"], v["pricing"], v["words"], mine[:2], v["side"]))
                if path in ("/welcome.html", "/chart-pro.html"):
                    shots["3-" + path.strip("/").replace(".html", "")] = page.screenshot(type="jpeg", quality=50)
                ctx.close()

            r.section("6. With a sign-in held in the browser")
            ctx, page, errs = visit("/", held=True, wait=4000)
            v = page.evaluate("() => ({ on: document.documentElement.classList.contains('jh-landing-on'), others: [...document.body.children].filter(e => e.id !== 'jh-landing' && getComputedStyle(e).display !== 'none' && e.getBoundingClientRect().width > 0).length })")
            check(not v["on"] and v["others"] > 0, "the landing page stays away and the command desk shows (%d parts of the page visible)" % v["others"])
            ctx.close()
            browser.close()

        r.section("5. What the changed files say")
        auth = fetch("%s/auth.js?t=%d" % (BASE, time.time() * 1000))
        gone = [w for w in ("/plan/self", "ENTITLEMENTS", "Manage Subscription", "pricing.html", "create-checkout", "billing-portal") if w in auth]
        check(not gone and 'getTier() { return "free"; }' in auth and "hasAccess(feature) { return true; }" in auth, "the sign-in script asks nobody for a plan and gates nothing by one (left: %s)" % gone)
        for name, words in (("welcome.html", ("early access", "free right now")), ("terms.html", ("billed", "money-back", "stripe")), ("privacy.html", ("stripe", "payment information", "subscription status")),
                            ("settings.html", ("pricing.html", "billing", "current plan", "upgrade")), ("jh-footer.js", ("pricing",))):
            page_text = fetch("%s/%s?t=%d" % (BASE, name, time.time() * 1000)).lower()
            left = [w for w in words if w in page_text]
            check(not left, "%s as served names no plan or payment (left: %s)" % (name, left))
        terms = fetch("%s/terms.html?t=%d" % (BASE, time.time() * 1000))
        check("No plans, no payments" in terms and SAY in terms, "the terms page says: no plans, no payments, a personal website")

        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(failed_checks=len(fails), screenshots=len(shots))
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("LIVE: the landing page says the site is personal, and no page offers a plan")


if __name__ == "__main__":
    main()
