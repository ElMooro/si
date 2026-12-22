"""ops 14504 - live proof of the live scorecard page (Khalid, 2026-12-21 22:02 UTC: "Build all three"; the second: every pick and final
decision from today against the S&P 500).

live-scorecard.html in a real browser (desktop 1440 and phone 390) on the engine's real document: every section drawn, the S&P 500 first
in the tables, every list on the board, the calls, filters, a list's own panel, the search, the log unbroken, no NaN or undefined, fits
the phone. Then the same page with the repo's test fixture (invented prices, 39 sessions) put in place of the document inside this
browser only, to see the charts, heat map, best and worst calls and the race with results in them before the real ones exist.
Screenshots in SHOT blocks. Changes nothing.
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_14504_live_scorecard_page_proof"
BASE = "https://justhodl.ai"
FX = ROOT / "tests" / "fixtures" / "live-scorecard"
STATE = """() => { const q = (s) => document.querySelector(s), qa = (s) => [].slice.call(document.querySelectorAll(s)), t = (s) => ((q(s) || {}).textContent || '');
  const top = (s) => { const r = q(s + ' tr:nth-child(2)'); return !!(r && r.classList.contains('bench')); };
  return {ready: document.documentElement.getAttribute('data-ls-ready'), status: t('#ls-status').slice(0, 260), tiles: qa('#ls-tiles .pm-tile').length, lists: qa('#ls-board tr[data-id]').length,
    spxBoard: top('#ls-board'), spxCalls: top('#ls-calls'), spxDec: top('#ls-dec'), timing: qa('#ls-timing .ls-trow').length, agree: qa('#ls-agree .ls-arow').length, dec: qa('#ls-dec tr[data-ls-find]').length,
    macro: qa('#ls-macro tr').length, calls: qa('#ls-calls tr').length, ncalls: t('#ls-ncalls'), log: t('#ls-log').slice(0, 160), older: qa('#ls-older .ls-bw').length, method: qa('#ls-method li').length,
    race: q('#ls-race canvas') ? 'canvas' : t('#ls-race').slice(0, 160), heat: qa('#ls-heat td.num').length, bw: qa('#ls-bw .ls-bw').length, opened: qa('#ls-changes .pm-chip').length,
    wide: document.documentElement.scrollWidth > window.innerWidth + 4, bad: (document.querySelector('.container').textContent.match(/NaN|undefined|\\[object/) || [''])[0]}; }"""
SECS = ["s-today", "s-board", "s-race", "s-timing", "s-agree", "s-decisions", "s-bw", "s-heat", "s-calls", "s-log", "s-older", "s-method"]


def wait(page, js, n=60):
    for _ in range(n):
        if safe_eval(page, js):
            return True
        page.wait_for_timeout(1000)
    return False


with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    live = False
    for _ in range(50):
        try:
            if "first entry, so all" in p8040.get("/jh-live-scorecard.js") and "max-width:330px" in p8040.get("/live-scorecard.html") and "ls-agree" in p8040.get("/live-scorecard.html") and '"justhodl-live-scorecard"' in p8040.get("/data/live-scorecard.json") \
                    and '"LIVE"' in p8040.get("/jh-chart-bbgo.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(20)
    if not check(live, "justhodl.ai serves live-scorecard.html, its script, its data and the GO command"):
        sys.exit(1)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone", 390, 844, True)):
            for real in (True, False):
                kw = dict(viewport={"width": vw, "height": vh})
                if phone:
                    kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
                ctx = br.new_context(**kw)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:160]))
                if not real:
                    page.route("**/data/live-scorecard.json*", lambda rt: rt.fulfill(status=200, content_type="application/json", body=(FX / "later-doc.json").read_text()))
                    page.route("**/data/live-scorecard/calls.json*", lambda rt: rt.fulfill(status=200, content_type="application/json", body=(FX / "later-calls.json").read_text()))
                press = page.tap if phone else page.click
                tag = "%s-%s" % (name, "real" if real else "test")
                r.section(tag)
                page.goto("%s/live-scorecard.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                wait(page, "() => document.documentElement.getAttribute('data-ls-ready') === '1'")
                s = safe_eval(page, STATE) or {}
                r.log("%s: %s" % (tag, json.dumps(s)[:2500]))
                check(s.get("ready") == "1" and s.get("tiles") == 6 and s.get("lists", 0) >= 45 and not s.get("bad") and not errs, "%s: page drawn, %s lists, no bad text (%s) or script errors %s" % (tag, s.get("lists"), s.get("bad"), errs[:3]))
                check(s.get("spxBoard") and s.get("spxCalls") and s.get("spxDec"), "%s: S&P 500 first on the board, the calls and the decisions" % tag)
                check(s.get("timing", 0) >= 10 and s.get("agree", 0) >= 3 and s.get("macro", 0) >= 3 and s.get("calls", 0) >= 20 and "Unbroken" in s.get("log", "") and s.get("older", 0) >= 6, "%s: timing, agreement, macro, calls, log and older signals drawn" % tag)
                if phone:
                    check(not s.get("wide"), "%s: fits the screen width" % tag)
                if not real:
                    check(s.get("race") == "canvas" and s.get("heat", 0) > 100 and s.get("bw", 0) >= 6, "%s: race chart, weekly heat map and best and worst calls drawn with results" % tag)
                page.evaluate("() => window.scrollTo(0, 0)")
                shots[tag + "-0-top"] = page.screenshot(type="jpeg", quality=62)
                keep = SECS[1:] if real and not phone else ["s-board", "s-race", "s-bw", "s-heat"] if not real and not phone else ["s-board", "s-timing", "s-agree", "s-decisions", "s-calls"] if real else ["s-race", "s-heat"]
                for k in keep:
                    page.evaluate("(k) => { const e = document.getElementById(k); if (e) window.scrollTo(0, e.getBoundingClientRect().top + window.scrollY - 60); }", k)
                    page.wait_for_timeout(250)
                    shots["%s-%s" % (tag, k)] = page.screenshot(type="jpeg", quality=55)
                try:
                    page.evaluate("() => document.getElementById('s-board').scrollIntoView()")
                    press("[data-ls-fam='Pick models']", timeout=8000)
                    page.wait_for_timeout(400)
                    n = safe_eval(page, "() => document.querySelectorAll('#ls-board tr[data-id]').length")
                    check(n == 15, "%s: the Pick models filter leaves 15 lists (%s)" % (tag, n))
                    press("#ls-board tr[data-id='pm_vmq'] td.nm", timeout=8000)
                    page.wait_for_timeout(500)
                    d = safe_eval(page, "() => document.getElementById('ls-detail').textContent") or ""
                    check("Value + momentum + quality" in d and "History test" in d or not real and "Value + momentum" in d, "%s: a press on a list opens its calls: %s" % (tag, d[:200]))
                    shots[tag + "-detail"] = page.screenshot(type="jpeg", quality=55)
                    page.fill("#ls-q", "SPY")
                    page.wait_for_timeout(400)
                    t = safe_eval(page, "() => [].map.call(document.querySelectorAll('#ls-calls tr:not(.bench) td.nm a'), a => a.textContent).join()") or ""
                    check(t and set(t.split(",")) == {"SPY"}, "%s: the search finds only SPY calls: %s" % (tag, t[:80]))
                except Exception as e:  # noqa: BLE001
                    check(False, "%s: a press failed: %s" % (tag, str(e)[:200]))
                ctx.close()
        br.close()
    for k, v in shots.items():
        b64 = base64.b64encode(v).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (k, len(v)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    if fails:
        r.fail("%d problem(s): %s" % (len(fails), " | ".join(fails)))
        sys.exit(1)
    r.ok("the live scorecard is proven live, 0 problems")
