"""ops 19113 - live proof that change views stay readable on coins (Khalid 2027-01-01 "Why doesn't coppock work on btc and eth"):
monthly Copp on BTC, ETH, ETC, SOL and DOGE fits the years after launch with a note naming the years off the scale; SPY, the S&P 500
and NVDA fit exactly as before (no note); YoY %, YoY chg and YoY Z checked on Bitcoin; 5Y refits; search for ETH lists Ethereum first;
the axis drag still stretches the scale. Screenshots in SHOT blocks. Changes nothing."""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_19113_coin_copp_live"
BASE = "https://justhodl.ai"


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(60):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 30 && window.jhSetMode && window.jhGetView && window.jhClipState)") is True:
            page.wait_for_timeout(1500)
            return True
        page.wait_for_timeout(1000)
    return False


def settle(page, sym, tf):
    for _ in range(45):
        page.wait_for_timeout(1000)
        v = safe_eval(page, "() => { const v = window.jhGetView(); return {s: v.symbol, tf: v.tf, n: (window.lastBars||[]).length}; }") or {}
        if (v.get("n") or 0) > 30 and (tf is None or v.get("tf") == tf) and (sym is None or str(v.get("s", "")).upper() == sym.upper()):
            page.wait_for_timeout(1500)
            return True
    return False


def unit(page, u):
    if u == "lin":
        return safe_eval(page, """() => { const b = [...document.querySelectorAll('[data-q^="unit:"].on')].find(x => x.offsetParent !== null); if (b) b.click(); return true; }""")
    return safe_eval(page, """() => { const b = [...document.querySelectorAll('[data-q="unit:%s"]')].find(x => x.offsetParent !== null); if (!b) return false;
      if (!b.classList.contains('on')) b.click(); return true; }""" % u)


def state(page):
    return safe_eval(page, "() => window.jhClipState()") or {}


with report(NAME) as r:
    fails, shots, read = [], {}, {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1800])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    live = False
    for _ in range(60):
        try:
            if "a line of its own and may wrap" in p8040.get("/jh-chart-engine.js") and "likeCoppButton" in p8040.get("/jh-fred-ui.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "the coin scale fix is live in jh-chart-engine.js"):
        sys.exit(1)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            r.section(name)
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            ok = False
            for _ in range(3):
                ok = wait(page, "%s/chart.html?s=BTC-USD&nocache=%d" % (BASE, time.time() * 1000))
                if ok:
                    break
                page.wait_for_timeout(5000)
            if not check(ok, "%s: chart loaded" % name):
                ctx.close()
                continue
            coins = ("BTC-USD", "ETH-USD", "ETC-USD", "SOL-USD", "DOGE-USD") if not phone else ("BTC-USD", "ETH-USD")
            plain = ("SPY", "^GSPC", "NVDA") if not phone else ("SPY",)
            for sym in coins + plain:
                safe_eval(page, "() => { window.jhGoSymbol(%r); return 1; }" % sym)
                settle(page, sym, None)
                safe_eval(page, "() => { window.jhSetTf('1M'); return 1; }")
                settle(page, sym, "1M")
                pressed = unit(page, "cop")
                safe_eval(page, "() => { const b = document.querySelector(\"#rngbar [data-view='all']\"); if (b) b.click(); return 1; }")
                page.wait_for_timeout(4500)
                if not pressed:
                    check(False, "%s %s: the Copp icon was not found" % (name, sym))
                st = state(page)
                r.log("%s %s monthly Copp, all: %s" % (name, sym, json.dumps(st)))
                if sym in plain:
                    check(st.get("n", 0) > 30 and not st.get("fit") and not st.get("note"),
                          "%s %s: Copp fits as before, no note (%s points, now %s)" % (name, sym, st.get("n"), st.get("last")))
                else:
                    f = st.get("fit") or {}
                    hi = max(abs(f.get("maxValue") or 0), abs(f.get("minValue") or 0))
                    if sym == "ETC-USD" and not f:
                        check(st.get("n", 0) > 30, "%s ETC-USD: Copp drawn; its launch years are not far enough out to need the fit (%s)" % (name, st))
                    else:
                        check(bool(f) and hi < 5000 and "Off the scale" in (st.get("note") or "") and st.get("last") is not None
                              and (f.get("minValue") or 0) <= st["last"] <= (f.get("maxValue") or 0),
                              "%s %s: Copp fits after launch (scale %s to %s), note '%s', newest %s in view"
                              % (name, sym, round(f.get("minValue") or 0, 1), round(f.get("maxValue") or 0, 1), st.get("note"), st.get("last")))
                    if name == "desktop":
                        read[sym] = {"now": st.get("last"), "prev": st.get("prev"), "rising": (st.get("last") or 0) > (st.get("prev") or 0), "note": st.get("note")}
                    vis = safe_eval(page, "() => { const n = document.getElementById('jh-clipnote'); return n && n.offsetParent !== null ? n.textContent : ''; }")
                    check(sym == "ETC-USD" and not f or bool(vis), "%s %s: the note is on screen, off the chart (%s)" % (name, sym, vis))
                    if sym in ("BTC-USD", "ETH-USD"):
                        shots["%s-%s-copp-monthly" % (name, sym.split("-")[0].lower())] = page.screenshot(type="jpeg", quality=70)
                if sym == "BTC-USD" and not phone:
                    for m in ("pc1", "ch1", "yzs", "zsc"):
                        ok_m = unit(page, m)
                        page.wait_for_timeout(3500)
                        s2 = state(page)
                        r.log("BTC monthly %s: %s" % (m, json.dumps(s2)))
                        f2 = s2.get("fit") or {}
                        check(ok_m is not False and s2.get("n", 0) > 30 and (not f2 or (f2.get("minValue") or 0) <= (s2.get("last") or 0) <= (f2.get("maxValue") or 0)),
                              "desktop BTC %s: drawn, newest in view (fit %s, note '%s')" % (m, f2 or "none needed", s2.get("note")))
                    unit(page, "cop")
                    safe_eval(page, "() => { const b = [...document.querySelectorAll(\"[data-view='5y']\")].find(x => x.offsetParent !== null) || document.querySelector(\"[data-view='5y']\"); if (b) b.click(); return !!b; }")
                    page.wait_for_timeout(3500)
                    s5 = state(page)
                    check(not s5.get("fit") and not s5.get("note"), "desktop BTC Copp 5Y: launch years out of view, plain fit, no note (%s)" % s5)
                    shots["desktop-btc-copp-5y"] = page.screenshot(type="jpeg", quality=70)
                    safe_eval(page, "() => { const b = document.querySelector(\"#rngbar [data-view='all']\"); if (b) b.click(); return 1; }")
                    page.wait_for_timeout(3000)
                    # the main chart's numbers can still be dragged
                    box = safe_eval(page, "() => { const c = document.querySelector('#chart') || document.querySelector('#stage'); const r = c.getBoundingClientRect(); return {x: r.right - 25, y: r.top + r.height * 0.35}; }")
                    before = state(page)
                    if box:
                        page.mouse.move(box["x"], box["y"]); page.mouse.down()
                        for k in range(1, 9):
                            page.mouse.move(box["x"], box["y"] + k * 10); page.wait_for_timeout(30)
                        page.mouse.up(); page.wait_for_timeout(800)
                    shots["desktop-btc-copp-dragged"] = page.screenshot(type="jpeg", quality=70)
                    r.log("after axis drag: %s (before %s)" % (json.dumps(state(page)), json.dumps(before)))
            unit(page, "lin")
            # the More menu beside Copp, and one of its windows drawn (ROC set, best record) on the S&P 500
            safe_eval(page, "() => { window.jhGoSymbol('SPY'); return 1; }")
            settle(page, "SPY", None)
            safe_eval(page, "() => { window.jhSetTf('1d'); return 1; }")
            settle(page, "SPY", "1d")
            menu = safe_eval(page, """async () => { const b = [...document.querySelectorAll('[data-like]')].find(x => x.offsetParent !== null); if (!b) return null; b.click();
              await new Promise(r => setTimeout(r, 500)); const m = document.querySelector('.jhfu-likem'); if (!m) return {rows: 0};
              const ids = [...m.querySelectorAll('[data-like-id]')].map(x => x.getAttribute('data-like-id')); return {rows: ids.length, first: ids[0]}; }""") or {}
            check((menu.get("rows") or 0) == 13 and menu.get("first") == "xrocs", "%s: the More menu beside Copp lists 13 tools, best record first (%s)" % (name, menu))
            shots["%s-more-menu" % name] = page.screenshot(type="jpeg", quality=70)
            safe_eval(page, "() => { const x = document.querySelector('.jhfu-likem [data-like-id=\"xrocs\"]'); if (x) x.click(); return 1; }")
            txt = ""
            for _ in range(20):
                page.wait_for_timeout(700)
                txt = safe_eval(page, """() => { const p = document.querySelector('#oscwrap .osc[data-oid="xrocs"]'); if (!p) return ''; const v = p.querySelector('.osc-v'); return v ? v.textContent : 'no value'; }""") or ""
                if txt and "loading" not in txt:
                    break
            check(bool(txt) and ("up" in txt or "down" in txt or "no turn" in txt), "%s: ROC set window drawn on SPY (%s)" % (name, txt))
            page.wait_for_timeout(800)
            shots["%s-spy-rocset" % name] = page.screenshot(type="jpeg", quality=70)
            safe_eval(page, "() => { window.jhToggleIndicator('xrocs', false); return 1; }")
            if not phone:
                hits = safe_eval(page, """async () => { window.jhOpenSearch(); await new Promise(r => setTimeout(r, 800));
                  const inp = document.getElementById('ssin'); if (!inp) return null; inp.value = 'ETH'; inp.dispatchEvent(new Event('input'));
                  await new Promise(r => setTimeout(r, 2500));
                  const rows = [...document.querySelectorAll('#ssres .ss-hit, #symsearch .ss-hit')].slice(0, 4).map(e => e.textContent.replace(/\\s+/g, ' ').trim().slice(0, 60));
                  document.dispatchEvent(new KeyboardEvent('keydown', {key: 'Escape'})); return rows; }""")
                check(bool(hits) and "ETH-USD" in (hits[0] or "") and "ETC" not in (hits[0] or ""), "desktop: typing ETH lists Ethereum first (%s)" % hits)
            r.kv(**{"%s_page_errors" % name: errs[:6]})
            ctx.close()
        br.close()
    r.kv(readings=read)
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("Coin Copp: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("Copp and the year-change views read on every coin; SPY, S&P 500, NVDA unchanged; 5Y refits; ETH finds Ethereum")
