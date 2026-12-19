"""ops 11203 - live proof that every Quant icon shows its window (Khalid, 2026-12-19 14:37-14:40 UTC: "Trebd breaks cusum dont
work", "Cvar dont work", "Hurst dont work", "Garch dont work", "Volt dont work", "Mom dont work").

Cause: only six indicator windows fit under chart.html and they were taken in list order, so a Quant icon pressed with six
windows already open turned blue and drew nothing. jhToggleIndicator now closes the oldest icon window to make room and
scrolls the new window into view.

In a real browser (desktop 1440x900 and phone 390x844): SPY daily with six windows already open, a real press on all 21 Quant
window icons in a row; each must show its own window with a readout, in view, six windows at most. Then each of the 21 windows
alone on SPY, NVDA, BTCUSD, EURUSD (daily), ^GSPC weekly and NVDA hourly: readout text recorded, faults listed. Icon hovers
carry the tested record. quant-tools.html sections render. Screenshots in SHOT blocks. Changes nothing.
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

NAME = "ops_11203_quant_icons_all_live"
BASE = "https://justhodl.ai"
QIDS = ["xmom", "xvt", "xgarch", "xreg", "xhurst", "xcarry", "xcvar", "xvrp", "xcorr", "xcusum", "xcred", "xpain", "xfrag",
        "xpick", "xcal", "xvts", "xskew", "xrai", "xval", "xliq", "xscore"]
FILL = ["rsi", "macd", "stoch", "atr", "cci", "obv"]
BAD = ("could not", "NaN", "undefined", "Infinity", "null", "error")
PANE = """(id) => { const p = document.querySelector("#oscwrap .osc[data-oid='" + id + "']"); if (!p) return null;
  const v = p.querySelector('.osc-v'), r = p.getBoundingClientRect(), w = document.getElementById('oscwrap').getBoundingClientRect();
  return {read: v ? v.textContent : '', tip: v ? (v.title || '') : '', canvas: p.querySelectorAll('canvas').length,
          inview: r.top < Math.min(window.innerHeight, w.bottom) - 20 && r.bottom > Math.max(0, w.top) + 20,
          n: document.querySelectorAll('#oscwrap .osc[data-oid]').length}; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 30 && window.JHQuant && window.jhToggleIndicator && document.querySelector('#legend .jhfu-qt'))") is True:
            page.wait_for_timeout(2500)
            return True
        page.wait_for_timeout(1000)
    return False


def read_pane(page, pid, secs=40):
    p = None
    for _ in range(secs):
        p = page.evaluate(PANE, pid)
        if p and p.get("read") and "loading" not in p["read"].lower():
            break
        page.wait_for_timeout(1000)
    return p


with report(NAME) as r:
    fails, shots, matrix = [], {}, {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("1. site serves the fix")
    live = False
    for _ in range(60):
        try:
            if "function paneRoomFor(it)" in p8040.get("/jh-chart-engine.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves the engine with paneRoomFor"):
        sys.exit(1)

    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))

            r.section("%s: all 21 icons in a row on SPY with six windows already open" % name)
            if not check(wait(page, "%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000)), "%s: chart loaded" % name):
                continue
            for pid in QIDS:
                safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
            for pid in FILL:
                safe_eval(page, "() => window.jhToggleIndicator('%s', true)" % pid)
            page.wait_for_timeout(1500)
            tips = safe_eval(page, "() => [].map.call(document.querySelectorAll('#legend .jhfu-qt [data-q]'), b => [b.getAttribute('data-q'), (b.title||'').length, /Verdict|record|Tested|tested/.test(b.title||'')])") or []
            r.log("%s icon hovers: %s" % (name, json.dumps(tips)[:1500]))
            check(len(tips) >= 22 and all(t[2] for t in tips), "%s: all %d Quant icons carry their tested record on hover" % (name, len(tips)))
            row = []
            for pid in QIDS:
                try:
                    (page.tap if phone else page.click)("#legend .jhfu-qt [data-q='ind:%s']" % pid, timeout=8000)
                except Exception as e:  # noqa: BLE001
                    row.append([pid, "press failed: " + str(e)[:80]])
                    fails.append("%s: press on %s failed" % (name, pid))
                    continue
                page.wait_for_timeout(900)
                p = read_pane(page, pid, 30)
                ok = bool(p and p.get("read") and p.get("canvas", 0) >= 1 and p.get("inview") and p.get("n", 9) <= 6)
                row.append([pid, (p or {}).get("read", "NO WINDOW")[:90], (p or {}).get("inview"), (p or {}).get("n")])
                if not ok:
                    fails.append("%s: %s pressed after six windows, shown=%s" % (name, pid, json.dumps(p)[:200] if p else "no window"))
                if pid in ("xcusum", "xcvar", "xliq"):
                    shots["%s-row-%s" % (name, pid)] = page.screenshot(type="jpeg", quality=55)
            r.log("%s in-a-row presses: %s" % (name, json.dumps(row)[:4000]))
            check(all(len(x) == 4 and x[1] != "NO WINDOW" and x[2] for x in row), "%s: every one of 21 Quant icons pressed in a row showed its window in view" % name)
            toast = safe_eval(page, "() => (document.getElementById('toast')||{}).textContent||''")
            r.log("%s last note: %s" % (name, toast))
            for pid in QIDS + FILL:
                safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)

            if phone:
                r.kv(phone_page_errors=errs[:6])
                continue
            r.section("each window alone across symbols and timeframes")
            for sym, tf in (("SPY", "1d"), ("NVDA", "1d"), ("BTCUSD", "1d"), ("EURUSD", "1d"), ("%5EGSPC", "1w"), ("NVDA", "1h")):
                key = "%s-%s" % (sym.replace("%5E", "^"), tf)
                if not wait(page, "%s/chart.html?s=%s&tf=%s&nocache=%d" % (BASE, sym, tf, time.time() * 1000)):
                    check(False, "%s chart did not load" % key)
                    continue
                for pid in QIDS + FILL:
                    safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
                res = {}
                for pid in QIDS:
                    safe_eval(page, "() => window.jhToggleIndicator('%s', true)" % pid)
                    p = read_pane(page, pid, 25)
                    rd = (p or {}).get("read", "")
                    res[pid] = rd[:110] if p else "NO WINDOW"
                    if not p or not rd or any(b in rd for b in BAD):
                        fails.append("%s %s: %s" % (key, pid, rd[:120] if p else "no window"))
                    safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
                    page.wait_for_timeout(300)
                matrix[key] = res
                r.log("%s: %s" % (key, json.dumps(res)[:4000]))
            r.kv(desktop_page_errors=errs[:8])
            if [e for e in errs if "quant" in e.lower() or "pane" in e.lower()]:
                fails.append("page errors %s" % errs[:3])

            r.section("quant-tools.html")
            page.goto("%s/quant-tools.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(9000)
            secs = safe_eval(page, "() => [].map.call(document.querySelectorAll('section[id^=s-]'), s => [s.id, s.innerText.length])") or []
            r.log("sections: %s" % json.dumps(secs))
            check(len(secs) >= 10 and all(n > 40 for _, n in secs), "quant-tools.html: %d sections with content" % len(secs))
            shots["quant-tools-page"] = page.screenshot(type="jpeg", quality=55)
        br.close()

    r.section("matrix")
    r.log("MATRIX " + json.dumps(matrix))
    for k, v in shots.items():
        r.log("SHOT %s %s" % (k, base64.b64encode(v).decode()))
    r.kv(fails=fails[:40], n_fails=len(fails))
    if fails:
        r.fail("%d problems: %s" % (len(fails), "; ".join(fails[:12])))
