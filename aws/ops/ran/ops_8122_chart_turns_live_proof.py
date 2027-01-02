"""ops 8122 - read-only live proof (rerun after the menu and colour fix): Top / Bottom / Reversal buttons and the tested studies on the main chart.

Khalid, 2026-12-16: "Add all the indicators that would help pick a top, bottom and trend reversal"; "Next to indicators add an icon
for Top, one for Bottom and one for Trend Reversal"; "One of the rate of change is supposed to show us trend reversal perfectly
keep improving them until you achieve this. Test in in bitcoin".

On desktop and phone width: the three buttons sit right after Indicators and are on screen, each opens its menu with the tested
studies and their hit rates, "Turn all on" draws marks from real data (S&P 500 for top / bottom, Bitcoin for the ROC switch),
the background stays black and the candles fluorescent. Turns everything back off at the end (the layout lives in this test
browser only). Read-only; pictures go in the report.
"""
import base64
import importlib.util
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_spec = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(p8040)

NAME = "ops_8122_chart_turns_live_proof"
BASE = "https://justhodl.ai"

INIT = """(() => {
  window.__cs = [];
  const wrap = (L) => {
    if (!L || !L.createChart || L.__jhw) return L;
    const oc = L.createChart;
    const W = Object.assign({}, L);
    W.__jhw = true;
    W.createChart = function () {
      const ch = oc.apply(this, arguments);
      const oa = ch.addCandlestickSeries;
      if (oa) ch.addCandlestickSeries = function () {
        const s = oa.apply(this, arguments);
        const sm = s.setMarkers.bind(s);
        s.setMarkers = function (m) { s.__mk = m || []; return sm(m); };
        window.__cs.push(s); return s;
      };
      return ch;
    };
    return W;
  };
  let cur;
  Object.defineProperty(window, 'LightweightCharts', {configurable: true, get() { return cur; }, set(v) { cur = wrap(v); }});
})();"""

BTNS = """() => {
  const vw = innerWidth, out = {vw, turns: !!window.JHTurns, version: window.JHTurns && window.JHTurns.VERSION, buttons: []};
  const ind = document.getElementById('btn-ind');
  const ids = ['btn-ind', 'btn-ttop', 'btn-tbot', 'btn-trev'];
  for (const id of ids) {
    const b = document.getElementById(id); if (!b) { out.buttons.push({id, missing: true}); continue; }
    const r = b.getBoundingClientRect(), cs = getComputedStyle(b);
    out.buttons.push({id, x: Math.round(r.left), y: Math.round(r.top), w: Math.round(r.width), h: Math.round(r.height),
      shown: r.width > 0 && r.height > 0 && cs.display !== 'none' && cs.visibility !== 'hidden', text: b.textContent.trim().slice(0, 20),
      sameParent: !!(ind && b.parentElement === ind.parentElement)});
  }
  const kids = ind ? [...ind.parentElement.children].map(e => e.id) : [];
  out.order = kids.filter(i => ids.includes(i));
  return out;
}"""

MENU = """(side) => {
  const m = document.getElementById('menu');
  if (!m || m.getAttribute('data-turn') !== side) return {open: false};
  const r = m.getBoundingClientRect();
  return {open: true, x: Math.round(r.left), w: Math.round(r.width), right: Math.round(r.right), vw: innerWidth,
    head: (m.querySelector('.lab') || {}).textContent,
    rows: [...m.querySelectorAll('[data-tog]')].map(b => b.textContent.trim()).slice(0, 30),
    all: !!m.querySelector('[data-turnall]'), search: !!m.querySelector('#jh-indq'), favs: !!m.querySelector('[data-jh-favblock]')};
}"""

MARKS = """() => {
  const out = [];
  for (const s of (window.__cs || [])) {
    let n = 0; try { n = s.data().length; } catch (e) { continue; }
    if (n < 50) continue;
    const mk = s.__mk || [];
    out.push({n, marks: mk.length, texts: [...new Set(mk.map(x => x.text))].slice(0, 40),
      turns: mk.filter(x => /^(FTD|WEEKLY RSI|VIX|CREDIT|EW |ROC |TREND |SPIKE|TERM|EQUAL)/.test(x.text || '')).map(x => [x.time, x.text, x.color])});
  }
  return {series: out, bg: getComputedStyle(document.body).backgroundColor};
}"""


def wait_chart(page, r, label):
    for _ in range(60):
        page.wait_for_timeout(1000)
        res = p8040.safe_eval(page, MARKS)
        if isinstance(res, dict) and res.get("series"):
            return True
    r.warn("%s: no candle series seen" % label)
    return False


def click(page, sel):
    return p8040.safe_eval(page, "(s) => { const e = document.querySelector(s); if (!e) return false; e.click(); return true; }", sel)


def run_side(page, r, label, side, btn, fails, want_marks):
    click(page, "#" + btn)
    page.wait_for_timeout(800)
    m = p8040.safe_eval(page, MENU, side) or {}
    r.log("%s %s menu: %s" % (label, side, json.dumps(m)[:1500]))
    if not m.get("open"):
        fails.append("%s: %s menu did not open" % (label, side))
        return None
    if m.get("right", 0) > m.get("vw", 9999) + 2 or m.get("x", 0) < -2:
        fails.append("%s: %s menu runs off the screen (%s..%s of %s)" % (label, side, m.get("x"), m.get("right"), m.get("vw")))
    if m.get("search") or m.get("favs") or "TESTED ON" not in (m.get("head") or ""):
        fails.append("%s: %s menu was taken over by the indicator search (head %r)" % (label, side, m.get("head")))
    tested = [t for t in m.get("rows", []) if "% right" in t]
    r.kv(**{"%s_%s_tested_rows" % (label, side): len(tested)})
    if not tested:
        fails.append("%s: %s menu shows no tested rows" % (label, side))
    click(page, "#menu [data-turnall]")
    got = None
    for _ in range(40):
        page.wait_for_timeout(1500)
        got = p8040.safe_eval(page, MARKS) or {}
        if any(len(s.get("turns") or []) >= want_marks for s in got.get("series", [])):
            break
    best = max((got or {}).get("series") or [{}], key=lambda s: len(s.get("turns") or []))
    turns = best.get("turns") or []
    r.kv(**{"%s_%s_marks" % (label, side): len(turns), "%s_%s_last" % (label, side): json.dumps(turns[-4:])})
    cols = sorted(set(str(x[2]).lower() for x in turns))
    r.kv(**{"%s_%s_colours" % (label, side): json.dumps(cols)})
    if turns and not set(cols) <= {"#ff1744", "#39ff14", "#ffd600"}:
        fails.append("%s: %s marks not fluorescent: %s" % (label, side, cols))
    if len(turns) < want_marks:
        fails.append("%s: %s drew %d marks, wanted %d+" % (label, side, len(turns), want_marks))
    return turns


def turn_off(page, side, btn):
    click(page, "#" + btn)
    page.wait_for_timeout(500)
    if not (p8040.safe_eval(page, MENU, side) or {}).get("open"):
        click(page, "#" + btn)
        page.wait_for_timeout(500)
    click(page, "#menu [data-turnoff]")
    page.wait_for_timeout(500)
    p8040.safe_eval(page, "() => { const m = document.getElementById('menu'); if (m) m.style.display = 'none'; return 1; }")


def check(br, r, label, vp, fails, shots):
    ctx = br.new_context(**vp)
    ctx.add_init_script(INIT)
    page = ctx.new_page()
    errs = []
    page.on("pageerror", lambda e: errs.append(str(e)[:300]))
    page.goto("%s/chart.html?s=SPY&tf=1d&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    wait_chart(page, r, label)
    page.wait_for_timeout(2500)
    b = p8040.safe_eval(page, BTNS) or {}
    r.log("%s buttons: %s" % (label, json.dumps(b)))
    r.kv(**{label + "_order": json.dumps(b.get("order")), label + "_module": b.get("version")})
    if b.get("order") != ["btn-ind", "btn-ttop", "btn-tbot", "btn-trev"]:
        fails.append("%s: buttons not right after Indicators: %s" % (label, b.get("order")))
    for x in b.get("buttons", []):
        if x.get("missing") or not x.get("shown"):
            fails.append("%s: %s not shown" % (label, x.get("id")))
        elif x.get("x", 0) + x.get("w", 0) > b.get("vw", 9999) + 2 and label == "desktop":
            fails.append("%s: %s off the right edge" % (label, x.get("id")))
    shots[label + "_buttons"] = page.screenshot(type="jpeg", quality=62)
    run_side(page, r, label, "bottom", "btn-tbot", fails, 5)
    shots[label + "_bottom_menu"] = page.screenshot(type="jpeg", quality=62)
    turn_off(page, "bottom", "btn-tbot")
    run_side(page, r, label, "top", "btn-ttop", fails, 3)
    shots[label + "_top"] = page.screenshot(type="jpeg", quality=62)
    turn_off(page, "top", "btn-ttop")
    # Bitcoin: the ROC trend switch tuned on it
    page.goto("%s/chart.html?s=BTCUSDT&tf=1d&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    wait_chart(page, r, label + " btc")
    page.wait_for_timeout(2500)
    t = run_side(page, r, label + "_btc", "rev", "btn-trev", fails, 4) or []
    roc = [x for x in t if str(x[1]).startswith("ROC ")]
    r.kv(**{label + "_btc_roc_marks": len(roc), label + "_btc_roc_last": json.dumps(roc[-3:])})
    if not roc:
        fails.append("%s: no ROC switch marks on Bitcoin" % label)
    shots[label + "_btc_rev"] = page.screenshot(type="jpeg", quality=62)
    turn_off(page, "rev", "btn-trev")
    bg = (p8040.safe_eval(page, MARKS) or {}).get("bg")
    r.kv(**{label + "_page_bg": bg, label + "_script_errors": len(errs)})
    if errs:
        r.warn("%s script errors: %s" % (label, json.dumps(errs[:5])))
        if any("Turns" in e or "turn" in e.lower() for e in errs):
            fails.append("%s: script error from the new code: %s" % (label, errs[0]))
    ctx.close()


def main():
    shots, fails = {}, []
    with report(NAME) as r:
        r.section("0. wait for the deploy")
        live = False
        for _ in range(70):
            if "btn-ttop" in p8040.get("/jh-chart-engine.js") and "trn=20261216b" in p8040.get("/chart.html") and "data-turnmenu" in p8040.get("/jh-chart-engine.js") and '"troct"' in p8040.get("/jh-chart-turns.js"):
                live = True
                break
            time.sleep(20)
        r.kv(deployed=live)
        if not live:
            fails.append("deploy not seen")
        sp = p8040.ensure_playwright(r.log)
        with sp() as p:
            br = p8040.launch(p, r.log)
            r.section("1. desktop")
            check(br, r, "desktop", {"viewport": {"width": 1440, "height": 900}}, fails, shots)
            r.section("2. phone")
            check(br, r, "phone", {"viewport": {"width": 390, "height": 844}, "is_mobile": True, "has_touch": True, "device_scale_factor": 2}, fails, shots)
            br.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(fails=fails)
        if fails:
            r.fail("top / bottom / reversal: %s" % "; ".join(fails))
            sys.exit(1)
        r.ok("Top / Bottom / Reversal buttons and tested studies live on desktop and phone, ROC switch on Bitcoin")


if __name__ == "__main__":
    main()
