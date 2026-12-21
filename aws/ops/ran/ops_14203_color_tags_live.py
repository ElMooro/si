"""ops 14203 - live proof (after the markets / economic series split and paced quotes) of colour tags in the economic calendar (Khalid, 2026-12-21 19:08 UTC: "In Economic calendar i should
be able to color tag anyone i want also i should be able to see all the tickers and data based on color tag. For ex: i should
have a watchlist that have everything i tagged red etc").

  1. waits for the site to serve jh-color-tags.js 1.0.0, the new econ-calendar.html and jh-tv-watchlist.js with colorTag.
  2. in a real browser (desktop 1440, phone 390), fresh profile, not signed in:
     - every release on econ-calendar.html has a tag dot; the bar shows seven colours;
     - tagging a release red (dot -> picker -> red) marks the row, counts it, and puts its chart series in the red list;
     - the red watchlist shows that series with live data, plus the release with its next date and consensus;
     - a ticker flagged red on the chart (S&P 500 and NVDA) shows in the calendar's red watchlist, S&P 500 first;
     - "Tagged only" keeps only tagged releases;
     - chart.html#wl=flag:red opens the chart watchlist on the red list holding the tagged series;
     - with the chart open in one tab, a tag made on the calendar in another tab reaches the chart's open watchlist;
     - removing the release tag clears it and its series.
     Screenshots in SHOT blocks.
Changes nothing outside the throwaway browser profile.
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

NAME = "ops_14203_color_tags_live"
BASE = "https://justhodl.ai"

FIRST_TAGGABLE = """() => {
  const rows = [].slice.call(document.querySelectorAll('#root table tr.go'));
  for (const tr of rows) { const d = tr.querySelector('.jh-ctag[data-tag-i]'); const cty = tr.querySelector('.cty:not(td)');
    const evt = tr.querySelector('.t1, .evt'); if (d && evt && !d.classList.contains('set')) return {i: d.dataset.tagI, sym: tr.dataset.sym, event: evt.textContent, country: cty ? cty.textContent : ''}; }
  return null; }"""
STATE = """(sym) => { const T = window.JHColorTags; if (!T) return null; const D = T.get(); const L = T.list('red');
  return {flag: (D.flags || {})[sym] || '', red_tickers: L.tickers, red_events: L.events.map(e => e.title), counts: T.counts(D).red}; }"""

with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("1. site serves the tag module, the calendar and the watchlist hook")
    live = False
    for _ in range(80):
        try:
            if 'version: "1.0.1"' in p8040.get("/jh-color-tags.js") and "pumpQuotes" in p8040.get("/econ-calendar.html") \
                    and "colorTag: function (mut)" in p8040.get("/jh-tv-watchlist.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves jh-color-tags.js 1.0.1, econ-calendar.html with colour lists and jh-tv-watchlist.js colorTag"):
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
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            press = page.tap if phone else page.click
            try:
                r.section(name + " econ-calendar.html")
                page.goto("%s/econ-calendar.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                info = None
                for _ in range(60):
                    info = safe_eval(page, "() => ({dots: document.querySelectorAll('#root .jh-ctag[data-tag-i]').length, rows: document.querySelectorAll('#root table tr').length, chips: document.querySelectorAll('.tagbar [data-tagc]').length, mod: !!window.JHColorTags})")
                    if info and info.get("dots", 0) >= 5:
                        break
                    page.wait_for_timeout(1000)
                r.log("%s first look: %s" % (name, info))
                check(bool(info) and info.get("dots", 0) >= 5 and info.get("chips") == 7, "%s: every release has a tag dot and the bar shows 7 colours: %s" % (name, info))
                shots["%s-1-calendar" % name] = page.screenshot(type="jpeg", quality=60)

                tgt = safe_eval(page, FIRST_TAGGABLE)
                r.log("%s target: %s" % (name, tgt))
                if not check(bool(tgt) and tgt.get("sym"), "%s: a release with a chart to tag: %s" % (name, tgt)):
                    raise RuntimeError("no taggable release")
                press(".jh-ctag[data-tag-i='%s']" % tgt["i"], timeout=8000)
                page.wait_for_selector(".jh-ctag-pop button[data-c='red']", timeout=8000)
                shots["%s-2-picker" % name] = page.screenshot(type="jpeg", quality=60)
                press(".jh-ctag-pop button[data-c='red']", timeout=8000)
                page.wait_for_timeout(800)
                st = safe_eval(page, STATE, tgt["sym"]) or {}
                row = safe_eval(page, "(sym) => { const tr = document.querySelector('#root table tr.go[data-sym=\"' + sym + '\"]'); const d = tr && tr.querySelector('.jh-ctag'); return tr ? {stripe: tr.style.boxShadow, set: !!(d && d.classList.contains('set')), chip: (document.querySelector('.tagbar [data-tagc=red] b') || {}).textContent} : null; }", tgt["sym"]) or {}
                r.log("%s after red: %s %s" % (name, st, row))
                check(st.get("flag") == "red" and tgt["sym"] in (st.get("red_tickers") or []) and len(st.get("red_events") or []) >= 1 and row.get("set") and "inset" in (row.get("stripe") or "") and row.get("chip") not in (None, "0"),
                      "%s: a release tagged red is marked, counted, and its series %s joins the red list" % (name, tgt["sym"]))

                r.section(name + " a ticker flagged on the chart joins the calendar's red watchlist")
                ch = ctx.new_page()
                ch.on("pageerror", lambda e: errs.append("chart: " + str(e)[:160]))
                ch.goto("%s/chart.html?nocache=%d#wl=flag:red" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                wl = None
                for _ in range(60):
                    wl = safe_eval(ch, "(sym) => { const w = window.JHTvWatchlist; const d = w && w._data && w._data(); return d && window.JHColorTags ? {active: d.active, name: w.activeName(), has: (d.flags || {})[sym] || ''} : null; }", tgt["sym"])
                    if wl and wl.get("active") == "flag:red":
                        break
                    ch.wait_for_timeout(1000)
                check(bool(wl) and wl.get("active") == "flag:red" and wl.get("has") == "red" and "Red" in (wl.get("name") or ""), "%s: chart.html#wl=flag:red opens the chart watchlist on the red list with the tagged series: %s" % (name, wl))
                ch.wait_for_timeout(2500)
                shots["%s-3-chart-red-list" % name] = ch.screenshot(type="jpeg", quality=60)
                safe_eval(ch, "() => { window.JHColorTags.set({k:'t', sym:'NVDA'}, 'red'); window.JHColorTags.set({k:'t', sym:'SPY'}, 'red'); return true; }")
                ch.wait_for_timeout(1200)
                # the calendar tab was open the whole time: the chart's save must reach it, and its own tag must still be there
                page.wait_for_timeout(1500)
                both = safe_eval(page, STATE, tgt["sym"]) or {}
                check({"NVDA", "SPY", tgt["sym"]} <= set(both.get("red_tickers") or []), "%s: tickers flagged red on the chart reach the open calendar, its own tag kept: %s" % (name, both.get("red_tickers")))

                r.section(name + " the red watchlist with live data")
                page.bring_to_front()
                press(".tagbar [data-tagc='red']", timeout=8000)
                cw = None
                for _ in range(90):
                    cw = safe_eval(page, """() => { const w = document.getElementById('cwl'); if (!w) return null;
                        const rows = [].slice.call(w.querySelectorAll('.cwl-m tbody tr.go')).map(tr => ({sym: tr.dataset.sym, last: (tr.children[2] || {}).textContent}));
                        const head = w.querySelector('.cwl-m tr'); const econ = w.querySelectorAll('.cwl-e tbody tr.go').length;
                        return {title: (w.querySelector('h3') || {}).textContent, rows, econ, head_first: !!(head && head.querySelector('th')), rel: w.querySelectorAll('.cwl-r tr').length, open: !!w.querySelector('[data-openwl=red]')}; }""")
                    if cw and cw.get("rows") and all(x.get("last") not in ("\u2026", "") for x in cw["rows"]):
                        break
                    page.wait_for_timeout(1000)
                r.log("%s red watchlist: %s" % (name, json.dumps(cw)[:1500]))
                syms = [x.get("sym") for x in (cw or {}).get("rows") or []]
                priced = [x for x in (cw or {}).get("rows") or [] if x.get("last") and x.get("last") not in ("\u2014", "\u2026")]
                check(bool(cw) and syms[:1] == ["SPY"] and "NVDA" in syms and tgt["sym"] in syms and len(priced) >= max(3, int(0.3 * len(syms))) and cw.get("rel", 0) >= 2 and cw.get("open") and cw.get("head_first"),
                      "%s: the red watchlist's markets list SPY first under the column titles, NVDA and the release's series with live prices (%d of %d priced), economic series apart (%s), and the release" % (name, len(priced), len(syms), (cw or {}).get("econ")))
                page.evaluate("() => { const e = document.getElementById('cwl'); if (e) e.scrollIntoView({block:'start'}); }")
                page.wait_for_timeout(500)
                shots["%s-4-red-watchlist" % name] = page.screenshot(type="jpeg", quality=60)

                press(".tagbar [data-tagonly]", timeout=8000)
                page.wait_for_timeout(600)
                only = safe_eval(page, "() => { const rows = [].slice.call(document.querySelectorAll('#root > table tr.go, #root table tr.go')).filter(tr => !tr.closest('#cwl')); return {n: rows.length, untagged: rows.filter(tr => !tr.querySelector('.jh-ctag.set')).length}; }") or {}
                check(only.get("n", 0) >= 1 and only.get("untagged") == 0, "%s: Tagged only keeps only tagged releases: %s" % (name, only))
                shots["%s-5-tagged-only" % name] = page.screenshot(type="jpeg", quality=60)
                press(".tagbar [data-tagonly]", timeout=8000)

                r.section(name + " removing the tag")
                page.wait_for_timeout(500)
                safe_eval(page, "(sym) => { const tr = [].slice.call(document.querySelectorAll('#root table tr.go[data-sym=\"' + sym + '\"]')).filter(t => !t.closest('#cwl'))[0]; const d = tr && tr.querySelector('.jh-ctag[data-tag-i]'); if (d) d.setAttribute('id', 'jh-proof-dot'); return !!d; }", tgt["sym"])
                press("#jh-proof-dot", timeout=8000)
                page.wait_for_selector(".jh-ctag-pop button[data-c='']", timeout=8000)
                press(".jh-ctag-pop button[data-c='']", timeout=8000)
                page.wait_for_timeout(800)
                gone = safe_eval(page, STATE, tgt["sym"]) or {}
                check(gone.get("flag") == "" and tgt["sym"] not in (gone.get("red_tickers") or []) and "NVDA" in (gone.get("red_tickers") or []),
                      "%s: removing the release tag clears it and its series, other red tickers stay: %s" % (name, gone))
                ch.wait_for_timeout(1500)
                chg = safe_eval(ch, "(sym) => { const d = window.JHTvWatchlist._data(); return (d.flags || {})[sym] || ''; }", tgt["sym"])
                check(chg == "", "%s: the open chart drops it too: %r" % (name, chg))
                ch.close()
            except Exception as e:  # noqa: BLE001
                fails.append("%s: %s" % (name, str(e)[:240]))
                r.fail("%s: %s" % (name, str(e)[:400]))
            r.kv(**{"%s_errors" % name: errs[:6]})
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()

    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("colour tags live: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("colour tags live: tag dots, picker, red watchlist with live data, chart list, cross-tab, removal, desktop and phone")
