"""ops 7066 - read-only: every desk that carries the world map has a button on the chart, on the live site, in a
real browser. Re-runnable. Nothing is written, nothing is invoked.

Khalid, 2026-11-29 18:45 ET, after the map went on these desks: "now add an icon for every single of these engines on
chart.html".  Ten had none; Money flow (Flow) and the Dollar map (Dollar) had theirs and are as they were.

  1. chart.html as served names the new address of the bar's two scripts, and those scripts carry the ten
  2. in a real browser: the ten stand right after Global markets, in the order of his list, each under its name,
     shown; the 48 that were there are where they were; nothing reaches past the window (1600 px and 1366 px)
  3. a real click on each of the twelve opens its desk inside the chart, with its world map drawn; the window's
     title and its "Open page" link are that desk's; the cross closes it and the chart is still there

Rehearsal against a local copy: WD_PROOF_REHEARSAL=http://127.0.0.1:<port> (the charting library is then read from
WD_PROOF_LIB, a file), WD_PROOF_ONLY=btn-a,btn-b for a few buttons.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import os
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7066_world_desk_buttons_live_proof"
REHEARSAL = os.environ.get("WD_PROOF_REHEARSAL", "").rstrip("/")
LIB = os.environ.get("WD_PROOF_LIB", "")
ONLY = [x for x in os.environ.get("WD_PROOF_ONLY", "").split(",") if x]
BASE = REHEARSAL or "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
BUST = "&gm=20261129&wd=20261129&"

# id, glyph, name on the bar, the name his list gave it, workspace key, page, the map's place on that page, seconds to wait for the map
NEW = [
    ("btn-gcyc", "Cyc", "Global cycle", "Global business cycle", "gcycle", "/global-cycle.html", "cycle", 60),
    ("btn-grec", "Rec", "Global recession", "Global recession", "grecession", "/global-recession.html", "recession", 60),
    ("btn-tic", "TIC", "Capital inflows", "Capital inflows", "capinflows", "/capital-inflows.html", "capital", 60),
    ("btn-port", "⚓", "Port cargo", "Port cargo", "portcargo", "/port-cargo.html", "trade", 60),
    ("btn-ptrd", "\U0001F6A2", "Physical trade", "Physical trade", "physicaltrade", "/physical-trade.html", "physical", 60),
    ("btn-data", "WB", "Data", "Data", "worlddata", "/data.html", "worlddata", 90),
    ("btn-geo", "Geo", "Geo risk", "Geopolitical risk", "georisk", "/geo-risk.html", "georisk", 170),
    ("btn-bis", "BIS", "Cross-border", "BIS cross-border", "bisxb", "/bis-crossborder.html", "bis", 60),
    ("btn-euro", "€$", "Eurodollar", "Eurodollar", "eurodollar", "/eurodollar.html", "eurodollar", 60),
    ("btn-gmac", "Mac", "Global macro", "Global macro", "globalmacro", "/global-macro.html", "macro", 60),
]
# the two that had a button before this evening: as they were
HAD = [
    ("btn-mflow", "⇅", "Flow", "Money flow", "mflow", "/global-flow-desk.html", "flows", 60),
    ("btn-usd", "$", "Dollar", "Dollar indexes", "dollar", "/dollar-indexes.html", None, 90),
]
OLD = ["btn-macro", "btn-flows", "btn-mflow", "btn-heat", "btn-rmap", "btn-cot", "btn-gm", "btn-auc", "btn-corm", "btn-etf", "btn-str", "btn-bnd", "btn-cbe", "btn-hbf", "btn-cds",
       "btn-repo", "btn-sov", "btn-usd", "btn-soma", "btn-bofa", "btn-13f", "btn-ldr", "btn-svol", "btn-wysc", "btn-capit", "btn-bc", "btn-nr", "btn-spr", "btn-acc", "btn-bot",
       "btn-dist", "btn-pump", "btn-snip", "btn-rsch", "btn-ins", "btn-opta", "btn-val", "btn-eva", "btn-coc", "btn-cbond", "btn-plumb", "btn-liq", "btn-can", "btn-brd", "btn-rev",
       "btn-cal", "btn-cryp", "btn-alrt"]

BAR = """() => {
  const all = [...document.querySelectorAll('button.wsdesk')], txt = (e) => (e ? e.textContent : null), W = document.documentElement.clientWidth;
  const rows = {};
  const rowsOf = all.map(x => { const q = x.getBoundingClientRect(); if (q.width > 0) rows[Math.round(q.top)] = (rows[Math.round(q.top)] || 0) + 1; return q; });
  const tf = document.getElementById('tfbar'), t = tf ? tf.getBoundingClientRect() : null;
  return {
    ids: all.map(x => x.id),
    btn: Object.fromEntries(all.map((x, i) => [x.id, { label: txt(x.querySelector('.l')), glyph: txt(x.querySelector('.g')), title: x.title,
      shown: rowsOf[i].width > 0 && rowsOf[i].height > 0 && getComputedStyle(x).visibility !== 'hidden', box: [rowsOf[i].left, rowsOf[i].top, rowsOf[i].width, rowsOf[i].height] }])),
    cut: all.filter((x, i) => rowsOf[i].width > 0 && (rowsOf[i].right > W + 1 || rowsOf[i].left < -1)).map(x => x.id),
    over: all.filter((x, i) => rowsOf[i].width > 0 && all.some((y, j) => j > i && rowsOf[j].width > 0 && Math.min(rowsOf[i].right, rowsOf[j].right) - Math.max(rowsOf[i].left, rowsOf[j].left) > 1
      && Math.min(rowsOf[i].bottom, rowsOf[j].bottom) - Math.max(rowsOf[i].top, rowsOf[j].top) > 1)).map(x => x.id),
    rows: Object.keys(rows).map(Number).sort((a, b) => a - b).map(k => rows[k]),
    bar: t ? [Math.round(t.left), Math.round(t.top), Math.round(t.width), Math.round(t.height)] : null, wide: document.documentElement.scrollWidth - W,
    scripts: [...document.scripts].map(s => s.src).filter(s => /jh-chart-engine|jh-chart-tvrail/.test(s))
  };
}"""
MAP = """(key) => { const h = document.querySelector("[data-jwm-desk='" + key + "']"), m = h && h.querySelector('.jwm-map'); if (!m) return null; const r = h.getBoundingClientRect();
  return { on: h.getAttribute('data-jwm-on'), coloured: +m.getAttribute('data-coloured'), dots: +m.getAttribute('data-dots'), lands: m.querySelectorAll('svg .jwm-land').length,
    title: (h.querySelector('.jwm-title') || {}).innerText || '', top: Math.round(r.top + scrollY), height: Math.round(r.height), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    h1: ((document.querySelector('main h1, h1') || {}).innerText || document.title || '').replace(/\\s+/g, ' ').trim().slice(0, 80) }; }"""
DOLLAR = """() => { const v = document.getElementById('dw-view'), m = document.getElementById('dm-map'); return { drawn: v && v.getAttribute('data-drawn'), lands: m ? m.querySelectorAll('svg .dm-land').length : 0,
  layers: [...document.querySelectorAll('#dm-bar [data-layer]')].map(b => b.innerText.trim()), cards: document.querySelectorAll('#macro-body .macro-item[data-symbol]').length,
  h1: (document.title || '').slice(0, 80) }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=40) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    from ops_report import report
    A = load("ops_6846")
    now = datetime.now(timezone.utc)
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7066 - a button on the chart for every desk that carries the world map, on the live site, %s" % now.isoformat(timespec="minutes"))

        r.section("1. What the site serves")
        html, waited = "", 0
        for attempt in range(1 if REHEARSAL else 54):          # the pages build takes about ten minutes to reach the edge: wait for it, up to thirteen
            try:
                html = fetch(BASE + "/chart.html?t=%d" % (time.time() * 1000))
            except Exception as exc:            # noqa: BLE001
                r.log("chart.html not read (%s)" % str(exc)[:100])
            if html.count(BUST) == 2:
                break
            time.sleep(15)
            waited += 15
        tags = {k: re.findall(r'<script src="(/%s\.js\?[^"]*)"></script>' % k, html) for k in ("jh-chart-engine", "jh-chart-tvrail")}
        check(all(len(v) == 1 and BUST in v[0] and v[0].endswith("&ldr=20261105") for v in tags.values()),
              "chart.html as served (after %d s) names the bar's two scripts at their new address: %s" % (waited, {k: (v[0][v[0].find("&cot="):v[0].find("&cot=") + 44] if v else None) for k, v in tags.items()}))
        engine = fetch(BASE + tags["jh-chart-engine"][0]) if tags["jh-chart-engine"] else ""
        rail = fetch(BASE + tags["jh-chart-tvrail"][0]) if tags["jh-chart-tvrail"] else ""
        local_e, local_r = (ROOT / "jh-chart-engine.js").read_text(encoding="utf-8"), (ROOT / "jh-chart-tvrail.js").read_text(encoding="utf-8")
        held = []
        for bid, glyph, label, name, key, page_, desk, _w in NEW:
            m = re.search(r"<button class='wsico wsdesk' id=%s title='([^']+)'><span class=g>([^<]+)</span><span class=l>([^<]+)</span></button>" % bid, engine)
            e = re.search(r'\n      %s: \["([^"]+)", "%s"\],' % (key, re.escape(page_)), rail)
            if m and e and m.group(2) == glyph and m.group(3) == label and m.group(1).startswith(name + " · ") and e.group(1).startswith(name + " · ") and engine.count("id=%s " % bid) == 1:
                held.append(bid)
        check(len(held) == 10, "the bar's script as served holds the ten buttons, each once, and the side script their ten windows: %s" % held)
        r.log("the two scripts as served against the repo's: bar %d / %d bytes, windows %d / %d bytes" % (len(engine.encode()), len(local_e.encode()), len(rail.encode()), len(local_r.encode())))

        r.section("2. The bar in a real browser")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def open_chart(width, height):
                ctx = browser.new_context(viewport={"width": width, "height": height}, user_agent=UA)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:200]))
                if REHEARSAL and LIB:
                    page.route(re.compile(r"https://unpkg\.com/lightweight-charts.*"), lambda route: route.fulfill(path=LIB, content_type="application/javascript"))
                page.goto(BASE + "/chart.html?s=SPY&t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                page.wait_for_selector("#btn-gm", timeout=45000, state="attached")
                page.wait_for_function("() => typeof window.jhOpenWorkspace === 'function'", timeout=45000)
                page.wait_for_timeout(1500)
                return ctx, page, errs

            def bar_open(page, width):
                page.mouse.move(width // 2, 3)          # the toolbar hides until the pointer reaches the top edge
                try:
                    page.wait_for_selector("#jh-ah-top.show", timeout=6000)
                except Exception:                   # noqa: BLE001
                    pass
                page.wait_for_timeout(500)

            ctx, page, errs = open_chart(1600, 950)
            bar_open(page, 1600)
            bar = page.evaluate(BAR)
            ids = bar["ids"]
            r.log("the browser loaded the bar's scripts from ...%s" % [s[s.find("&cot="):s.find("&cot=") + 44] for s in bar["scripts"]])
            at = ids.index("btn-gm") if "btn-gm" in ids else -1
            new_ids = [d[0] for d in NEW]
            check(len(ids) == len(set(ids)) == 58 and ids[at + 1:at + 11] == new_ids and ids[at + 11] == "btn-auc",
                  "the bar has 58 desk buttons, none twice; the ten stand right after Global markets in the order of his list, and Auction follows them: %s" % [bar["btn"][i]["label"] for i in ids[at:at + 12]])
            check([i for i in ids if i not in new_ids] == OLD and ids.index("btn-ldr") == ids.index("btn-13f") + 1 and ids.index("btn-eva") == ids.index("btn-val") + 1,
                  "the 48 buttons that were there are all there, in the order they stood in; 13F and Leaders still neighbours, EVA still follows Value")
            wrong = []
            for bid, glyph, label, name, key, page_, desk, _w in NEW + HAD:
                b = bar["btn"].get(bid) or {}
                if not (b.get("label") == label and b.get("glyph") == glyph and (b.get("title") or "").startswith(name + " · ") and b.get("shown") and b["box"][2] > 20):
                    wrong.append((bid, b.get("glyph"), b.get("label"), (b.get("title") or "")[:40], b.get("shown")))
            check(not wrong, "each of the twelve is shown under its name, its tooltip starting with the name: %s%s" % (
                ["%s %s" % (bar["btn"][d[0]]["glyph"], bar["btn"][d[0]]["label"]) for d in NEW + HAD if d[0] in bar["btn"]], "" if not wrong else "; wrong: %s" % wrong))
            labels = [bar["btn"][i]["label"] for i in ids]
            check(len(set(labels)) >= 56 and all(labels.count(d[2]) == 1 for d in NEW), "no other button wears one of the ten names (%d names on the bar; the two Climax buttons share theirs as before)" % len(set(labels)))
            check(not bar["cut"] and not bar["over"] and bar["wide"] <= 0, "at 1600 px every button is inside the window and none sits on another: rows of %s, the bar %d px tall; cut %s, overlapping %s" % (
                bar["rows"], (bar["bar"] or [0, 0, 0, 0])[3], bar["cut"], bar["over"]))
            b0 = bar["bar"] or [0, 0, 1600, 200]
            shots["1-bar-1600"] = page.screenshot(type="jpeg", quality=88, clip={"x": 0, "y": 0, "width": 1600, "height": min(940, b0[1] + b0[3] + 16)})

            r.section("3. A real click on each of the twelve")
            for bid, glyph, label, name, key, page_, desk, wait_s in NEW + HAD:
                if ONLY and bid not in ONLY:
                    continue
                before = len(errs)
                bar_open(page, 1600)
                page.evaluate("(id) => document.getElementById(id).scrollIntoView({ inline: 'center', block: 'nearest' })", bid)
                page.wait_for_timeout(250)
                box = page.evaluate("(id) => { const q = document.getElementById(id).getBoundingClientRect(); return [q.left, q.top, q.width, q.height]; }", bid)
                try:
                    page.mouse.move(box[0] + box[2] / 2, box[1] + box[3] / 2)
                    page.click("#" + bid, timeout=6000)
                    how = "a real click at %s" % [round(x) for x in box[:2]]
                except Exception as exc:            # noqa: BLE001
                    how = None
                    r.log("%s: the pointer could not click it (%s)" % (label, str(exc)[:120]))
                if not how:
                    page.evaluate("(id) => document.getElementById(id).click()", bid)
                seen, fv, why = {}, None, ""
                try:
                    page.wait_for_selector("#ws-overlay.on iframe", timeout=20000)
                    seen = page.evaluate("() => { const o = document.getElementById('ws-overlay'), f = o.querySelector('iframe'), a = o.querySelector('.wshd a'), q = f.getBoundingClientRect(); return { title: o.querySelector('.wshd span').textContent, src: f.getAttribute('src'), link: a.getAttribute('href'), frame: [Math.round(q.width), Math.round(q.height)] }; }")
                    frame = None
                    for _ in range(80):             # the overlay's frame takes a moment to carry its address
                        frame = next((f for f in page.frames if page_.strip("/") in (f.url or "")), None)
                        if frame:
                            break
                        page.wait_for_timeout(250)
                    if not frame:
                        raise RuntimeError("no frame of the overlay carries the desk's address: %s" % [f.url for f in page.frames][:6])
                    if desk:
                        frame.wait_for_selector("[data-jwm-desk='%s'][data-jwm-on='ready'] .jwm-map svg .jwm-land" % desk, timeout=wait_s * 1000)
                        page.wait_for_timeout(700)
                        fv = frame.evaluate(MAP, desk)
                    else:
                        frame.wait_for_selector("#dw-view[data-drawn='1']", timeout=wait_s * 1000)
                        frame.wait_for_selector("#dm-map svg .dm-land", timeout=30000)
                        page.wait_for_timeout(700)
                        fv = frame.evaluate(DOLLAR)
                except Exception as exc:            # noqa: BLE001
                    why = "%s %s" % (type(exc).__name__, str(exc)[:220])
                drawn = bool(fv) and ((fv.get("on") == "ready" and fv.get("lands", 0) > 150 and (fv.get("coloured", 0) > 0 or fv.get("dots", 0) > 0)) if desk else (fv.get("drawn") == "1" and fv.get("lands", 0) > 150))
                what = "" if not fv else ("its map drawn: %s (%d countries coloured, %d dots)" % (fv["title"].split(" · ")[0][:90], fv["coloured"], fv["dots"]) if desk else
                                          "the Dollar desk drawn on its map (%d countries outlined, layers %s, his %d series under it)" % (fv["lands"], fv.get("layers"), fv.get("cards", 0)))
                check(bool(how) and seen.get("src") == page_ and seen.get("link") == page_ and (seen.get("title") or "").startswith(name + " · ") and drawn,
                      "%s %s: %s opens %s inside the chart, the window titled \"%s\", with %s%s" % (glyph, label, how or "NO real click (the pointer did not reach it)", seen.get("src"), (seen.get("title") or "")[:70], what or "NOTHING DRAWN", "" if not why else " - " + why))
                if fv and desk:                     # bring the map to the top of the window for the picture
                    try:
                        frame.evaluate("(k) => document.querySelector(\"[data-jwm-desk='\" + k + \"']\").scrollIntoView({ block: 'start' })", desk)
                    except Exception:               # noqa: BLE001
                        pass
                page.wait_for_timeout(500)
                shots["2-%s" % bid[4:]] = page.screenshot(type="jpeg", quality=42)
                try:
                    page.click("#wsx", timeout=6000)
                    page.wait_for_timeout(300)
                except Exception as exc:            # noqa: BLE001
                    r.log("%s: the cross was not clicked (%s)" % (label, str(exc)[:100]))
                closed = page.evaluate("() => ({ on: document.getElementById('ws-overlay').classList.contains('on'), bar: !!document.getElementById('tfbar'), n: document.querySelectorAll('button.wsdesk').length })")
                if not (not closed["on"] and closed["bar"] and closed["n"] == 58 and len(errs) == before):
                    check(False, "%s: after the cross the window is %s, the chart's bar has %d buttons, new script errors %s" % (label, "still open" if closed["on"] else "closed", closed["n"], errs[before:][:3]))
                    page.evaluate("() => { document.getElementById('ws-overlay').className = ''; }")
            check(True, "after each one the cross closed the window, the chart and its 58 buttons were still there, and no script error was raised by a click") if not any("after the cross" in str(f) for f in fails) else None
            r.log("script errors on the chart during the whole visit: %s" % (errs[:4] or "none"))
            ctx.close()

            r.section("4. A smaller screen")
            ctx, page, errs = open_chart(1366, 768)
            bar_open(page, 1366)
            small = page.evaluate(BAR)
            check(len(small["ids"]) == 58 and all(small["btn"][d[0]]["shown"] for d in NEW) and not small["cut"] and not small["over"] and small["wide"] <= 0,
                  "at 1366 px all 58 are shown, every one inside the window and none on another: rows of %s, the bar %d px tall" % (small["rows"], (small["bar"] or [0, 0, 0, 0])[3]))
            b1 = small["bar"] or [0, 0, 1366, 240]
            shots["3-bar-1366"] = page.screenshot(type="jpeg", quality=88, clip={"x": 0, "y": 0, "width": 1366, "height": min(760, b1[1] + b1[3] + 16)})
            ctx.close()
            ctx, page, errs = open_chart(390, 844)
            bar_open(page, 390)
            phone = page.evaluate(BAR)
            shown = [i for i in phone["ids"] if phone["btn"][i]["shown"]]
            check(len(phone["ids"]) == 58 and len([d for d in NEW if d[0] in shown]) in (0, 10) and (len(shown) in (0, 58)) and not phone["cut"] and not phone["over"],
                  "at 390 px (a phone) the ten behave as the other 48 do: %d of 58 shown, every one inside the window and none on another; rows of %s, the bar %d px tall" % (
                      len(shown), phone["rows"], (phone["bar"] or [0, 0, 0, 0])[3]))
            b2 = phone["bar"] or [0, 0, 390, 600]
            shots["4-bar-phone"] = page.screenshot(type="jpeg", quality=80, clip={"x": 0, "y": 0, "width": 390, "height": min(840, b2[1] + b2[3] + 16)})
            ctx.close()
            browser.close()

        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(failed_checks=len(fails), buttons=58, clicked=len([d for d in NEW + HAD if not ONLY or d[0] in ONLY]), screenshots=len(shots))
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("LIVE: every desk that carries the world map has its button on the chart, and each opens its desk with the map drawn")


if __name__ == "__main__":
    main()
