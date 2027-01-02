"""ops 8205 - read-only live proof of the recession map after the 61-country model (Khalid, 2026-12-16: "add more
countries to the map espefially peru, chile, finlands, Morocco. Also i dont understand the numbers 99m8 103.5 etc").

Opens https://justhodl.ai/global-recession.html and /global-cycle.html at desktop (1440) and phone (390) width and checks:
the "How to read the numbers" card, the recession map draws Peru, Chile, Finland and Morocco (shaded, not hatched), the
map's "Change on a year" layer, a click on Peru opens its sheet with a status word, the country table lists 61 rows with
the US first and plain status words, the global cycle page says 61 economies, nothing wider than the phone screen comes
from the new card, and no script errors from the map or review code. Screenshots go in the report."""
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

NAME = "ops_8205_recession_map_live_proof"
BASE = "https://justhodl.ai"
FOCUS = ("PER", "CHL", "FIN", "MAR", "USA")
WORDS = ("Expanding", "Slowing", "Contracting", "Recovering")

READ = """(focus) => {
  const host = document.querySelector('[data-jwm-desk=recession]') || document.querySelector('[data-jwm-desk=cycle]');
  const card = document.getElementById('recession-how-to-read');
  const paths = host ? host.querySelectorAll('.jwm-map [data-iso].has') : [];
  const out = {host: !!host, has: paths.length, card: card ? card.textContent.slice(0, 160) : null,
               cardW: card ? Math.round(card.getBoundingClientRect().width) : null,
               docW: document.documentElement.scrollWidth, winW: innerWidth, focus: {}};
  for (const iso of focus) {
    const p = host && host.querySelector(".jwm-map path[data-iso='" + iso + "'], .jwm-map circle[data-iso='" + iso + "']");
    const tr = host && host.querySelector("tr[data-iso='" + iso + "']");
    out.focus[iso] = p ? {has: p.classList.contains('has'), fill: p.getAttribute('fill'), row: tr ? tr.textContent.replace(/\\s+/g, ' ').trim().slice(0, 160) : null} : null;
  }
  const t = document.querySelector('#recession-countries table') || document.querySelector('#component-countries table');
  const rows = t ? [...t.querySelectorAll('tbody tr')] : [];
  out.tableRows = rows.length;
  out.tableFirst = rows.slice(0, 3).map(r => r.textContent.replace(/\\s+/g, ' ').trim().slice(0, 140));
  out.tableHeads = t ? [...t.querySelectorAll('th')].map(h => h.textContent.trim()).slice(0, 14) : [];
  const txt = document.body.innerText;
  out.words = %s.filter(w => txt.includes(w));
  out.mentions61 = (txt.match(/61 economies|61 countries|of 61/g) || []).slice(0, 4);
  out.coverage = (document.getElementById('recession-coverage') || {}).textContent;
  out.wideCard = card ? [...card.querySelectorAll('*')].filter(e => e.getBoundingClientRect().right > innerWidth + 2).length : 0;
  return out;
}""" % json.dumps(list(WORDS))


def wait(page, label, r):
    res = {}
    for _ in range(60):
        page.wait_for_timeout(1500)
        res = p8040.safe_eval(page, READ, list(FOCUS)) or {}
        if res.get("has", 0) >= 40 and (res.get("tableRows") or 0) >= 34:
            page.wait_for_timeout(2500)
            res = p8040.safe_eval(page, READ, list(FOCUS)) or res
            break
    r.log("%s: %s" % (label, json.dumps(res)[:4000]))
    return res


def run_recession(page, r, label, fails, shots):
    page.goto("%s/global-recession.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    res = wait(page, label, r)
    if not res.get("card") or "100 means" not in (res.get("card") or "") and "103.5" not in (res.get("card") or ""):
        fails.append("%s: how-to-read card missing: %r" % (label, res.get("card")))
    if res.get("wideCard"):
        fails.append("%s: %s parts of the new card run wider than the screen" % (label, res.get("wideCard")))
    for iso in ("PER", "CHL", "FIN", "MAR"):
        f = (res.get("focus") or {}).get(iso)
        if not f or not f.get("has") or "hatch" in str(f.get("fill")):
            fails.append("%s: %s not shaded on the map: %s" % (label, iso, f))
    if (res.get("tableRows") or 0) < 61:
        fails.append("%s: country table has %s rows (want 61)" % (label, res.get("tableRows")))
    first = (res.get("tableFirst") or [""])[0]
    if "United States" not in first and "USA" not in first:
        fails.append("%s: first table row is not the US: %r" % (label, first))
    if len(res.get("words") or []) < 2:
        fails.append("%s: plain status words missing: %s" % (label, res.get("words")))
    r.kv(**{label + "_map_countries": res.get("has"), label + "_table_rows": res.get("tableRows"), label + "_coverage": res.get("coverage"),
            label + "_words": res.get("words")})
    card = page.query_selector("#recession-how-to-read")
    if card:
        card.scroll_into_view_if_needed()
        page.wait_for_timeout(400)
        shots[label + "_how_to_read"] = card.screenshot(type="jpeg", quality=62)
    host = page.query_selector("[data-jwm-desk=recession]")
    if host:
        host.scroll_into_view_if_needed()
        page.wait_for_timeout(600)
        shots[label + "_map"] = page.screenshot(type="jpeg", quality=60)
        c = p8040.safe_eval(page, """() => { const b = document.querySelector("[data-jwm-desk=recession] button[data-jl='year']"); if (!b) return 'missing'; b.click(); return 'ok'; }""")
        page.wait_for_timeout(900)
        yr = p8040.safe_eval(page, READ, list(FOCUS)) or {}
        r.log("%s year layer %s: %s" % (label, c, json.dumps(yr.get("focus"))[:1500]))
        if c != "ok":
            fails.append("%s: Change on a year layer button %s" % (label, c))
        shots[label + "_map_year"] = page.screenshot(type="jpeg", quality=60)
        p8040.safe_eval(page, """() => { const b = document.querySelector("[data-jwm-desk=recession] button[data-jl]"); if (b) b.click(); return 1; }""")
        page.wait_for_timeout(600)
        o = p8040.safe_eval(page, """() => { const p = document.querySelector("[data-jwm-desk=recession] .jwm-map path[data-iso='PER']");
            if (!p) return 'no path'; p.dispatchEvent(new MouseEvent('click', {bubbles: true})); return 'ok'; }""")
        page.wait_for_timeout(1200)
        sheet = p8040.safe_eval(page, """() => { const s = document.querySelector('[data-jwm-desk=recession] .jwm-sheet'); return s ? s.innerText.replace(/\\s+/g, ' ').slice(0, 700) : null; }""")
        r.log("%s Peru sheet (%s): %s" % (label, o, sheet))
        if not sheet or "Peru" not in sheet:
            fails.append("%s: clicking Peru opened no sheet: %r" % (label, sheet))
        el = page.query_selector("[data-jwm-desk=recession] .jwm-sheet")
        if el:
            el.scroll_into_view_if_needed()
            page.wait_for_timeout(400)
            shots[label + "_peru_sheet"] = el.screenshot(type="jpeg", quality=60)
    tbl = page.query_selector("#recession-countries")
    if tbl:
        tbl.scroll_into_view_if_needed()
        page.wait_for_timeout(400)
        shots[label + "_table"] = page.screenshot(type="jpeg", quality=58)


def run_cycle(page, r, label, fails, shots):
    page.goto("%s/global-cycle.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    res = wait(page, label + "_cycle", r)
    for iso in ("PER", "MAR"):
        f = (res.get("focus") or {}).get(iso)
        if not f or not f.get("has"):
            fails.append("%s cycle page: %s not on the map: %s" % (label, iso, f))
    if not res.get("mentions61"):
        fails.append("%s cycle page: no mention of 61 economies" % label)
    host = page.query_selector("[data-jwm-desk=cycle]")
    if host:
        host.scroll_into_view_if_needed()
        page.wait_for_timeout(600)
        shots[label + "_cycle_map"] = page.screenshot(type="jpeg", quality=58)


def main():
    shots, fails, errors = {}, [], []
    with report(NAME) as r:
        r.section("0. wait for the page and the documents")
        live = False
        for _ in range(40):
            html = p8040.get("/global-recession.html")
            doc = p8040.get("/data/global-business-cycle.json")
            if "recession-how-to-read" in html and ('"PER"' in doc and '"MAR"' in doc):
                live = True
                break
            time.sleep(20)
        r.kv(deployed=live)
        if not live:
            fails.append("page or 61-country document not live")
        sp = p8040.ensure_playwright(r.log)
        with sp() as p:
            br = p8040.launch(p, r.log)
            for label, vp in (("desktop", dict(viewport={"width": 1440, "height": 900})),
                              ("phone", dict(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2))):
                r.section(label)
                ctx = br.new_context(**vp)
                pg = ctx.new_page()
                pg.on("pageerror", lambda e, lb=label: errors.append("%s: %s" % (lb, str(e)[:200])))
                for fn in (run_recession, run_cycle):
                    try:
                        fn(pg, r, label, fails, shots)
                    except Exception as e:  # noqa: BLE001
                        fails.append("%s %s: %s" % (label, fn.__name__, str(e)[:300]))
                ctx.close()
            br.close()
        mine = [e for e in errors if any(k in e for k in ("jwm", "WorldMap", "recession", "Recession", "cycle", "Configured"))]
        r.kv(page_errors=errors[:12])
        if mine:
            fails.append("script errors from the map or review code: %s" % mine[:4])
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(fails=fails)
        if fails:
            r.fail("recession map live check: %s" % "; ".join(fails)[:1500])
            sys.exit(1)
        r.ok("global-recession.html and global-cycle.html show the 61-country map with Peru, Chile, Finland and Morocco, the how-to-read card and plain status words, desktop and phone")


if __name__ == "__main__":
    main()
