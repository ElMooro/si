#!/usr/bin/env python3
"""ops 7054 - the world map on the desks it was added to, on the live site, in a real browser (READ-ONLY).

Khalid, 2026-11-29: "add it to all these".  For every desk that carries the shared map (jh-world-map.js) this op opens the
page as a visitor would and checks, against the engine's own document read from the bucket:
  - the page is served with the map's place and its two scripts once, and the site build did not recolour the kit;
  - the map draws on top, under the page's own heading, and the page's own content is still all there under it;
  - every layer colours exactly the countries the document has a figure for, and draws exactly the dots (ports,
    chokepoints) the document has;
  - a click on a country opens its sheet with the document's figures; the boards open whole; the table of every country
    sorts both ways;
  - "Hide the map" folds it to one line and is remembered; "Show the map" brings it back;
  - on a phone nothing is wider than the screen.
Screenshots are embedded.  Nothing is deployed, invoked or written.  Re-runnable.

WM_PROOF_REHEARSAL=<local site> rehearses against a local copy (documents are then read from that copy, and the page's own
scripts are not judged: a local copy holds cut documents).  WM_PROOF_DESKS=a,b limits the run to those desks.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import os
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7054_world_maps_live_proof"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
BASE = "https://justhodl.ai"
REHEARSAL = os.environ.get("WM_PROOF_REHEARSAL")
if REHEARSAL:
    BASE = REHEARSAL
ONLY = [x for x in os.environ.get("WM_PROOF_DESKS", "").split(",") if x]
KITS = {}                                                 # the kit as served, by the tag a page asks for it under
SCRIPTS = {}                                              # the desks script as served, by the tag a page asks for it under (the site build stamps each script's content there)
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
MINUS = "−"

INFO = """(sel) => { const h = document.querySelector(sel); if (!h) return null; const m = h.querySelector('.jwm-map'), r = h.getBoundingClientRect(), W = document.documentElement.clientWidth;
  const lands = [...h.querySelectorAll('.jwm-map .jwm-land')], none = (window.JHWorldMap.PALETTES[(window.JHWorldMapOn[h.getAttribute('data-jwm-desk')] || {state:{}}).state.palette || 'rg'] || {}).none;
  return { on: h.getAttribute('data-jwm-on'), layer: m && m.getAttribute('data-maplayer'), win: m && m.getAttribute('data-mapwin'), coloured: m && +m.getAttribute('data-coloured'), hatched: m && +m.getAttribute('data-hatched'),
    dots: m && +m.getAttribute('data-dots'), painted: lands.filter(e => { const f = (e.getAttribute('fill') || '').toLowerCase(); return f !== none && !/hatch/.test(f); }).length,
    title: (h.querySelector('.jwm-title') || {}).innerText || '', status: (h.querySelector('.jwm-status') || {}).innerText || '', top: Math.round(r.top + scrollY), height: Math.round(r.height), width: Math.round(r.width),
    wide: document.documentElement.scrollWidth - W, mapWide: [...h.querySelectorAll('*')].filter(e => { const q = e.getBoundingClientRect(); if (!(q.width > 0 && q.right > W + 1)) return false;
      for (let p = e.parentElement; p && p !== h.parentElement; p = p.parentElement) { const o = getComputedStyle(p).overflowX; if (o === 'auto' || o === 'hidden' || o === 'scroll') return false; } return true; }).length, hidden: h.classList.contains('is-hidden'), layers: [...h.querySelectorAll('[data-jl]')].map(b => b.getAttribute('data-jl')),
    wins: [...h.querySelectorAll('[data-jw]')].map(b => b.getAttribute('data-jw')), boards: [...h.querySelectorAll('.jwm-board')].map(b => [b.querySelector('h4').innerText, b.querySelectorAll('li').length]),
    badges: h.querySelectorAll('.jh-secbadge').length, mapBox: m ? [Math.round(m.getBoundingClientRect().width), Math.round(m.getBoundingClientRect().height)] : null }; }"""
LABELS = """(sel) => { const h = document.querySelector(sel), svg = h && h.querySelector('.jwm-map svg'); if (!svg) return null; const f = svg.getBoundingClientRect();
  const L = [...svg.querySelectorAll('.jwm-lbl')].map(e => { const r = e.getBoundingClientRect(); return [r.left, r.top, r.right, r.bottom, e.textContent]; });
  const cut = L.filter(r => r[0] < f.left - 1.5 || r[2] > f.right + 1.5 || r[1] < f.top - 1.5 || r[3] > f.bottom + 1.5).map(r => r[4]), over = [];
  for (let i = 0; i < L.length; i++) for (let j = i + 1; j < L.length; j++) { const a = L[i], b = L[j]; if (Math.min(a[2], b[2]) - Math.max(a[0], b[0]) > 1 && Math.min(a[3], b[3]) - Math.max(a[1], b[1]) > 1) over.push(a[4] + ' on ' + b[4]); }
  return { n: L.length, cut: cut.slice(0, 6), over: over.slice(0, 6) }; }"""
INSIDE = """(iso) => { const e = document.querySelector(".jwm-map [data-iso='" + iso + "']"); if (!e) return null; e.scrollIntoView({ block: 'center' }); const r = e.getBoundingClientRect();
  for (let i = 1; i < 40; i++) for (let j = 1; j < 40; j++) { const x = r.left + r.width * i / 40, y = r.top + r.height * j / 40; if (document.elementFromPoint(x, y) === e) return [x, y]; } return null; }"""
DOT_AT = """(id) => { const e = document.querySelector(".jwm-map .jwm-dot[data-dot='" + id + "']"); if (!e) return null; e.scrollIntoView({ block: 'center' }); const r = e.getBoundingClientRect();
  for (let i = 10; i >= 1; i--) for (const [dx, dy] of [[0, 0], [1, 0], [-1, 0], [0, 1], [0, -1]]) { const x = r.left + r.width / 2 + dx * r.width * (10 - i) / 22, y = r.top + r.height / 2 + dy * r.height * (10 - i) / 22;
    if (document.elementFromPoint(x, y) === e) return [x, y]; } return null; }"""
TIP = "() => { const t = document.querySelector('.jwm-tip'); return t && t.style.display !== 'none' ? t.innerText.replace(/\\n/g, ' | ') : ''; }"
SHEET = """() => { const s = document.querySelector('.jwm-sheet'); if (!s) return null; return { name: s.querySelector('h3').innerText, tiles: [...s.querySelectorAll('.jwm-tile')].map(t => t.innerText.replace(/\\n/g, ' | ')),
  rows: [...s.querySelectorAll('tbody tr')].map(t => [...t.children].map(c => c.innerText)), text: s.innerText }; }"""
TABLE = """() => ({ rows: document.querySelectorAll('.jwm-table tbody tr').length, head: [...document.querySelectorAll('.jwm-table th')].map(e => [e.getAttribute('data-jsort'), e.innerText]),
  first: [...document.querySelectorAll('.jwm-table tbody tr')].slice(0, 4).map(r => [r.getAttribute('data-iso')].concat([...r.children].map(c => c.innerText))) })"""


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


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


def isnum(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and v == v and abs(v) != float("inf")


# ---------------------------------------------------------------------------------------------- what each desk should show
def pair(n):
    """What a layer should show: a count of countries, or (countries, dots) for a layer that draws dots."""
    return n if isinstance(n, tuple) else (n, None)


def width_word(g):
    """Whether anything is wider than the window, and whose it is: the map's, or the page's own (ops 7063 told the two apart on data.html)."""
    if g["wide"] <= 0:
        return "nothing is wider than the window"
    if g["mapWide"] == 0:
        return "no part of the map reaches past the edge (the page itself is %d px wider than the window from its own side panel, the same with the map taken out)" % g["wide"]
    return "%d parts of the MAP reach past the edge of the window (%d px)" % (g["mapWide"], g["wide"])


def cycle_expect(d, iso3=None):
    by = d["cyc"]["by_country"]
    rec = d.get("rec") or {}
    oecd = (d.get("cli") or {}).get("by_country") or {}
    legacy = {x["iso3"]: x for x in (rec.get("unqualified_legacy_calculation") or {}).get("countries") or []}
    recby = {x["iso3"]: x for x in rec.get("countries") or []}
    known = set(by)
    out = {"phase": {None: sum(1 for x in by.values() if x.get("phase") in ("EXPANSION", "RECOVERY", "AT_RISK", "RECESSION"))},
           "level": {None: sum(1 for x in by.values() if isnum(x.get("cli_level")))},
           "change": {w: sum(1 for x in by.values() if isnum(x.get(f))) for w, f in (("1M", "mom_change"), ("3M", "three_month_change"), ("6M", "six_month_change"), ("1Y", "yoy_change"))},
           "pillar": {p: sum(1 for x in by.values() if isnum((((x.get("composite") or {}).get("pillars") or {}).get(p) or {}).get("z"))) for p in ("survey", "financial", "activity", "trade", "equity")},
           "oecd": {None: sum(1 for k, x in oecd.items() if re.match(r"^[A-Z]{3}$", k) and not x.get("aggregate") and isnum(x.get("cli")) and k not in ("G4E", "G20"))}}
    if recby:
        out["agree"] = {None: sum(1 for x in recby.values() if x.get("confirmation") in ("CONFIRMED", "UNCONFIRMED", "DIVERGENT"))}
    if legacy:
        out["legacy"] = {None: sum(1 for x in legacy.values() if isnum(x.get("recession_prob_pct")))}
    return {"layers": out, "countries": len(known), "pick": "USA", "sort": ("m6", lambda iso: by[iso].get("six_month_change")),
            "sheet": lambda s: [("the model's label", {"EXPANSION": "Expansion", "RECOVERY": "Recovery", "AT_RISK": "At risk", "RECESSION": "Recession"}[by["USA"]["phase"]] in s["tiles"][0]),
                                ("its synthetic index %.2f" % by["USA"]["cli_level"], ("%.2f" % by["USA"]["cli_level"]) in s["tiles"][1]),
                                ("five pillar rows", len(s["rows"]) == 5),
                                ("the legacy score is called a diagnostic, not a probability", (not legacy) or "not a probability" in s["text"])],
            "said": [("the engine's abstention is on the map", lambda page: "WAIT" in page.evaluate("() => document.querySelector('[data-jwm-desk] .jwm-status').innerText"))]}


def cycle_page(page, d):
    """The page's own content, as it was before the map: its coverage line and its table of all configured countries."""
    g = page.evaluate("() => ({ cov: (document.getElementById('coverage') || {}).textContent, rows: document.querySelectorAll('#country-table tbody tr, #country-table tr').length, "
                      "sel: (document.getElementById('component-country') || { options: [] }).options.length, pub: (document.getElementById('publication') || {}).textContent })")
    return (str(g["cov"]).startswith("34") and g["rows"] >= 34 and g["sel"] >= 34, "its coverage reads %s, its table of all configured countries has %s rows, its country picker %s entries; %s" % (g["cov"], g["rows"], g["sel"], str(g["pub"])[:90]))


def recession_page(page, d):
    g = page.evaluate("() => ({ cov: (document.getElementById('recession-coverage') || {}).textContent, rows: document.querySelectorAll('#recession-countries tr').length, "
                      "sel: (document.getElementById('recession-country') || { options: [] }).options.length, pub: (document.getElementById('recession-publication') || {}).textContent, "
                      "prob: !!document.getElementById('probability') })")
    return (g["rows"] >= 34 and g["sel"] >= 34 and not g["prob"], "its coverage reads %s, its table of all configured countries has %s rows, its country picker %s entries, and it still shows no probability headline; %s" % (
        g["cov"], g["rows"], g["sel"], str(g["pub"])[:90]))


def flows_expect(d, iso3):
    doc = d["map"]
    rows = list(doc["groups"]["countries"])
    codes = iso3([x["id"] for x in rows])
    by = {c: x for c, x in zip(codes, rows) if c}
    us = [x for x in doc["groups"]["segments"] if re.match(r"^Equity\b.*United States$", x["id"])]
    if us:
        by["USA"] = us[0]
    wins = [w["key"] for w in doc["windows"]]
    india = by["IND"]
    lost = [x["id"] for c, x in zip(codes, rows) if not c]
    return {"layers": {"pct": {w: sum(1 for x in by.values() if isnum((x["w"].get(w) or {}).get("pct"))) for w in wins},
                       "usd": {w: sum(1 for x in by.values() if isnum((x["w"].get(w) or {}).get("net"))) for w in wins},
                       "assets": {None: sum(1 for x in by.values() if isnum(x.get("assets")))}},
            "countries": len(by), "isos": sorted(by), "pick": "IND",
            "sort": ("pct_m1", lambda iso: (by[iso]["w"].get("m1") or {}).get("pct")),
            "sheet": lambda s: [("one row for each of the %d windows" % len(wins), len(s["rows"]) == len(wins)), ("the engine's own row is named", "the engine's row" in s["text"]),
                                ("%d funds" % india["n"], ("%d fund" % india["n"]) in s["text"])],
            "said": [("every country the engine names is on the map (%d rows, unresolved: %s)" % (len(rows), lost), lambda page: not lost),
                     ("the United States is drawn from the engine's own segment (%s)" % (us[0]["id"] if us else None), lambda page: bool(us))]}


def flows_page(page, d):
    g = page.evaluate("() => { const r = document.getElementById('mm-root'), v = document.getElementById('research-view'); return { mm: !!(r && (r.classList.contains('mm') || r.querySelector('.mm'))), text: r ? r.innerText.slice(0, 60) : '', "
                      "rows: r ? r.querySelectorAll('[data-g]').length : 0, research: v ? v.hidden : null }; }")
    return (g["mm"] and g["rows"] > 50 and g["research"] is True, "the money map is drawn under it (%d rows that open their funds; it begins \"%s\") and the research view is still one click away" % (g["rows"], g["text"].replace("\n", " ")[:50]))


def flows_extra(page, sel, check, rehearsal, **kw):
    """From a country's sheet, one click opens that country's funds in the money map itself."""
    page.click(sel + " [data-jwm-row]")
    page.wait_for_timeout(1100)
    t = page.evaluate("() => { const r = document.getElementById('mm-root'); const s = r && [...r.querySelectorAll('*')].filter(e => /^Close/.test((e.innerText || '').trim()) && /India/.test(e.innerText) && e.innerText.length < 6000).pop(); return s ? s.innerText.slice(0, 90).replace(/\\n/g, ' | ') : ''; }")
    check("India" in t, "from the sheet, one click opens the country's own funds in the money map (%s)" % t[:80])
    page.evaluate("() => { const b = [...document.querySelectorAll('#mm-root button')].find(e => e.innerText.trim() === 'Close'); if (b) b.click(); }")
    page.wait_for_timeout(300)


CAP_SEC = ("total", "treas", "bills", "agcy", "corp", "eqty")
CAP_HOLD = ("total", "all_treas", "treas", "bills", "agcy", "corp", "eqty")


def capital_expect(d, iso3=None):
    doc = d["cap"]
    cur = [c for c in doc["countries"] if not c.get("late")]
    by = {c["iso3"]: c for c in cur}

    def n_flow(key, win):
        return sum(1 for c in cur if isnum((c["flows"].get(key) or {}).get(win)))

    def n_hold(key, field):
        return sum(1 for c in cur if isnum((c["holdings"].get(key) or {}).get(field)))
    jp = by["JPN"]
    return {"layers": {"buy": {w: n_flow("total", w) for w in ("last", "m3", "m12")}, "hold": {None: n_hold("all_treas", "last")}, "holdchg": {None: n_hold("all_treas", "pct12")},
                       "us": {w: n_flow("us_total", w) for w in ("last", "m3", "m12")}},
            "modes": {"buy": {m: n_flow(m, "m12") for m in CAP_SEC}, "hold": {m: n_hold(m, "last") for m in CAP_HOLD}},
            "countries": len(cur), "isos": sorted(by), "pick": "JPN", "sort": ("total_m12", lambda iso: (by[iso]["flows"].get("total") or {}).get("m12")),
            "sheet": lambda s: [("the Treasury's own row and code", ("code %s" % jp["code"]) in s["text"]), ("six classes of security and three of US buying", len(s["rows"]) == 9),
                                ("its Treasuries held", ("%.2f tn" % (jp["holdings"]["all_treas"]["last"] / 1e6)) in s["text"] or ("%.0f bn" % (jp["holdings"]["all_treas"]["last"] / 1e3)) in s["text"])],
            "said": [("the document is the engine's, for %s, and its grand total equals the research engine's (%s)" % (doc["as_of"], doc["checks"]["grand_total_here"]), lambda page: doc["checks"]["grand_total_matches_research"] is True),
                     ("the Treasury's own totals are listed apart, under the boards", lambda page: page.evaluate("() => /Total Europe/.test(document.querySelector('[data-jwm-desk] .jwm-extra').innerText)"))]}


def capital_page(page, d):
    g = page.evaluate("() => ({ cards: document.querySelectorAll('#cards > *').length, sheet: !!document.querySelector('#jh-tearsheet *'), state: (document.getElementById('state') || {}).textContent, "
                      "sel: (document.getElementById('selection') || { options: [] }).options.length })")
    return (g["cards"] >= 3 and g["sel"] >= 5, "its totals cards (%d), its tearsheet (%s) and its series picker (%d series) are there; it says \"%s\"" % (g["cards"], "drawn" if g["sheet"] else "empty", g["sel"], str(g["state"])[:70]))


def capital_extra(page, sel, check, rehearsal, **kw):
    """The second chooser: every class of security colours the countries the document has that class for."""
    return None


def trade_expect(order):
    def expect(d, iso3=None):
        doc = d["trade"]
        C, K = doc["cargo"], doc["calls"]
        cols = C["port_cols"]
        ports = [dict(zip(cols, row)) for row in C["ports"]]
        codes = [c["iso3"] for c in C["countries"]]
        known = set(x for x in iso3(codes) if x)
        by = {c["iso3"]: c for c in C["countries"] if c["iso3"] in known}

        def n_c(mode):
            return sum(1 for c in by.values() if isnum(c[mode]["pct"]))

        def n_p(mode):
            a, b = ("exp_now", "exp_before") if mode == "export" else ("imp_now", "imp_before")
            return sum(1 for r in ports if (r[a] or 0) > 0 or (r[b] or 0) > 0)
        ns, nc = sum(1 for x in K["chokepoints"] if x["lon"] is not None), sum(1 for x in K["ports"] if x["lon"] is not None)
        every = {"country": {None: n_c("export")}, "ports": {None: (0, n_p("export"))}, "straits": {"yoy": (0, ns), "pre": (0, ns)}, "calls": {"yoy": (0, nc), "pre": (0, nc)}}
        mine = sum(1 for r in ports if r["iso3"] == "CHN")
        c = doc["counts"]
        return {"layers": {k: every[k] for k in order}, "modes": {"country": {m: n_c(m) for m in ("export", "import")}, "ports": {m: (0, n_p(m)) for m in ("export", "import")}},
                "mode_back": {"country": "export", "ports": "export"}, "countries": len(by), "isos": sorted(by), "pick": "CHN", "sort": ("en", lambda iso: by[iso]["export"]["now"]),
                "sheet": lambda s: [("its exports and its imports by sea", len(s["tiles"]) == 2), ("every one of its ports (%d)" % mine, len(s["rows"]) == mine)],
                "said": [("the document is the trade map engine's: cargo to %s, chokepoints to %s; %d ports in %d countries, %d of %d chokepoints placed, %d ports the catalogue gives no place for" % (
                              doc["as_of"]["cargo"], doc["as_of"]["calls_chokepoints"], c["ports"], c["countries"], c["chokepoints_placed"], c["chokepoints"], doc["unplaced"]["ports_n"]),
                          lambda page: c["ports"] >= 1500 and c["chokepoints_placed"] >= 20 and len(codes) == len(by)),
                         ("PortWatch's own notices are listed under the boards (%d), and said to be unvalidated" % len(doc["notices"]),
                          lambda page: page.evaluate("() => { const e = document.querySelector('[data-jwm-desk] .jwm-extra'); return /unvalidated/.test(e.innerText) ? e.querySelectorAll('tbody tr').length : 0; }") == len(doc["notices"]))]}
    return expect


def waited(page, js, seconds=40):
    try:
        page.wait_for_function(js, timeout=seconds * 1000)
        return True
    except Exception:                                    # noqa: BLE001
        return False


def cargo_page(page, d):
    done = waited(page, "() => { const e = document.getElementById('cargo-cohort'); return e && !/^(Unavailable|Reading|Loading)/.test(e.textContent.trim()); }")
    g = page.evaluate("() => ({ cards: document.querySelectorAll('main section.card').length, cohort: (document.getElementById('cargo-cohort') || {}).textContent, note: !!document.querySelector('main section.note') })")
    return (done and g["cards"] >= 5 and g["note"], "its research note and its %d cards are there; the same-port cohort reads \"%s\"" % (g["cards"], str(g["cohort"])[:110]))


def physical_page(page, d):
    done = waited(page, "() => { const e = document.getElementById('pt-shipping-status'); return e && !/^(Loading|Unavailable)/.test(e.textContent.trim()); }")
    g = page.evaluate("() => ({ cards: document.querySelectorAll('main section.card').length, ship: (document.getElementById('pt-shipping-status') || {}).textContent, cov: (document.getElementById('pt-shipping-coverage') || {}).textContent, "
                      "note: !!document.querySelector('main section.note') })")
    return (done and g["cards"] >= 3 and g["note"], "its research note and its %d cards are there; shipping observations read \"%s\" / \"%s\"" % (g["cards"], str(g["ship"])[:70], str(g["cov"])[:90]))


def trade_extra(page, sel, check, rehearsal, docs=None, shot=None, top=None, first=None, **kw):
    """The dots: a chokepoint and a port answer the pointer and open their own sheets, with the document's figures."""
    doc = docs["trade"]
    cols = doc["cargo"]["port_cols"]
    hz = next(x for x in doc["calls"]["chokepoints"] if x["name"] == "Strait of Hormuz")
    big = max((dict(zip(cols, row)) for row in doc["cargo"]["ports"]), key=lambda r: r["exp_now"] or 0)

    def probe(layer, dot):
        page.click(sel + " [data-jl='%s']" % layer)
        page.wait_for_timeout(450)
        pt = page.evaluate(DOT_AT, dot)
        if not pt:
            return None, None
        page.mouse.move(pt[0], pt[1])
        page.wait_for_timeout(300)
        tip = page.evaluate(TIP)
        return pt, tip

    pt, tip = probe("straits", hz["id"])
    if not pt:
        check(False, "the Strait of Hormuz has no dot that can be reached")
    else:
        top(sel)
        page.mouse.move(*page.evaluate(DOT_AT, hz["id"]))
        page.wait_for_timeout(250)
        shot("3b-chokepoints")
        page.mouse.click(*page.evaluate(DOT_AT, hz["id"]))
        page.wait_for_timeout(700)
        s = page.evaluate(SHEET)
        nums = re.findall(r"\| ([0-9.,]+) \|", " | ".join(s["tiles"]) + " |") if s else []
        shown = float(nums[0].replace(",", "")) if nums else None
        check(bool(s) and s["name"] == hz["name"] and hz["name"] in tip and len(s["tiles"]) == 4 and shown is not None and abs(shown - hz["now"]) <= 0.051,
              "a chokepoint is a dot that answers: the pointer says \"%s\"; a click opens its sheet (%s): %s calls a day in the document, %s on the sheet; four windows" % (tip[:140], s and s["name"], hz["now"], shown))
        top(sel + " .jwm-sheet")
        shot("3c-chokepoint-sheet")
    pt, tip = probe("ports", big["id"])
    if not pt:
        check(False, "the largest port (%s) has no dot that can be reached" % big["name"])
    else:
        top(sel)
        shot("3d-every-port")
        page.mouse.click(*page.evaluate(DOT_AT, big["id"]))
        page.wait_for_timeout(700)
        s = page.evaluate(SHEET)
        check(bool(s) and s["name"] == big["name"] and big["name"] in tip and len(s["tiles"]) == 2,
              "a port is a dot that answers: the pointer says \"%s\"; a click opens its sheet (%s), exports and imports apart" % (tip[:140], s and s["name"]))
    page.click(sel + " [data-jl='%s']" % first)
    page.wait_for_timeout(300)


def wd_read(doc, known):
    """What the page should draw of one world-data document: the newest period before any projection, and the counts."""
    P = doc["periods"]
    rows = {k: v for k, v in doc["rows"].items() if k in known}
    year = int(doc["projection_from"]) - 1 if doc.get("projection_from") else int(str(doc.get("updated") or "9999")[:4])
    base = max(i for i, p in enumerate(P) if int(p[:4]) <= year and any(isnum(v[i]) for v in rows.values()))
    lo = max(0, base - 5)

    def latest(k):
        for i in range(base, lo - 1, -1):
            if isnum(rows[k][i]):
                return i, rows[k][i]
        return None
    pct = bool(re.search(r"%|percent", doc["name"], re.I)) and not re.search(r"\bindex\b", doc["name"], re.I)

    def changed(k, years):
        x = latest(k)
        if not x or x[0] - years < 0:
            return False
        prev = rows[k][x[0] - years]
        return isnum(prev) and (pct or prev > 0)
    return {"P": P, "rows": rows, "base": base, "lo": lo, "latest": latest, "n_latest": sum(1 for k in rows if latest(k)), "at": lambda i: sum(1 for v in rows.values() if isnum(v[i])),
            "changed": lambda years: sum(1 for k in rows if changed(k, years))}


def world_expect(d, iso3=None):
    idx, doc = d["idx"], d["doc"]
    codes = sorted(set(k for key in ("doc", "res", "ca") for k in d[key]["rows"]))
    known = set(c for c, r in zip(codes, iso3(codes)) if r == c)
    d["_known"] = known
    w = wd_read(doc, known)
    P, base = w["P"], w["base"]
    level = {"latest": w["n_latest"]}
    for i in range(base, w["lo"] - 1, -1):
        level[P[i]] = w["at"](i)
    level[P[-1]] = w["at"](len(P) - 1)                        # the last projection year
    c = idx["counts"]
    feat = sum(len(g["items"]) for g in idx["featured"])
    rank = sorted((v[1] for v in (w["latest"](k) for k in w["rows"]) if v), reverse=True)
    return {"layers": {"level": level, "change": {"1": w["changed"](1), "5": w["changed"](5), "10": w["changed"](10)}}, "countries": len(w["rows"]), "isos": sorted(w["rows"]), "pick": "JPN",
            "sort": ("v", lambda iso: (w["latest"](iso) or (None, None))[1]),
            "sheet": lambda s: [("its newest figure and where it ranks among %d" % len(rank), ("highest of %d" % len(rank)) in s["text"]), ("its changes over one, five and ten years", len(s["tiles"]) >= 4),
                                ("its last fourteen periods, projections marked", len(s["rows"]) == 14 and "proj." in s["text"])],
            "said": [("the index is the engine's: %d indicators have a document (%d World Bank of %d in the bank, %d IMF); %d World Bank files have no figure for any economy, %d are still to convert" % (
                          c["indicators"], c["wb"], c["wb_in_bank"], c["imf"], c["wb_without_a_figure"], c["wb_left"]), lambda page: c["imf"] >= (2 if REHEARSAL else 40) and c["wb"] >= (4 if REHEARSAL else 15000)),
                     ("the chooser offers the short list (%d indicators in %d groups), opens on %s, and offers a search of all %d" % (feat, len(idx["featured"]), doc["name"], c["indicators"]),
                      lambda page: page.evaluate("() => { const s = document.querySelector('[data-jwd-sel]'), f = document.querySelector('[data-jwd-find]'); return [s.options.length, s.value, !!f]; }") == [feat, "imf:PCPIPCH", True]),
                     ("it says from which year the figures are the IMF's projections (%s)" % doc["projection_from"], lambda page: page.evaluate("(y) => document.querySelector('[data-jwm-desk] .jwm-status').innerText.includes('from ' + y + ' on')", doc["projection_from"]))]}


def data_page(page, d):
    done = waited(page, "() => document.querySelectorAll('#g a.card').length > 20")
    g = page.evaluate("() => ({ cards: document.querySelectorAll('#g a.card').length, tot: document.querySelectorAll('#tot > div').length, roll: (document.getElementById('roll') || {}).innerText || '' })")
    return (done and g["cards"] >= 50 and g["tot"] >= 3, "its %d provider cards, its %d totals and its theme line (\"%s\") are there" % (g["cards"], g["tot"], g["roll"][:60].replace("\n", " ")))


def world_extra(page, sel, check, rehearsal, docs=None, shot=None, top=None, first=None, **kw):
    """The chooser: an indicator from the short list, one found by searching every indicator, and the way back."""
    known = docs["_known"]

    def title():
        return page.evaluate("(s) => document.querySelector(s + ' .jwm-title').innerText", sel)

    def info():
        return page.evaluate(INFO, sel)
    page.click(sel + " [data-jl='level']")
    page.click(sel + " [data-jw='latest']")
    res = wd_read(docs["res"], known)
    page.select_option(sel + " [data-jwd-sel]", "wb:FI.RES.TOTL.CD")
    ok = waited(page, "() => /Total reserves/.test(document.querySelector('[data-jwm-desk] .jwm-title').innerText)", 25)
    page.wait_for_timeout(500)
    g = info()
    check(ok and g["coloured"] == g["painted"] == res["n_latest"] and "ind=wb%3AFI.RES.TOTL.CD" in page.url,
          "an indicator from the short list redraws the map: %s; %d economies coloured (its document has %d with a figure since %s); the address names it" % (title().split(" · ")[0], g["coloured"], res["n_latest"], res["P"][res["lo"]]))
    top(sel)
    shot("3b-reserves")
    page.fill(sel + " [data-jwd-find]", "current account")
    found = waited(page, "() => document.querySelectorAll('[data-jwd-hits] button').length > 0", 30)
    hits = page.evaluate("() => [...document.querySelectorAll('[data-jwd-hits] button')].map(b => b.getAttribute('data-jwd-go'))")
    top(sel)
    shot("3c-search")
    check(found and "wb:BN.CAB.XOKA.GD.ZS" in hits and "imf:BCA_NGDPD" in hits, "the search reads the whole list and finds \"current account\" in both sources: %d shown, first %s" % (len(hits), hits[:4]))
    if "wb:BN.CAB.XOKA.GD.ZS" in hits:
        ca = wd_read(docs["ca"], known)
        page.click(sel + " [data-jwd-go='wb:BN.CAB.XOKA.GD.ZS']")
        ok = waited(page, "() => /Current account balance \\(% of GDP\\)/.test(document.querySelector('[data-jwm-desk] .jwm-title').innerText)", 25)
        page.wait_for_timeout(500)
        g = info()
        legend = page.evaluate("(s) => document.querySelector(s + ' .jwm-legend').innerText", sel)
        stored = page.evaluate("() => { try { return localStorage.getItem('jh.world-map.worlddata.ind'); } catch (e) { return null; } }")
        check(ok and g["coloured"] == g["painted"] == ca["n_latest"] and MINUS in legend and stored == "wb:BN.CAB.XOKA.GD.ZS",
              "a click on a result draws it: %d economies (its document has %d); a balance is drawn around zero (%s); the choice is remembered" % (g["coloured"], ca["n_latest"], legend.replace("\n", " ")[:80]))
        top(sel)
        shot("3d-current-account")
    page.select_option(sel + " [data-jwd-sel]", "imf:PCPIPCH")
    waited(page, "() => /Inflation, average consumer prices/.test(document.querySelector('[data-jwm-desk] .jwm-title').innerText)", 25)
    page.wait_for_timeout(400)


def bis_expect(d, iso3=None):
    doc = d["bis"]
    codes = [r["code"] for r in doc["by_counterparty"]]
    by = {iso: r for iso, r in zip(iso3(codes), doc["by_counterparty"]) if iso and isnum(r.get("latest_bn"))}
    jp, tot = by["JPN"], doc["total"]
    return {"layers": {"yoy": {None: sum(1 for r in by.values() if isnum(r.get("yoy_pct")))}, "qoq": {None: sum(1 for r in by.values() if isnum(r.get("qoq_pct")))}, "size": {None: len(by)}},
            "countries": len(by), "isos": sorted(by), "pick": "JPN", "sort": ("bn", lambda iso: by[iso]["latest_bn"]),
            "sheet": lambda s: [("its claims, the change on a year and on the quarter", len(s["tiles"]) == 3), ("its period (%s)" % jp["period"], jp["period"] in s["text"])],
            "said": [("the document is the BIS cross-border engine's: %s, %d counterparties, all countries %s bn (%+.1f%% on a year)" % (jp["period"], len(by), tot.get("latest_bn"), tot.get("yoy_pct")),
                      lambda page: len(by) >= 10 and page.evaluate("() => /on all countries/.test(document.querySelector('[data-jwm-desk] .jwm-status').innerText)"))]}


def bis_page(page, d):
    done = waited(page, "() => document.querySelectorAll('#tbl tbody tr').length > 5")
    g = page.evaluate("() => ({ rows: document.querySelectorAll('#tbl tbody tr').length, hero: document.querySelectorAll('#hero .card').length, foot: (document.getElementById('foot') || {}).innerText || '' })")
    return (done and g["rows"] >= 10 and g["hero"] >= 2, "its %d hero cards and its counterparty board of %d rows are there (\"%s\")" % (g["hero"], g["rows"], g["foot"][:70].replace("\n", " ")))


def eurodollar_page(page, d):
    done = waited(page, "() => { const e = document.getElementById('hero'); return e && !/^Loading/.test(e.textContent.trim()); }")
    g = page.evaluate("() => ({ hero: (document.getElementById('hero') || {}).innerText || '', panels: document.querySelectorAll('section.panel').length, board: (document.getElementById('board') || { children: [] }).children.length })")
    return (done and g["panels"] >= 4, "its funding evidence is there under the map: %d panels, the comparisons board has %d parts; it says \"%s\"" % (g["panels"], g["board"], g["hero"][:80].replace("\n", " ")))


MACRO_KEYS = (("unemployment", "value"), ("pmi", "value"), ("ip_yoy", "value"), ("equity_3m", "return_pct"), ("currency_3m", "change_pct"))


def macro_expect(d, iso3=None):
    doc = d["macro"]
    by = {iso: c for iso, c in zip(iso3([c["code"] for c in doc["countries"]]), doc["countries"]) if iso}
    layers = {"composite": {None: sum(1 for c in by.values() if isnum(c.get("composite_score")))}, "regime": {None: sum(1 for c in by.values() if c.get("regime") in ("HOT", "MIXED", "COLD"))}}
    for k, f in MACRO_KEYS:
        layers[k] = {None: sum(1 for c in by.values() if isinstance(c.get(k), dict) and isnum(c[k].get(f)) and isnum(c[k].get("score_0_100")))}
    de = by["DEU"]
    return {"layers": layers, "countries": len(by), "isos": sorted(by), "pick": "DEU", "sort": ("c", lambda iso: by[iso]["composite_score"]),
            "sheet": lambda s: [("its composite and regime (%s)" % de["regime"], de["regime"] in s["text"]), ("one tile for each component the engine has for it (%d)" % de["n_components"], len(s["tiles"]) == 1 + sum(1 for k, _ in MACRO_KEYS if de.get(k)))],
            "said": [("the document is the global macro engine's: %d countries, %s, average composite %s" % (len(by), doc.get("global_regime"), doc.get("global_avg_composite")),
                      lambda page: len(by) >= 10 and page.evaluate("(w) => document.querySelector('[data-jwm-desk] .jwm-status').innerText.includes(w)", str(doc.get("global_regime"))))]}


def macro_page(page, d):
    done = waited(page, "() => { const e = document.getElementById('globalScore'); return e && e.textContent.trim() !== '\u2014' && document.querySelectorAll('table tbody tr').length > 5; }")
    g = page.evaluate("() => ({ score: (document.getElementById('globalScore') || {}).textContent, rows: [...document.querySelectorAll('table tbody tr')].filter(r => !r.closest('[data-jwm-desk]')).length, regime: (document.getElementById('globalRegime') || {}).textContent })")
    return (done and g["rows"] >= 10, "its banner (%s, %s) and its heat table of %d countries are there" % (g["regime"], g["score"], g["rows"]))


def geo_expect(d, iso3=None):
    rows = d["geo"]["rankings"]
    by = {iso: r for iso, r in zip(iso3([r["country"] for r in rows]), rows) if iso}
    cn = by["CHN"]
    return {"layers": {"groups": {"24": sum(1 for r in by.values() if isnum(r.get("mentions_24h"))), "48": sum(1 for r in by.values() if isnum(r.get("mentions_48h")))},
                       "terms": {None: sum(1 for r in by.values() if isnum(r.get("crisis_hits")))}, "share": {None: sum(1 for r in by.values() if isnum(r.get("crisis_share")))}},
            "countries": len(by), "isos": sorted(by), "pick": "CHN", "go_value": "China", "sort": ("c1", lambda iso: by[iso]["mentions_24h"]),
            "sheet": lambda s: [("the page's own five columns for it", len(s["tiles"]) == 5), ("its 24-hour count as the page prints it (%s)" % format(cn["mentions_24h"], ","), format(cn["mentions_24h"], ",") in s["text"])],
            "said": [("the map reads the page's own table, whole: %d of %d countries, every name known to the map" % (len(by), len(rows)),
                      lambda page: len(by) == len(rows) and page.evaluate("() => document.querySelectorAll('#geo-countries tbody tr').length") == len(rows)),
                     ("it says what the counts are not: no stress ranking, no forecast; and draws no ranking board", lambda page: page.evaluate(
                         "() => { const h = document.querySelector('[data-jwm-desk]'); return /no stress ranking, no forecast/.test(h.querySelector('.jwm-status').innerText) && /never a measure of risk/.test(h.querySelector('.jwm-note').innerText) && h.querySelectorAll('.jwm-board').length === 0; }"))]}


def geo_page(page, d):
    g = page.evaluate("() => ({ cov: (document.getElementById('geo-coverage') || {}).textContent, rows: document.querySelectorAll('#geo-countries tbody tr').length, mode: (document.getElementById('geo-mode') || {}).textContent, "
                      "status: (document.getElementById('geo-status') || {}).textContent })")
    return (g["rows"] >= 20 and "Unavailable" not in str(g["cov"]), "its research record is all there: coverage \"%s\", %d country rows, \"%s\"" % (str(g["cov"])[:60], g["rows"], str(g["mode"])[:60]))


DESKS = [
    {"key": "cycle", "page": "/global-cycle.html", "name": "Global business cycle", "docs": {"cyc": "data/global-business-cycle.json", "rec": "data/global-recession.json", "cli": "data/oecd-cli.json"},
     "expect": cycle_expect, "own": cycle_page, "before": ".stats", "go": "component-country"},
    {"key": "recession", "page": "/global-recession.html", "name": "Global recession research", "docs": {"cyc": "data/global-business-cycle.json", "rec": "data/global-recession.json", "cli": "data/oecd-cli.json"},
     "expect": cycle_expect, "own": recession_page, "before": ".stats", "go": "recession-country"},
    {"key": "flows", "page": "/global-flow-desk.html", "name": "Money-flow engine", "docs": {"map": "data/global-flow-map.json"}, "expect": flows_expect, "own": flows_page, "before": "#mm-root", "first": True,
     "extra": flows_extra},
    {"key": "capital", "page": "/capital-inflows.html", "name": "Capital inflows", "docs": {"cap": "data/capital-inflows-countries.json"}, "expect": capital_expect, "own": capital_page, "before": "#jh-tearsheet"},
    {"key": "trade", "page": "/port-cargo.html", "name": "Port cargo", "docs": {"trade": "data/trade-map.json"}, "expect": trade_expect(("country", "ports", "straits", "calls")), "own": cargo_page, "before": "main section.card",
     "extra": trade_extra},
    {"key": "physical", "page": "/physical-trade.html", "name": "Physical trade", "docs": {"trade": "data/trade-map.json"}, "expect": trade_expect(("straits", "country", "ports", "calls")), "own": physical_page,
     "before": "main section.card", "extra": trade_extra},
    {"key": "worlddata", "page": "/data.html", "name": "World Bank and IMF data", "docs": {"idx": "data/world-data/index.json", "doc": "data/world-data/imf/PCPIPCH.json", "res": "data/world-data/wb/FI.RES.TOTL.CD.json",
                                                                                         "ca": "data/world-data/wb/BN.CAB.XOKA.GD.ZS.json"},
     "expect": world_expect, "own": data_page, "before": "#g", "extra": world_extra},
    {"key": "georisk", "page": "/geo-risk.html", "name": "Geopolitical news research", "docs": {"geo": "data/geopolitical-risk.json"}, "expect": geo_expect, "own": geo_page, "before": ".geo-controls", "go": "geo-country",
     "ready_s": 150},
    {"key": "bis", "page": "/bis-crossborder.html", "name": "BIS cross-border claims", "docs": {"bis": "data/bis-crossborder.json"}, "expect": bis_expect, "own": bis_page, "before": "#hero"},
    {"key": "eurodollar", "page": "/eurodollar.html", "name": "Eurodollar funding research", "docs": {"bis": "data/bis-crossborder.json"}, "expect": bis_expect, "own": eurodollar_page, "before": "section.panel", "head": "#hero"},
    {"key": "macro", "page": "/global-macro.html", "name": "Global macro heatmap", "docs": {"macro": "data/global-macro.json"}, "expect": macro_expect, "own": macro_page, "before": "#globalBanner"},
]


def main():
    from ops_report import report
    now = datetime.now(timezone.utc)
    fails, shots = [], {}
    A = load("ops_6846")
    s3 = None
    if not REHEARSAL:
        import boto3
        s3 = boto3.client("s3", region_name=REGION)
    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1900])
            if not ok:
                fails.append(text)
            return ok

        def doc(key):
            if REHEARSAL:
                return json.loads(fetch(BASE + "/" + key))
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)

        r.heading("7054 - the world map on the desks that carry it, %s, %s" % ("REHEARSAL on " + BASE if REHEARSAL else "live site, real browser", now.isoformat(timespec="minutes")))
        desks = [d for d in DESKS if not ONLY or d["key"] in ONLY]

        r.section("0. What the site serves")
        kit = fetch(BASE + "/jh-world-map.js?t=%d" % (time.time() * 1000))
        local = (ROOT / "jh-world-map.js").read_text(encoding="utf-8")
        check(all(c in kit for c in ("#089981", "#f23645", "#3b82f6", "#F0B429")) and "JHWorldMap" in kit, "the kit as served kept its data colours (%d bytes; the repo's is %d): the site build did not recolour it" % (len(kit.encode()), len(local.encode())))
        ready = []
        deadline = time.time() + (5 if REHEARSAL else 780)     # one wait for the whole site, not one for each page
        for d in desks:
            while True:
                html = fetch(BASE + d["page"] + "?t=%d" % (time.time() * 1000))
                n = html.count('data-jwm-desk="%s"' % d["key"])
                tag = (re.search(r"/jh-world-map-desks\.js\?v=(\w+)", html) or [None, None])[1]
                if tag and tag not in SCRIPTS:
                    try:
                        SCRIPTS[tag] = fetch(BASE + "/jh-world-map-desks.js?v=" + tag)
                    except Exception:                    # noqa: BLE001
                        SCRIPTS[tag] = ""
                knows = bool(tag) and ("DESKS.%s = " % d["key"]) in SCRIPTS.get(tag, "")
                ktag = (re.search(r"/jh-world-map\.js\?v=(\w+)", html) or [None, None])[1]
                if ktag and ktag not in KITS:
                    try:
                        KITS[ktag] = fetch(BASE + "/jh-world-map.js?v=" + ktag)
                    except Exception:                    # noqa: BLE001
                        KITS[ktag] = ""
                newest = REHEARSAL or (bool(ktag) and KITS.get(ktag) == local)      # the kit the page asks for is the repo's, to the byte
                if (n == 1 and html.count("/jh-world-map.js?v=") == 1 and html.count("/jh-world-map-desks.js?v=") == 1 and knows and newest) or time.time() > deadline:
                    break
                time.sleep(20)
            if check(n == 1 and html.count("/jh-world-map.js?v=") == 1 and html.count("/jh-world-map-desks.js?v=") == 1 and knows and newest and html.index("/jh-world-map.js?v=") < html.index("/jh-world-map-desks.js?v="),
                     "%s is served with the map's place once and its two scripts once, the kit first (stamped %s: the repo's kit to the byte); the desks script it asks for (stamped %s by the site build) knows this desk" % (d["page"], ktag, tag)):
                ready.append(d)

        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for d in ready:
                r.section("%s (%s)" % (d["name"], d["page"]))
                sel = "[data-jwm-desk='%s']" % d["key"]
                try:
                    docs = {k: doc(v) for k, v in d["docs"].items()}
                except Exception as exc:                 # noqa: BLE001
                    check(False, "its documents could not be read: %s" % str(exc)[:200])
                    continue
                ctx = browser.new_context(viewport={"width": 1440, "height": 950}, user_agent=UA)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:200]))

                def info():
                    return page.evaluate(INFO, sel)

                def shot(name, quality=50):
                    page.wait_for_timeout(350)
                    shots["%s-%s" % (d["key"], name)] = page.screenshot(type="jpeg", quality=quality)

                def top(css):
                    page.evaluate("(c) => { const e = document.querySelector(c); if (e) window.scrollTo(0, e.getBoundingClientRect().top + scrollY - 12); }", css)
                    page.wait_for_timeout(250)

                page.goto(BASE + d["page"] + "?t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                try:
                    page.wait_for_selector(sel + "[data-jwm-on='ready'] .jwm-map svg .jwm-land", timeout=d.get("ready_s", 45) * 1000)
                except Exception:                        # noqa: BLE001
                    check(False, "the map did not draw: %s" % page.evaluate("(s) => { const h = document.querySelector(s); return h ? [h.getAttribute('data-jwm-on'), h.innerText.slice(0, 200)] : 'no host'; }", sel))
                    ctx.close()
                    continue
                page.wait_for_timeout(1500)
                E = d["expect"](docs, lambda names: page.evaluate("(a) => a.map(x => window.JHWorldMap.iso3Of(x))", names))
                g = info()
                first = E["layers"][g["layer"]]
                want, want_dots = pair(first.get(g["win"] or None, first.get(None)))
                order = page.evaluate("(a) => { const h = document.querySelector(a[0]), b = document.querySelector(a[1]), n = document.querySelector(a[2]); const y = e => e ? Math.round(e.getBoundingClientRect().top + scrollY) : null; return [y(n), y(h), y(b)]; }", [sel, d["before"], d.get("head", "main h1, h1")])
                heading_ok = d.get("first") or (order[0] is not None and order[0] < order[1])
                check(g["coloured"] == g["painted"] == want and (want_dots is None or g["dots"] == want_dots) and (g["wide"] <= 0 or g["mapWide"] == 0) and g["badges"] == 0 and heading_ok and order[2] is not None and order[1] < order[2],
                      "the map is on top: %s (%s px down) and above the page's own content (%s px); it opens on %s with %s; %s; %d px tall" % (
                          "the first thing on the page" if d.get("first") else "under the page's heading", order[1], order[2], g["title"].split(" · ")[0],
                          "%d countries coloured (the document has %d)" % (g["coloured"], want) if want_dots is None else "%d dots (the document has %d)" % (g["dots"], want_dots), width_word(g), g["height"]))
                lab = page.evaluate(LABELS, sel)
                check(lab is not None and not lab["cut"] and not lab["over"],
                      "no figure written on the map is cut by its frame or sits on another: %s figures written%s" % (
                          lab and lab["n"], "" if lab and not lab["cut"] and not lab["over"] else "; cut %s; on another %s" % (lab and lab["cut"], lab and lab["over"])))
                for label, fn in E.get("said") or []:
                    check(bool(fn(page)), label)
                top(sel)
                shot("1-on-top")
                if not REHEARSAL:
                    ok, text = d["own"](page, docs)
                    check(ok, "the page's own content is all there under the map: " + text)
                # every layer, every window
                seen = []
                for layer, wins in E["layers"].items():
                    page.click(sel + " [data-jl='%s']" % layer)
                    page.wait_for_timeout(220)
                    for w, n in wins.items():
                        if w is not None:
                            page.click(sel + " [data-jw='%s']" % w)
                            page.wait_for_timeout(200)
                        g = info()
                        seen.append((layer, w, g["coloured"], g["painted"], pair(n)[0], g["dots"], pair(n)[1]))
                for layer, modes in (E.get("modes") or {}).items():                    # the second chooser of a layer (which security)
                    page.click(sel + " [data-jl='%s']" % layer)
                    page.wait_for_timeout(200)
                    if layer == "buy":
                        page.click(sel + " [data-jw='m12']")
                    for md, n in modes.items():
                        page.click(sel + " [data-jm='%s']" % md)
                        page.wait_for_timeout(200)
                        g = info()
                        seen.append((layer, md, g["coloured"], g["painted"], pair(n)[0], g["dots"], pair(n)[1]))
                    page.click(sel + " [data-jm='%s']" % ((E.get("mode_back") or {}).get(layer) or list(modes.keys())[0 if layer == "buy" else 1]))
                    page.wait_for_timeout(200)
                bad = [x for x in seen if not (x[2] == x[3] == x[4]) or (x[6] is not None and x[5] != x[6])]
                check(not bad and sorted(set(x[0] for x in seen)) == sorted(g["layers"]), "every layer colours exactly the countries the document has a figure for%s: %s%s" % (
                    ", and draws exactly its dots" if any(x[6] is not None for x in seen) else "",
                    ", ".join("%s%s %s" % (x[0], "/" + x[1] if x[1] else "", "%d" % x[2] if x[6] is None else "%d dots" % x[5]) for x in seen), "; WRONG: %s" % bad if bad else ""))
                last = list(E["layers"].keys())[-1]
                top(sel)
                shot("2-%s" % last)
                page.click(sel + " [data-jl='%s']" % list(E["layers"].keys())[0])
                page.wait_for_timeout(250)
                # a country
                pt = page.evaluate(INSIDE, E["pick"])
                if not pt:
                    check(False, "no point of %s could be clicked" % E["pick"])
                else:
                    page.mouse.move(pt[0], pt[1])
                    page.wait_for_timeout(250)
                    tip = page.evaluate("() => { const t = document.querySelector('.jwm-tip'); return t && t.style.display !== 'none' ? t.innerText.replace(/\\n/g, ' | ') : ''; }")
                    page.mouse.click(pt[0], pt[1])
                    page.wait_for_selector(sel + " .jwm-sheet", timeout=8000)
                    page.wait_for_timeout(700)
                    s = page.evaluate(SHEET)
                    parts = E["sheet"](s)
                    gone = page.evaluate("() => { const t = document.querySelector('.jwm-tip'); return !t || t.style.display === 'none'; }")
                    check(bool(tip) and all(ok for _, ok in parts) and gone, "the pointer names the country (%s); a click opens its sheet (%s): %s; %d tiles" % (tip[:150], s["name"], ", ".join(n for n, _ in parts) if all(ok for _, ok in parts) else "MISSING " + str([n for n, ok in parts if not ok]), len(s["tiles"])))
                    top(sel + " .jwm-sheet")
                    shot("3-sheet")
                    if d.get("extra"):
                        d["extra"](page, sel, check, REHEARSAL, docs=docs, shot=shot, top=top, first=list(E["layers"].keys())[0])
                    if d.get("go") and not REHEARSAL:
                        page.click(sel + " [data-jwm-go]")
                        page.wait_for_timeout(900)
                        v = page.evaluate("(id) => { const e = document.getElementById(id); return e ? e.value : null; }", d["go"])
                        check(v == E.get("go_value", E["pick"]), "from the sheet, one click sets the page's own country picker to %s and goes down to its rows" % v)
                    top(sel + " .jwm-sheet")
                    page.click(sel + " [data-jclose]")
                # boards
                g = info()
                if g["boards"]:
                    more = page.query_selector(sel + " [data-jall]")
                    if more:
                        i = more.get_attribute("data-jall")
                        before = g["boards"][int(i)][1]
                        more.click()
                        page.wait_for_timeout(250)
                        after = info()["boards"][int(i)][1]
                        check(after > before, "the boards: %s; \"Show all\" opens a whole list (%d rows, %d before)" % ([b[0].replace("\n", " ") for b in g["boards"]], after, before))
                    else:
                        say("the boards: %s (none longer than its first rows)" % [b[0] for b in g["boards"]])
                # the table
                page.click(sel + " [data-jfold]")
                page.wait_for_timeout(300)
                key, fn = E["sort"]
                t0 = page.evaluate(TABLE)
                page.click(sel + " .jwm-table th[data-jsort='%s']" % key)
                page.wait_for_timeout(200)
                t1 = page.evaluate(TABLE)
                page.click(sel + " .jwm-table th[data-jsort='%s']" % key)
                page.wait_for_timeout(200)
                t2 = page.evaluate(TABLE)
                isos = [x[0] for x in t1["first"]]
                vals = sorted([(fn(k), k) for k in E.get("isos") or docs_isos(docs, d)], key=lambda kv: kv[0] if isnum(kv[0]) else float("-inf"))
                real = [kv for kv in vals if isnum(kv[0])]
                hi, lo = set(k for v, k in real if v == real[-1][0]), set(k for v, k in real if v == real[0][0])
                check(t0["rows"] == E["countries"] and real and t1["first"][0][0] in hi and t2["first"][0][0] in lo,
                      "the table of every country: %d rows, %d columns; sorted on \"%s\" one way it starts with %s, the other way with %s (the document's largest and smallest)" % (
                          t0["rows"], len(t0["head"]), dict((h[0], h[1]) for h in t0["head"]).get(key, key).strip(), t1["first"][0][1], t2["first"][0][1]))
                top(sel + " .jwm-boards")
                shot("4-boards-and-table")
                # hide, remembered, show
                page.click(sel + " [data-jhide]")
                page.wait_for_timeout(300)
                h1 = info()
                page.reload(wait_until="domcontentloaded")
                page.wait_for_selector(sel + "[data-jwm-on='ready']", timeout=d.get("ready_s", 45) * 1000)
                page.wait_for_timeout(900)
                h2 = info()
                page.click(sel + " [data-jhide]")
                page.wait_for_timeout(600)
                h3 = info()
                check(h1["hidden"] and h1["height"] < 90 and h2["hidden"] and h2["height"] < 90 and not h3["hidden"] and h3["height"] > 400 and h3["coloured"] == want,
                      "\"Hide the map\" folds it to one line (%d px), it is still folded after a reload, and \"Show the map\" brings it back (%d px, %d countries)" % (h1["height"], h3["height"], h3["coloured"]))
                check(not errs, "no script error on the page: %s" % errs[:3])
                ctx.close()
                # a phone
                ctx = browser.new_context(viewport={"width": 390, "height": 844}, device_scale_factor=2, is_mobile=True, has_touch=True, user_agent=UA)
                page = ctx.new_page()
                page.goto(BASE + d["page"] + "?t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                page.wait_for_selector(sel + "[data-jwm-on='ready'] .jwm-map svg .jwm-land", timeout=d.get("ready_s", 45) * 1000)
                page.wait_for_timeout(1200)
                g = info()
                check((g["wide"] <= 0 or g["mapWide"] == 0) and g["coloured"] == want and (want_dots is None or g["dots"] == want_dots) and g["mapBox"][0] <= 390,
                      "on a phone: %s, the map is %d px wide; %s" % ("%d countries coloured" % g["coloured"] if want_dots is None else "%d dots" % g["dots"], g["mapBox"][0], width_word(g)))
                lab = page.evaluate(LABELS, sel)
                check(lab is not None and not lab["cut"] and not lab["over"],
                      "on a phone no figure on the map is cut or sits on another: %s figures written%s" % (
                          lab and lab["n"], "" if lab and not lab["cut"] and not lab["over"] else "; cut %s; on another %s" % (lab and lab["cut"], lab and lab["over"])))
                top(sel)
                shot("5-phone", 45)
                ctx.close()
            browser.close()

        for name, raw in shots.items():
            b64 = base64.b64encode(raw).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (name, len(raw)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(failed_checks=len(fails), desks=",".join(d["key"] for d in ready), screenshots=len(shots))
        print("EXIT: %d failed" % len(fails))
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("the world map is live on %d desks" % len(ready))


def docs_isos(docs, d):
    if "cyc" in docs:
        return sorted(docs["cyc"]["by_country"])
    return []


if __name__ == "__main__":
    main()
