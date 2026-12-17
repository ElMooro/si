"""ops 10041 - rerun of 10040 after the ready flag fix (ready only once every tile has been read). Live proof of my-heatmap.html (Khalid's 2026-12-17 19:30 UTC ask: his own heat map of picks, price and 1W/1M/1Q/6M/1Y change,
strongest first, GO-icon sized tiles packed to fill the page). Waits for the deploy, opens the page on desktop 1440x900 and a phone 390x844
with throwaway storage, checks the S&P 500 is first, tiles are sorted strongest first, every tile has five periods, tile width, add / remove /
sort / reload keep the list, the share link, and checks the page's 1M and 1Y figures for a few symbols against the proxy's own bars with an
independent calendar calculation. Changes nothing.
"""
import base64
import datetime as dt
import importlib.util
import json
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
BASE = "https://justhodl.ai"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
NAME = "ops_10041_my_heatmap_live_proof"
safe_eval = p8040.safe_eval
READ = """() => { const g = document.getElementById('mh'); if (!g) return null;
  const t = Array.from(g.querySelectorAll('.mh-t')); const box = e => { const x = e.getBoundingClientRect(); return [Math.round(x.left), Math.round(x.top), Math.round(x.width), Math.round(x.height)]; };
  const st = window.jhMyHeat ? window.jhMyHeat.state() : null;
  return {ready: g.getAttribute('data-mh-ready'), n: t.length, sort: st && st.sort, list: st && st.list,
    tiles: t.slice(0, 60).map(x => ({s: x.getAttribute('data-s'), v: x.getAttribute('data-v'), box: box(x), cells: x.querySelectorAll('.mh-c span').length, text: x.innerText.replace(/\\s+/g, ' ').slice(0, 120)})),
    visible: t.filter(x => { const r = x.getBoundingClientRect(); return r.top >= 0 && r.bottom <= innerHeight; }).length,
    status: (document.getElementById('mh-status') || {}).textContent, sync: (document.getElementById('mh-sync') || {}).textContent, vw: innerWidth, vh: innerHeight}; }"""


def get_json(url):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl ops probe)"})
        with urllib.request.urlopen(req, timeout=40) as res:
            return json.loads(res.read().decode("utf-8", "replace"))
    except Exception as e:  # noqa: BLE001
        return {"error": str(e)[:200]}


def bars_of(j):
    out = {}
    rows = (j or {}).get("bars") or []
    for b in rows:
        if isinstance(b, dict):
            t, c = b.get("time", b.get("t", b.get("date"))), b.get("close", b.get("c"))
        else:
            t, c = b[0], (b[4] if len(b) >= 5 else b[1])
        if t is None or c is None:
            continue
        if isinstance(t, str):
            d = t[:10]
        else:
            t = float(t)
            d = dt.datetime.utcfromtimestamp(t / 1000 if t > 1e12 else t).strftime("%Y-%m-%d")
        if float(c) > 0:
            out[d] = float(c)
    if not out and (j or {}).get("chart"):
        r0 = j["chart"]["result"][0]
        for tt, cc in zip(r0.get("timestamp") or [], ((r0.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []):
            if cc:
                out[dt.datetime.utcfromtimestamp(tt).strftime("%Y-%m-%d")] = float(cc)
    return sorted(out.items())


def back(d, months):
    y, m, day = int(d[:4]), int(d[5:7]), int(d[8:10])
    m -= months
    while m <= 0:
        m += 12
        y -= 1
    import calendar
    return "%04d-%02d-%02d" % (y, m, min(day, calendar.monthrange(y, m)[1]))


def page_live(log):
    for i in range(40):
        try:
            req = urllib.request.Request(BASE + "/jh-my-heatmap.js?nc=%d" % (time.time() * 1000), headers={"User-Agent": "Mozilla/5.0 (JustHodl ops probe)", "Cache-Control": "no-cache"})
            with urllib.request.urlopen(req, timeout=25) as res:
                t = res.read().decode("utf-8", "replace")
            if "loaded: loaded" in t:
                log("my-heatmap.html live after %d checks" % (i + 1))
                return True
        except Exception as e:  # noqa: BLE001
            log("fetch: %s" % str(e)[:120])
        time.sleep(30)
    return False


def wait_ready(page, secs=150):
    for _ in range(secs):
        s = safe_eval(page, "() => { const g = document.getElementById('mh'); return g ? g.getAttribute('data-mh-ready') : null; }")
        if s == "1":
            return True
        page.wait_for_timeout(1000)
    return False


def sorted_ok(tiles):
    v = [float(t["v"]) for t in tiles[1:] if t["v"] not in ("", None)]
    return all(v[i] <= v[i - 1] + 1e-9 for i in range(1, len(v))), len(v)


with report(NAME) as r:
    shots = {}
    problems = []
    r.section("0. deploy")
    if not page_live(r.log):
        problems.append("my-heatmap.html never went live")
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        r.section("1. desktop 1440x900, starter list")
        ctx = br.new_context(viewport={"width": 1440, "height": 900})
        page = ctx.new_page()
        errs = []
        page.on("pageerror", lambda e: errs.append(str(e)[:200]))
        page.goto(BASE + "/my-heatmap.html?nc=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        ok = wait_ready(page)
        s = safe_eval(page, READ) or {}
        r.log("ready %s: %s" % (ok, json.dumps({k: s.get(k) for k in ("n", "sort", "visible", "status", "sync", "vw")})))
        for t in (s.get("tiles") or [])[:8]:
            r.log("  tile %s" % json.dumps(t))
        tiles = s.get("tiles") or []
        good, priced = sorted_ok(tiles)
        widths = sorted(set(t["box"][2] for t in tiles))
        per_row = len([t for t in tiles if tiles and t["box"][1] == tiles[0]["box"][1]])
        r.log("sorted strongest first: %s over %d priced tiles; widths %s; %d per row; %d fully on screen" % (good, priced, widths, per_row, s.get("visible", 0)))
        if not tiles or tiles[0]["s"] != "^GSPC":
            problems.append("S&P 500 not first")
        if not good:
            problems.append("desktop tiles not sorted strongest first")
        if priced < len(tiles) - 2:
            problems.append("only %d of %d tiles priced" % (priced, len(tiles)))
        if any(t["cells"] != 5 for t in tiles):
            problems.append("a tile without five periods")
        if not widths or min(widths) < 130 or max(widths) > 200:
            problems.append("tile widths %s" % widths)
        shots["desktop-starter"] = page.screenshot(type="jpeg", quality=62)

        r.section("2. page figures vs the proxy's own bars")
        data = safe_eval(page, "() => { const d = window.jhMyHeat.state().data; const o = {}; ['^GSPC','NVDA','GLD','BTCUSD','TLT'].forEach(k => o[k] = d[k]); return o; }") or {}
        for sym, url in (("^GSPC", "/yf-ohlc?symbol=%5EGSPC&range=2y&interval=1d"), ("NVDA", "/yf-ohlc?symbol=NVDA&range=2y&interval=1d"),
                         ("GLD", "/yf-ohlc?symbol=GLD&range=2y&interval=1d"), ("BTCUSD", "/yf-ohlc?symbol=BTC-USD&range=2y&interval=1d"), ("TLT", "/yf-ohlc?symbol=TLT&range=2y&interval=1d")):
            pd = data.get(sym) or {}
            b = bars_of(get_json(PROXY + url))
            if not pd.get("price") or not b:
                r.log("%s: page %s, proxy bars %d" % (sym, json.dumps(pd)[:200], len(b)))
                problems.append("%s missing on page or proxy" % sym)
                continue
            asof = pd["asOf"]
            res = {}
            for key, months in (("1m", 1), ("1y", 12)):
                tgt = back(asof, months)
                base = [c for d, c in b if d <= tgt]
                res[key] = (pd["price"] / base[-1] - 1) * 100 if base else None
            r.log("%s price %.4f as of %s | page 1M %.2f 1Y %.2f | independent 1M %.2f 1Y %.2f | proxy last %s %.4f" % (
                sym, pd["price"], asof, pd["ch"]["1m"] or 0, pd["ch"]["1y"] or 0, res["1m"] or 0, res["1y"] or 0, b[-1][0], b[-1][1]))
            for key in ("1m", "1y"):
                if res[key] is not None and pd["ch"].get(key) is not None and abs(res[key] - pd["ch"][key]) > 0.6:
                    problems.append("%s %s page %.2f vs %.2f" % (sym, key, pd["ch"][key], res[key]))

        r.section("3. sort, add, remove, reload")
        page.click("[data-sort='1y']")
        page.wait_for_timeout(800)
        s = safe_eval(page, READ) or {}
        good, priced = sorted_ok(s.get("tiles") or [])
        r.log("sort 1Y: first five %s, sorted %s" % ([t["s"] for t in (s.get("tiles") or [])[:5]], good))
        if s.get("sort") != "1y" or not good or (s.get("tiles") or [{}])[0].get("s") != "^GSPC":
            problems.append("1Y sort wrong")
        shots["desktop-sort-1y"] = page.screenshot(type="jpeg", quality=62)
        page.fill("#mh-q", "AMD")
        page.wait_for_timeout(5000)
        sug = safe_eval(page, "() => Array.from(document.querySelectorAll('#mh-sug button')).slice(0, 4).map(b => b.textContent)")
        r.log("suggestions for AMD: %s" % sug)
        shots["desktop-add-search"] = page.screenshot(type="jpeg", quality=62)
        page.press("#mh-q", "Enter")
        page.wait_for_timeout(9000)
        s = safe_eval(page, READ) or {}
        amd = [t for t in (s.get("tiles") or []) if t["s"] == "AMD"]
        r.log("after add: AMD in list %s, tile %s, msg %s" % ("AMD" in (s.get("list") or []), json.dumps(amd[:1]), safe_eval(page, "() => document.getElementById('mh-msg').textContent")))
        if "AMD" not in (s.get("list") or []) or not amd or amd[0]["v"] in ("", None):
            problems.append("adding AMD failed")
        page.click("#mh-edit")
        page.wait_for_timeout(400)
        shots["desktop-edit"] = page.screenshot(type="jpeg", quality=62)
        page.click("[data-x='AMD']")
        page.wait_for_timeout(400)
        page.click("#mh-edit")
        s = safe_eval(page, READ) or {}
        if "AMD" in (s.get("list") or []):
            problems.append("removing AMD failed")
        page.evaluate("() => window.jhMyHeat.add('COIN')")
        page.reload(wait_until="domcontentloaded")
        wait_ready(page)
        s = safe_eval(page, READ) or {}
        r.log("after reload: sort %s, COIN kept %s, AMD gone %s, saved %s" % (s.get("sort"), "COIN" in (s.get("list") or []), "AMD" not in (s.get("list") or []),
                                                                                safe_eval(page, "() => (localStorage.getItem('jh_myheat') || '').slice(0, 300)")))
        if s.get("sort") != "1y" or "COIN" not in (s.get("list") or []):
            problems.append("list or sort not kept after reload")
        r.log("sync hook: %s" % safe_eval(page, "() => !!(window.__jhUserSync && window.__jhUserSync.push)"))
        r.log("desktop page errors: %s" % errs[:6])
        if errs:
            problems.append("desktop page errors")
        r.section("4. share link")
        page.goto(BASE + "/my-heatmap.html?s=NVDA,GLD,BTCUSD&nc=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        wait_ready(page)
        s = safe_eval(page, READ) or {}
        r.log("shared: %s, banner %s" % ([t["s"] for t in s.get("tiles") or []], safe_eval(page, "() => document.getElementById('mh-shared').style.display")))
        if [t["s"] for t in s.get("tiles") or []][:1] != ["^GSPC"] or len(s.get("tiles") or []) != 4:
            problems.append("share link view wrong")
        shots["desktop-shared"] = page.screenshot(type="jpeg", quality=62)
        ctx.close()

        r.section("5. phone 390x844")
        ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
        page = ctx.new_page()
        errs = []
        page.on("pageerror", lambda e: errs.append(str(e)[:200]))
        page.goto(BASE + "/my-heatmap.html?nc=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        wait_ready(page)
        s = safe_eval(page, READ) or {}
        tiles = s.get("tiles") or []
        per_row = len([t for t in tiles if tiles and t["box"][1] == tiles[0]["box"][1]])
        good, priced = sorted_ok(tiles)
        r.log("phone: %d tiles, %d per row, widths %s, sorted %s, scroll width %s" % (len(tiles), per_row, sorted(set(t["box"][2] for t in tiles)), good,
                                                                                   safe_eval(page, "() => document.documentElement.scrollWidth")))
        if per_row < 3 or not good or not tiles or tiles[0]["s"] != "^GSPC":
            problems.append("phone layout: %d per row, sorted %s" % (per_row, good))
        page.evaluate("() => window.scrollTo(0, 120)")
        page.wait_for_timeout(500)
        shots["phone"] = page.screenshot(type="jpeg", quality=62)
        r.log("phone page errors: %s" % errs[:6])
        ctx.close()
        br.close()
    for name, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.log("problems: %s" % problems)
    r.ok("proof recorded, %d problems" % len(problems))

if not shots:  # the browser never ran: the probe itself failed
    sys.exit(1)
