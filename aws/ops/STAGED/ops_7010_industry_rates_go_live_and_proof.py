"""ops 7010 - the company list, the beta rule and industry discount rates go live; then the pages, in a real browser.

Khalid, 2026-11-28: "1- yes add an eva button on the chart 2- your call just implement what you think is best
3- replace its flat 9% with the industry cost of capital now in the warehouse."   Dry run: ops 7009.

  1. Guard   the three functions are this checkout's and configured as their config.json says.
  2. Bank    ONE run of justhodl-damodaran, by hand, narrowed to his company list - only while the company map is not
             in the bucket where it is kept. Then: the map read back; asked for from outside it is refused; the
             premium, country and industry documents say what they said before, version aside.
             (The first run of this op, 15:53 UTC, found the map answered from outside under its first name: the
             bucket serves any key ending .json, whatever its prefix - ops 7011. The map is now kept gzipped under a
             name the bucket does not serve, and the first name is overwritten here, once, with a note that holds
             no map. Nothing is deleted.)
  3. EVA     ONE run of justhodl-eva-spread, by hand - only while its live document is not 1.3.0. Then the document:
             where every beta came from, the companies whose own was set aside, no cost of capital below zero.
  4. Value   ONE run of justhodl-gf-value, by hand, told to send no message - only while its live document is not
             1.1.0. Then the document: each company's rate, its source and its industry.
  5. Pages   on justhodl.ai in a real browser: the chart's EVA and Cost of capital buttons clicked, eva.html's betas
             section sorted both ways and opened whole, gf-value.html's rate and industry columns, a phone.

Second change, the same day (Khalid 10:20 CT: "I trust your call ... Do whats best"; dry run ops 7015): the map also
lists the companies his list calls financial, and GF Value 1.2.0 discounts those at their industry's cost of equity.
This op is the go-live and the proof of that too: the bank is run once more, narrowed, only while the map carries no
such list (his server is asked nothing: the file is banked); GF Value once more only while its document is not 1.2.0.
eva.html is also checked to keep to the width of a phone.

Safe to run again: with the map carrying the list and both documents on the new versions it invokes nothing.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import importlib.util
import io
import json
import re
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7010_industry_rates_go_live_and_proof"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
BANK, EVA, GFV = "justhodl-damodaran", "justhodl-eva-spread", "justhodl-gf-value"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MAP_KEY, RAW_FILE, MANIFEST = "damodaran/derived/company-industry-us.json.gz", "damodaran/raw/indname.xls", "data/warm/damodaran/manifest.json"
FIRST_NAME = "damodaran/derived/company-industry-us.json"          # where the map was first written, and answered from outside
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev/"
PREMIUM, COUNTRY, INDUSTRY, EVA_KEY, GFV_KEY = "data/equity-risk-premium.json", "data/country-risk-premiums.json", "data/industry-benchmarks.json", "data/eva-spread.json", "data/gf-value.json"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
BETA_COLS = ["ticker", "market_cap_usd", "own", "used", "from", "industry", "wacc_pct", "eva_spread_pct"]
NUMERIC = {"market_cap_usd", "own", "used", "wacc_pct", "eva_spread_pct"}
FROM = {"industry": "his industry table", "sector peers": "sector peers in this run", "market": "the market (1.0)"}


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


def fetch(path, timeout=90):
    with urllib.request.urlopen(urllib.request.Request(BASE + path, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=timeout) as resp:
        return resp.read()


def outside(url):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 jh-ops", "Range": "bytes=0-63"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as exc:
        return exc.code
    except Exception as exc:                  # noqa: BLE001
        return "no answer (%s)" % type(exc).__name__


def outside_body(url):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 jh-ops", "Cache-Control": "no-cache"}), timeout=30) as resp:
            return resp.status, resp.read(4096)
    except urllib.error.HTTPError as exc:
        return exc.code, b""
    except Exception as exc:                  # noqa: BLE001
        return "no answer (%s)" % type(exc).__name__, b""


def same_package(lam, fn, source, files):
    g = lam.get_function(FunctionName=fn)
    with urllib.request.urlopen(g["Code"]["Location"], timeout=120) as resp:
        z = zipfile.ZipFile(io.BytesIO(resp.read()))
    names = set(z.namelist())
    return g["Configuration"], {n: (n in names and z.read(n) == (source / n).read_bytes()) for n in files}


def fx(v, places=2):
    """As the page writes it: JavaScript's toFixed rounds the number's exact value half up; Python's % rounds a tie to even."""
    from decimal import Decimal, ROUND_HALF_UP
    return str(Decimal(v).quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP))


def pct2(v):
    return fx(v * 100) + "%"


def ordered(values, direction, numeric):
    """True when the values, in the order the page shows them, run the asked way with the empty ones last."""
    have = [v for v in values if v is not None and v != ""]
    if values[:len(have)] != have:
        return False
    key = (lambda v: v) if numeric else (lambda v: str(v).lower())
    return all((key(a) <= key(b)) if direction > 0 else (key(a) >= key(b)) for a, b in zip(have, have[1:]))


TEXT_ORDER = """([vals, d]) => { const have = vals.filter(v => v != null && v !== '');
  if (JSON.stringify(vals.slice(0, have.length)) !== JSON.stringify(have)) return false;
  return have.every((v, i) => i === 0 || (d > 0 ? String(have[i - 1]).localeCompare(String(v)) <= 0 : String(have[i - 1]).localeCompare(String(v)) >= 0)); }"""


def chart_part(new_page, ck, shots, say):
    page, errors = new_page()
    page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, int(time.time())), wait_until="domcontentloaded", timeout=120000)
    page.wait_for_selector("#btn-eva", timeout=90000, state="attached")
    page.wait_for_function("() => (window.lastBars || []).length > 300 && typeof window.jhOpenWorkspace === 'function'", timeout=90000)
    page.wait_for_timeout(1200)
    desks = page.evaluate("() => Array.from(document.querySelectorAll('#tfbar .wsdesk')).map(x => x.id)")
    say("desk buttons on the bar (%d): %s" % (len(desks), " ".join(desks)))
    at = desks.index("btn-val") if "btn-val" in desks else -1
    ck(at > 0 and desks[at:at + 4] == ["btn-val", "btn-eva", "btn-coc", "btn-cbond"] and len(set(desks)) == len(desks) == 47, "EVA and Cost of capital stand right after Value on the chart's bar, once each; 47 desk buttons, none twice (46 until COT extremes was added after Risk Map, ops 7026)")
    ck(all(b in desks for b in ("btn-macro", "btn-flows", "btn-mflow", "btn-cbe", "btn-hbf", "btn-cds", "btn-13f", "btn-ldr", "btn-rsch", "btn-ins", "btn-cryp", "btn-alrt")), "every button that was on the bar is still there")

    def show_bar():
        page.mouse.move(700, 3)                 # the toolbar hides until the pointer reaches the top edge
        try:
            page.wait_for_selector("#jh-ah-top.show", timeout=6000)
        except Exception:  # noqa: BLE001
            pass
        page.wait_for_timeout(400)

    for n, (bid, label, glyph, path, want) in enumerate((("btn-eva", "EVA", "Ev", "/eva.html", "#betas"), ("btn-coc", "Cost of capital", "CoC", "/cost-of-capital.html", "#cc-premium .cc-tile")), 1):
        try:
            show_bar()
            page.evaluate("(id) => document.getElementById(id).scrollIntoView({ inline: 'center', block: 'nearest' })", bid)
            page.wait_for_timeout(300)
            b = page.evaluate("(id) => { const x = document.getElementById(id), q = x.getBoundingClientRect(); return { label: x.querySelector('.l').textContent, glyph: x.querySelector('.g').textContent, title: x.title, box: [q.left, q.top, q.width, q.height], vw: window.innerWidth }; }", bid)
            if n == 1:
                shots["1-the-chart-bar"] = page.screenshot(type="jpeg", quality=82, clip={"x": max(0, min(b["box"][0] - 420, b["vw"] - 900)), "y": max(0, b["box"][1] - 14), "width": 900, "height": b["box"][3] + 30})
            try:
                page.mouse.move(b["box"][0] + b["box"][2] / 2, b["box"][1] + b["box"][3] / 2)
                page.click("#" + bid, timeout=6000)
                how = "a real click at %s" % [round(x) for x in b["box"][:2]]
            except Exception as exc:  # noqa: BLE001
                how = None
                say("%s: the pointer could not click it (%s)" % (label, str(exc)[:120]))
            ck(bool(how), "%s: the pointer reaches the button on the bar and clicks it (%s)" % (label, how))
            if not how:
                page.evaluate("(id) => document.getElementById(id).click()", bid)
            page.wait_for_selector("#ws-overlay.on iframe", timeout=20000)
            ov = page.evaluate("() => { const o = document.getElementById('ws-overlay'), f = o.querySelector('iframe'); return { src: f.getAttribute('src'), head: o.querySelector('.wshd span').textContent, open: o.querySelector('.wshd a').getAttribute('href') }; }")
            ck(b["label"] == label and b["glyph"] == glyph and b["title"].startswith(label + " · ") and ov["src"] == path and ov["head"].startswith(label + " · "),
               "%s (%s): the click opens %s in the chart's workspace under \"%s\"" % (label, glyph, ov["src"], ov["head"]))
            frame = None
            for _ in range(80):
                frame = next((f for f in page.frames if f != page.main_frame and path in f.url), None)
                if frame:
                    break
                page.wait_for_timeout(250)
            frame.wait_for_selector(want, timeout=90000)
            page.wait_for_timeout(1500)
            h1 = frame.evaluate("() => (document.querySelector('h1') || {}).textContent || ''")
            ck(("EVA" in h1) if bid == "btn-eva" else ("Cost of capital" in h1), "%s: the page inside the workspace is drawn (\"%s\")" % (label, h1.strip()[:60]))
            shots["%d-chart-%s" % (n + 1, label.lower().replace(" ", "-"))] = page.screenshot(type="jpeg", quality=58)
            page.click("#wsx")
            page.wait_for_timeout(400)
            ck(page.evaluate("() => !document.getElementById('ws-overlay').classList.contains('on')"), "%s: the workspace closes back to the chart" % label)
        except Exception as exc:  # noqa: BLE001
            ck(False, "%s raised %s: %s" % (label, type(exc).__name__, str(exc)[:240]))
            try:
                page.evaluate("() => { const o = document.getElementById('ws-overlay'); if (o) o.className = ''; }")
            except Exception:  # noqa: BLE001
                pass
    ck(not errors, "the chart threw no error (%s)" % (errors[:3] or "none"))


def eva_part(new_page, E, ck, shots, say):
    w, mk = E["wacc_inputs"], E.get("market") or {}
    page, errors = new_page()
    page.goto(BASE + "/eva.html?probe=%d" % int(time.time()), wait_until="domcontentloaded", timeout=120000)
    page.wait_for_selector("#betas table", timeout=90000)
    b = mk["betas"] if mk.get("betas") else w["betas"]
    n = mk["n_valid"] if mk.get("betas") else E["n_valid"]
    c = b.get("counts") or {}
    row = re.sub(r"\s+", " ", page.locator("#beta-rule").inner_text()).strip()
    want = "Betas taken from the industry %d of %d · %d from his table, %d from sector peers or 1.0" % (b["n_replaced"], n, c.get("industry", 0), c.get("sector peers", 0) + c.get("market", 0))
    ck(row == want, "eva.html's cost of capital box says: \"%s\"" % row)
    summ = re.sub(r"\s+", " ", page.locator("#betas-sum").inner_text()).strip()
    ck(summ.startswith("%d of %d companies · %d from his industry table · %d from sector peers in this run · %d at 1.0 · a company's own beta is used when it lies between %s and %s" % (
        b["n_replaced"], n, c.get("industry", 0), c.get("sector peers", 0), c.get("market", 0), ("%g" % b["usable_from"]), ("%g" % b["usable_to"]))) and summ.endswith("his table of %s" % w.get("industry_table_as_of")),
       "the section's line is the document's: \"%s\"" % summ)
    listed = b["replaced"]
    by = {x["ticker"]: x for x in listed}
    tick = "() => Array.from(document.querySelectorAll('#betas tbody tr')).map(tr => tr.querySelector('.tk').firstChild.textContent)"
    first = page.evaluate(tick)
    ck(first == [x["ticker"] for x in listed[:12]] and len(first) == min(12, len(listed)), "it opens on the %d largest companies whose own beta was set aside: %s" % (len(first), " ".join(first)))
    cells = page.evaluate("() => Array.from(document.querySelectorAll('#betas tbody tr')).slice(0, 4).map(tr => [tr.querySelector('.tk').firstChild.textContent].concat(Array.from(tr.children).slice(1).map(td => td.innerText.replace(/\\s+/g, ' ').trim())))")
    for cc in cells:
        x = by[cc[0]]
        ck(cc[2] == ("none" if x["own"] is None else fx(x["own"], 3)) and cc[3] == fx(x["used"], 3) and cc[4] == FROM.get(x["from"]) and cc[5] == (x["industry"] or "not in his list") and cc[6] == fx(x["wacc_pct"]) + "%",
           "%s (%s): own beta %s, used %s, %s, %s, cost of capital %s, spread %s" % (cc[0], cc[1], cc[2], cc[3], cc[4], cc[5], cc[6], cc[7]))
    page.locator("#betas-h").scroll_into_view_if_needed()
    page.wait_for_timeout(300)
    shots["4-eva-betas-taken-from-the-industry"] = page.screenshot(type="jpeg", quality=66)
    if len(listed) > 12:
        page.locator("#betas [data-beta-all]").click()
        ck(len(page.evaluate(tick)) == len(listed), "\"Show all %d\" opens the whole list (%d rows)" % (len(listed), len(page.evaluate(tick))))
    ways = []
    for col in BETA_COLS:
        got = []
        for _ in range(2):
            page.locator("#betas th[data-beta-sort=%s]" % col).click()
            order = page.evaluate(tick)
            aria = page.locator("#betas th[data-beta-sort=%s]" % col).get_attribute("aria-sort")
            d = 1 if aria == "ascending" else -1
            vals = [by[t].get(col) for t in order] if sorted(order) == sorted(by) else None
            # words are compared as the browser compares them (its own collation), numbers here
            right = vals is not None and (ordered(vals, d, True) if col in NUMERIC else page.evaluate(TEXT_ORDER, [vals, d]))
            got.append((aria, len(order) == len(listed) and right))
        ways.append((col, got))
    ck(all({g[0] for g in got} == {"ascending", "descending"} and all(g[1] for g in got) for col, got in ways), "every one of the %d columns sorts both ways, every company kept, the empty ones last: %s" % (
        len(BETA_COLS), ", ".join("%s %s" % (col, "ok" if all(g[1] for g in got) else "NOT") for col, got in ways)))
    if mk.get("betas") and w.get("betas"):
        page.locator("#betas [data-beta-scope=page]").click()
        s2 = re.sub(r"\s+", " ", page.locator("#betas-sum").inner_text()).strip()
        ck(s2.startswith("%d of %d companies" % (w["betas"]["n_replaced"], E["n_valid"])), "the other view, the companies on this page: \"%s\"" % s2[:90])
        mine = page.evaluate(tick) if w["betas"]["n_replaced"] else []
        ck(len(mine) == min(12, w["betas"]["n_replaced"]) and set(mine) <= {x["ticker"] for x in w["betas"]["replaced"]}, "it lists that view's %d: %s" % (w["betas"]["n_replaced"], " ".join(mine) or "none"))
    ck(not errors, "eva.html threw no error (%s)" % (errors[:3] or "none"))
    ph, perr = new_page(phone=True)
    ph.goto(BASE + "/eva.html?probe=%d" % int(time.time()), wait_until="domcontentloaded", timeout=120000)
    ph.wait_for_selector("#betas table", timeout=90000)
    ph.locator("#betas-h").scroll_into_view_if_needed()
    ph.wait_for_timeout(300)
    box = ph.evaluate("() => { const t = document.querySelector('#betas table'), c = t.parentElement.getBoundingClientRect(); return [Math.round(c.left), Math.round(c.right), window.innerWidth]; }")
    wide = ph.evaluate("() => document.documentElement.scrollWidth - document.documentElement.clientWidth")
    ck(box[0] >= 0 and box[1] <= box[2] and box[2] == 390 and wide == 0 and not perr, "on a phone eva.html is no wider than the screen (wider by %s); each table scrolls inside its own card (%s)" % (wide, box))
    shots["6-phone-eva-betas"] = ph.screenshot(type="jpeg", quality=60)


def gfv_part(new_page, G, ck, shots, say):
    page, errors = new_page()
    page.goto(BASE + "/gf-value.html?probe=%d" % int(time.time()), wait_until="domcontentloaded", timeout=120000)
    page.wait_for_selector("#deep_body table", timeout=90000)
    x = G["discounting"]
    c = x.get("counts") or {}
    note = re.sub(r"\s+", " ", page.locator("#disc_note").inner_text()).strip()
    want = "Discount rates in this run: %s to %s, median %s · %d companies at their industry's cost of capital, %s%d at the whole market's%s · his table of %s. Each company's rate and industry are in the tables below." % (
        pct2(x["lowest"]), pct2(x["highest"]), pct2(x["median"]), c.get("industry", 0), ("%d financial companies at their industry's cost of equity, " % c["industry equity"]) if c.get("industry equity") else "",
        c.get("market", 0), (", %d at the fixed 9%%" % c["fixed"]) if c.get("fixed") else "", x.get("industry_table_as_of"))
    ck(note == want and page.locator("#disc_note").is_visible(), "gf-value.html says, above its tabs: \"%s\"" % note)
    heads = page.evaluate("() => Array.from(document.querySelectorAll('#deep_body th')).map(h => h.textContent.trim())")
    ck(heads == ["Ticker", "Price", "GF Value", "MoS", "Rating", "DCF", "DCF rate", "EV/EBIT", "Graham", "Lenses", "Industry"], "the table has the nine columns it had, and DCF rate and Industry: %s" % " | ".join(heads))
    read = "(id) => Array.from(document.querySelectorAll('#' + id + ' tbody tr')).map(tr => [tr.querySelector('.tk').textContent.trim(), tr.querySelector('[data-col=rate]').textContent.trim(), tr.querySelector('[data-col=industry]').textContent.trim(), tr.querySelector('[data-col=rate]').title])"

    def expect(row):
        m = row.get("dcf_meta") or {}
        rate = (pct2(m["wacc"]) + (" equity" if m.get("discount_source") == "industry equity" else "")) if m.get("wacc") is not None else "—"
        ind = row.get("industry") or ("not placed · whole market" if m.get("discount_source") == "market" else "—")
        return [row["ticker"], rate, ind]
    deep = page.evaluate(read, "deep_body")
    ck([d[:3] for d in deep] == [expect(row) for row in G["deepest_value"]], "the deepest-value list shows each company's rate and industry as the document has them: %s" % "; ".join("%s %s %s" % tuple(d[:3]) for d in deep[:5]))
    told = next((d for d in deep if d[1] != "—"), None)
    ck(bool(deep) and all((d[1] == "—") or d[3] for d in deep), "pointing at a rate says where it was taken from (%s: \"%s\")" % (told[0] if told else "", told[3] if told else ""))
    shots["5-gf-value-rate-and-industry"] = page.screenshot(type="jpeg", quality=66)
    page.locator(".tab[data-t=all]").click()
    page.wait_for_timeout(300)
    allp = page.evaluate(read, "all_body")
    ck([d[:3] for d in allp] == [expect(row) for row in G["all_tickers"]], "the full universe: all %d companies with their rate and industry (%d not placed, at the whole market's)" % (
        len(allp), sum(1 for d in allp if d[2] == "not placed · whole market")))
    eqp = [d for d in allp if d[1].endswith(" equity")]
    ck(len(eqp) == c.get("industry equity", 0) and len(eqp) >= 40 and all("cost of equity for" in d[3] and "valued on its equity" in d[3] for d in eqp),
       "%d rows carry the word equity beside their rate, the %d the document counts; pointing at one says why (%s: \"%s\")" % (len(eqp), c.get("industry equity", 0), eqp[0][0] if eqp else "", eqp[0][3] if eqp else ""))
    row = page.locator("#all_body tbody tr", has=page.locator("[data-rate-kind=equity]")).first
    row.scroll_into_view_if_needed()
    page.wait_for_timeout(200)
    shots["8-gf-value-a-financial-company"] = page.screenshot(type="jpeg", quality=66)
    page.locator(".tab[data-t=method]").click()
    meth = re.sub(r"\s+", " ", page.locator("#pane-method").inner_text())
    ck("discounted at the cost of capital of the company's industry" in meth and "at its industry's cost of equity, as he values them" in meth and "9% WACC" not in meth, "the method tab names both rules and no longer says 9%")
    ck(not errors, "gf-value.html threw no error (%s)" % (errors[:3] or "none"))
    ph, perr = new_page(phone=True)
    ph.goto(BASE + "/gf-value.html?probe=%d" % int(time.time()), wait_until="domcontentloaded", timeout=120000)
    ph.wait_for_selector("#deep_body table", timeout=90000)
    wide = ph.evaluate("() => document.documentElement.scrollWidth - document.documentElement.clientWidth")
    ck(wide == 0 and not perr, "on a phone the page is no wider than the screen; the eleven columns scroll in their own box (wider by %s)" % wide)
    ph.locator("#disc_note").scroll_into_view_if_needed()
    shots["7-phone-gf-value"] = ph.screenshot(type="jpeg", quality=60)


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name=REGION, config=Config(read_timeout=930, connect_timeout=30, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name=REGION)
    A = load("ops_6846")
    fails, shots = [], {}
    with report(NAME) as r:
        def say(text):
            r.log(clean(text))

        def ck(ok, text):
            (r.ok if ok else r.fail)(clean(text))
            if not ok:
                fails.append(text)

        def doc_of(key):
            return json.loads(s3.get_object(Bucket=LIVE, Key=key)["Body"].read())

        def have(key):
            try:
                return s3.head_object(Bucket=LIVE, Key=key)
            except Exception:                 # noqa: BLE001
                return None

        r.heading("7010 - company list, beta rule and industry discount rates: live, %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))

        r.section("1. Guard: the three functions are this checkout's")
        for fn, files in ((BANK, ["lambda_function.py", "dam_core.py"]), (EVA, ["lambda_function.py", "dam_industry.py"]), (GFV, ["lambda_function.py", "dam_industry.py"])):
            cfg = json.loads((ROOT / "aws/lambdas" / fn / "config.json").read_text())
            try:
                cf, same = same_package(lam, fn, ROOT / "aws/lambdas" / fn / "source", files)
            except Exception as e:            # noqa: BLE001
                r.fail("%s could not be read (%s); nothing was invoked" % (fn, type(e).__name__))
                sys.exit(1)
            env = (cf.get("Environment") or {}).get("Variables", {})
            diff = {k: v for k, v in (cfg.get("env") or {}).items() if env.get(k) != v}
            say("%s: memory %s MB, timeout %s s, state %s, updated %s | files as in this checkout: %s" % (fn, cf.get("MemorySize"), cf.get("Timeout"), cf.get("State"), (cf.get("LastModified") or "")[:19], same))
            if not all(same.values()) or diff or cf.get("MemorySize") != cfg["memory"] or cf.get("Timeout") != cfg["timeout"] or cf.get("State") != "Active":
                r.fail("%s is not this checkout's or not configured as its config.json says (%s): wait for deploy-lambdas, then run again; nothing was invoked" % (fn, sorted(diff)))
                sys.exit(1)
        ck(True, "the bank, the EVA engine and GF Value are deployed as this checkout has them")

        r.section("2. The bank: his company list")
        before = {k: doc_of(k) for k in (PREMIUM, COUNTRY, INDUSTRY)}
        held = None
        if have(MAP_KEY):
            held = json.loads(gzip.decompress(s3.get_object(Bucket=LIVE, Key=MAP_KEY)["Body"].read()))
        if held is not None and "financial" in held:
            say("the company map is in the bucket with its list of financial companies: the bank is not run again")
        else:
            say("%s: ONE run by hand, narrowed to his company list (disclosed to Khalid)" % ("the map carries no list of financial companies yet" if held is not None else "no company map where it is kept"))
            t0 = time.time()
            resp = lam.invoke(FunctionName=BANK, InvocationType="RequestResponse", Payload=json.dumps({"trigger": "ops_7010_company_list", "only": [r"^indname\.xls$"]}).encode())
            out = json.loads(resp["Payload"].read() or b"{}")
            say("answered in %.0f s: %s" % (time.time() - t0, json.dumps({k: out.get(k) for k in ("ok", "version", "seconds", "listed", "asked", "changed", "banked_bytes", "in_bank", "groups", "wrote", "peak_memory_mb", "companies", "trouble")})))
            ck(not resp.get("FunctionError") and out.get("ok") is True and (out.get("groups") or {}).get("company") == "derived" and not out.get("trouble"), "the run finished without an error and derived the map")
        M = json.loads(gzip.decompress(s3.get_object(Bucket=LIVE, Key=MAP_KEY)["Body"].read()))
        raw = have(RAW_FILE)
        FIN = set(M.get("financial") or [])
        say("financial companies in his list: %s of %s | industries wholly financial: %s" % (M.get("n_financial"), M.get("n"), M.get("financial_industries")))
        ck(len(FIN) == M.get("n_financial") and 600 <= len(FIN) <= 1000 and FIN <= set(M.get("map") or {}) and len(M.get("financial_industries") or []) == 9 and (held is None or held.get("map") == M.get("map")),
           "the map lists %d companies his list calls financial, in nine wholly financial industries (and a few in mixed ones); the map of industries itself is unchanged" % len(FIN))
        say("the map: version %s, generated %s, file %s, sheet %r | %s companies in %s industries | other exchanges, not read: %s | set aside: %s | industries not in the table: %s" % (
            M.get("version"), M.get("generated_at"), json.dumps(M.get("file")), M.get("sheet"), M.get("n"), M.get("industries"), M.get("on_other_exchanges"), M.get("set_aside_two_industries"), M.get("industries_not_in_the_table")))
        ck(M.get("version") == "1.2.0" and (M.get("n") or 0) >= 4000 and len(M.get("map") or {}) == M.get("n") and M.get("industries_not_in_the_table") == [] and "Aswath Damodaran" in (M.get("source") or ""),
           "the map places %s US-listed companies in %s industries, each a row of the banked table, and names him" % (M.get("n"), M.get("industries")))
        ck(raw is not None and raw["ContentLength"] == (M.get("file") or {}).get("bytes"), "his file is kept whole beside the others (%s bytes)" % (raw or {}).get("ContentLength"))
        codes = {u: outside(u) for u in (BASE + "/" + MAP_KEY, BASE + "/data/" + MAP_KEY, "https://%s.s3.amazonaws.com/%s" % (LIVE, MAP_KEY), PROXY + MAP_KEY, PROXY + "data/" + MAP_KEY,
                                         BASE + "/" + RAW_FILE, "https://%s.s3.amazonaws.com/%s" % (LIVE, RAW_FILE), PROXY + RAW_FILE)}
        say("asked from outside: %s" % json.dumps(codes))
        ck(all(v in (400, 401, 403, 404, 405) for v in codes.values()), "a stranger asking for the map or his file is refused by the site, by the bucket and by the data proxy")
        old = have(FIRST_NAME)
        if old is not None and old["ContentLength"] > 2000:
            say("the map's first name still holds a map (%s bytes) the bucket serves: overwritten once with a note that holds none (disclosed to Khalid; nothing is deleted)" % old["ContentLength"])
            s3.put_object(Bucket=LIVE, Key=FIRST_NAME, ContentType="application/json", CacheControl="no-store", Body=json.dumps({
                "moved": True, "note": "This document is kept for the engines only and is not published.", "at": datetime.now(timezone.utc).isoformat(timespec="seconds")}).encode())
        elif old is None:
            say("the map's first name holds nothing")
        else:
            say("the map's first name holds the note (%s bytes)" % old["ContentLength"])
        seen = {u: outside_body(u) for u in ("https://%s.s3.amazonaws.com/%s" % (LIVE, FIRST_NAME), PROXY + FIRST_NAME)}
        say("the first name, asked from outside: %s" % json.dumps({u: [st, body.decode("utf-8", "replace")[:160]] for u, (st, body) in seen.items()}))
        ck(all(st in (403, 404) or (len(body) < 400 and b'"map"' not in body and b"AAPL" not in body) for st, body in seen.values()), "under its first name a stranger now gets a note and no map")
        try:
            say("bucket versioning: %s (an earlier version of a key is not readable from outside: the public statement allows s3:GetObject only)" % (s3.get_bucket_versioning(Bucket=LIVE).get("Status") or "off"))
        except Exception as e:                # noqa: BLE001
            say("bucket versioning could not be read (%s)" % type(e).__name__)
        sys.path.insert(0, str(ROOT / "aws/lambdas" / EVA / "source"))
        import dam_industry
        IND = dam_industry.Industries.load(s3, LIVE)
        ck(IND.ok and IND.companies == M.get("n") and IND.industry_of("AAPL") == (M.get("map") or {}).get("AAPL") and dam_industry.MAP_KEY == MAP_KEY,
           "the reader both engines carry (deployed as in this checkout) reads the map from where it is kept: %s companies, AAPL in %s" % (IND.companies, IND.industry_of("AAPL")))
        ck(IND.financial == FIN and IND.is_financial("V") and IND.is_financial("JPM") and IND.is_financial("BRK-B") == (bool({"BRK-B", "BRK", "BRK-A"} & FIN)) and not IND.is_financial("AAPL") and not IND.is_financial("PLD"),
           "and its financial companies: Visa and JPMorgan are, Apple and Prologis are not (Berkshire: %s)" % IND.is_financial("BRK-B"))
        for key in (PREMIUM, COUNTRY, INDUSTRY):
            now_ = doc_of(key)
            diff = sorted(k for k in set(before[key]) | set(now_) if k not in ("generated_at", "version") and before[key].get(k) != now_.get(k))
            ck(not diff and now_.get("version") in ("1.0.0", "1.1.0", "1.1.1", "1.2.0"), "%s says what it said before, version aside (now %s)%s" % (key, now_.get("version"), (" - differs in %s" % diff[:6]) if diff else ""))
        last = (doc_of(MANIFEST).get("runs") or [{}])[-1]
        say("the bank's last run: %s" % json.dumps({k: last.get(k) for k in ("at", "seconds", "asked", "changed", "unchanged", "banked_bytes", "wrote", "groups", "peak_memory_mb", "trouble")}))
        mp = M.get("map") or {}
        say("looked up: %s" % ", ".join("%s %s" % (t, mp.get(t)) for t in ("AAPL", "MSFT", "XOM", "COP", "ALL", "JPM", "V", "GOOGL", "BRK-A")))

        r.section("3. EVA 1.3.0")
        E = doc_of(EVA_KEY)
        if E.get("version") == "1.3.0":
            say("the live document is 1.3.0 (generated %s): the engine is not run again" % E.get("generated_at"))
        else:
            say("the live document is %s (generated %s): ONE run by hand (disclosed to Khalid)" % (E.get("version"), E.get("generated_at")))
            t0 = time.time()
            resp = lam.invoke(FunctionName=EVA, InvocationType="RequestResponse", Payload=json.dumps({"trigger": "ops_7010_beta_rule"}).encode())
            body = resp["Payload"].read() or b"{}"
            say("answered in %.0f s: %s" % (time.time() - t0, clean(body.decode("utf-8", "replace"))[:400]))
            ck(not resp.get("FunctionError"), "the run finished without an error")
            E = doc_of(EVA_KEY)
        w, mk = E.get("wacc_inputs") or {}, E.get("market") or {}
        say("document: generated %s, version %s | premium %s%% (%s) | regime %s, %s of %s creators | market pass: %s valid, %s creators (%s%%), medians %s, regime %s" % (
            E.get("generated_at"), E.get("version"), w.get("equity_risk_premium_pct"), w.get("source_erp"), E.get("universe_state"), E.get("n_value_creators"), E.get("n_valid"),
            mk.get("n_valid"), mk.get("n_value_creators"), mk.get("pct_value_creators"), mk.get("medians"), mk.get("regime")))
        say("rule: %s | his table of %s, %s companies placed" % (w.get("beta_rule"), w.get("industry_table_as_of"), w.get("companies_he_places")))
        bp, bm = w.get("betas") or {}, mk.get("betas") or {}
        say("betas, the page's companies: %s, %s set aside %s" % (bp.get("counts"), bp.get("n_replaced"), [(x["ticker"], x["own"], x["used"], x["from"]) for x in bp.get("replaced") or []]))
        say("betas, the whole market: %s, %s set aside (%s listed); the largest: %s" % (bm.get("counts"), bm.get("n_replaced"), bm.get("n_listed"),
            "; ".join("%s %s -> %s (%s)" % (x["ticker"], x["own"], x["used"], x["from"]) for x in (bm.get("replaced") or [])[:10])))
        ck(E.get("version") == "1.3.0" and w.get("erp_fixed") is False and w.get("companies_he_places") == M.get("n") and w.get("industry_table_as_of") == before[INDUSTRY].get("as_of"),
           "the engine is 1.3.0, still on the bank's premium, and read his %s companies and the table of %s" % (w.get("companies_he_places"), w.get("industry_table_as_of")))
        ck(sum((bp.get("counts") or {}).values()) == E.get("n_valid") and sum((bm.get("counts") or {}).values()) == mk.get("n_valid") and 0 < (bm.get("n_replaced") or 0) <= 0.15 * (mk.get("n_valid") or 1)
           and bm.get("n_replaced") == len(bm.get("replaced") or []) == bm.get("n_listed"), "every beta has a source; %s of %s in the whole market were set aside, all listed" % (bm.get("n_replaced"), mk.get("n_valid")))
        rep = bm.get("replaced") or []
        ck(all(0.2 <= x["used"] <= 3.0 and x["from"] in FROM and (x["own"] is None or not 0.2 <= x["own"] <= 3.0) and (x["wacc_pct"] or 0) > 0 for x in rep) and
           [x.get("market_cap_usd") or 0 for x in rep] == sorted((x.get("market_cap_usd") or 0 for x in rep), reverse=True),
           "each was outside 0.2 to 3 (or had none), now carries a beta inside it and a cost of capital above zero (lowest %.2f%%); the list runs largest first" % min([x["wacc_pct"] for x in rep] or [0]))
        rows = [x for x in E.get("all_tickers") or [] if x.get("ok", True) and x.get("wacc_pct") is not None]
        ck(bool(rows) and all(x.get("beta_source") in ("own", "industry", "sector peers", "market") and x.get("beta") is not None for x in rows), "each of the page's %d companies carries its beta and where it came from" % len(rows))

        r.section("4. GF Value 1.2.0")
        G = doc_of(GFV_KEY)
        was = {"generated_at": G.get("generated_at"), "version": G.get("version"), "state": G.get("universe_state"), "median": G.get("universe_median_mos_pct"),
               "ratings": [G.get(k) for k in ("n_deep_value", "n_undervalued", "n_fair", "n_modestly_overvalued", "n_significantly_overvalued")], "n": G.get("n_valid")}
        if G.get("version") == "1.2.0":
            say("the live document is 1.2.0 (generated %s): the engine is not run again" % G.get("generated_at"))
        else:
            say("the live document: %s" % json.dumps(was))
            say("ONE run by hand, told to send no message (disclosed to Khalid)")
            t0 = time.time()
            resp = lam.invoke(FunctionName=GFV, InvocationType="RequestResponse", Payload=json.dumps({"trigger": "ops_7010_industry_rates", "no_alert": True}).encode())
            body = resp["Payload"].read() or b"{}"
            say("answered in %.0f s: %s" % (time.time() - t0, clean(body.decode("utf-8", "replace"))[:400]))
            ck(not resp.get("FunctionError"), "the run finished without an error")
            G = doc_of(GFV_KEY)
        x = G.get("discounting") or {}
        allr = G.get("all_tickers") or []
        say("document: generated %s, version %s, %s companies | %s, median margin of safety %s%% | deep value %s, undervalued %s, fair %s, modestly over %s, significantly over %s" % (
            G.get("generated_at"), G.get("version"), len(allr), G.get("universe_state"), G.get("universe_median_mos_pct"), G.get("n_deep_value"), G.get("n_undervalued"), G.get("n_fair"), G.get("n_modestly_overvalued"), G.get("n_significantly_overvalued")))
        say("discounting: %s" % json.dumps({k: x.get(k) for k in ("n", "counts", "lowest", "median", "highest", "industry_table_as_of", "companies_he_places")}))
        metas = [(row["ticker"], row["dcf_meta"], row.get("industry")) for row in allr if isinstance(row.get("dcf_meta"), dict)]
        ck(G.get("version") == "1.2.0" and x.get("n") == len(metas) and sum((x.get("counts") or {}).values()) == len(metas) and not (x.get("counts") or {}).get("fixed") and x.get("companies_he_places") == M.get("n"),
           "GF Value is 1.2.0: %d companies have a DCF, none at the flat 9%% (%s)" % (len(metas), x.get("counts")))
        bench = {row[0]: dict(zip([c_["key"] for c_ in before[INDUSTRY]["benchmarks"]["US"]["cols"]], row)) for row in before[INDUSTRY]["benchmarks"]["US"]["rows"]}
        wrong = [t for t, m, ind in metas if not (0.03 <= m["wacc"] <= 0.20) or (m["discount_source"] == "industry" and (ind != m.get("industry") or abs(m["wacc"] - bench[ind]["cost_of_capital"]) > 0.00006))
                 or (m["discount_source"] == "industry equity" and (ind != m.get("industry") or abs(m["wacc"] - bench[ind]["cost_of_equity"]) > 0.00006))
                 or (m["discount_source"] == "market" and abs(m["wacc"] - bench["Total Market"]["cost_of_capital"]) > 0.00006)]
        ck(not wrong, "each company's rate is the figure his table gives its industry - cost of capital, or cost of equity for a financial company (or the whole market's, %s, for the %d he does not place)%s" % (
            pct2(bench["Total Market"]["cost_of_capital"]), (x.get("counts") or {}).get("market", 0), (" - not so for %s" % wrong[:8]) if wrong else ""))
        eq = [t for t, m, ind in metas if m["discount_source"] == "industry equity"]
        misplaced = [t for t, m, ind in metas if (m["discount_source"] == "industry equity") != IND.is_financial(t) and m["discount_source"] != "market"]
        ck(len(eq) >= 40 and len(eq) == (x.get("counts") or {}).get("industry equity") and not misplaced and x.get("financial_companies_he_lists") == len(FIN),
           "%d financial companies are discounted at their industry's cost of equity, and no other company is%s" % (len(eq), (" - not so for %s" % misplaced[:8]) if misplaced else ""))
        say("financial, a few: %s" % "; ".join("%s %s %s" % (t, pct2(m["wacc"]), ind) for t, m, ind in metas if t in ("V", "MA", "AXP", "SCHW", "BLK", "PGR", "MET", "USB", "COIN", "SPGI")))
        say("a few: %s" % "; ".join("%s %s %s" % (t, pct2(m["wacc"]), ind or "whole market") for t, m, ind in metas if t in ("AAPL", "MSFT", "NVDA", "XOM", "V", "MA", "NEE", "AMZN", "WMT")))
        if was["version"] != "1.2.0":
            say("before this run: %s" % json.dumps(was))
        r.kv(companies=M.get("n"), financial_companies=len(FIN), gfv_at_cost_of_equity=len(eq), eva_betas_set_aside=bm.get("n_replaced"), eva_creators=mk.get("n_value_creators"), gfv_rate_median=round((x.get("median") or 0) * 100, 2),
             gfv_median_mos=G.get("universe_median_mos_pct"), gfv_deep_value=G.get("n_deep_value"), gfv_state=G.get("universe_state"))

        r.section("5. The pages on justhodl.ai, in a real browser")
        ready = None
        for attempt in range(30):
            try:
                eng, rail, ch, ev, gf = (fetch(p).decode("utf-8", "replace") for p in ("/jh-chart-engine.js?probe=%d" % time.time(), "/jh-chart-tvrail.js?probe=%d" % time.time(), "/chart.html?probe=%d" % time.time(),
                                                                                      "/eva.html?probe=%d" % time.time(), "/gf-value.html?probe=%d" % time.time()))
                ready = {"engine": "id=btn-eva" in eng and "id=btn-coc" in eng, "rail": "costofcapital: [" in rail, "chart.html": ch.count("&eva=20261128") == 2,
                         "eva.html": 'id="betas"' in ev and ".cardw,.super{overflow-x:auto" in ev, "gf-value.html": 'data-rate-kind="equity"' in gf and "function discNote(x){" in gf}
            except Exception as exc:          # noqa: BLE001
                ready = {"error": type(exc).__name__}
            if ready and all(v is True for v in ready.values()):
                break
            time.sleep(20)
        say("served after %d tries: %s" % (attempt + 1, json.dumps(ready)))
        if not (ready and all(v is True for v in ready.values())):
            ck(False, "the live site does not serve the changed pages yet; the browser part was not run")
        else:
            sync_playwright = A.ensure_playwright(r.log)
            with sync_playwright() as p:
                browser = A.launch(p, r.log)

                def new_page(phone=False):
                    ctx = browser.new_context(viewport={"width": 390, "height": 844}, device_scale_factor=2, is_mobile=True, has_touch=True, user_agent=UA) if phone \
                        else browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
                    page, errors = ctx.new_page(), []
                    page.on("pageerror", lambda e: errors.append(str(e)[:200]))
                    return page, errors
                for name, part, args in (("the chart", chart_part, ()), ("eva.html", eva_part, (E,)), ("gf-value.html", gfv_part, (G,))):
                    try:
                        part(new_page, *args, ck, shots, say)
                    except Exception as exc:  # noqa: BLE001
                        ck(False, "%s: the browser part stopped: %s: %s" % (name, type(exc).__name__, str(exc)[:500]))
                browser.close()

        r.section("screenshots (jpeg, base64)")
        for k, img in sorted(shots.items()):
            b64 = base64.b64encode(img).decode("ascii")
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            r.lines.extend(b64[i:i + 16000] for i in range(0, len(b64), 16000))
            r.lines.append("SHOT-END -->")
        r.kv(failed_checks=len(fails))
        if fails:
            r.fail("%d check(s) failed" % len(fails))
            sys.exit(1)
        r.ok("LIVE: the chart has EVA and Cost of capital buttons; EVA sets aside betas no cost of equity can be built on; GF Value discounts each company at its industry's cost of capital")


if __name__ == "__main__":
    main()
