#!/usr/bin/env python3
"""ops 7338 - read only, re-runnable: the system's own banks on data.html, in a browser.

Khalid, 2026-12-07 12:56 CT: "... Make sure you add the bank to data.html"

ops 7335 added six own banks to the catalog's list of providers (fundamentals history, Taiwan monthly revenue, China
money and credit, Korea trade, rents and housing, borrow cost).  data.html draws its cards from the catalog the
provider-catalog engine writes on its own 22:13 UTC run.  This looks at what a visitor sees after that run:

  1. the catalog: when it was made, how many providers, each of the six with its keys, size and freshness
  2. each of the six has its own provider document
  3. data.html in a browser, at a desk and on a phone: the six cards are there, each opens its provider page; the
     fundamentals history card is opened and its page read; nothing is wider than the screen

Nothing is asked of any provider; nothing is written; no function is run; no key is read.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7338_own_banks_on_data_html_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
SLUGS = ("fundamentals-history", "taiwan-revenue", "china-money", "korea-trade", "rents-housing", "borrow-cost")
ADDED_AT = "2026-12-07T19:03:00+00:00"          # ops 7335 wrote the list then: a catalog made before it cannot hold the six
LOOK = """() => { const q = s => [...document.querySelectorAll(s)];
  return { cards: q('#g a.card').map(a => ({ href: a.getAttribute('href'), text: a.innerText.replace(/\\n+/g, ' | ') })),
    totals: q('#tot div').map(e => e.innerText.replace(/\\n+/g, ' ')), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, title: document.title }; }"""
WIDE = """() => { const w = document.documentElement.clientWidth, sw = document.documentElement.scrollWidth, out = [];
  const cut = e => { const r = e.getBoundingClientRect(); let p = e.parentElement;
    while (p && p !== document.body && p !== document.documentElement) { if (getComputedStyle(p).overflowX !== 'visible' && p.getBoundingClientRect().right < r.right - 1) return true; p = p.parentElement; }
    return false; };
  for (const e of document.querySelectorAll('body *')) { const r = e.getBoundingClientRect(); if (!r.width || r.right <= w + 1) continue; const cs = getComputedStyle(e);
    if (cs.position === 'fixed' || cut(e)) continue;
    out.push({ tag: e.tagName.toLowerCase(), id: e.id || '', cls: String(e.className && e.className.baseVal !== undefined ? e.className.baseVal : e.className || '').slice(0, 50),
      left: Math.round(r.left), right: Math.round(r.right), width: Math.round(r.width), position: cs.position, display: cs.display,
      parent: (e.parentElement && (e.parentElement.id || e.parentElement.className || e.parentElement.tagName) || '').toString().slice(0, 40), text: (e.innerText || '').replace(/\\s+/g, ' ').slice(0, 40) }); }
  out.sort((a, b) => b.right - a.right || b.width - a.width);
  const outer = out.filter(o => !out.some(p => p !== o && p.left <= o.left && p.right >= o.right && p.width > o.width));
  return { screen: w, page: sw, n: out.length, widest: outer.slice(0, 8) }; }"""
REACH = """() => { const w = document.documentElement.clientWidth;
  const reach = e => { const cs = getComputedStyle(e); if (cs.display === 'none') return -1; let m = e.getBoundingClientRect().right;
    if (cs.overflowX === 'visible') for (const c of e.children) m = Math.max(m, reach(c)); return m; };
  const say = (e, right) => { const cs = getComputedStyle(e), r = e.getBoundingClientRect(); return { tag: e.tagName.toLowerCase(), id: e.id || '',
    cls: String(e.className && e.className.baseVal !== undefined ? e.className.baseVal : e.className || '').slice(0, 40), left: Math.round(r.left), own_right: Math.round(r.right), reach: Math.round(right),
    width: Math.round(r.width), position: cs.position, overflow_x: cs.overflowX, display: cs.display, min_width: cs.minWidth, white_space: cs.whiteSpace }; };
  const path = []; let node = document.body;
  for (let depth = 0; depth < 30 && node; depth++) { let best = null, far = -1;
    for (const c of node.children) { const m = reach(c); if (m > far) { far = m; best = c; } }
    if (!best || far <= w + 1) break; path.push(say(best, far)); if (getComputedStyle(best).overflowX !== 'visible') break; node = best; }
  return { screen: w, page: document.documentElement.scrollWidth, body_width: Math.round(document.body.getBoundingClientRect().width), meta: (document.querySelector('meta[name=viewport]') || {}).content || null, path: path }; }"""
BLAME = """() => { const base = document.documentElement.scrollWidth, w = document.documentElement.clientWidth, path = [];
  const say = (e, without, depth) => { const cs = getComputedStyle(e), r = e.getBoundingClientRect(); return { depth: depth, tag: e.tagName.toLowerCase(), id: e.id || '',
    cls: String(e.className && e.className.baseVal !== undefined ? e.className.baseVal : e.className || '').slice(0, 50), page_without_it: without, left: Math.round(r.left), right: Math.round(r.right),
    width: Math.round(r.width), position: cs.position, overflow_x: cs.overflowX, display: cs.display, text: (e.innerText || '').replace(/\\s+/g, ' ').slice(0, 50) }; };
  const blame = (node, depth) => { for (const c of [...node.children]) { if (['SCRIPT', 'STYLE', 'LINK', 'META'].includes(c.tagName)) continue;
      const old = c.style.display; c.style.display = 'none'; const sw = document.documentElement.scrollWidth; c.style.display = old;
      if (sw < base - 1) { path.push(say(c, sw, depth)); if (depth < 9) blame(c, depth + 1); return; } } };
  blame(document.body, 0); return { screen: w, page: base, path: path }; }"""
PROVIDER = """() => { const t = id => (document.getElementById(id) || {}).innerText || '';
  return { name: t('name'), meta: t('provider-meta'), status: t('status'), count: t('file-count'), files: document.querySelectorAll('#files tr').length,
    first: [...document.querySelectorAll('#files tr')].slice(0, 3).map(r => r.innerText.replace(/\\s+/g, ' ').slice(0, 160)), series: t('series-note'), series_status: t('series-status'),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=40) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    import boto3
    from ops_report import report
    A = load("ops_6846")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, waiting, shots = [], [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        def doc(key):
            try:
                return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
            except Exception:  # noqa: BLE001
                return None

        r.heading("ops 7338 - the own banks on data.html, in a browser (read only)")
        r.section("1. the catalog")
        catalog = doc("data/provider-catalog.json") or {}
        made = str(catalog.get("generated_at") or catalog.get("updated_at") or catalog.get("as_of") or catalog.get("generated") or "")
        by_slug = {p.get("slug"): p for p in catalog.get("providers") or [] if isinstance(p, dict)}
        fresh, written = False, None
        try:                                             # the day the document was written is the bucket's to say, whatever the document calls its own stamp
            written = s3.head_object(Bucket=BUCKET, Key="data/provider-catalog.json")["LastModified"]
            fresh = written > datetime.fromisoformat(ADDED_AT)
        except Exception:  # noqa: BLE001
            try:
                fresh = datetime.fromisoformat(made.replace("Z", "+00:00")).replace(tzinfo=timezone.utc) > datetime.fromisoformat(ADDED_AT)
            except ValueError:
                pass
        r.log("the catalog was written %s (its own stamp: %s); %d providers; totals %s" % (
            written.strftime("%Y-%m-%d %H:%M UTC") if written else "?", made or "none under the names looked for", len(by_slug), clean(json.dumps(catalog.get("totals")))[:300]))
        if not fresh:
            waiting.append("catalog")
            r.warn("the catalog is from before the six were added (its engine runs at 22:13 UTC): the cards cannot be there yet")
        have = [s for s in SLUGS if s in by_slug]
        if fresh:
            check(len(have) == len(SLUGS), "the six own banks are in the catalog: %s%s" % (have, "" if len(have) == len(SLUGS) else "; missing %s" % [s for s in SLUGS if s not in by_slug]))
        for s in have:
            p = by_slug[s]
            r.log("   %-22s %s" % (s, clean(json.dumps({k: v for k, v in p.items() if not isinstance(v, (list, dict))}, ensure_ascii=False))[:420]))

        r.section("2. each bank's own provider document")
        for s in SLUGS:
            d = doc("data/providers/%s.json" % s)
            if d is None:
                (waiting.append(s) if not fresh else check(False, "data/providers/%s.json is not there" % s))
                r.log("   %s: no provider document yet" % s)
                continue
            r.log("   %-22s fields %s" % (s, clean(json.dumps({k: (v if not isinstance(v, (list, dict)) else "%s of %d" % (type(v).__name__, len(v))) for k, v in d.items()}, ensure_ascii=False))[:420]))

        r.section("3. data.html in a browser")
        if not fresh:
            r.log("not opened: the catalog has not been made since the six were added")
        else:
            ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
            held = ("try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', "
                    "user:{id:'made-up'}})); } catch (e) {}" % ref)
            sync_playwright = A.ensure_playwright(r.log)
            with sync_playwright() as p:
                browser = A.launch(p, r.log)
                for tag, (w, h, mobile) in (("desk", (1440, 900, False)), ("phone", (390, 844, True))):
                    ctx = browser.new_context(viewport={"width": w, "height": h}, user_agent=UA, is_mobile=mobile, has_touch=mobile, device_scale_factor=2 if mobile else 1)
                    ctx.add_init_script(held)
                    page = ctx.new_page()
                    errs = []
                    page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))

                    def shot(name):
                        try:
                            page.wait_for_timeout(350)
                            shots[name] = page.screenshot(type="jpeg", quality=68)
                        except Exception as exc:  # noqa: BLE001
                            r.log("screenshot %s not taken (%s)" % (name, type(exc).__name__))

                    page.goto("%s/data.html?t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                    seen = {}
                    for _ in range(40):
                        page.wait_for_timeout(1000)
                        try:
                            seen = page.evaluate(LOOK)
                        except Exception:  # noqa: BLE001
                            seen = {}
                        if len(seen.get("cards") or []) >= 20:
                            break
                    cards = {c["href"].split("p=")[-1]: c["text"] for c in seen.get("cards") or [] if c.get("href")}
                    check(len(cards) >= 100, "%s: data.html draws %d provider cards; totals %s" % (tag, len(cards), seen.get("totals")))
                    there = [s for s in SLUGS if s in cards]
                    check(len(there) == len(SLUGS), "%s: the six own banks each have a card%s" % (tag, "" if len(there) == len(SLUGS) else "; missing %s" % [s for s in SLUGS if s not in cards]))
                    for s in there:
                        r.log("   %s card: %s" % (s, clean(cards[s])[:200]))
                    if not check((seen.get("wide") or 0) <= 1, "%s: nothing is wider than the screen (%s px over)" % (tag, seen.get("wide"))):
                        try:
                            wide = page.evaluate(WIDE)
                            r.log("   %s: screen %s px, page %s px, %s elements reach past the edge and are cut by nothing; the outermost: %s" % (tag, wide.get("screen"), wide.get("page"), wide.get("n"),
                                                                                                     clean(json.dumps(wide.get("widest"), ensure_ascii=False))[:1500]))
                            far = page.evaluate(REACH)
                            r.log("   %s: body %s px wide, viewport rule %s; from the body down, the child that reaches furthest right at each level: %s" % (
                                tag, far.get("body_width"), far.get("meta"), clean(json.dumps(far.get("path"), ensure_ascii=False))[:2600]))
                            guilty = page.evaluate(BLAME)
                            r.log("   %s: taking one element away at a time, the page narrows without: %s" % (tag, clean(json.dumps(guilty.get("path"), ensure_ascii=False))[:2600]))
                            mine = [w for w in wide.get("widest") or [] if any(s.split("-")[0] in (w.get("text") or "").lower() for s in ("fundamentals", "taiwan", "korea", "rents", "borrow"))]
                            r.log("   %s: of those, %d carry one of the six banks' names" % (tag, len(mine)))
                        except Exception as exc:  # noqa: BLE001
                            r.log("   %s: the wide elements could not be listed (%s)" % (tag, type(exc).__name__))
                    shot("%s-0-data-top" % tag)
                    if "fundamentals-history" in cards:
                        page.evaluate("() => document.querySelector('#g a.card[href$=\"p=fundamentals-history\"]').scrollIntoView({block:'center'})")
                        shot("%s-1-data-the-own-banks" % tag)
                        try:
                            page.click('#g a.card[href$="p=fundamentals-history"]', timeout=8000)
                        except Exception as exc:  # noqa: BLE001
                            where = page.evaluate("() => { const e = document.querySelector('#g a.card[href$=\"p=fundamentals-history\"]'), r = e.getBoundingClientRect(), "
                                                  "t = document.elementFromPoint(Math.max(1, Math.min(innerWidth - 2, r.left + r.width / 2)), Math.max(1, Math.min(innerHeight - 2, r.top + r.height / 2))); "
                                                  "return { left: Math.round(r.left), top: Math.round(r.top), width: Math.round(r.width), height: Math.round(r.height), screen: innerWidth + 'x' + innerHeight, "
                                                  "on_top: t ? (t.tagName + '#' + (t.id || '') + '.' + String(t.className || '').slice(0, 40)) : null, inside: !!(t && e.contains(t)) }; }")
                            check(False, "%s: a tap on the card did not go through (%s): the card sits at %s" % (tag, type(exc).__name__, clean(json.dumps(where))[:400]))
                            page.goto("%s/provider.html?p=fundamentals-history&t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                        got = {}
                        for _ in range(30):
                            page.wait_for_timeout(1000)
                            try:
                                got = page.evaluate(PROVIDER)
                            except Exception:  # noqa: BLE001
                                got = {}
                            if got.get("files") or "not" in str(got.get("status")).lower() or "error" in str(got.get("status")).lower():
                                break
                        check("provider.html" in page.url and "fundamentals-history" in page.url and got.get("name") and "Data provider" != got.get("name"),
                              "%s: the card opens its provider page: %s; %s; status %s" % (tag, got.get("name"), clean(got.get("meta"))[:200], clean(got.get("status"))[:160]))
                        r.log("   %s provider page: %s files listed (%s); first %s; series: %s %s" % (tag, got.get("files"), clean(got.get("count"))[:120], clean(json.dumps(got.get("first")))[:400],
                                                                                         clean(got.get("series"))[:160], clean(got.get("series_status"))[:160]))
                        check((got.get("wide") or 0) <= 1, "%s: the provider page is not wider than the screen (%s px over)" % (tag, got.get("wide")))
                        shot("%s-2-provider-fundamentals-history" % tag)
                    check(not errs, "%s: no script error%s" % (tag, (": " + "; ".join(errs[:3])) if errs else ""))
                    ctx.close()
                browser.close()

        r.section("Screenshots")
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
            r.log("screenshot %s: %s bytes" % (k, format(len(img), ",")))

        r.section("Verdict")
        r.kv(status="RED" if fails else "WAITING" if waiting else "GREEN", failures=len(fails), waiting=len(waiting))
        if fails:
            sys.exit(1)


if __name__ == "__main__":
    main()
