#!/usr/bin/env python3
"""ops 7312 - read only, re-runnable: the China money and credit bank after its runs, and its page in a real browser.

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 3. China money and credit (a repair);
2026-12-06 23:22 CT: "Give me direct links to view these different data".

  1. the reading as it stands (month, figures, how old, problems of the last check) and the bank's own daily run
     (11:10 UTC; a run that has not happened yet is reported as waiting, not as a failure)
  2. the site serves the page's files
  3. china-money.html in a browser: eight tiles with the document's figures, four charts drawn, the hover line reads a
     month, the components and the month-by-month figures, the whole history opens; a phone shows the page whole

Screenshots are embedded as SHOT blocks. Nothing is written; no function is run; no key is read.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7312_china_money_own_runs_and_page_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const q = s => [...document.querySelectorAll(s)], t = id => (document.getElementById(id) || {}).innerText || '';
  return { status: t('cm-status').slice(0, 320), tiles: q('#cm-tiles .cm-tile').map(e => e.innerText.replace(/\\n+/g, ' | ')),
    charts: q('svg.cm-chart').map(s => ({ id: s.getAttribute('data-cm-chart'), box: s.getAttribute('viewBox'), lines: s.querySelectorAll('polyline').length, bars: s.querySelectorAll('rect').length,
      ends: [...s.querySelectorAll('text.cm-val')].map(x => x.textContent), past: Math.max(-999, ...[...s.querySelectorAll('text.cm-val')].map(x => { const b = x.getBBox(); return Math.round(b.x + b.width - Number(s.getAttribute('data-w'))); })) })),
    components: q('#cm-components tbody tr').map(r => [...r.children].map(c => c.innerText.trim())), figures: q('#cm-figures tbody tr').length,
    first: [...(document.querySelector('#cm-figures tbody tr') || { children: [] }).children].map(c => c.innerText.trim()), count: t('cm-figures-count'),
    notes: q('#cm-notes li').length, links: q('#cm-notes a').map(a => a.href), gate: document.documentElement.classList.contains('jh-landing-on'),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=40) as resp:
        return resp.read().decode("utf-8", "replace")


def signed(v, n, unit="%"):
    return "–" if v is None else ("+" if v > 0 else "−" if v < 0 else "") + ("%." + str(n) + "f") % abs(v) + unit


def main():
    import boto3
    from ops_report import report
    A = load("ops_6846")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, waiting, shots = [], [], {}
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        def unpacked(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("ops 7312 - China money and credit: the bank's runs and its page (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        r.section("1. the reading and the bank's own run")
        try:
            doc = unpacked("data/china-money.json")
            state = unpacked("data/warm/china-money/_state.json.gz")
        except Exception as e:  # noqa: BLE001
            check(False, "the reading could not be read: %s" % type(e).__name__)
            raise SystemExit(1)
        check(doc.get("ok") and doc.get("schema") == "china-money.v1", "the reading, generated %s: %s" % (str(doc.get("generated_at"))[:16], doc.get("headline")))
        check(not doc.get("stale") and (doc.get("months_behind") or 0) <= 3, "its month %s is %s months behind today; stale %s" % (doc.get("month"), doc.get("months_behind"), doc.get("stale")))
        if doc.get("problems"):
            r.warn("problems at its last check: %s" % clean(json.dumps(doc.get("problems"), ensure_ascii=False))[:400])
        made = datetime.strptime(doc["generated_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        due = now.replace(hour=11, minute=10, second=0, microsecond=0)
        if made.strftime("%H:%M") in ("11:10", "11:11", "11:12") or (now >= due and made >= due):
            check((now - made).total_seconds() < 26 * 3600, "its own daily run wrote it at %s UTC" % made.strftime("%Y-%m-%d %H:%M"))
        else:
            waiting.append("the bank's own run")
            r.warn("waiting: its own run is daily 11:10 UTC; this reading is of %s UTC (the first fill by hand)" % made.strftime("%Y-%m-%d %H:%M"))
        years = state.get("years") or {}
        r.log("held: %s; years %d (%d complete); first seen days noted for %d months" % (clean(json.dumps(doc.get("held"))), len(years), sum(1 for v in years.values() if v.get("complete")),
                                                                                     sum(1 for v in (state.get("first_seen") or {}).values() if v)))

        r.section("2. the site serves the page's files")
        want = {"/china-money.html": ['id="cm-tiles"', "jh-china-money.js"], "/jh-china-money.js": ["chartData", "#c98500", "#3987e5", "monthEnd"], "/data/china-money.json": ['"schema":"china-money.v1"']}
        served = {}
        for _ in range(44):
            served = {}
            for path, needles in want.items():
                try:
                    text = fetch("%s%s?t=%d" % (BASE, path, time.time() * 1000))
                    served[path] = all(n in text for n in needles)
                except Exception:  # noqa: BLE001
                    served[path] = False
            if all(served.values()):
                break
            time.sleep(15)
        for path, ok in served.items():
            check(ok, "%s is served%s" % (path, "" if path.endswith(".json") else " (and the data colours were left as they are by the site's build)" if path.endswith(".js") else ""))
        if fails:
            r.fail("%d checks failed before the browser step" % len(fails))
            raise SystemExit(1)

        r.section("3. china-money.html in a browser")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page):
                for _ in range(6):
                    try:
                        return page.evaluate(LOOK)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(800)
                return {}

            def open_page(width, height, mobile=False):
                ctx = browser.new_context(viewport={"width": width, "height": height}, user_agent=UA, is_mobile=mobile, has_touch=mobile, device_scale_factor=2 if mobile else 1)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                page.goto("%s/china-money.html?t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                seen = {}
                for _ in range(50):
                    page.wait_for_timeout(1000)
                    seen = look(page)
                    if seen.get("tiles") and seen.get("charts"):
                        break
                return ctx, page, errs, seen

            def top(page, sel):
                page.evaluate("(s) => document.querySelector(s).scrollIntoView({ block: 'start' })", sel)
                page.wait_for_timeout(450)

            ctx, page, errs, seen = open_page(1440, 900)
            check(not seen.get("gate"), "the page is open (not the landing gate): %s" % seen.get("status"))
            tiles = seen.get("tiles") or []
            m, f, c = doc["money"], doc["financing"], doc["credit_impulse"]
            expect = [("broad money (m2)", signed(m["m2"]["yoy_pct"], 2)), ("narrow money (m1)", signed(m["m1"]["yoy_pct"], 2)), ("narrow less broad", signed(doc.get("m1_less_m2_pp"), 2, " pts")),
                      ("financing outstanding", signed(f["stock_yoy_pct"], 1)), ("new financing, 12 months", "¥%.1f trn" % f["flow_12m_trn"]), ("credit impulse", signed(c["pp"], 2, " pts")),
                      ("government bonds' share", "%.1f%%" % f["government_bonds_share_of_12m_flow_pct"]), ("other than government bonds", signed(f["other_than_government_bonds_yoy_pct"], 1))]
            got = [tuple(x.strip() for x in t.split(" | ")[:2]) for t in tiles]
            check(len(tiles) == 8 and all(g[0].lower() == e[0] and g[1] == e[1] for g, e in zip(got, expect)), "eight tiles with the document's figures: %s" % [g[:2] for g in got])
            charts = {x["id"]: x for x in seen.get("charts") or []}
            check(sorted(charts) == ["financing", "flow", "impulse", "money"], "four charts are drawn: %s" % {k: (v["box"], v["lines"], v["bars"]) for k, v in charts.items()})
            check(charts.get("money", {}).get("lines", 0) >= 2 and charts.get("financing", {}).get("lines", 0) >= 2 and charts.get("flow", {}).get("lines", 0) >= 1 and charts.get("impulse", {}).get("bars", 0) >= 60,
                  "two lines for money, two for financing, one for the twelve-month flow, a bar a month for the impulse (%s bars)" % charts.get("impulse", {}).get("bars"))
            check(all(v["past"] <= 0 for v in charts.values()), "every end label is inside its chart: %s; they read %s" % ({k: v["past"] for k, v in charts.items()}, {k: v["ends"] for k, v in charts.items()}))
            top(page, "#s-glance")
            shots["1-china-money-top"] = page.screenshot(type="jpeg", quality=72)
            box = page.locator("#cm-money svg").bounding_box()
            page.mouse.move(box["x"] + box["width"] * 0.55, box["y"] + box["height"] * 0.5)
            page.wait_for_timeout(300)
            tip = page.locator('[data-cm-tip="money"]').inner_text()
            check(re.search(r"(January|February|March|April|May|June|July|August|September|October|November|December) 20\d\d", tip) and "Broad money (M2)" in tip and "%" in tip, "the hover line reads a month: %s" % tip.replace("\n", " | ")[:160])
            top(page, "#s-growth")
            shots["2-china-money-growth"] = page.screenshot(type="jpeg", quality=72)
            top(page, "#s-impulse")
            shots["3-china-money-impulse"] = page.screenshot(type="jpeg", quality=72)
            comp = seen.get("components") or []
            first = doc["components"][0]
            check(len(comp) == len(doc["components"]) + 1 and comp[0][0] == first["name"] and comp[-1][0].startswith("All financing"), "the components, largest first, with the bank's total under them: %s ... %s" % (comp[0][:4], comp[-1][:4]))
            months = doc["history"]["months"]
            check(seen.get("figures") == 24 and (seen.get("first") or [None])[0] and seen.get("count") == "24 of %d months" % len(months), "the figures table shows the newest 24 months: first row %s (%s)" % ((seen.get("first") or [])[:5], seen.get("count")))
            page.click("#cm-figures-open")
            page.wait_for_timeout(600)
            whole = look(page)
            check(whole.get("figures") == len(months) and whole.get("count") == "%d of %d months" % (len(months), len(months)), "Open the whole history: %s rows of %d months" % (whole.get("figures"), len(months)))
            top(page, "#s-components")
            shots["4-china-money-components"] = page.screenshot(type="jpeg", quality=72)
            check(seen.get("notes") == len(doc["notes"]) + 1 and len(seen.get("links") or []) == 4 and all(u.startswith("https://www.pbc.gov.cn/") for u in seen.get("links") or []),
                  "the notes are the engine's own, with four links, all to the bank's own site")
            check(seen.get("wide", 9) <= 1 and not errs, "no sideways scroll at desk width (%s px) and no script error%s" % (seen.get("wide"), (": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            ctx, page, errs, seen = open_page(390, 844, mobile=True)
            charts = {x["id"]: x for x in seen.get("charts") or []}
            check(len(seen.get("tiles") or []) == 8 and len(charts) == 4 and seen.get("wide", 9) <= 1 and not errs, "on a phone: eight tiles, four charts, no sideways scroll of the page (%s px), no script error" % seen.get("wide"))
            check(all(int(v["box"].split()[2]) <= 400 and v["past"] <= 0 for v in charts.values()), "on a phone each chart is drawn at the phone's own width, labels inside: %s" % {k: (v["box"], v["past"]) for k, v in charts.items()})
            top(page, "#s-growth")
            shots["5-china-money-phone-growth"] = page.screenshot(type="jpeg", quality=68)
            top(page, "#s-impulse")
            shots["6-china-money-phone-impulse"] = page.screenshot(type="jpeg", quality=68)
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
        r.kv(problems=len(fails), waiting=len(waiting), screenshots=len(shots))
        if fails:
            r.fail("%d checks failed" % len(fails))
        else:
            r.ok("the reading is current and the page works in a browser%s" % ("; waiting for: " + ", ".join(waiting) if waiting else ""))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
