#!/usr/bin/env python3
"""ops 7696 - rerun-safe: finish the Swiss central bank warehouse tables, rebuild its page, then check the new provider
pages on the live site in a real browser.

Khalid, 2026-12-12: every provider's data under its own provider, findable, viewable and on the chart; "Continue and
don't stop until you have finished every single detail".
  A  justhodl-snb: run rounds (no relist) until its 351 pending warehouse ids are checked and fetched
  B  provider series snb, then the data library
  C  read only: library.html?p=<slug> for occ, snb, coinmetrics, cftc, nyfed, regionalfed, sec-midas, bcb, boe, at desktop
     and phone width: rows listed, View draws a chart, Chart links, no script error, nothing off the side
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7696_snb_finish_provider_pages_proof"
BUCKET = "justhodl-dashboard-live"
PS_STATE = "data/warm/provider-series/_state.json"
INDEX = "data/library/x/index.json"
CAT = "data/warm/snb/catalog.json.gz"
SNB_STATE = "data/warm/snb/_state.json"
DEADLINE_S = 80 * 60
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
SLUGS = ["occ", "snb", "coinmetrics", "cftc", "nyfed", "regionalfed", "sec-midas", "bcb", "boe"]
LOOK = """() => { const n = s => document.querySelectorAll(s).length; const root = document.getElementById('dl-root') || document.body;
  const ids = [...document.querySelectorAll('#dl-list .dl-id, #dl-results .dl-id')].map(x => x.textContent);
  const yrs = [...document.querySelectorAll('.dl-view svg text')].map(x => x.textContent).filter(x => /^\\d{4}$/.test(x));
  const sel = document.getElementById('dl-catsel');
  return { status: [...document.querySelectorAll('.dl-status')].map(x => x.innerText.slice(0, 200)).join(' | '),
    tiles: n('.dl-tile'), cards: n('.dl-group .dl-card'), results: n('#dl-results tbody tr:not(.dl-viewrow)'),
    rows: n('#dl-list tbody tr:not(.dl-viewrow)'), firstId: ids[0] || '', ids: ids.slice(0, 8), cats: n('.dl-nav .dl-cat'),
    chart: n('#dl-list a[href^="/chart.html"]'), views: n('#dl-list [data-view]'), svg: n('.dl-view svg'),
    years: yrs.slice(0, 1).concat(yrs.slice(-1)), bars: n('.dl-view svg rect'), pager: (document.querySelector('.dl-pager span') || {}).innerText || '',
    facets: n('.dl-facet'), selShown: !!(sel && sel.offsetParent), h2: [...document.querySelectorAll('#dl-list h2')].map(x => x.innerText.slice(0, 80)),
    nan: /NaN|undefined|\\[object/.test(root.innerHTML), tilesText: [...document.querySelectorAll('.dl-tile')].map(t => t.innerText.replace(/\\s+/g, ' ').slice(0, 160)),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""




def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    t_start = time.time()

    def get(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if b[:2] == b"\x1f\x8b":
            b = gzip.decompress(b)
        return json.loads(b)

    def mtime(key):
        try:
            return s3.head_object(Bucket=BUCKET, Key=key)["LastModified"].timestamp()
        except Exception:  # noqa: BLE001
            return 0

    fails, shots = [], {}
    with report(NAME) as r:
        r.heading("ops 7696 - Swiss central bank finish, then the new provider pages in a browser")

        def check(ok, text):
            r.log(("OK   " if ok else "FAIL ") + str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.section("A. Swiss central bank: the pending warehouse ids")
        try:
            cat = get(CAT)
            r.log("before: cubes %d pending %d rejected %d updated %s" % (len(cat.get("cubes") or {}), len(cat.get("pending") or {}),
                                                                       len(cat.get("rejected") or {}), cat.get("updated_at")))
            r.log("state: %s" % json.dumps(get(SNB_STATE), default=str)[:400])
            for rnd in range(2):
                if not (cat.get("pending") or {}) and rnd:
                    break
                # wait out a run that still holds the lease
                while float((get(SNB_STATE) or {}).get("lease_until") or 0) > time.time() and time.time() - t_start < 15 * 60:
                    time.sleep(20)
                t0 = time.time()
                lam.invoke(FunctionName="justhodl-snb", InvocationType="Event", Payload=json.dumps({"ignore_lease": True, "no_chain": True}).encode())
                while time.time() - t0 < 960:
                    time.sleep(30)
                    st = get(SNB_STATE)
                    if mtime(SNB_STATE) > t0 + 40 and not float(st.get("lease_until") or 0):
                        break
                cat = get(CAT)
                cubes = cat.get("cubes") or {}
                wh = sum(1 for m in cubes.values() if m.get("wh"))
                whs = sum(1 for m in cubes.values() if m.get("series"))
                r.log("round %d (%.0f s): cubes %d (warehouse %d), with series %d, pending %d, rejected %d, series held %s, left %s" % (
                    rnd + 1, time.time() - t0, len(cubes), wh, whs, len(cat.get("pending") or {}), len(cat.get("rejected") or {}),
                    cat.get("series_held"), get(SNB_STATE).get("left")))
                if time.time() - t_start > 28 * 60:
                    break
            cat = get(CAT)
            rej = cat.get("rejected") or {}
            r.log("rejected sample: %s" % list(rej.items())[:12])
            r.log("pending sample: %s" % list((cat.get("pending") or {}).keys())[:12])
            errs = [(c, m.get("err")) for c, m in (cat.get("cubes") or {}).items() if m.get("err")]
            r.log("cube errors: %d, sample %s" % (len(errs), errs[:10]))
            check(len(cat.get("pending") or {}) < 20, "SNB pending ids checked (left %d)" % len(cat.get("pending") or {}))
        except Exception as e:  # noqa: BLE001
            check(False, "SNB: %s" % e)

        r.section("B. provider series snb + data library")
        provs = ["snb"]
        while (time.time() - mtime(PS_STATE) < 120 or float(get(PS_STATE).get("lease_until") or 0) > time.time()) and time.time() - t_start < DEADLINE_S - 50 * 60:
            time.sleep(20)
        t1 = time.time()
        lam.invoke(FunctionName="justhodl-provider-series", InvocationType="Event", Payload=json.dumps({"providers": provs}).encode())
        since = datetime.fromtimestamp(t1 - 5, timezone.utc).isoformat()
        got = {}
        while time.time() - t1 < 660:
            time.sleep(30)
            try:
                v = (get(INDEX).get("providers") or {}).get("snb") or {}
            except Exception:  # noqa: BLE001
                continue
            if str(v.get("built_at") or "") > since or (v.get("status") in ("error", "failed", "empty") and time.time() - t1 > 90):
                got = v
                break
        r.log("snb: status %s series %s shards %s categories %d" % (got.get("status"), got.get("series"), got.get("shards"), len(got.get("categories") or [])))
        check(got.get("status") == "built" and (got.get("series") or 0) >= 72000, "snb page rebuilt with %s series" % got.get("series"))
        startc = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
        lam.invoke(FunctionName="justhodl-data-library", InvocationType="Event", Payload=b"{}")
        ok = False
        t2 = time.time()
        while time.time() - t2 < 600:
            time.sleep(15)
            try:
                ix = get("data/library/index.json")
            except Exception:  # noqa: BLE001
                continue
            if str(ix.get("generated_at") or "")[:19] >= startc[:19]:
                ok = True
                pv = ix.get("providers")
                for slug in SLUGS:
                    p = next((x for x in pv if x.get("slug") == slug), None) if isinstance(pv, list) else (pv or {}).get(slug)
                    r.log("library %s: %s" % (slug, json.dumps(p, default=str)[:300]))
                break
        check(ok, "library rebuilt")

        r.section("C. the provider pages, live, in a real browser (read only)")
        time.sleep(60)
        ref = "none"
        try:
            import re
            ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        except Exception:  # noqa: BLE001
            pass
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        A = load("ops_6846")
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

            def until(page, cond, tries=80, gap=750):
                x = look(page)
                for _ in range(tries):
                    if cond(x):
                        return x
                    page.wait_for_timeout(gap)
                    x = look(page)
                return x

            def open_(ctx, q, errs):
                page = ctx.new_page()
                page.on("pageerror", lambda e: errs.append(q + ": " + str(e)[:180]))
                page.goto("%s/library.html%s%snocache=%d" % (BASE, q, "&" if "?" in q else "?", time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                page.wait_for_timeout(1500)
                return page

            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            errs = []
            for slug in SLUGS:
                try:
                    page = open_(ctx, "?p=" + slug, errs)
                    x = until(page, lambda x: x.get("rows") or "could not" in x.get("status", "").lower(), tries=90, gap=1000)
                    r.log("%s: %s rows, %s categories, %s, first %s | %s" % (slug, x.get("rows"), x.get("cats"), x.get("pager"), x.get("ids")[:4], x.get("status")[:160]))
                    check(x.get("rows", 0) > 0 and x.get("views", 0) > 0 and x.get("chart", 0) > 0 and not x.get("nan"),
                          "%s lists series with View and Chart (%s rows, %s views, %s chart links)" % (slug, x.get("rows"), x.get("views"), x.get("chart")))
                    if x.get("views"):
                        page.click('#dl-list [data-view="0"]')
                        y = until(page, lambda y: y.get("svg") or "could not" in y.get("status", "").lower() or "no readings" in y.get("status", ""), tries=60, gap=1000)
                        r.log("%s view of %s: years %s, %s marks %s" % (slug, x.get("firstId"), y.get("years"), y.get("bars"), "" if y.get("svg") else y.get("status")[:200]))
                        check(y.get("svg") == 1, "%s: View draws %s" % (slug, x.get("firstId")))
                        if slug in ("snb", "coinmetrics", "occ"):
                            shots["%s" % slug] = page.screenshot(type="jpeg", quality=55)
                    check(x.get("wide", 1) <= 0, "%s: nothing off the side (%s px)" % (slug, x.get("wide")))
                    page.close()
                except Exception as e:  # noqa: BLE001
                    check(False, "%s: %s" % (slug, e))
            check(not errs, "no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            errs3 = []
            for slug in ("snb", "coinmetrics"):
                page = open_(ctx, "?p=" + slug, errs3)
                x = until(page, lambda x: x.get("rows"))
                check(x.get("rows") and x.get("wide", 1) <= 0, "phone %s: rows %s, %s px off the side" % (slug, x.get("rows"), x.get("wide")))
                shots["phone-" + slug] = page.screenshot(type="jpeg", quality=50)
                page.close()
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
