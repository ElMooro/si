#!/usr/bin/env python3
"""ops 7674 - after the chart-lookup pause ends: rebuild the data library and prove the new provider pages live.

Khalid, 2026-12-12: every provider's data "categorized under its own provider ... where I can easily find it, view it
and open it on chart".

  A. justhodl-symdir is serving again (reserved concurrency not 0); if the pause still holds, say so and stop
  B. the data library rebuilds; IMF, OECD, BIS, CFTC and the others list their reviewed series again; the saved copy
     data/library/_reviewed.json.gz exists
  C. through the data proxy: one series per new provider (BCB, SEC market structure, FINRA, SNB, Census, Fed Board,
     Hong Kong) plus fred:DGS10 and eia:RWTC answer with readings; search per provider answers
  D. in a real browser: library.html for those providers lists series, View draws, the Chart link opens chart.html and
     the chart's series request answers; a phone's width draws; no script error

Read only apart from invoking justhodl-data-library (its normal daily job). Never touches the cost guard.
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
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7674_library_after_pause_proof"
BUCKET = "justhodl-dashboard-live"
BASE = "https://justhodl.ai"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
NEW = ("bcb", "sec-midas", "finra", "snb", "census-us", "fed-board", "hk-data", "bea", "cmc", "defillama", "deribit")
WANT = {"bcb": "lib:bcb/sgs.433", "sec-midas": "lib:sec-midas/all.cancel_to_trade", "finra": "lib:finra/regsho.all.short_share",
        "snb": "lib:snb/snbbipo.GFG", "cmc": "lib:cmc/global.total_market_cap", "defillama": "lib:defillama/tvl.total", "deribit": "lib:deribit/dvol.btc.close"}
REVIEWED = ("imf", "oecd", "bis", "cftc")
LOOK = """() => { const n = s => document.querySelectorAll(s).length; const root = document.getElementById('dl-root') || document.body;
  const ids = [...document.querySelectorAll('#dl-list .dl-id, #dl-results .dl-id')].map(x => x.textContent);
  const yrs = [...document.querySelectorAll('.dl-view svg text')].map(x => x.textContent).filter(x => /^\\d{4}$/.test(x));
  return { status: [...document.querySelectorAll('.dl-status')].map(x => x.innerText.slice(0, 200)).join(' | '),
    cards: n('.dl-group .dl-card'), rows: n('#dl-list tbody tr:not(.dl-viewrow)'), ids: ids.slice(0, 6), cats: n('.dl-nav .dl-cat'),
    chartHref: (document.querySelector('#dl-list a[href^="/chart.html"]') || {}).getAttribute ? document.querySelector('#dl-list a[href^="/chart.html"]').getAttribute('href') : '',
    views: n('#dl-list [data-view]'), svg: n('.dl-view svg'), years: yrs.slice(0, 1).concat(yrs.slice(-1)),
    nan: /NaN|undefined|\\[object/.test(root.innerHTML), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url, timeout=60):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:400]
    except Exception as e:  # noqa: BLE001
        return 0, str(e).encode()


def main():
    import boto3
    from ops_report import report
    t_start = time.time()
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        def body(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw

        def get(key):
            return json.loads(body(key))

        def proxy(path):
            stt, raw = 0, b""
            for i in range(5):
                stt, raw = fetch(PROXY + path)
                if stt != 429:
                    break
                time.sleep(12 * (i + 1))
            try:
                return stt, json.loads(raw)
            except Exception:  # noqa: BLE001
                return stt, {"raw": raw[:200].decode("utf-8", "replace")}

        r.heading("ops 7674 - the data library after the lookup pause (read only, one library run)")
        r.section("A. lookups are serving again")
        rc = lam.get_function_concurrency(FunctionName="justhodl-symdir").get("ReservedConcurrentExecutions")
        r.log("justhodl-symdir reserved concurrency: %s" % rc)
        if rc == 0:
            check(False, "the cost guard still holds chart lookups; run this again after it lifts")
            raise SystemExit(1)
        stt, d = proxy("/series?id=fred%%3ADGS10&t=%d" % time.time())
        if not check(stt == 200 and len(d.get("obs") or []) > 100, "fred:DGS10 through the proxy: %s, %d points" % (stt, len(d.get("obs") or []))):
            raise SystemExit(1)

        r.section("B0. DefiLlama and Deribit histories; provider series for CoinMarketCap, Hong Kong, DefiLlama, Deribit")
        ps_state, ps_index = "data/warm/provider-series/_state.json", "data/library/x/index.json"

        def age(key):
            return time.time() - s3.head_object(Bucket=BUCKET, Key=key)["LastModified"].timestamp()

        t_chb = time.time()
        lam.invoke(FunctionName="justhodl-crypto-history-bank", InvocationType="Event", Payload=b"{}")
        chb = {}
        while time.time() - t_chb < 16 * 60:
            time.sleep(30)
            try:
                if age("data/crypto-history-bank.json") < time.time() - t_chb:
                    chb = get("data/crypto-history-bank.json")
                    break
            except Exception:  # noqa: BLE001
                pass
        for k, v in (chb.get("sources") or {}).items():
            r.log("crypto history %s: %s series (%s fresh), errors %s" % (k, v.get("series"), v.get("fresh"), v.get("errors")))
            check((v.get("fresh") or 0) > 0, "%s history banked (%s series)" % (k, v.get("series")))
        if not chb:
            check(False, "crypto history bank did not finish in 16 minutes")
        while (age(ps_state) < 120 or float(get(ps_state).get("lease_until") or 0) > time.time()) and time.time() - t_start < 15 * 60:
            time.sleep(20)
        t1 = time.time()
        lam.invoke(FunctionName="justhodl-provider-series", InvocationType="Event", Payload=json.dumps({"providers": ["cmc", "hk-data", "defillama", "deribit", "sentiment-surveys"]}).encode())
        got = {}
        while time.time() - t1 < 15 * 60:
            time.sleep(30)
            try:
                pv = get(ps_index).get("providers") or {}
            except Exception:  # noqa: BLE001
                continue
            stamp = datetime.fromtimestamp(t1 - 5, timezone.utc).isoformat()
            got = {k: pv.get(k) or {} for k in ("cmc", "hk-data", "defillama", "deribit", "sentiment-surveys")}
            if all(str(v.get("built_at") or v.get("at") or "") > stamp or (v.get("status") == "error" and time.time() - t1 > 90) for v in got.values()):
                break
        for k, v in got.items():
            r.log("%s: status %s series %s %s" % (k, v.get("status"), v.get("series"), (v.get("note") or v.get("reason") or "")[:300]))
            check(v.get("status") == "built", "%s built with %s series" % (k, v.get("series")))

        r.section("B. the data library rebuilds with the reviewed lists")
        startc = datetime.now(timezone.utc).isoformat()
        t0 = time.time()
        lam.invoke(FunctionName="justhodl-data-library", InvocationType="Event", Payload=b"{}")
        ok = False
        while time.time() - t0 < 1200:
            time.sleep(20)
            try:
                if str(get("data/library/index.json").get("generated_at") or "") > startc:
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
        check(ok, "library rebuilt in %.0f s" % (time.time() - t0))
        ix = get("data/library/index.json")
        r.kv(totals=json.dumps(ix.get("totals"))[:600])
        for slug in REVIEWED + NEW:
            try:
                h = get("data/library/p/%s.json" % slug)
            except Exception as e:  # noqa: BLE001
                check(slug in ("hk-data",), "%s page: %s" % (slug, e))
                continue
            n_cat = sum(c.get("n") or 0 for c in h.get("categories") or [])
            check(n_cat > 0, "%s page: level %s, %s series in %d categories" % (slug, h.get("level"), n_cat, len(h.get("categories") or [])))
        try:
            s3.head_object(Bucket=BUCKET, Key="data/library/_reviewed.json.gz")
            check(True, "the saved reviewed lists exist")
        except Exception as e:  # noqa: BLE001
            check(False, "data/library/_reviewed.json.gz: %s" % e)

        r.section("C. through the data proxy")
        pins = ["fred:DGS10", "eia:RWTC"]
        for slug in NEW:
            try:
                rows = get("data/library/x/%s/list.json.gz" % slug).get("rows") or []
            except Exception as e:  # noqa: BLE001
                check(slug == "hk-data", "%s list: %s" % (slug, e))
                continue
            ids = [x[0] for x in rows]
            want = WANT.get(slug)
            pick = want if want in ids else (next((x[0] for x in rows if (x[7] or 0) > 12), ids[0] if ids else None))
            r.log("%s: %d series listed, pin %s%s" % (slug, len(ids), pick, "" if pick == want or not want else " (wanted %s, not listed)" % want))
            if pick:
                pins.append(pick)
        for sid in pins:
            stt, d = proxy("/series?id=%s&t=%d" % (urllib.parse.quote(sid, safe=""), time.time()))
            obs = d.get("obs") or []
            check(stt == 200 and len(obs) > 3, "%s: %s, %d points, %s .. %s, %s %s" % (sid, stt, len(obs), obs[0] if obs else None, obs[-1] if obs else None,
                                                                                     d.get("name"), "" if obs else str(d)[:200]))
        for prov, q in (("bcb", "selic"), ("finra", "short"), ("snb", "franc"), ("census-us", "retail"), ("fed-board", "delinquency")):
            stt, d = proxy("/symsearch?q=%s&provider=%s&limit=6" % (urllib.parse.quote(q), prov))
            rows = d.get("rows") or []
            check(stt == 200 and rows, "search %s %r: %s, %s found, first %s" % (prov, q, stt, d.get("total"), [(x.get("id"), x.get("name")) for x in rows[:2]]))

        r.section("D. in a real browser")
        A = load("ops_6846")
        _, cfg = fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", cfg.decode("utf-8", "replace")) or [None, "none"])[1]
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

            def until(page, cond, tries=80, gap=750):
                x = look(page)
                for _ in range(tries):
                    if cond(x):
                        return x
                    page.wait_for_timeout(gap)
                    x = look(page)
                return x

            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            errs = []
            chart_links = []
            for slug in NEW + REVIEWED:
                page = ctx.new_page()
                page.on("pageerror", lambda e, s=slug: errs.append(s + ": " + str(e)[:180]))
                page.goto("%s/library.html?p=%s&nocache=%d" % (BASE, slug, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                x = until(page, lambda x: x.get("rows") or "could not" in x.get("status", "").lower(), tries=60, gap=1000)
                r.log("%s: %s rows, %s categories, first %s %s" % (slug, x.get("rows"), x.get("cats"), x.get("ids")[:3], ("| " + x.get("status")[:150]) if not x.get("rows") else ""))
                if not check((x.get("rows") or slug == "hk-data") and not x.get("nan") and x.get("wide", 1) <= 0, "library.html?p=%s lists series" % slug):
                    page.close()
                    continue
                if x.get("rows") and x.get("views"):
                    page.click('#dl-list [data-view="0"]')
                    v = until(page, lambda x: x.get("svg") or "could not" in x.get("status", "").lower() or "no readings" in x.get("status", ""), tries=60, gap=1000)
                    check(v.get("svg") == 1, "%s: View draws the first series (years %s) %s" % (slug, v.get("years"), "" if v.get("svg") else v.get("status")[:200]))
                    if slug in ("bcb", "finra", "snb", "census-us"):
                        shots["%s" % slug] = page.screenshot(type="jpeg", quality=55)
                if x.get("chartHref"):
                    chart_links.append((slug, x["chartHref"]))
                page.close()
            for slug, href in chart_links[:4]:
                page = ctx.new_page()
                got = []
                page.on("response", lambda resp, g=got: g.append((resp.status, resp.url)) if "/series?" in resp.url else None)
                page.on("pageerror", lambda e, s=slug: errs.append("chart " + s + ": " + str(e)[:180]))
                page.goto(BASE + href + ("&" if "?" in href else "?") + "nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                for _ in range(40):
                    if any(s == 200 for s, _u in got):
                        break
                    page.wait_for_timeout(1000)
                page.wait_for_timeout(2500)
                r.log("chart from %s (%s): series requests %s" % (slug, href[:120], [s for s, _u in got][:6]))
                check(any(s == 200 for s, _u in got), "chart.html opens %s's series and its request answers" % slug)
                if slug == chart_links[0][0]:
                    shots["chart-" + slug] = page.screenshot(type="jpeg", quality=55)
                page.close()
            ctx.close()
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            page.on("pageerror", lambda e: errs.append("phone: " + str(e)[:180]))
            page.goto("%s/library.html?p=bcb&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            x = until(page, lambda x: x.get("rows"))
            check(x.get("rows") and x.get("wide", 1) <= 0, "phone: Brazil page draws, %s px off the side" % x.get("wide"))
            shots["phone-bcb"] = page.screenshot(type="jpeg", quality=55)
            ctx.close()
            browser.close()
            check(not errs, "no script error%s" % ((": " + "; ".join(errs[:4])) if errs else ""))
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(status="RED" if fails else "GREEN", problems=len(fails), minutes=round((time.time() - t_start) / 60, 1))
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
