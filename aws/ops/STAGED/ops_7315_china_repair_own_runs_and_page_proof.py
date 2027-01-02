#!/usr/bin/env python3
"""ops 7315 - read only, re-runnable: the China repair after each engine's own run, and its two pages in a browser.

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 3. China money and credit (a repair).

Three engines took the bank's reading (data/china-money.json) through aws/shared/china_money_read.py. Each is checked
after its OWN scheduled run; one that has not run yet is reported as waiting, not as a failure.

  1. justhodl-china-liquidity 2.1.0 (weekdays 14:30 UTC): the official_money block, the verdict still WAIT, the
     engine's own reviewed fields untouched, how long the run took
  2. justhodl-boom-stage 1.9.0 (14:07 UTC): the CN-broad pair's value leg and stage; the TW-semis pair as it was
  3. justhodl-global-tide 1.2 (11:30 UTC): the China leg
  4. global-tide.html and boom-stage.html in a real browser, desk and phone

Screenshots are embedded as SHOT blocks. Nothing is written; no function is run; no key is read.
"""
from datetime import datetime, timedelta, timezone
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
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7315_china_repair_own_runs_and_page_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
ROW = "() => { const tr = [...document.querySelectorAll('#boom-pairs tr')].find(t => t.children[0] && t.children[0].innerText.trim() === '%s'); return tr ? [...tr.children].map(c => c.innerText.trim().slice(0, 220)) : null; }"
CARD = """() => { const cards = [...document.querySelectorAll('#legs .card')].map(c => c.innerText.replace(/\\n+/g, ' | ')); const a = document.querySelector('#legs a[href="/china-money.html"]');
  return { cards: cards, china: cards.find(c => c.includes('PBoC')) || null, link: a ? a.textContent : null, wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def small(value, most=520):
    return clean(json.dumps(value, ensure_ascii=False, default=str))[:most]


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=40) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    import boto3
    from ops_report import report
    import china_money_read as reader
    A = load("ops_6846")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, waiting, shots = [], [], {}
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1400])
            if not ok:
                fails.append(text)
            return ok

        def wait(text):
            waiting.append(text)
            r.warn("waiting: " + clean(text)[:500])

        def doc(key):
            obj = s3.get_object(Bucket=BUCKET, Key=key)
            raw = obj["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw), obj["LastModified"]

        r.heading("ops 7315 - the China repair: own runs and pages (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        book = reader.load(s3)
        if not check(book.get("ok"), "the bank's reading: month %s, %s months behind, stale %s, checked %s day(s) ago%s" % (
                book.get("month"), book.get("months_behind"), book.get("stale"), book.get("age_days"), "" if book.get("ok") else " - " + str(book.get("why")))):
            raise SystemExit(1)
        brief = reader.brief(book)
        m2, m1 = reader.growth(book, "m2"), reader.growth(book, "m1")

        r.section("1. justhodl-china-liquidity (weekdays 14:30 UTC)")
        cn, when = doc("data/china-liquidity.json")
        if cn.get("version") != "2.1.0":
            wait("China liquidity has not run since its deploy (version %s, written %s UTC)" % (cn.get("version"), when.strftime("%m-%d %H:%M")))
        else:
            block = cn.get("official_money") or {}
            check(block.get("ok") and block.get("month") == book["month"] and (block.get("money") or {}).get("m2", {}).get("yoy_pct") == m2,
                  "written %s UTC, version 2.1.0: official_money month %s, M2 %s%%, M1 %s%%, financing %s%%, impulse %s pts (%s)" % (
                      when.strftime("%m-%d %H:%M"), block.get("month"), ((block.get("money") or {}).get("m2") or {}).get("yoy_pct"), ((block.get("money") or {}).get("m1") or {}).get("yoy_pct"),
                      (block.get("financing") or {}).get("stock_yoy_pct"), (block.get("credit_impulse") or {}).get("pp"), block.get("research_status")))
            check(all(block.get(f) is False for f in ("forecast_qualified", "calls_eligible", "sizing_eligible", "execution_eligible")), "every flag of the block is False")
            check((cn.get("regime"), cn.get("portfolio_action"), cn.get("calls_eligible")) == ("WAIT", "WAIT", False),
                  "the verdict is untouched: regime %s, portfolio_action %s, calls_eligible %s" % (cn.get("regime"), cn.get("portfolio_action"), cn.get("calls_eligible")))
            r.log("its own reviewed fields: money m1 %s, m2 %s; credit_impulse %s; quality %s" % ((cn.get("money") or {}).get("m1_yoy_pct"), (cn.get("money") or {}).get("m2_yoy_pct"),
                                                                                              (cn.get("credit_impulse") or {}).get("value_pp"), small(cn.get("quality"), 200)))
            check("china_money_read.py" in (cn.get("compiler_sha256") or {}), "the reader is named among its compilers (%d files)" % len(cn.get("compiler_sha256") or {}))
            try:
                logs = boto3.client("logs", region_name="us-east-1")
                out = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-china-liquidity", filterPattern="REPORT", startTime=int((when - timedelta(minutes=10)).timestamp() * 1000))
                for e in (out.get("events") or [])[-3:]:
                    m = re.search(r"Duration: ([\d.]+) ms.*?Max Memory Used: (\d+) MB", e.get("message", ""))
                    if m:
                        seconds = float(m.group(1)) / 1000
                        (r.ok if seconds < 105 else r.warn)("run at %s UTC took %.1f s of its 120 s limit, memory %s MB" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), seconds, m.group(2)))
            except Exception as e:  # noqa: BLE001
                r.warn("its run time could not be read: %s" % type(e).__name__)

        r.section("2. justhodl-boom-stage (14:07 UTC)")
        boom, when = doc("data/boom-stage.json")
        boom_new = boom.get("version") == "1.9.0"
        pairs = {p.get("id"): p for p in boom.get("pairs") or [] if isinstance(p, dict)}
        if not boom_new:
            wait("boom stage has not run since its deploy (version %s, written %s UTC)" % (boom.get("version"), when.strftime("%m-%d %H:%M")))
        else:
            pair = pairs.get("CN-broad") or {}
            value, ctx = pair.get("value") or {}, (pair.get("context") or {}).get("china_financing") or {}
            want = (brief.get("financing") or {}).get("flow_12m_yoy_pct")
            check(str(value.get("src", "")).startswith("China's new financing over 12 months") and value.get("yoy_pct") == want and pair.get("stage") not in (None, "NA"),
                  "written %s UTC, version 1.9.0: CN-broad stands on '%s' (%s%%), ports %s%% -> stage %s (%s)" % (
                      when.strftime("%m-%d %H:%M"), value.get("src"), value.get("yoy_pct"), (pair.get("volume") or {}).get("vs_baseline_pct"), pair.get("stage"), pair.get("why")))
            check(ctx.get("month") == book["month"], "its context names the month and the source: %s" % small(ctx, 500))
            tw = pairs.get("TW-semis") or {}
            r.log("TW-semis as it was: %s (%s%%), stage %s" % (str((tw.get("value") or {}).get("src"))[:90], (tw.get("value") or {}).get("yoy_pct"), tw.get("stage")))
            check(len(pairs) == 20, "the population is as it was: %d pairs" % len(pairs))

        r.section("3. justhodl-global-tide (11:30 UTC)")
        tide, when = doc("data/global-tide.json")
        tide_new = str(tide.get("version")) == "1.2"
        leg = tide.get("china") or {}
        if not tide_new:
            wait("global tide has not run since its deploy (version %s, written %s UTC); its China leg today: %s" % (tide.get("version"), when.strftime("%m-%d %H:%M"), small(leg, 200)))
        else:
            check((leg.get("m2_yoy_pct"), leg.get("m1_yoy_pct"), leg.get("month")) == (m2, m1, book["month"]) and leg.get("usdcny") == (cn.get("currency") or {}).get("usd_cny"),
                  "written %s UTC, version 1.2: China leg %s" % (when.strftime("%m-%d %H:%M"), small(leg, 700)))
            r.log("its score is made of: %s (regime %s)" % (small((tide.get("gli") or {}).get("components")), (tide.get("gli") or {}).get("regime")))

        r.section("4. the two pages in a browser")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        page_text = fetch(BASE + "/global-tide.html?t=%d" % (time.time() * 1000))
        check('href="/china-money.html"' in page_text and "C.month" in page_text, "the site serves the new global-tide.html")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page, js):
                for _ in range(6):
                    try:
                        return page.evaluate(js)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(800)
                return {}

            for tag, (w, h, mobile) in (("desk", (1440, 900, False)), ("phone", (390, 844, True))):
                ctx = browser.new_context(viewport={"width": w, "height": h}, user_agent=UA, is_mobile=mobile, has_touch=mobile, device_scale_factor=2 if mobile else 1)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/global-tide.html?t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                seen = {}
                for _ in range(40):
                    page.wait_for_timeout(1000)
                    seen = look(page, CARD)
                    if seen.get("cards"):
                        break
                china = seen.get("china") or ""
                if tide_new:
                    check(("%s%%" % m2) in china and ("(%s)" % book["month"]) in china and ("M1 %s%%" % m1) in china and seen.get("link"),
                          "%s: the PBoC card reads the bank's figures and links to the page: %s" % (tag, china[:260]))
                else:
                    r.log("%s: the PBoC card before global tide's own run: %s" % (tag, china[:260] or "(not shown)"))
                check(len(seen.get("cards") or []) >= 3 and (seen.get("wide") or 0) <= 2, "%s: %d liquidity cards drawn, nothing wider than the screen (%s px over)" % (tag, len(seen.get("cards") or []), seen.get("wide")))
                check(not errs, "%s: no script error on global-tide.html%s" % (tag, (": " + "; ".join(errs[:3])) if errs else ""))
                el = page.query_selector("#legs")
                if el:
                    el.scroll_into_view_if_needed()
                    page.wait_for_timeout(300)
                shots["1-global-tide-%s" % tag] = page.screenshot(type="jpeg", quality=72 if not mobile else 66)
                ctx.close()

            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/boom-stage.html?t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            row = None
            for _ in range(40):
                page.wait_for_timeout(1000)
                row = look(page, ROW % "CN-broad")
                if row:
                    break
            src = str(((pairs.get("CN-broad") or {}).get("value") or {}).get("src") or "")
            if boom_new:
                check(bool(row) and src[:40] in " ".join(row or []), "boom-stage.html's CN-broad row reads the document's value source: %s" % (row or [])[:7])
            else:
                r.log("boom-stage.html's CN-broad row before boom stage's own run: %s" % (row or [])[:7])
            page.evaluate("() => { const tr = [...document.querySelectorAll('#boom-pairs tr')].find(t => t.children[0] && t.children[0].innerText.trim() === 'CN-broad'); if (tr) tr.scrollIntoView({ block: 'center' }); }")
            page.wait_for_timeout(400)
            shots["2-boom-stage-cn-broad"] = page.screenshot(type="jpeg", quality=72)
            check(not errs, "no script error on boom-stage.html%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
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
        if fails:
            r.fail("%d checks failed" % len(fails))
        elif waiting:
            r.ok("nothing failed; %d engine(s) have not had their own run yet" % len(waiting))
        else:
            r.ok("all three engines have run with the new code and both pages are proven in a browser")
        r.kv(status="RED" if fails else "WAITING" if waiting else "GREEN", failures=len(fails), waiting=len(waiting))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
