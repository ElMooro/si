#!/usr/bin/env python3
"""ops 9704 - risk versus reward meter, options prices fixed (closed-market placeholders, last trades) : bridge deploy of 1.0.0 with its own symbol list while the risk engine's list is not ready, first runs + live proof in a real browser (Khalid, 2026-12-17 05:28 UTC,
"Build all of them", items 8-14).

  1. deploys the engine from this commit with the deploy pipeline's own helpers (the deploy-lambdas queue is long; the
     queued deploys later find the same code); makes sure its daily schedule exists
  2. runs the engine (up to 2 times while symbols are still behind)
  3. reads back the board, the picks file and the options files
  4. desktop and phone: risk-reward.html (board, meter, Monte Carlo fan, options map), the same page on NVDA, and the
     meter tables on the opportunity finder, asset picker, portfolio builder and risk engine pages; pictures in SHOT blocks
Writes only what the engine's own run writes.
"""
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
sys.path.insert(0, str(ROOT / "scripts"))

NAME = "ops_9704_risk_reward_options_fix_and_browser_proof"
BUCKET = "justhodl-dashboard-live"
FN, SCHED = "justhodl-risk-reward", "justhodl-risk-reward-daily"
DOC, STATE, OPT = "data/risk-reward.json", "data/risk-reward/_state.json", "data/risk-reward/options.json"
BASE = "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()

LOOK_RR = """() => {
  const rows = [...document.querySelectorAll('#rr-board tr[data-s]')];
  const opt = [...document.querySelectorAll('#rr-opt tr[data-opt]')];
  const m = document.querySelector('#rr-one .rr-ratio');
  return { rows: rows.length, first: rows[0] && rows[0].getAttribute('data-s'), meter: !!m, ratio: m && m.textContent,
    fan: !!document.querySelector('#rr-fan svg'), picks: document.querySelectorAll('#rr-picks tr[data-s]').length,
    tiles: document.querySelectorAll('#rr-tiles .ps-tile').length, scatter: !!document.querySelector('#rr-scatter svg'),
    cal: document.querySelectorAll('#rr-cal tr').length,
    opt: opt.length, optSel: (document.querySelector('#rr-opt tr[aria-selected]') || {getAttribute: () => null}).getAttribute('data-opt'),
    optSvg: !!document.querySelector('#rr-opt svg'), optNote: ((document.querySelector('#rr-opt .ps-note') || {}).textContent || '').slice(0, 220),
    sym: (document.getElementById('rr-sym') || {}).value,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    bg: getComputedStyle(document.body).backgroundColor }; }"""

LOOK_EMBED = """() => {
  const cw = document.documentElement.clientWidth;
  const host0 = document.querySelector('[data-jh-rr-list], [data-jh-rr-holdings]');
  const over = [...document.querySelectorAll('body *')].filter(e => { const r = e.getBoundingClientRect(); return r.width && r.right > cw + 1; })
    .filter(e => !(e.parentElement && e.parentElement.getBoundingClientRect().right > cw + 1));
  const culprits = over.slice(0, 3).map(e => (e.tagName.toLowerCase() + (e.id ? '#' + e.id : '') + (e.className && typeof e.className === 'string' ? '.' + e.className.trim().split(/\\s+/).join('.') : '')).slice(0, 80));
  const ours = over.some(e => host0 && host0.contains(e));
  const t = document.querySelector('.rr-picks, .rr-hold');
  const rows = t ? [...t.querySelectorAll('tbody tr[data-s]')] : [];
  const host = document.querySelector('[data-jh-rr-list], [data-jh-rr-holdings]');
  return { host: !!host, done: host && host.getAttribute('data-rr-done'), table: t && t.className, rows: rows.length,
    first: rows[0] && rows[0].getAttribute('data-s'), text: host ? host.textContent.trim().slice(0, 240) : null,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, culprits, ours }; }"""

EMBEDS = [("opportunity-finder", "/opportunity-finder.html"), ("asset-picker", "/asset-picker.html"),
          ("portfolio-builder", "/portfolio-builder.html"), ("risk-engine", "/risk-engine.html")]


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}),
                                timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    import boto3
    from ops_report import report
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        lam = boto3.client("lambda", region_name="us-east-1")
        s3 = boto3.client("s3", region_name="us-east-1")

        def get(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.section("1. deploy (bridge, the deploy queue is long) and schedule")
        import _lambda_deploy_helpers as H
        import apply_direct_scheduler as S
        from botocore.config import Config
        src = ROOT / "aws" / "lambdas" / FN
        cfg = json.loads((src / "config.json").read_text())
        if not check(H.ROLE_ARN == cfg["role_arn"], "role matches config.json"):
            sys.exit(1)
        z = H.build_zip(src / "source")
        r.log("zip %d bytes" % len(z))
        H.create_or_update_lambda(report=r, function_name=FN, zip_bytes=z, env_vars=cfg["env"], timeout=cfg["timeout"],
                                  memory=cfg["memory"], description=cfg["description"][:256], reserved_concurrency=None,
                                  create_function_url=False, ephemeral_storage=None)
        c = {}
        for _ in range(40):
            c = lam.get_function_configuration(FunctionName=FN)
            if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
                break
            time.sleep(5)
        if not check(c.get("State") == "Active", "%s %s, %s MB, %s s, modified %s" % (FN, c.get("State"), c.get("MemorySize"), c.get("Timeout"), c.get("LastModified"))):
            sys.exit(1)
        sc = boto3.client("scheduler", region_name="us-east-1")
        try:
            sch = sc.get_schedule(Name=SCHED)
        except Exception:  # noqa: BLE001
            r.log("scheduler %s" % json.dumps(S.apply(sc, cfg, c["FunctionArn"]))[:300])
            sch = sc.get_schedule(Name=SCHED)
        check(sch.get("State") == "ENABLED", "schedule %s %s %s" % (sch.get("Name"), sch.get("ScheduleExpression"), sch.get("State")))

        r.section("2. runs")
        slam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=910, retries={"max_attempts": 0}))
        state = {}
        for i in range(2):
            if time.time() - T0 > 22 * 60:
                r.warn("stopping before the workflow's time limit")
                break
            t = time.time()
            resp = slam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
            body = resp["Payload"].read().decode("utf-8", "replace")
            tail = base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")
            if resp.get("FunctionError"):
                check(False, "run %d failed: %s" % (i + 1, body[:1500]))
                r.log(tail[-3000:])
                sys.exit(1)
            try:
                state = json.loads(body)
            except ValueError:
                state = {"raw": body[:500]}
            r.log("run %d, %.0f s: %s" % (i + 1, time.time() - t, json.dumps(state)[:700]))
            r.log("log tail: %s" % tail[-1500:].replace("\n", " | "))
            if not state.get("behind"):
                break
        check(state.get("ok") and (state.get("read") or 0) >= 100, "the engine ran: %s symbols read, %s behind, %s picks, %s payoff maps" % (
            state.get("read"), state.get("behind"), state.get("picks"), state.get("options")))

        r.section("3. what it wrote")
        doc = get(DOC)
        cols = doc["columns"]
        rows = [dict(zip(cols, x)) for x in doc["rows"]]
        check(rows and rows[0]["s"] == "SPY", "board starts with the S&P 500 fund (%d symbols)" % len(rows))
        r.log("coverage: %s" % json.dumps({k: v for k, v in (doc.get("coverage") or {}).items() if k != "notes"})[:900])
        r.log("options summary: %s" % json.dumps(doc.get("options")))
        of_rows = 0
        try:
            pk = get("data/risk-reward/picks.json")
            n = sum(len(s.get("picks") or []) for s in pk.get("symbols") or [])
            of_rows = sum((f.get("rows") or 0) for f in pk.get("sources") or [] if f.get("id") == "opportunity-finder")
            check(n > 0, "picks with odds: %d picks on %d symbols from %s" % (
                n, len(pk.get("symbols") or []), [(f.get("id"), f.get("rows")) for f in pk.get("sources") or []]))
            ex = next((s for s in pk.get("symbols") or [] if any(p.get("odds") for p in s.get("picks") or [])), None)
            if ex:
                r.log("sample pick: %s" % json.dumps(ex)[:900])
        except Exception as e:  # noqa: BLE001
            check(False, "picks file not read: %s" % str(e)[:120])
        ix = None
        try:
            ix = get(OPT)
            check(ix.get("count", 0) >= 10, "payoff maps for %s symbols (missed %s, from %s)" % (ix.get("count"), ix.get("missed"), ix.get("from")))
            check((ix.get("symbols") or [{}])[0].get("s") == "SPY", "S&P 500 fund first in the options list")
            for x in (ix.get("symbols") or [])[:12]:
                r.log("%s %s: %s days, iv %s, best by history: %s" % (x["s"], x.get("n"), x.get("days"), x.get("iv"), json.dumps(x.get("best"))))
            spy = get("data/risk-reward/o/SPY.json")
            sts = spy.get("strategies") or []
            check(len(sts) >= 7, "SPY payoff map: %d structures, expiry in %s days, iv %s, %s history stretches" % (
                len(sts), spy.get("cal_days"), spy.get("iv"), spy.get("hist_n")))
            for s in sts:
                r.log("  %-24s put up %8.2f worst %s best %s win hist %s mkt %s avg %s model %s" % (
                    s["name"], s["capital"], s["max_loss"], s["max_gain"], (s.get("hist") or {}).get("pop"),
                    (s.get("mkt") or {}).get("pop"), (s.get("hist") or {}).get("ev"), s.get("model")))
            call = next((s for s in sts if s["key"] == "call"), None)
            check(call and abs(call["max_loss"] + 100) < 0.01, "a bought call can lose only what it cost")
            check(spy.get("iv") and 0.05 <= spy["iv"] <= 1.0, "SPY's implied volatility is a real number: %s (its own recent swings %s)" % (spy.get("iv"), spy.get("hv")))
            check(call and call["capital"] >= 0.002 * spy["spot"], "SPY's bought call costs %s, not nothing" % (call and call["capital"]))
            bad = []
            for x in (ix.get("symbols") or [])[:16]:
                try:
                    o = get("data/risk-reward/o/%s.json" % x["s"])
                except Exception:  # noqa: BLE001
                    continue
                for st in o.get("strategies") or []:
                    for side in ("hist", "mkt"):
                        ev = (st.get(side) or {}).get("ev")
                        if ev is not None and abs(ev) > 500:
                            bad.append("%s %s %s %.0f%%" % (x["s"], st["key"], side, ev))
                if o.get("iv") is not None and not (0.03 <= o["iv"] <= 3.0):
                    bad.append("%s iv %s" % (x["s"], o["iv"]))
            check(not bad, "no payoff map shows an absurd number%s" % ((": " + "; ".join(bad[:8])) if bad else ""))
        except Exception as e:  # noqa: BLE001
            check(False, "options files not read: %s" % str(e)[:160])

        r.section("4. live pages")
        ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/risk-reward.html?t=%d" % (time.time() * 1000))
                js = fetch(BASE + "/jh-risk-reward.js?t=%d" % (time.time() * 1000))
                go = fetch(BASE + "/jh-chart-bbgo.js?t=%d" % (time.time() * 1000))
                if 'id="rr-opt"' in html and "attachOptions" in js and 'id: "RROP"' in go and "symHash" in go and "toSec" in js and "No holdings yet. Type them" in js and "-webkit-overflow-scrolling:touch" in js:
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(ok, "risk-reward.html with the options section, the new script and GO RROP are live"):
            sys.exit(1)

        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        opt_sym = "NVDA"
        if ix and not any(x["s"] == opt_sym for x in ix.get("symbols") or []):
            opt_sym = next((x["s"] for x in ix.get("symbols") or [] if x["s"] != "SPY"), "QQQ")
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page, js):
                for _ in range(6):
                    try:
                        return page.evaluate(js)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(800)
                return {}

            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                for tag, hash_ in (("spy", ""), (opt_sym.lower(), "#t=" + opt_sym)):
                    errs.clear()
                    page.goto("%s/risk-reward.html?nocache=%d%s" % (BASE, time.time() * 1000, hash_), wait_until="domcontentloaded", timeout=60000)
                    x = {}
                    for _ in range(120):
                        x = look(page, LOOK_RR)
                        if x.get("rows") and x.get("fan") and (x.get("opt") or "No payoff map" in (x.get("optNote") or "")):
                            break
                        page.wait_for_timeout(500)
                    page.wait_for_timeout(1200)
                    x = look(page, LOOK_RR)
                    r.log("%s %s: %s" % (label, tag, json.dumps(x)[:1500]))
                    if tag == "spy":
                        check((x.get("rows") or 0) >= 100 and x.get("first") == "SPY", "%s: board %s rows, S&P 500 first (%s)" % (label, x.get("rows"), x.get("first")))
                        check(x.get("meter") and x.get("fan"), "%s: meter (%s) and Monte Carlo fan draw" % (label, x.get("ratio")))
                        check((x.get("tiles") or 0) >= 3 and x.get("scatter"), "%s: S&P 500 tiles and the risk-return map draw" % label)
                    check((x.get("opt") or 0) >= 7 and x.get("optSvg"), "%s %s: options payoff map %s rows, chart %s, picked %s" % (
                        label, tag, x.get("opt"), x.get("optSvg"), x.get("optSel")))
                    check((x.get("wide") or 0) <= 0, "%s %s: nothing off the side (%s px)" % (label, tag, x.get("wide")))
                    check(not errs, "%s %s: no script error%s" % (label, tag, (": " + "; ".join(errs[:3])) if errs else ""))
                    for sec in (("s-spx", "s-board", "s-one", "s-opt") if tag == "spy" else ("s-one", "s-opt")):
                        page.evaluate("id => { const e = document.getElementById(id); if (e) e.scrollIntoView({ block: 'start' }); }", sec)
                        page.wait_for_timeout(700)
                        shots["%s-%s-%s" % (label, tag, sec)] = page.screenshot(type="jpeg", quality=55 if label == "desktop" else 50)
                for key, path in EMBEDS:
                    errs.clear()
                    page.goto("%s%s?nocache=%d" % (BASE, path, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                    x = {}
                    for _ in range(90):
                        x = look(page, LOOK_EMBED)
                        if x.get("rows") or (x.get("done") and x.get("text") and "Reading" not in x.get("text")):
                            break
                        page.wait_for_timeout(500)
                    if key == "risk-engine" and not x.get("rows"):
                        r.log("%s risk-engine with an empty box: %s" % (label, (x.get("text") or "")[:160]))
                        page.evaluate("() => { const b = document.querySelector('#re-presets [data-pre=sixty]'); if (b) b.click(); }")
                        for _ in range(60):
                            page.wait_for_timeout(500)
                            x = look(page, LOOK_EMBED)
                            if x.get("rows"):
                                break
                    r.log("%s %s: %s" % (label, key, json.dumps(x)[:900]))
                    if key == "opportunity-finder" and not x.get("rows") and of_rows == 0 and "No picks from Opportunity finder" in (x.get("text") or ""):
                        r.warn("%s opportunity-finder: that engine has not published picks yet, and the page says so" % label)
                    else:
                        check(x.get("host") and (x.get("rows") or 0) >= 1, "%s %s: risk versus reward table %s rows, first %s" % (label, key, x.get("rows"), x.get("first")))
                    if (x.get("wide") or 0) > 0:
                        if x.get("ours"):
                            check(False, "%s %s: the risk versus reward table runs %s px off the side (%s)" % (label, key, x.get("wide"), x.get("culprits")))
                        else:
                            r.warn("%s %s: the page itself runs %s px off the side, not the risk versus reward table (%s)" % (label, key, x.get("wide"), x.get("culprits")))
                    check(not errs, "%s %s: no script error%s" % (label, key, (": " + "; ".join(errs[:3])) if errs else ""))
                    page.evaluate("() => { const e = document.querySelector('[data-jh-rr-list], [data-jh-rr-holdings]'); if (e) e.scrollIntoView({ block: 'start' }); }")
                    page.wait_for_timeout(700)
                    shots["%s-%s" % (label, key)] = page.screenshot(type="jpeg", quality=55 if label == "desktop" else 50)
                ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
        if not fails:
            r.ok("risk versus reward live: %s/risk-reward.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
