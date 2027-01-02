#!/usr/bin/env python3
"""ops 9701 - risk versus reward meter: payoff maps run + live proof in a real browser (Khalid, 2026-12-17 05:28 UTC,
"Build all of them", items 8-14).

  1. waits for the engine deploy that carries the options payoff maps (commit c901d8c2, pushed ~06:26 UTC)
  2. runs the engine once if data/risk-reward/options.json is missing or older than that deploy (no calibration)
  3. reads back the board, the picks file and the options files
  4. desktop and phone: risk-reward.html (board, meter, Monte Carlo fan, options map), the same page on NVDA, and the
     meter tables on the opportunity finder, asset picker, portfolio builder and risk engine pages; pictures in SHOT blocks
Writes only what the engine's own run writes.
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

NAME = "ops_9701_risk_reward_options_and_browser_proof"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-risk-reward"
DOC, STATE, OPT = "data/risk-reward.json", "data/risk-reward/_state.json", "data/risk-reward/options.json"
PUSHED = datetime(2026, 12, 17, 6, 25, 0, tzinfo=timezone.utc)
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
  const t = document.querySelector('.rr-picks, .rr-hold');
  const rows = t ? [...t.querySelectorAll('tbody tr[data-s]')] : [];
  const host = document.querySelector('[data-jh-rr-list], [data-jh-rr-holdings]');
  return { host: !!host, done: host && host.getAttribute('data-rr-done'), table: t && t.className, rows: rows.length,
    first: rows[0] && rows[0].getAttribute('data-s'), text: host ? host.textContent.trim().slice(0, 240) : null,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""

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
        logs = boto3.client("logs", region_name="us-east-1")

        def get(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def modified(key):
            try:
                return s3.head_object(Bucket=BUCKET, Key=key)["LastModified"]
            except Exception:  # noqa: BLE001
                return None

        r.section("1. deploy")
        ready = False
        while time.time() - T0 < 25 * 60:
            try:
                cfg = lam.get_function(FunctionName=FN)["Configuration"]
                at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    r.log("deployed %s" % cfg["LastModified"])
                    ready = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(30)
        if not check(ready, "the engine with the payoff maps is deployed"):
            sys.exit(1)
        deployed = at

        r.section("2. run")
        om = modified(OPT)
        if om is None or om < deployed:
            # wait for a run already going (ops 9700 or the schedule) before starting one
            sm = modified(STATE)
            t1 = time.time()
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=json.dumps({}).encode())
            got = None
            while time.time() - t1 < 17 * 60:
                m2 = modified(STATE)
                if m2 and m2.timestamp() > t1:
                    got = get(STATE)
                    break
                time.sleep(20)
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
                for e in ev[-20:]:
                    msg = e["message"].strip()
                    if msg.startswith("REPORT") or (msg and not msg.startswith(("START", "END", "INIT_START"))):
                        r.log("log: %s" % msg[:700])
            except Exception as e:  # noqa: BLE001
                r.log("logs not read: %s" % str(e)[:80])
            r.log("state before %s, after: %s" % (sm, json.dumps(got)[:700] if got else None))
            check(bool(got), "the engine ran")
        else:
            r.ok("options file already written after the deploy (%s)" % om)

        r.section("3. what it wrote")
        doc = get(DOC)
        cols = doc["columns"]
        rows = [dict(zip(cols, x)) for x in doc["rows"]]
        check(rows and rows[0]["s"] == "SPY", "board starts with the S&P 500 fund (%d symbols)" % len(rows))
        r.log("coverage: %s" % json.dumps({k: v for k, v in (doc.get("coverage") or {}).items() if k != "notes"})[:900])
        r.log("options summary: %s" % json.dumps(doc.get("options")))
        try:
            pk = get("data/risk-reward/picks.json")
            n = sum(len(s.get("picks") or []) for s in pk.get("symbols") or [])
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
        except Exception as e:  # noqa: BLE001
            check(False, "options files not read: %s" % str(e)[:160])

        r.section("4. live pages")
        ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/risk-reward.html?t=%d" % (time.time() * 1000))
                js = fetch(BASE + "/jh-risk-reward.js?t=%d" % (time.time() * 1000))
                go = fetch(BASE + "/jh-chart-bbgo.js?t=%d" % (time.time() * 1000))
                if 'id="rr-opt"' in html and "attachOptions" in js and 'id: "RROP"' in go:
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
                        if x.get("rows"):
                            break
                        page.wait_for_timeout(500)
                    r.log("%s %s: %s" % (label, key, json.dumps(x)[:900]))
                    check(x.get("host") and (x.get("rows") or 0) >= 1, "%s %s: risk versus reward table %s rows, first %s" % (label, key, x.get("rows"), x.get("first")))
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
