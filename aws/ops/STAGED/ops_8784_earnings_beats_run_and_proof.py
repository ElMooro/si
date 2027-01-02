#!/usr/bin/env python3
"""ops 8784 - first run of justhodl-earnings-season 1.1.0 (beats, misses and runs in a row, data/earnings-beats.json),
a check of the newest reports against Financial Modeling Prep itself, and live proof of the page section
(jh-earnings-beats.js) on earnings.html and earnings-season.html at desktop and phone width (Khalid, 2026-12-16: "flag
the companies that beat their earnings estimate and the ones who missed ... a heatmap for them also the companies that
have been beating and the ones who have been underdelivering their estimate in a row").  Writes only what the engine
writes.  Screenshots in the report (SHOT blocks)."""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import json
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_8784_earnings_beats_run_and_proof"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-earnings-season"
DOC = "data/earnings-beats.json"
PUSHED = datetime(2026, 12, 16, 19, 52, 0, tzinfo=timezone.utc)
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()

LOOK = """() => { const h = document.getElementById('ebt'); const E = window.jhEarningsBeats; if (!h || !E) return {};
  const heat = h.querySelectorAll('.eb-heat')[0];
  const flagRows = [...h.querySelectorAll('table')[0].querySelectorAll('tbody tr[data-t]')];
  const tables = h.querySelectorAll('table');
  const boardRows = tables[1] ? [...tables[1].querySelectorAll('tbody tr[data-t]')] : [];
  return { ready: 1, companies: E.data.companies.length, top: E.data.companies[0].t,
    heatFirst: heat ? (heat.querySelector('.hl a') || {}).textContent : null,
    heatCells: heat ? heat.querySelectorAll('.c').length : 0,
    flags: flagRows.length, firstFlags: flagRows.slice(0, 6).map(x => x.getAttribute('data-t')),
    board: boardRows.slice(0, 6).map(x => x.getAttribute('data-t')), boardRows: boardRows.length,
    svg: !!h.querySelector('#eb-hc svg'), read: (h.querySelector('.eb-read') || {}).textContent,
    tiles: [...h.querySelectorAll('.eb-tile')].map(x => x.textContent.slice(0, 90)),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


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


def verdict(a, e):
    if a is None or e is None:
        return None
    if round(a, 2) == round(e, 2):
        return 0
    return 1 if a > e else -1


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
        r.section("1. deploy")
        ready = False
        while time.time() - T0 < 25 * 60:
            try:
                cfg = lam.get_function(FunctionName=FN)["Configuration"]
                at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    r.log("deployed %s, %s MB, %s s" % (cfg["LastModified"], cfg.get("MemorySize"), cfg.get("Timeout")))
                    ready = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(30)
        if not check(ready, "engine 1.1.0 is deployed"):
            sys.exit(1)

        r.section("2. run")
        t1 = time.time()
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        doc = None
        while time.time() - t1 < 16 * 60:
            try:
                if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                    doc = json.loads(s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read())
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(15)
        try:
            logs = boto3.client("logs", region_name="us-east-1")
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
            for e in ev[-25:]:
                msg = e["message"].strip()
                if msg and not msg.startswith(("START", "END", "INIT_START")):
                    r.log("LOG " + re.sub(r"apikey=[^&\s\"']+", "apikey=***", msg)[:400])
        except Exception as e:  # noqa: BLE001
            r.warn("logs: %s" % str(e)[:100])
        if not check(doc is not None, "the engine wrote %s" % DOC):
            sys.exit(1)
        C = doc.get("companies") or []
        by = {c["t"]: c for c in C}
        r.log("version %s as_of %s current %s cols %s..%s" % (doc.get("v"), doc.get("as_of"), doc.get("current"),
                                                             (doc.get("cols") or ["?"])[0], (doc.get("cols") or ["?"])[-1]))
        r.log("summary %s" % json.dumps(doc.get("summary")))
        r.log("flags %s" % json.dumps(doc.get("flags")))
        for b, ts in (doc.get("boards") or {}).items():
            r.log("BOARD %s (%d): %s" % (b, len(ts), " ".join("%s:%s" % (t, by[t].get({"beating": "eb", "missing": "em", "both": "bb", "rev_missing": "rm", "broke": "broke", "turned": "turned"}[b])) for t in ts[:25])))
        for s in (doc.get("seasons") or [])[:3] + (doc.get("seasons") or [])[-9:]:
            r.log("SEASON %s n=%s beat=%s miss=%s rbeat=%s run4=%s miss2=%s beat_yoy=%s run4_yoy=%s" % (
                s["k"], s["n"], s["beat"], s["miss"], s["rbeat"], s["run4"], s["miss2"], s.get("beat_yoy"), s.get("run4_yoy")))
        for y in (doc.get("years") or [])[:2] + (doc.get("years") or [])[-6:]:
            r.log("YEAR %s" % json.dumps(y))
        for c in C[:12]:
            r.log("CO %s rank=%s n=%s last=%s eb=%s em=%s rb=%s rm=%s lb=%s b4=%s/%s rate12=%s since=%s" % (
                c["t"], c["rank"], c["n"], json.dumps(c.get("last"))[:220], c.get("eb"), c.get("em"), c.get("rb"), c.get("rm"),
                c.get("lb"), c.get("b4"), c.get("b4_prev"), c.get("rate12"), c.get("since")))
        check(doc.get("v") == "1.1.0", "version %s" % doc.get("v"))
        check(len(C) >= 495 and sum(1 for c in C if c.get("n")) >= 480, "companies %d, with history %d" % (len(C), sum(1 for c in C if c.get("n"))))
        check(all((C[i].get("mc") or 0) >= (C[i + 1].get("mc") or 0) for i in range(len(C) - 1)), "largest companies first (%s)" % [c["t"] for c in C[:5]])
        check((doc.get("seasons") or [{}])[0].get("k") == "1996Q1", "seasons start 1996Q1")
        early = [s for s in doc.get("seasons") or [] if s["k"] < "2000"]
        check(sum(1 for s in early if s["n"] >= 100) >= 8, "1996-1999 seasons with 100+ reports: %d of %d (%s)" % (
            sum(1 for s in early if s["n"] >= 100), len(early), [s["n"] for s in early]))
        check(len(doc["boards"].get("beating") or []) >= 20 and len(doc["boards"].get("missing") or []) >= 3,
              "boards: %d beating 4+ in a row, %d missing 2+ in a row" % (len(doc["boards"]["beating"]), len(doc["boards"]["missing"])))
        f = doc.get("flags") or {}
        check((f.get("n") or 0) >= 300 and f.get("beat", 0) + f.get("miss", 0) + f.get("inline", 0) <= f["n"],
              "newest reports in the last 100 days: %s" % f)

        r.section("3. the newest reports against Financial Modeling Prep itself")
        key = None
        try:
            key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
        except Exception as e:  # noqa: BLE001
            r.warn("FMP key not read (%s); source check skipped" % type(e).__name__)
        pick = [c["t"] for c in C[:4]] + (doc["boards"]["beating"] or [])[:3] + (doc["boards"]["missing"] or [])[:3]
        agree = 0
        for t in dict.fromkeys(pick):
            if not key:
                break
            c = by[t]
            try:
                url = "https://financialmodelingprep.com/stable/earnings?" + urllib.parse.urlencode({"symbol": t.replace(".", "-"), "apikey": key})
                rows = json.loads(fetch(url))
            except Exception as e:  # noqa: BLE001
                r.warn("%s: FMP not read (%s)" % (t, type(e).__name__))
                continue
            rep = sorted([x for x in rows if x.get("epsActual") is not None and (x.get("date") or "") <= doc["as_of"]],
                         key=lambda x: x["date"])
            run = 0
            want_beat = (c.get("eb") or 0) > 0
            for x in reversed(rep):
                v = verdict(x.get("epsActual"), x.get("epsEstimated"))
                if v == (1 if want_beat else -1):
                    run += 1
                else:
                    break
            L = rep[-1] if rep else {}
            v = verdict(L.get("epsActual"), L.get("epsEstimated"))
            mine = c.get("eb") if want_beat else c.get("em")
            same = L.get("date") == (c.get("last") or {}).get("date") and v == (c.get("last") or {}).get("ev") and run == mine
            agree += same
            check(same, "%s: FMP newest %s EPS %s vs est %s (verdict %s), run %s; page says %s verdict %s run %s" % (
                t, L.get("date"), L.get("epsActual"), L.get("epsEstimated"), v, run, (c.get("last") or {}).get("date"),
                (c.get("last") or {}).get("ev"), mine))
        r.kv(source_checks_agree=agree)

        r.section("4. the pages, desktop and phone")
        ok = False
        for _ in range(45):
            try:
                a = fetch(BASE + "/earnings.html?t=%d" % (time.time() * 1000))
                b = fetch(BASE + "/earnings-season.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-earnings-beats\.js[^"]*)"', a)
                js = fetch(BASE + (m.group(1) if m else "/jh-earnings-beats.js") + ("&" if m and "?" in m.group(1) else "?")
                           + "t=%d" % (time.time() * 1000))
                if 'id="ebt"' in a and 'id="ebt"' in b and "jhEarningsBeats" in js:
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(ok, "earnings.html and earnings-season.html carry the beats section"):
            sys.exit(1)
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

            def until(page, tries=90, step=500):
                x = look(page)
                for _ in range(tries):
                    if x.get("ready"):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page)
                return x

            def snap(page, name, sel, q):
                page.evaluate("(s) => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); }", sel)
                page.wait_for_timeout(700)
                shots[name] = page.screenshot(type="jpeg", quality=q)

            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                for pg in ("earnings.html", "earnings-season.html"):
                    ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                    page = ctx.new_page()
                    errs = []
                    page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                    page.goto("%s/%s?nocache=%d" % (BASE, pg, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                    x = until(page)
                    r.log("%s %s: %s" % (label, pg, json.dumps(x)[:1500]))
                    tag = "%s-%s" % (label, pg.replace(".html", ""))
                    check(x.get("ready") and x.get("companies", 0) >= 495, "%s %s: section drawn (%s companies)" % (label, pg, x.get("companies")))
                    check(x.get("heatFirst") == x.get("top") and (x.get("heatCells") or 0) >= 1500,
                          "%s %s: heat map first row %s = largest %s, %s cells" % (label, pg, x.get("heatFirst"), x.get("top"), x.get("heatCells")))
                    check((x.get("flags") or 0) >= 30 and (x.get("boardRows") or 0) >= 20 and x.get("svg"),
                          "%s %s: %s flag rows, %s board rows, history chart %s" % (label, pg, x.get("flags"), x.get("boardRows"), x.get("svg")))
                    check((x.get("wide") or 0) <= 0, "%s %s: nothing off the side (%s px)" % (label, pg, x.get("wide")))
                    q = 55 if label == "desktop" else 50
                    if pg == "earnings-season.html" or label == "phone":
                        snap(page, tag + "-1-tiles-flags", "#ebt", q)
                        snap(page, tag + "-2-heat", "#eb-s-heat", q)
                        snap(page, tag + "-3-runs", "#eb-s-runs", q)
                        page.evaluate("() => { const b = document.querySelector('#ebt button[data-k=\"board\"][data-v=\"missing\"]'); if (b) b.click(); }")
                        page.wait_for_timeout(400)
                        y = look(page)
                        r.log("%s %s missing board: %s" % (label, pg, y.get("board")))
                        check(y.get("board") and y.get("board")[0] in doc["boards"]["missing"], "%s %s: missing board draws" % (label, pg))
                        snap(page, tag + "-4-missing", "#eb-s-runs", q)
                        if label == "desktop":
                            snap(page, tag + "-5-history", "#eb-s-hist", q)
                    check(not errs, "%s %s: no script error%s" % (label, pg, (": " + "; ".join(errs[:3])) if errs else ""))
                    ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
