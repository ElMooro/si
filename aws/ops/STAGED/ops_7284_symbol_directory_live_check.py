#!/usr/bin/env python3
"""ops 7284 - READ ONLY, re-runnable: the symbol directory live after it got its own entry module.

  1. the function: handler lists_door.lambda_handler, active, updated after the push; its package holds the repo's
     entry module, the engine's own file untouched and the repo's stand-in, byte for byte
  2. its runs since the deploy: none failed to start, the entry module did not complain; what the stand-in said
     (in auto, while Massive answers, it says nothing)
  3. the search it serves, asked through the chart's proxy: six ordinary words, each answered with rows
  4. a real browser on justhodl.ai/chart.html: the Symbol Search dialog is opened with a word, its rows are read,
     one row is clicked and the chart draws it; pictures are taken
  5. its last build: when, how many instruments by market, any list that failed
Nothing is written. No function is invoked by this op (the search requests are the site's own, as any visitor's).
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import importlib.util
import io
import json
import re
import sys
import time
import urllib.parse
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
_spec = importlib.util.spec_from_file_location("ops6846", str(sorted(Path(__file__).resolve().parent.glob("ops_6846_*.py"))[0]))
A = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(A)
NAME = "ops_7284_symbol_directory_live_check"
FN, BUCKET, BASE, PROXY = "justhodl-symdir", "justhodl-dashboard-live", "https://justhodl.ai", A.PROXY
PUSHED = datetime(2026, 12, 7, 2, 33, tzinfo=timezone.utc)
WORDS = ("apple", "nestle", "bitcoin", "eurusd", "spx", "tencent")
BAD = ('"Runtime.ImportModuleError"', '"Runtime.HandlerNotFound"', '"lists-door"', '"Task timed out"', '"Traceback"')
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{40,}\b"), "<long token>"), (re.compile(r"\b\d{12}\b"), "[account]")]
_NAMES = re.compile(r"/(ticker|tickers|options|related-companies|contracts|quotes|trades)/[^/\s?]+")
ROWS = r"""() => Array.from(document.querySelectorAll('#jhus .us-row[data-i]')).slice(0, 14).map(e => ({ id: e.getAttribute('title') || '', text: (e.textContent || '').replace(/\s+/g, ' ').trim().slice(0, 110) }))"""
VIEW = r"""() => { const v = window.jhGetView ? window.jhGetView() : {}; const d = window.lastBars || []; const b = d.length ? d[d.length - 1] : null;
  return { symbol: v.symbol || null, active: window.jhActive || null, bars: d.length, last_time: b ? b.time : null, source: String(window.lastSource || '').slice(0, 60) }; }"""


def clean(text):
    text = _NAMES.sub(r"/\1/<name>", str(text))
    for rx, to in _MASK:
        text = rx.sub(to, text)
    return text.replace("\n", " ")


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, shots = [], {}
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1600])      # noqa: E731

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("ops 7284 - the symbol directory live with its own entry module (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))

        r.section("1. the function")
        cfg = lam.get_function_configuration(FunctionName=FN)
        at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        with urllib.request.urlopen(lam.get_function(FunctionName=FN)["Code"]["Location"], timeout=90) as resp:
            zf = zipfile.ZipFile(io.BytesIO(resp.read()))
        names = set(zf.namelist())
        src = ROOT / "aws/lambdas" / FN / "source"
        same = lambda member, path: member in names and zf.read(member) == path.read_bytes()      # noqa: E731
        door, own, shim = same("lists_door.py", src / "lists_door.py"), same("lambda_function.py", src / "lambda_function.py"), same("massive_standin.py", ROOT / "aws/shared/massive_standin.py")
        check(cfg.get("Handler") == "lists_door.lambda_handler" and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") == "Successful" and at >= PUSHED,
              "handler %s, state %s, last update %s at %s UTC (%s s, %s MB, %s MB of disk)" % (
                  cfg.get("Handler"), cfg.get("State"), cfg.get("LastUpdateStatus"), at.strftime("%m-%d %H:%M"), cfg.get("Timeout"), cfg.get("MemorySize"), (cfg.get("EphemeralStorage") or {}).get("Size")))
        check(door and own and shim, "its package holds the repo's entry module (%s), the engine's own file untouched (%s) and the repo's stand-in (%s), byte for byte; %d files" % (door, own, shim, len(names)))
        check((cfg.get("MemorySize"), cfg.get("Timeout")) == (6144, 900), "memory and time limit are as they were")

        r.section("2. its runs since the deploy")
        group, since = "/aws/lambda/" + FN, int(at.timestamp() * 1000)
        runs = sum(len(p.get("events") or []) for p in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=since, filterPattern='"REPORT RequestId"', PaginationConfig={"MaxItems": 600}))
        bad = []
        for pat in BAD:
            for p in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=since, filterPattern=pat, PaginationConfig={"MaxItems": 20}):
                bad += [(pat.strip('"'), clean(e.get("message", ""))[:200]) for e in p.get("events") or []]
        said = [clean(e["message"].strip())[:200] for e in logs.filter_log_events(logGroupName=group, filterPattern='"massive-standin"', startTime=since, limit=20).get("events", [])]
        say("runs since its deploy: %d; lines that name a failure: %d %s; stand-in lines: %s" % (runs, len(bad), sorted({b[0] for b in bad}), said[:4] or "none (in auto it speaks only when Massive refuses)"))
        for b in bad[:4]:
            say("   %s: %s" % b)
        check(not [b for b in bad if b[0] in ("Runtime.ImportModuleError", "Runtime.HandlerNotFound", "lists-door")], "no run failed to start and the entry module did not complain (%d runs so far)" % runs)

        r.section("3. the search it serves")
        answered = 0
        for w in WORDS:
            t0 = time.time()
            try:
                d = A.get("%s/symsearch?q=%s&limit=12&_=%d" % (PROXY, urllib.parse.quote(w), int(time.time())))
                rows = d.get("results") or d.get("rows") or (d if isinstance(d, list) else [])
                answered += 1 if rows else 0
                say("%-8s %d rows in %.1f s; first: %s" % (w, len(rows), time.time() - t0, [str(x.get("id") or x.get("symbol"))[:22] for x in rows[:6] if isinstance(x, dict)]))
            except Exception as e:  # noqa: BLE001
                say("%-8s failed: %s" % (w, type(e).__name__))
        check(answered == len(WORDS), "every word is answered with rows (%d of %d)" % (answered, len(WORDS)))

        r.section("4. a real browser: the Symbol Search dialog")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, device_scale_factor=1, user_agent="Mozilla/5.0 (X11; Linux x86_64) jh-ops-probe Chrome")
            page = ctx.new_page()
            errors = []
            page.on("pageerror", lambda e: errors.append(str(e)[:160]))
            page.goto("%s/chart.html?nocache=%d" % (BASE, int(time.time())), wait_until="domcontentloaded")
            page.wait_for_function("() => typeof window.jhGoSymbol === 'function' && typeof window.jhOpenSearch === 'function' && (window.lastBars || []).length > 0", timeout=90000)
            page.wait_for_timeout(5000)
            before = page.evaluate(VIEW)
            for word, want in (("nestle", "NSRGY"), ("bitcoin", None)):
                page.evaluate("(w) => window.jhOpenSearch(w)", word)
                page.wait_for_timeout(9000)
                rows = page.evaluate(ROWS)
                say("the dialog for %r lists %d rows: %s" % (word, len(rows), [x["id"] for x in rows[:10]]))
                shots["dialog-" + word] = page.screenshot(type="jpeg", quality=45)
                check(len(rows) >= 3, "the dialog lists rows for %r (%d)" % (word, len(rows)))
                pick = next((x["id"] for x in rows if want and x["id"].upper() == want), None)
                if pick:
                    page.evaluate("(id) => { const e = Array.from(document.querySelectorAll('#jhus .us-row[data-i]')).find(x => String(x.getAttribute('title')).toUpperCase() === id); if (e) e.click(); }", pick)
                    page.wait_for_timeout(9000)
                    v = page.evaluate(VIEW)
                    age = round((time.time() - v["last_time"]) / 86400, 1) if isinstance(v["last_time"], (int, float)) else None
                    say("clicked %s: the chart shows %s, %d candles, newest %s days old, source %r" % (pick, v["symbol"], v["bars"], age, v["source"]))
                    shots["chart-" + pick] = page.screenshot(type="jpeg", quality=45)
                    check(v["symbol"] != before["symbol"] and v["bars"] >= 20 and age is not None and age <= 12, "the row clicked is drawn with a candle of the last days")
                else:
                    page.keyboard.press("Escape")
                    page.wait_for_timeout(800)
            say("page errors: %d %s" % (len(errors), errors[:3]))
            ctx.close()
            browser.close()

        r.section("5. its last build")
        try:
            got = s3.get_object(Bucket=BUCKET, Key="data/symdir/manifest.json")
            man = json.loads(got["Body"].read())
            inst = ((man.get("sources") or {}).get("instruments") or {})
            say("data/symdir/manifest.json written %s UTC (%.1f h ago), version %s: instruments %s; lists that failed: %s" % (
                got["LastModified"].strftime("%m-%d %H:%M"), (now - got["LastModified"]).total_seconds() / 3600, man.get("version"), json.dumps(inst.get("counts")),
                sorted(k for k in (man.get("errors") or {}) if str(k).startswith("polygon")) or "none"))
            if got["LastModified"] >= at:
                c = inst.get("counts") or {}
                check(all(c.get(k, 0) > 0 for k in ("stocks", "otc", "indices", "crypto", "fx")) and not any(str(k).startswith("polygon") for k in (man.get("errors") or {})),
                      "the build made after the deploy read all five lists: %s" % json.dumps({k: c.get(k) for k in ("stocks", "otc", "indices", "crypto", "fx")}))
            else:
                say("that build is from before the deploy; the next own build is 05:40 UTC")
        except Exception as e:  # noqa: BLE001
            say("the manifest could not be read (%s)" % type(e).__name__)
        for k in sorted(shots):
            b64 = base64.b64encode(shots[k]).decode("ascii")
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(shots[k])))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(failed_checks=len(fails), runs=runs, shots=len(shots))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
