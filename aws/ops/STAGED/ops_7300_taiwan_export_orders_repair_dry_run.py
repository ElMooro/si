#!/usr/bin/env python3
"""ops 7300 - read only, re-runnable: the repaired Taiwan export-orders engine (1.1.0) run from the checkout, nothing written.

Khalid, 2026-12-07 02:14 CT: "First work on this: ... Broken feed found: the Taiwan export-orders engine returns
errors on both its feeds".

  A. the engine's own handler in its dry mode, against the real hosts: which door answered each file, the newest
     month, the figures, how far behind, stale or not
  B. the same figures against what its readers expect (the canary grid reads the two histories; APAC flows, the
     bottleneck engine and the causal graph read the year-on-year figures)
  C. a first look at the national statistics database (it answers this runner): is a fresher door there

Nothing is written; no function is run in AWS; no key is read. Four requests by the engine and a few page reads.
"""
from datetime import datetime, timezone
from pathlib import Path
import importlib.util
import json
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7300_taiwan_export_orders_repair_dry_run"
SRC = ROOT / "aws" / "lambdas" / "justhodl-taiwan-moea" / "source" / "lambda_function.py"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
DB = "https://nstatdb.dgbas.gov.tw/dgbasall/webMain.aspx"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ").replace("\r", " ")


def ask(url, timeout=40, limit=1_500_000):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"}), timeout=timeout) as r:
            return r.status, r.headers.get("Content-Type"), r.read(limit)
    except urllib.error.HTTPError as e:
        return "HTTP %s" % e.code, None, b""
    except Exception as e:  # noqa: BLE001
        return "%s: %s" % (type(e).__name__, str(getattr(e, "reason", e))[:100]), None, b""


def main():
    from ops_report import report
    bad = []
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1000])
            if not ok:
                bad.append(text)

        r.heading("ops 7300 - the repaired Taiwan export-orders engine, dry run from the checkout, %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        r.section("A. the engine's handler in dry mode")
        spec = importlib.util.spec_from_file_location("taiwan_moea_lambda", str(SRC))
        L = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(L)
        writes = []
        real_put = L.S3.put_object
        L.S3.put_object = lambda **kw: writes.append(kw.get("Key"))
        try:
            out = L.lambda_handler({"dry_run": True}, None)
        finally:
            L.S3.put_object = real_put
        doc = out.get("document") or {}
        check(not writes and out.get("dry_run") is True, "nothing was written")
        check(doc.get("version") == "1.1.0", "version %s; doors %s; stale %s; errors %s" % (doc.get("version"), json.dumps(doc.get("doors")), doc.get("stale"), doc.get("_errors")))
        eo = doc.get("export_orders") or {}
        sc = doc.get("semiconductor") or {}
        pr, inv = sc.get("production") or {}, sc.get("inventory") or {}
        for name, b in (("export orders", eo), ("semiconductor production", pr), ("semiconductor inventory", inv)):
            r.log("%-26s door %s | latest %s = %s %s | on the year %s%% | three-month average %s%% | z %s | %s months held | %s months behind | stale %s | refused %s" % (
                name, b.get("door"), b.get("latest_period"), b.get("latest_value"), b.get("unit", ""), b.get("yoy_pct"), b.get("yoy_3mma_pct"), b.get("yoy_z_5y"), b.get("n"),
                b.get("months_behind"), b.get("stale"), clean(json.dumps(b.get("doors_refused"), ensure_ascii=False))[:160]))
        check(eo.get("latest_period") and (eo.get("n") or 0) >= 400 and 20000 < (eo.get("latest_value") or 0) < 200000,
              "export orders read: %s months to %s, newest US$%s million" % (eo.get("n"), eo.get("latest_period"), eo.get("latest_value")))
        check(pr.get("latest_period") and (pr.get("n") or 0) >= 400, "electronic-components production read: %s months to %s" % (pr.get("n"), pr.get("latest_period")))
        check(len(eo.get("history") or []) == 60 and len(pr.get("history") or []) == 60, "each carries its sixty-month history for the canary grid")
        r.log("last six export-order months: %s" % [(h["p"], h["v"]) for h in (eo.get("history") or [])[-6:]])
        r.log("last six production months:  %s" % [(h["p"], h["v"]) for h in (pr.get("history") or [])[-6:]])
        r.log("read: export orders '%s' | production '%s'" % (eo.get("read"), pr.get("read")))
        r.log("headline: %s" % clean(doc.get("headline")))
        r.log("document: %s bytes" % format(len(json.dumps(doc, ensure_ascii=False).encode("utf-8")), ","))

        r.section("B. what its readers take")
        r.log("canary grid: feed:taiwan-moea:export_orders.history (%s rows) and semiconductor.production.history (%s rows), read as year on year over 12 months" % (len(eo.get("history") or []), len(pr.get("history") or [])))
        r.log("APAC flows / bottleneck engine: export_orders.yoy_3mma_pct %s, semiconductor.production.yoy_3mma_pct %s, inventory.yoy_pct %s, as of %s" % (eo.get("yoy_3mma_pct"), pr.get("yoy_3mma_pct"), inv.get("yoy_pct"), eo.get("latest_period")))
        r.log("causal graph: semiconductor.production.yoy_pct %s" % pr.get("yoy_pct"))

        r.section("C. the national statistics database: a first look for a fresher door")
        st, ct, body = ask(DB + "?k=engmain")
        txt = body.decode("utf-8", "ignore")
        r.log("%s?k=engmain -> %s | %s | %s bytes" % (DB, st, ct, format(len(body), ",")))
        funs = sorted(set(re.findall(r"funid=([A-Za-z0-9_]+)", txt)))
        r.log("function ids named on the page (%d): %s" % (len(funs), funs[:60]))
        hits = [m for m in re.findall(r"<a[^>]*>(.*?)</a>", txt, re.S) if re.search(r"order|industr|trade|api|sdmx", m, re.I)]
        r.log("link texts that speak of orders, industry, trade or an interface: %s" % clean(json.dumps([re.sub(r"<[^>]+>", "", h).strip()[:60] for h in hits][:30])))
        for q in ("?k=api", "?sys=100&funid=defjsptgl", "?sys=100&funid=dgmaind", "?sdmx/A093102010/1+2.1.M/&startTime=2025-M1&endTime=2026-M12"):
            st, ct, body = ask(DB + q, timeout=30, limit=300_000)
            t = body.decode("utf-8", "ignore")
            title = re.search(r"<title[^>]*>(.*?)</title>", t, re.S | re.I)
            r.log("%s -> %s | %s | %s bytes | %s | %s" % (q[:70], st, ct, format(len(body), ","), clean(title.group(1))[:50] if title else "", clean(re.sub(r"<[^>]+>", " ", t)[:200])))

        r.section("verdict")
        r.kv(failed=len(bad))
        if bad:
            raise SystemExit(1)
        r.ok("the repaired engine reads both files; nothing written")
    return 0


if __name__ == "__main__":
    sys.exit(main())
