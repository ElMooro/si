#!/usr/bin/env python3
"""ops 7155 - DRY RUN of justhodl-actions-index (a listed ticker's dividends and splits as one document each, for the
stand-in's shelf), on the runner, with the engine's own code against the live bucket.

READ-ONLY.  The engine's writer is replaced by one that fails if it is called; no function is invoked; no switch is set.
Massive is asked fourteen small questions (key from SSM, sent as a header) to lay its own answer beside the document.

  1. the engine's dry run: how many documents, rows, seconds, how much memory
  2. a document beside Massive's live answer, row for row
  3. the stand-in (aws/shared/massive_standin.py 1.1.0) answering from the documents, as an engine would be answered
  4. the day the bank is frozen: what FMP's calendar months would add
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import re
import resource
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-actions-index" / "source"))
NAME = "ops_7155_actions_index_dry_run"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
DIVS = ["KO", "AAPL", "MUB", "O", "NVDA", "JEPI", "BRK.B", "TSLA", "SPY", "T"]
SPLITS = ["AAPL", "NVDA", "GOOGL", "TSLA"]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    import ai_build as B
    import lambda_function as L
    import massive_standin as MS
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
    fails = []

    def no_write(*a, **k):
        raise RuntimeError("a dry run wrote")
    L._put = no_write

    with report(NAME) as r:
        def say(text, limit=1800):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        def massive(url):
            time.sleep(0.6)
            req = urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"})
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    return json.loads(resp.read()), None
            except urllib.error.HTTPError as e:
                return None, "HTTP %s" % e.code
            except Exception as e:                           # noqa: BLE001
                return None, type(e).__name__

        now = datetime.now(timezone.utc)
        r.heading("7155 - justhodl-actions-index: dry run on the runner (read-only), %s" % now.isoformat(timespec="minutes"))

        r.section("1. the engine's own dry run")
        t0 = time.time()
        out = L.lambda_handler({"dry_run": True, "show": DIVS + ["NFLX"]}, None)
        took, peak = time.time() - t0, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
        d, s = out["sets"]["dividends"], out["sets"]["splits"]
        say("listed %d (from %s); %.0f s; peak memory %.0f MB" % (out["listed"], out["list"], took, peak))
        for what, a in (("dividends", d), ("splits", s)):
            say("%s: %s" % (what, json.dumps({k: v for k, v in a.items() if k != "shown"})))
        check(out["not_written"] == [] and d["months_read"] >= 296 and s["months_read"] >= 321, "every month file was read and nothing was refused (%d and %d files)" % (d["months_read"], s["months_read"]))
        check(out["listed"] > 12000 and d["tickers"] == out["listed"] and 6000 < d["with_rows"] < 9000 and 2500 < s["with_rows"] < 4000,
              "a document for each of %d listings; %d have dividends, %d have splits" % (out["listed"], d["with_rows"], s["with_rows"]))
        check(d["frozen"] is False and d["rows_from_fmp"] == 0 and s["rows_from_fmp"] == 0, "the bank is fed (%s): FMP adds nothing today" % d.get("bank_last_written"))
        check(took < 240 and peak < 1600, "it fits the function: %.0f s of 600, %.0f MB of 2,048" % (took, peak))

        r.section("2. a document beside Massive's live answer")
        same = 0
        for t in DIVS:
            doc = d["shown"].get(t) or {}
            live, err = massive("https://api.polygon.io/v3/reference/dividends?ticker=%s&limit=1000" % t)
            a = sorted((x.get("id"), x.get("ex_dividend_date"), x.get("cash_amount"), x.get("dividend_type")) for x in doc.get("results") or [])
            b = sorted((x.get("id"), x.get("ex_dividend_date"), x.get("cash_amount"), x.get("dividend_type")) for x in (live or {}).get("results") or [])
            same += 1 if (a == b and not err) else 0
            say("%s: the document %d rows %s .. %s | Massive now %d rows%s | the same rows: %s%s" % (
                t, len(a), min((x[1] for x in a), default=None), max((x[1] for x in a), default=None), len(b), " [%s]" % err if err else "", a == b,
                "" if a == b else "; only Massive %s; only ours %s" % ([x[1:] for x in b if x not in a][-3:], [x[1:] for x in a if x not in b][-3:])))
        check(same >= len(DIVS) - 1, "dividends: %d of %d documents are Massive's live answer, row for row (one may differ by a row declared today)" % (same, len(DIVS)))
        out2 = L.lambda_handler({"dry_run": True, "show": SPLITS}, None)
        same = 0
        for t in SPLITS:
            doc = out2["sets"]["splits"]["shown"].get(t) or {}
            live, err = massive("https://api.polygon.io/v3/reference/splits?ticker=%s&limit=1000" % t)
            a = sorted((x.get("execution_date"), x.get("split_from"), x.get("split_to")) for x in doc.get("results") or [])
            b = sorted((x.get("execution_date"), x.get("split_from"), x.get("split_to")) for x in (live or {}).get("results") or [])
            since = [x for x in b if str(x[0]) >= "1993-06-01"]
            same += 1 if a == since and not err else 0
            say("%s splits: the document %s | Massive now %s%s | the same since June 1993: %s" % (t, a, b, " [%s]" % err if err else "", a == since))
        check(same == len(SPLITS), "splits: %d of %d documents are Massive's live answer since June 1993 (the bank's months begin there)" % (same, len(SPLITS)))

        r.section("3. the stand-in answering from the documents")
        shelf = {}
        for what, shown in (("dividends", d["shown"]), ("splits", out2["sets"]["splits"]["shown"])):
            for t, doc in shown.items():
                shelf["%s%s/%s.json.gz" % (L.SHELF, what, t)] = gzip.compress(B.encode(doc))
        real = MS._s3()

        class Shelf:
            def get_object(self, Bucket, Key):
                if Key in shelf:
                    import io
                    return {"Body": io.BytesIO(shelf[Key]), "LastModified": now}
                return real.get_object(Bucket=Bucket, Key=Key)
        MS._s3 = lambda: Shelf()
        try:
            for url, label in (("https://api.polygon.io/v3/reference/dividends?ticker=KO&limit=1000&apiKey=REHEARSAL", "corporate-actions' question"),
                               ("https://api.polygon.io/v3/reference/dividends?ticker=KO&ex_dividend_date.gte=%s&limit=20&order=desc&sort=ex_dividend_date&apiKey=REHEARSAL" % (now - timedelta(days=370)).date().isoformat(), "asset-compass' question"),
                               ("https://api.polygon.io/v3/reference/dividends?ticker=MUB&ex_dividend_date.gte=%s&limit=50&order=desc&apiKey=REHEARSAL" % (now - timedelta(days=370)).date().isoformat(), "gap-metrics' question"),
                               ("https://api.polygon.io/v3/reference/dividends?ticker=NFLX&limit=1000&apiKey=REHEARSAL", "a company that pays nothing"),
                               ("https://api.polygon.io/v3/reference/splits?ticker=NVDA&limit=1000&apiKey=REHEARSAL", "corporate-actions' splits question")):
                raw = MS.stand_in(url, now)
                ours = json.loads(raw) if raw else None
                live, err = massive(url.replace("&apiKey=REHEARSAL", ""))
                field = "execution_date" if "/splits" in url else "ex_dividend_date"
                a = [(x.get(field), x.get("cash_amount", x.get("split_to"))) for x in (ours or {}).get("results") or []]
                b = [(x.get(field), x.get("cash_amount", x.get("split_to"))) for x in (live or {}).get("results") or []]
                check(ours is not None and ours.get("status") == "OK" and sorted(map(str, a)) == sorted(map(str, b)), "%s: the stand-in gives %d rows%s; Massive now %d%s; the same rows: %s, in the same order: %s; %s" % (
                    label, len(a), " (%s .. %s)" % (min(x[0] for x in a), max(x[0] for x in a)) if a else "", len(b), " [%s]" % err if err else "",
                    sorted(map(str, a)) == sorted(map(str, b)), a == b, (ours or {}).get("stand_in")))
        finally:
            MS._s3 = lambda: real

        r.section("4. the day the bank is frozen (ten days from now, nothing written)")
        wanted, _ = L._listed()
        for what in ("dividends", "splits"):
            docs, account = L.build(what, wanted, (now + timedelta(days=10)).date())
            added = [(t, x.get(B.DATE[what]), x.get("cash_amount", "%s for %s" % (x.get("split_to"), x.get("split_from")))) for t, doc in docs.items() for x in doc["results"] if x.get("stand_in_source")]
            say("%s: frozen %s; FMP would add %d rows to %d tickers, dated %s .. %s; e.g. %s" % (
                what, account["frozen"], account["rows_from_fmp"], len({a[0] for a in added}), min((a[1] for a in added), default=None), max((a[1] for a in added), default=None), sorted(added)[:10]))
            check(account["frozen"] is True and 0 <= account["rows_from_fmp"] < 400 and all(str(a[1]) > str(account["bank_last_written"])[:10] for a in added),
                  "%s: only rows dated after the bank's last day (%s), and few of them while Massive is still feeding it" % (what, str(account["bank_last_written"])[:10]))
        if fails:
            r.fail("DRY RUN NOT CLEAN: %d finding(s)" % len(fails))
            raise SystemExit(1)
        r.ok("DRY RUN CLEAN")


if __name__ == "__main__":
    main()
