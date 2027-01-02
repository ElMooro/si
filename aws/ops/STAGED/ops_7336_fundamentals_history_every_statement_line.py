#!/usr/bin/env python3
"""ops 7336 - APPLY ONCE: the fundamentals history bank is rebuilt with every line the statements name (1.1.0).

Khalid, 2026-12-07 12:56 CT: "Everything should read the new bank. We are moving away from all paid sources so we
should rely on our bank and data.html to feed all engines. Make sure you add the bank to data.html"

Version 1.1.0 of justhodl-fundamentals-history reads 94 lines (201 tags) where 1.0.0 read 41: the expense splits,
the parts of the cash flow statement, the parts of the balance sheet - what engines take from the paid source's
three statements.  A new version re-reads every company's document, so the bank is rebuilt here, by hand
(disclosed to the owner), rather than left half old until tomorrow's 08:10 UTC run.

  A. what is deployed: the repository's code, byte for byte, at version 1.1.0
  B. the rebuild: the engine is run until no document waits (at most three runs, each up to its fifteen minutes).
     It asks no provider: it reads the SEC company-facts documents the warehouse already keeps.
  C. what is kept: the heartbeat (when it ran, the companies held in full), the index with its count of series,
     a few companies held against their own filings, and that no registration or filing number is in any of it

NEVER re-run as a check (every run of this op runs the engine).  ops 7337 (every paid column beside the bank) and
ops 7334 (own runs and the page) are the re-runnable ones.  No key is read; a signed code address is used and never
logged.
"""
from pathlib import Path
import gzip
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7336_fundamentals_history_every_statement_line"
BUCKET = "justhodl-dashboard-live"
FN, OUT = "justhodl-fundamentals-history", "data/fundamentals-history.json"
FOLDER = "data/warm/fundamentals-history/"
FILES = ("lambda_function.py", "fh_build.py")
WANT = "1.1.0"
MAX_RUNS = 3
HELD = (("AAPL", "revenue", 2022, 394328000000), ("MSFT", "revenue", 2024, 245122000000), ("NVDA", "revenue", 2024, 60922000000), ("COST", "revenue", 2023, 242290000000),
        ("JPM", "net_income", 2023, 49552000000), ("WMT", "revenue", 2024, 648125000000))
NEW_LINES = ("investing_cash_flow", "financing_cash_flow", "deferred_tax", "change_receivables", "debt_repaid", "cash_at_end", "noncurrent_assets", "other_current_liabilities",
             "accrued_liabilities", "deferred_revenue", "paid_in_capital", "liabilities_and_equity", "general_admin", "operating_expenses", "taxes_paid", "interest_paid")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    text = re.sub(r"\b\d{10}-\d{2}-\d{6}\b", "<accession>", text)
    text = re.sub(r"\bCIK\d{6,10}\b", "CIK<n>", text)
    text = re.sub(r"\b\d{12}\b", "<account>", text)
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def numbered(text):
    return bool(re.search(r"\b\d{10}-\d{2}-\d{6}\b", text) or re.search(r"\bCIK\d{4,10}\b", text) or "\"cik\"" in text or "accn" in text or re.search(r"\b0{3,}\d{4,7}\b", text))


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=930, connect_timeout=20, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1400])
            if not ok:
                fails.append(text)
            return ok

        def unpacked(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw), raw

        r.heading("ops 7336 - fundamentals history 1.1.0: every statement line, rebuilt (apply once)")
        r.section("A. what is deployed")
        try:
            info = lam.get_function(FunctionName=FN)
            with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
                z = zipfile.ZipFile(io.BytesIO(resp.read()))
            held = set(z.namelist())
            same = all(n in held and z.read(n) == (ROOT / "aws/lambdas" / FN / "source" / n).read_bytes() for n in FILES)
            version = re.search(r'^VERSION = "([0-9.]+)"', z.read("fh_build.py").decode("utf-8"), re.M)
            cfg = info["Configuration"]
            r.log("%s: code of %s; state %s; %s MB, %s s" % (FN, str(cfg.get("LastModified"))[:19], cfg.get("State"), cfg.get("MemorySize"), cfg.get("Timeout")))
            check(same and version and version.group(1) == WANT, "the deployed code is the repository's, byte for byte, at version %s" % (version.group(1) if version else None))
        except Exception as e:  # noqa: BLE001
            check(False, "%s could not be read: %s" % (FN, type(e).__name__))
        try:
            before, _ = unpacked(OUT)
            r.log("before: version %s, %s companies, made %s" % (before.get("version"), (before.get("counts") or {}).get("companies"), before.get("generated_at")))
        except Exception as e:  # noqa: BLE001
            before = {}
            r.warn("the index could not be read before the rebuild: %s" % type(e).__name__)
        if fails:
            r.fail("nothing was changed and the engine was not run")
            raise SystemExit(1)

        r.section("B. the rebuild")
        runs, last = 0, {}
        while runs < MAX_RUNS:
            runs += 1
            t0 = time.time()
            try:
                resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
                last = json.loads(resp["Payload"].read() or b"{}")
            except Exception as e:  # noqa: BLE001
                check(False, "run %d did not answer: %s" % (runs, type(e).__name__))
                break
            run, counts = last.get("run") or {}, last.get("counts") or {}
            r.log("run %d: %.0f s; function error %s; read %s of %s to read (%s with a history, %s without, %s unreadable); left for the next run %s; companies held %s; "
                  "still built by the older version %s; refused %s" % (
                      runs, time.time() - t0, resp.get("FunctionError"), run.get("read"), run.get("changed_since_last_read"), run.get("with_a_history"), run.get("without"),
                      run.get("unreadable"), run.get("left_for_the_next_run"), counts.get("companies"), counts.get("still_built_by_an_older_version"), last.get("refused")))
            if resp.get("FunctionError") or last.get("refused"):
                check(False, "run %d failed or refused to write: %s" % (runs, clean(json.dumps(last))[:600]))
                break
            if not run.get("left_for_the_next_run"):
                break
        left = (last.get("run") or {}).get("left_for_the_next_run")
        if left:
            r.warn("%s documents still wait after %d runs: the engine's own 08:10 UTC run takes them" % (left, runs))
        r.log("the engine was run %d times by hand" % runs)

        r.section("C. what is kept")
        try:
            index, raw_index = unpacked(OUT)
            beat, _ = unpacked(FOLDER + "_heartbeat.json")
            c = index.get("counts") or {}
            check(index.get("version") == WANT and index.get("ok") and c.get("companies", 0) >= 0.95 * ((before.get("counts") or {}).get("companies") or 4000),
                  "the index: version %s, %s companies (%s before), %s fiscal years, %s quarters, %s lines read; %.0f KB" % (
                      index.get("version"), format(c.get("companies", 0), ","), format((before.get("counts") or {}).get("companies") or 0, ","), format(c.get("fiscal_years", 0), ","),
                      format(c.get("quarters", 0), ","), len(index.get("lines") or []), len(raw_index) / 1e3))
            check(index.get("companies") == c.get("companies") and (index.get("series_count") or 0) > 20 * c.get("companies", 0),
                  "the catalog's count: %s series (one line of one company) over %s companies" % (format(index.get("series_count") or 0, ","), format(index.get("companies") or 0, ",")))
            r.log("   still built by the older version: %s; waiting for the next run: %s" % (c.get("still_built_by_an_older_version"), c.get("waiting_for_the_next_run")))
            listed = beat.get("tickers") or []
            check(beat.get("version") == WANT and beat.get("generated_at") == index.get("generated_at") and len(listed) >= 0.9 * c.get("companies", 0),
                  "the heartbeat: made %s, version %s, %s companies held in full (a reader asks only for these)" % (beat.get("generated_at"), beat.get("version"), format(len(listed), ",")))
            texts, ok_values, seen = [json.dumps(index), json.dumps(beat)], 0, {}
            for t, line, fy, want in HELD:
                try:
                    if t not in seen:
                        seen[t], _ = unpacked(FOLDER + "t/%s.json.gz" % t)
                        texts.append(json.dumps(seen[t]))
                    doc = seen[t]
                    i = next(n for n, y in enumerate(doc["years"]) if y["fy"] == fy)
                    got = doc["items"][line]["y"][i]
                    if got and got[0] == want:
                        ok_values += 1
                    else:
                        r.log("   %s %s fiscal %s: %s, the filing says %s" % (t, line, fy, got, want))
                except Exception as e:  # noqa: BLE001
                    r.log("   %s %s fiscal %s: not read (%s)" % (t, line, fy, type(e).__name__))
            check(ok_values == len(HELD), "%d of %d figures held against the companies' own reports are the figure first filed" % (ok_values, len(HELD)))
            for t in ("AAPL", "JPM", "COST"):
                doc = seen.get(t) or {}
                if doc:
                    have = [k for k in NEW_LINES if k in (doc.get("items") or {})]
                    r.log("   %s: version %s, %d lines kept (%d of the %d new lines looked for: %s ...), %.0f KB packed" % (
                        t, doc.get("version"), len(doc.get("items") or {}), len(have), len(NEW_LINES), ", ".join(have[:6]),
                        len(gzip.compress(json.dumps(doc, separators=(",", ":")).encode())) / 1e3))
            apple = seen.get("AAPL") or {}
            check(apple.get("version") == WANT and len(apple.get("items") or {}) >= 60, "Apple's document is the new version's and carries %d lines" % len(apple.get("items") or {}))
            check(not any(numbered(t) for t in texts), "no registration number and no filing number in the index, the heartbeat or the companies read")
            check("workers.dev" not in texts[0] and "\x40" not in texts[0], "the index names no address of ours and no e-mail")
        except Exception as e:  # noqa: BLE001
            check(False, "what is kept could not be read: %s" % type(e).__name__)

        r.section("Verdict")
        r.kv(status="GREEN" if not fails else "RED", failures=len(fails), hand_runs=runs)
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
