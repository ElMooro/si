#!/usr/bin/env python3
"""ops 7333 - APPLY ONCE: the fundamentals history engine is deployed and fills its bank for the first time.

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 5. fifteen years of fundamentals as filed.
Khalid, 2026-12-07 11:04 CT: "Continue with the fundamentals build".

  A. what is deployed: justhodl-fundamentals-history's code is the repository's, byte for byte; its daily schedule
  B. the bucket's engine list is brought level with the repository's (previous copy backed up)
  C. the first fill, by hand (disclosed to the owner): the engine is run until no document waits - at most three
     runs, each up to its fifteen minutes - and once more, briefly, for the score beside the paid source if the fill
     left it out.  It asks no provider: it reads the SEC company-facts documents the warehouse already keeps.
  D. what is kept: the index, the table of years, the state, a handful of companies held against their filings;
     that no registration number and no filing number is in any of it; what a visitor gets

NEVER re-run as a check (every run of this op runs the engine): ops 7332 (the dry run) and ops 7334 (own runs and
the page in a browser) are the re-runnable ones. No key is read; a signed code address is used and never logged.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import io
import json
import re
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7333_fundamentals_history_first_light"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
FN, OUT = "justhodl-fundamentals-history", "data/fundamentals-history.json"
FOLDER = "data/warm/fundamentals-history/"
ENGINES = "data/engine-manifest.json"
FILES = ("lambda_function.py", "fh_build.py")
SCHEDULE, CRON = "justhodl-fundamentals-history-daily", "cron(10 8 * * ? *)"
MAX_RUNS = 3
HELD = (("AAPL", "revenue", 2022, 394328000000), ("AAPL", "revenue", 2018, 265595000000), ("MSFT", "revenue", 2024, 245122000000), ("NVDA", "revenue", 2024, 60922000000),
        ("COST", "revenue", 2023, 242290000000), ("JPM", "net_income", 2023, 49552000000), ("TGT", "revenue", 2022, 109120000000), ("AMZN", "revenue", 2022, 513983000000),
        ("KO", "revenue", 2023, 45754000000), ("WMT", "revenue", 2024, 648125000000))


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    text = re.sub(r"\b\d{10}-\d{2}-\d{6}\b", "<accession>", text)
    text = re.sub(r"\bCIK\d{6,10}\b", "CIK<n>", text)
    text = re.sub(r"\b\d{12}\b", "<account>", text)
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def stranger(key):
    """What someone with no credentials gets for a key of the bucket: the HTTP status."""
    try:
        with urllib.request.urlopen(urllib.request.Request("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def numbered(text):
    """Does a text hold a filing number, a registration number written out, or the names they go by?"""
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

        def count_under(prefix):
            n, size, token = 0, 0, None
            while True:
                kw = {"Bucket": BUCKET, "Prefix": prefix, "MaxKeys": 1000}
                if token:
                    kw["ContinuationToken"] = token
                page = s3.list_objects_v2(**kw)
                for o in page.get("Contents", []):
                    n, size = n + 1, size + o["Size"]
                token = page.get("NextContinuationToken")
                if not token:
                    return n, size

        r.heading("ops 7333 - fundamentals history: deployed, and its first fill (apply once)")
        r.section("A. what is deployed")
        try:
            info = lam.get_function(FunctionName=FN)
            with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
                z = zipfile.ZipFile(io.BytesIO(resp.read()))
            held = set(z.namelist())
            same = all(n in held and z.read(n) == (ROOT / "aws/lambdas" / FN / "source" / n).read_bytes() for n in FILES)
            cfg = info["Configuration"]
            r.log("%s: code of %s; state %s; %s MB, %s s; handler %s" % (FN, str(cfg.get("LastModified"))[:19], cfg.get("State"), cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("Handler")))
            check(same and cfg.get("Timeout") == 900 and cfg.get("MemorySize") == 3008, "the deployed code is the repository's, byte for byte (%s)" % ", ".join(FILES))
        except Exception as e:  # noqa: BLE001
            check(False, "%s could not be read: %s" % (FN, type(e).__name__))
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHEDULE)
            check(sch.get("State") == "ENABLED" and sch.get("ScheduleExpression") == CRON and sch.get("Target", {}).get("Arn", "").endswith(":function:" + FN),
                  "its schedule %s: %s %s, %s (once a day)" % (SCHEDULE, sch.get("ScheduleExpression"), sch.get("ScheduleExpressionTimezone"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            r.warn("the schedule %s could not be read from here (%s): ops 7334 reads the engine's own run instead" % (SCHEDULE, type(e).__name__))
        if fails:
            r.fail("nothing was changed and the engine was not run")
            raise SystemExit(1)

        r.section("B. the bucket's engine list")
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        try:
            body = (ROOT / "engine-manifest.json").read_bytes()
            mine = json.loads(body)["engines"]
            old_raw = s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read()
            old = json.loads(old_raw)["engines"]

            def names_of(e):
                return set(e if isinstance(e, dict) else [x.get("engine") for x in e])
            gained, lost = sorted(names_of(mine) - names_of(old)), sorted(names_of(old) - names_of(mine))
            if old_raw == body:
                r.log("the bucket's engine list is already the repository's (%d engines)" % len(mine))
            elif lost or gained != [FN]:
                r.warn("the two lists differ by more than this engine (gained %s, no longer named %s): left as it is" % (gained[:6], lost[:6]))
            else:
                s3.put_object(Bucket=PRIVATE, Key="backups/engine-manifest/%s/engine-manifest.before.json" % stamp, Body=old_raw, ContentType="application/json")
                s3.put_object(Bucket=BUCKET, Key=ENGINES, Body=body, ContentType="application/json", CacheControl="max-age=900")
                check(s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read() == body, "the bucket's engine list is the repository's: %d engines, this one added (previous copy backed up privately under %s)" % (len(mine), stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("the bucket's engine list was not refreshed: %s" % type(e).__name__)

        r.section("C. the first fill")
        n0, size0 = count_under(FOLDER)
        r.log("before: %d objects under the engine's folder; a stranger gets %s for the index" % (n0, stranger(OUT)))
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
            took = time.time() - t0
            run, counts = last.get("run") or {}, last.get("counts") or {}
            r.log("run %d: %.0f s; function error %s; read %s of %s changed (%s with a history, %s without, %s unreadable); left for the next run %s; companies held %s; refused %s" % (
                runs, took, resp.get("FunctionError"), run.get("read"), run.get("changed_since_last_read"), run.get("with_a_history"), run.get("without"), run.get("unreadable"),
                run.get("left_for_the_next_run"), counts.get("companies"), last.get("refused")))
            if resp.get("FunctionError") or last.get("refused"):
                check(False, "run %d failed or refused to write: %s" % (runs, clean(json.dumps(last))[:600]))
                break
            if not run.get("left_for_the_next_run"):
                break
        left = (last.get("run") or {}).get("left_for_the_next_run")
        if left:
            r.warn("%s documents still wait after %d runs: the engine's own 08:10 UTC run takes them" % (left, runs))
        index = None
        try:
            index, raw_index = unpacked(OUT)
        except Exception as e:  # noqa: BLE001
            check(False, "the index could not be read after the fill: %s" % type(e).__name__)
        if index is not None and not index.get("beside_the_paid_source") and not left and not fails:
            runs += 1
            t0 = time.time()
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"beside": True}).encode())
            again = json.loads(resp["Payload"].read() or b"{}")
            r.log("run %d (only the score beside the paid source; nothing new to read): %.0f s; function error %s; read %s" % (runs, time.time() - t0, resp.get("FunctionError"), (again.get("run") or {}).get("read")))
            index, raw_index = unpacked(OUT)
        r.log("the engine was run %d times by hand" % runs)

        r.section("D. what is kept")
        if index is not None:
            c, d = index.get("counts") or {}, index.get("depth") or {}
            check(index.get("schema") == "fundamentals-history-index.v1" and index.get("ok") and c.get("companies", 0) >= 3000 and len(index.get("rows") or []) == c.get("companies"),
                  "the index: %s companies, %s fiscal years, %s quarters; %s filers without a history; %s figures changed after filing; %s companies with a split; %.0f KB" % (
                      format(c.get("companies", 0), ","), format(c.get("fiscal_years", 0), ","), format(c.get("quarters", 0), ","), format(c.get("without_a_history", 0), ","),
                      format(c.get("restated_cells", 0), ","), format(c.get("companies_with_a_split", 0), ","), len(raw_index) / 1e3))
            r.log("   by years held %s; middle %s years, deepest %s" % (d.get("companies_by_years_held"), d.get("middle_years"), d.get("deepest_years")))
            r.log("   without a history, by reason: %s" % index.get("without_a_history"))
            score = index.get("beside_the_paid_source") or {}
            if score.get("lines"):
                r.log("   beside the paid source (%s; %s companies, %s company-years):" % (score.get("years_of_the_paid_source"), score.get("companies"), score.get("company_years")))
                for k, v in score["lines"].items():
                    r.log("      %-22s %s of %s within 1%%, %s within 5%%, %s within 10%%; middle %s%%; %s only as first filed" % (k, v["within_1"], v["n"], v["within_5"], v["within_10"], v["median"], v.get("as_first_filed")))
            else:
                r.warn("no score beside the paid source yet")
            n1, size1 = count_under(FOLDER)
            nt, size_t = count_under(FOLDER + "t/")
            check(nt >= c.get("companies", 0) * 0.99, "kept under the engine's folder: %d objects, %.1f MB (%d companies' histories, %.1f MB)" % (n1, size1 / 1e6, nt, size_t / 1e6))
            panel, raw_panel = unpacked(FOLDER + "panel.json.gz")
            check(len(panel.get("tickers") or {}) == c.get("companies"), "the table of years: %d companies x %d lines, %.1f MB packed" % (len(panel.get("tickers") or {}), len(panel.get("lines") or []), len(raw_panel) / 1e6))
            state, raw_state = unpacked(FOLDER + "_state.json.gz")
            r.log("   state: version %s; %d documents remembered by ticker; %.1f MB packed" % (state.get("version"), len(state.get("seen") or {}), len(raw_state) / 1e6))
            ok_values, texts = 0, [json.dumps(index), json.dumps(state), json.dumps({t: panel["tickers"].get(t) for t in ("AAPL", "MSFT", "JPM")})]
            seen_docs = {}
            for t, line, fy, want in HELD:
                try:
                    if t not in seen_docs:
                        seen_docs[t], _ = unpacked(FOLDER + "t/%s.json.gz" % t)
                        texts.append(json.dumps(seen_docs[t]))
                    doc = seen_docs[t]
                    i = next(n for n, y in enumerate(doc["years"]) if y["fy"] == fy)
                    got = doc["items"][line]["y"][i]
                    if got and got[0] == want:
                        ok_values += 1
                    else:
                        r.log("   %s %s fiscal %s: %s, the filing says %s" % (t, line, fy, got, want))
                except Exception as e:  # noqa: BLE001
                    r.log("   %s %s fiscal %s: not read (%s)" % (t, line, fy, type(e).__name__))
            check(ok_values == len(HELD), "%d of %d figures held against the companies' own reports are the figure first filed" % (ok_values, len(HELD)))
            apple = seen_docs.get("AAPL") or {}
            if apple:
                r.log("   AAPL: fiscal %s to %s, %d quarters, splits %s, %d of %d cells changed after filing" % (
                    apple["depth"]["first_fy"], apple["depth"]["last_fy"], apple["depth"]["quarters"], [(e["ratio"], e["by"]) for e in apple["splits"]], apple["depth"]["restated"], apple["depth"]["cells"]))
            check(not any(numbered(t) for t in texts), "no registration number and no filing number in the index, the state, the table of years or the companies read")
            got = {k: stranger(k) for k in (OUT, FOLDER + "t/AAPL.json.gz", FOLDER + "panel.json.gz")}
            check(all(v == 200 for v in got.values()), "a visitor can read the index, a company and the table of years: %s" % got)
            check("workers.dev" not in texts[0] and "\x40" not in texts[0], "the index names no address of ours and no e-mail")

        r.section("Verdict")
        r.kv(status="GREEN" if not fails else "RED", failures=len(fails))
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
