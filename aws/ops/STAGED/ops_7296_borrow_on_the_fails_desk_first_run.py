#!/usr/bin/env python3
"""ops 7296 - APPLY ONCE: the five engines that took the two banks are deployed; the Fails to deliver desk runs once.

Khalid, 2026-12-07 00:32 CT: "Now add them to the corresponding engines also add a tab for each on chart.html".

  A. what is deployed: each of the five engines' code is the repository's, byte for byte, and each zip holds the two
     shared readers (borrow_read.py, taiwan_read.py) as the repository has them
  B. the bucket's engine list is brought level with the repository's (previous copy backed up)
  C. justhodl-fails-to-deliver 1.4.0, ONCE by hand (disclosed to the owner; it asks no provider and runs about 20 s):
     the desk carries the borrow reading on its boards and the new board; the table of every symbol, the histories
     and the fails figures are as they were; the bank itself is still refused to a stranger

The other four (short book, AI infrastructure stack, APAC flows, catalyst calendar) are NOT run here: each publishes on
its own next run, and ops 7297 reads what they published.

NEVER re-run as a check (every run of this op runs the desk): ops 7295 (the dry run) and ops 7297 (the live proof)
are the re-runnable ones. No key is read; a signed code address is used and never logged.
"""
from datetime import datetime, timezone
from pathlib import Path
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
NAME = "ops_7296_borrow_on_the_fails_desk_first_run"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
DESK = "justhodl-fails-to-deliver"
ENGINES = "data/engine-manifest.json"
FILES = {DESK: ("lambda_function.py", "ftd_build.py", "ftd_history.py", "dealer_fails.py"), "justhodl-short-book": ("lambda_function.py",),
         "justhodl-ai-infra-stack": ("lambda_function.py",), "justhodl-apac-flows": ("lambda_function.py",),
         "justhodl-catalyst-calendar": ("lambda_function.py", "catalyst_sources.py")}
SHARED = ("borrow_read.py", "taiwan_read.py")
OUT, TABLE = "data/fails-to-deliver.json", "data/fails-to-deliver/table.json"
ISIN, FIGI = re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}\d\b"), re.compile(r"\bBBG[A-Z0-9]{9}\b")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = ISIN.sub("<isin>", FIGI.sub("<figi>", text))
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def stranger(key):
    """What someone with no credentials gets for a key of the bucket: the HTTP status."""
    try:
        with urllib.request.urlopen(urllib.request.Request("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=930, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1000])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7296 - the two banks in five engines: deployed; the Fails to deliver desk once (apply once)")
        r.section("A. what is deployed")
        for fn, names in FILES.items():
            try:
                info = lam.get_function(FunctionName=fn)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                same = all(n in held and z.read(n).decode("utf-8") == (ROOT / "aws/lambdas" / fn / "source" / n).read_text(encoding="utf-8") for n in names)
                readers = all(n in held and z.read(n).decode("utf-8") == (ROOT / "aws/shared" / n).read_text(encoding="utf-8") for n in SHARED)
                cfg = info["Configuration"]
                r.log("%s: code of %s; state %s; %s MB, %s s" % (fn, str(cfg.get("LastModified"))[:19], cfg.get("State"), cfg.get("MemorySize"), cfg.get("Timeout")))
                check(same and readers, "%s: the deployed code is the repository's, byte for byte (%s), and its zip holds the two readers" % (fn, ", ".join(names)))
            except Exception as e:  # noqa: BLE001
                check(False, "%s could not be read: %s" % (fn, type(e).__name__))
        if fails:
            r.fail("nothing was changed and no engine was run")
            raise SystemExit(1)

        r.section("B. the bucket's engine list")
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        try:
            body = (ROOT / "engine-manifest.json").read_bytes()
            mine = json.loads(body)["engines"]
            old_raw = s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read()
            old = json.loads(old_raw)["engines"]
            names_of = lambda e: set(e if isinstance(e, dict) else [x.get("engine") for x in e])   # noqa: E731
            gained, lost = sorted(names_of(mine) - names_of(old)), sorted(names_of(old) - names_of(mine))
            if old_raw == body:
                r.log("the bucket's engine list is already the repository's (%d engines)" % len(mine))
            elif gained or lost:
                r.warn("the two lists name different engines (gained %s, no longer named %s): left as it is" % (gained[:6], lost[:6]))
            else:
                s3.put_object(Bucket=PRIVATE, Key="backups/engine-manifest/%s/engine-manifest.before.json" % stamp, Body=old_raw, ContentType="application/json")
                s3.put_object(Bucket=BUCKET, Key=ENGINES, Body=body, ContentType="application/json", CacheControl="max-age=900")
                check(s3.get_object(Bucket=BUCKET, Key=ENGINES)["Body"].read() == body, "the bucket's engine list is the repository's: the same %d engines, their source records refreshed (previous copy under s3://%s/backups/engine-manifest/%s/)" % (
                    len(mine), PRIVATE, stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("the bucket's engine list was not refreshed: %s" % type(e).__name__)

        r.section("C. the Fails to deliver desk, once")
        before = json.loads(s3.get_object(Bucket=BUCKET, Key=OUT)["Body"].read())
        table_before = json.loads(s3.get_object(Bucket=BUCKET, Key=TABLE)["Body"].read())
        t0 = time.time()
        resp = lam.invoke(FunctionName=DESK, InvocationType="RequestResponse", Payload=b"{}")
        out = json.loads(resp["Payload"].read() or b"{}")
        out = out if isinstance(out, dict) else {}
        r.log("%s ran %.0f s; status %s; function error %s" % (DESK, time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError")))
        r.log("returned: %s" % clean(json.dumps({k: v for k, v in out.items() if k not in ("missing",)}))[:900])
        if check(not resp.get("FunctionError") and out.get("ok") is True and out.get("version") == "1.4.0" and (out.get("borrow") or {}).get("ok") is True,
                 "the desk ran as 1.4.0 with the borrow reading: %s" % json.dumps(out.get("borrow"))):
            raw = s3.get_object(Bucket=BUCKET, Key=OUT)["Body"].read()
            desk = json.loads(raw)
            note, boards = desk["borrow"], desk["boards"]
            text = raw.decode("utf-8")
            check(desk["version"] == "1.4.0" and note["ok"] and note["bank"] == "justhodl-borrow-bank", "%s: %s bytes (was %s), borrow table of %s, read %s New York" % (
                OUT, format(len(raw), ","), format(len(json.dumps(before)), ","), note.get("day"), note.get("file_time_new_york")))
            hb, hn = before["headline"], desk["headline"]
            check(desk["as_of"] == before["as_of"] and all(hn[k] == hb[k] for k in ("securities", "shares", "usd", "new_on_the_list", "cleared", "standing")) and desk["totals"]["usd"] == before["totals"]["usd"],
                  "the fails figures are as they were: as of %s, %s securities, the same dollars on every date" % (desk["as_of"], format(hn["securities"], ",")))
            pure = ("largest_usd", "rises_usd", "standing", "cleared", "new_on_the_list")          # boards made of the SEC's figures alone
            same_lists = all([x["s"] for x in boards[k]] == [x["s"] for x in before["boards"][k]] for k in pure)
            moved = [k for k in before["boards"] if k not in pure and [x["s"] for x in boards[k]] != [x["s"] for x in before["boards"][k]]]
            check(same_lists and sorted(set(boards) - set(before["boards"])) == ["dear_to_borrow"], "the boards made of the SEC's figures list the same symbols in the same order; one board is new: dear_to_borrow (%d rows of %s)" % (
                len(boards["dear_to_borrow"]), note.get("dear")))
            r.log("boards that also read the warehouse (share counts, classes, volume) and differ from the last run's: %s" % (moved or "none"))
            shown = {x["s"] for rows in boards.values() for x in rows if "bf" in x or "ba" in x}
            check(len(shown) == note["tickers_shown"] <= 800 and note["tickers_shown"] < 0.05 * note["tickers_in_the_bank"],
                  "a reading beside %d symbols of the %s in the bank: an excerpt" % (len(shown), format(note["tickers_in_the_bank"], ",")))
            dear = boards["dear_to_borrow"]
            check(dear and all(x.get("bf", 0) >= 10 and x["sh"] >= 10000 for x in dear) and [x["bf"] for x in dear] == sorted((x["bf"] for x in dear), reverse=True),
                  "the new board: balances of 10,000 shares or more costing 10%% a year or more, dearest first; first %s" % [[x["s"], x["bf"], x.get("ba"), x["usd"]] for x in dear[:5]])
            table = json.loads(s3.get_object(Bucket=BUCKET, Key=TABLE)["Body"].read())
            check(table["cols"] == table_before["cols"] and not {"bf", "ba", "bc", "bf5"} & set(table["cols"]) and len(table["rows"]) == len(table_before["rows"]),
                  "the table of every symbol has the same %d columns and %s rows: no borrow column" % (len(table["cols"]), format(len(table["rows"]), ",")))
            check(not ISIN.search(text) and not FIGI.search(text) and "\x40" not in text, "no identifier of a security and no address in the desk document")
            check(stranger(OUT) == 200, "a visitor can read the desk's document")
            got = {k: stranger(k) for k in ("borrow-bank/us/latest.json.gz", "borrow-bank/_state.json.gz")}
            check(all(v in (401, 403) for v in got.values()), "a stranger is still refused the bank itself: %s" % sorted(set(got.values())))
            r.log("borrow block: %s" % clean(json.dumps({k: v for k, v in note.items() if k not in ("rule", "fields")})))
            for k in ("largest_usd", "largest_stocks_usd", "threshold_like"):
                r.log("   %-20s first rows (symbol, fee %%, shares on offer, dollars): %s" % (k, [[x["s"], x.get("bf"), "over 10m" if x.get("bc") else x.get("ba"), x["usd"]] for x in boards[k][:6]]))
            r.kv(failures=len(fails), shown=note["tickers_shown"], dear=note.get("dear"), bytes=len(raw))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
