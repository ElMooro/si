"""ops 7084 - APPLY: the 13F harvest's backfill, run on this runner with the engine's own code. No function is started.

The filings since the SEC's newest 13F data set (about 9,800, the September quarter among them) are more than the
function reads in one of its daily runs. This op reads them here, once, at eight requests a second, and writes what
the function itself would write: sec-datasets/harvest13f/harvest-<first day>.zip, the bank's state and manifest.
Run again, it reads only what is still unread. Then it checks the file: every table's lines, the quarters, and that
justhodl-institutions' own reader takes it as a window.

No identifier is printed: managers' names, counts and sums only.
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import io
import json
import os
import re
import resource
import sys
import time
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-13f-harvest" / "source"))
NAME = "ops_7084_13f_harvest_backfill"
LIVE = "justhodl-dashboard-live"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
QUARTER = "2026-09-30"


def clean(text):
    return ADDR.sub("[address]", MASK.sub(r"\1***", str(text)))


def main():
    import boto3
    from ops_report import report
    os.environ.setdefault("WORK", "/tmp/harvest13f-backfill")
    import lambda_function as L
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7084 - the 13F harvest: backfill on the runner, %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        r.section("1. Reading")
        t0 = time.time()
        out = L.run({"budget_s": 2700, "rate": 8}, None)
        secs = time.time() - t0
        for line in out.get("notes") or []:
            say(line)
        say("result: %s" % json.dumps({k: v for k, v in out.items() if k not in ("kept", "notes", "samples")}, default=str), 3000)
        check(bool(out.get("ok")) and not out.get("dry_run"), "the run ended in %.0f s with %.0f MB at its peak: %s filings read now, %s rows, %s left to read; throttled %s" % (
            secs, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, out.get("read_now"), out.get("rows_now"), out.get("left_to_read"), out.get("throttled")))
        if not out.get("ok"):
            r.kv(failed_checks=len(fails))
            raise SystemExit(1)

        r.section("2. The file")
        key = out["file"]
        head = s3.head_object(Bucket=LIVE, Key=key)
        path = "/tmp/harvest-check.zip"
        s3.download_file(LIVE, key, path)
        zf = zipfile.ZipFile(path)
        say("%s: %.1f MB, written %s; members %s" % (key, head["ContentLength"] / 1e6, head["LastModified"].strftime("%Y-%m-%d %H:%M:%S"), [(i.filename, round(i.file_size / 1e6, 1)) for i in zf.infolist()]))
        subs, covers = {}, set()
        with zf.open("SUBMISSION.tsv") as fh:
            cols = fh.readline().decode().rstrip("\n").split("\t")
            for raw in fh:
                c = raw.decode("utf-8", "replace").rstrip("\n").split("\t")
                subs[c[0]] = c
        with zf.open("COVERPAGE.tsv") as fh:
            fh.readline()
            dup_c = 0
            for raw in fh:
                a = raw.split(b"\t", 1)[0].decode()
                dup_c += a in covers
                covers.add(a)
        per = Counter()
        n_rows = bad_cols = 0
        with zf.open("INFOTABLE.tsv") as fh:
            icols = fh.readline().decode().rstrip("\n").split("\t")
            for raw in fh:
                n_rows += 1
                if raw.count(b"\t") != len(icols) - 1:
                    bad_cols += 1
                per[raw.split(b"\t", 1)[0]] += 1
        by_q = Counter(c[4] for c in subs.values())
        filers = {}
        for c in subs.values():
            filers.setdefault(c[4], set()).add(c[3])
        forms = Counter(c[2] for c in subs.values())
        say("submissions %d (%s); quarters %s" % (len(subs), dict(forms), dict(sorted(by_q.items(), reverse=True)[:6])))
        say("filers by quarter: %s" % {q: len(v) for q, v in sorted(filers.items(), reverse=True)[:5]})
        check(cols == list(L.P.SUB_COLS) and icols == list(L.P.INFO_COLS) and covers == set(subs) and not dup_c and not bad_cols,
              "the three tables agree: %d submissions, %d cover pages, %d holdings rows of %d filings; no filing twice, every line has its columns" % (len(subs), len(covers), n_rows, len(per)))
        check(all(a.decode() in subs for a in per), "every holdings row belongs to a submission in the file")
        left = out.get("left_to_read") or 0
        if left:
            say("NOT COMPLETE: %d filings are still to read. Dispatch this op again; it reads only those." % left)
        check(len(filers.get(QUARTER, ())) >= 7000 or left > 0, "the September quarter: %d managers' reports on file (%d filings)" % (len(filers.get(QUARTER, ())), by_q.get(QUARTER, 0)))
        check(n_rows >= 2500000 or left > 0, "%d holdings rows" % n_rows)
        st = json.loads(__import__("gzip").decompress(s3.get_object(Bucket=LIVE, Key=L.STATE)["Body"].read()))
        check(st.get("etag") == head["ETag"] and st.get("key") == key and sum(1 for v in st["done"].values() if v[1]) + sum(1 for v in st["done"].values() if not v[1] and len(v) == 3) >= len(subs) - 5,
              "the bank's state names this file as written (%d filings marked read, %d set aside as not holdings reports)" % (sum(1 for v in st["done"].values() if v[1]), sum(1 for v in st["done"].values() if len(v) > 3)))
        aside = Counter(v[3] for v in st["done"].values() if len(v) > 3)
        say("set aside: %s" % dict(aside))

        r.section("3. Through the institutions engine's own reader")
        sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-institutions" / "source"))
        import inst_build as B
        fl = B.filings_of(zf)
        orig = {f[1] for f in fl if f[3] == "13F-HR" and f[4] == QUARTER}
        say("the reader lists %d holdings reports; originals for %s from %d managers (the engine needs %d to call a quarter complete)" % (len(fl), QUARTER, len(orig), B.MIN_FILERS))
        check(len(orig) >= B.MIN_FILERS or left > 0, "the September quarter is complete enough for the engine to read it as the quarter: %d managers" % len(orig))
        big = sorted(((per[a.encode()], subs[a][3], subs[a][1]) for a in subs if subs[a][4] == QUARTER), reverse=True)[:8]
        names = {}
        with zf.open("COVERPAGE.tsv") as fh:
            fh.readline()
            want = {a for a in subs if subs[a][4] == QUARTER and per[a.encode()] >= (big[-1][0] if big else 0)}
            for raw in fh:
                c = raw.decode("utf-8", "replace").rstrip("\n").split("\t")
                if c[0] in want:
                    names[subs[c[0]][3]] = c[5]
        say("the largest reports of the quarter by rows: %s" % [(names.get(cik, cik)[:30], n, filed) for n, cik, filed in big])
        man = json.loads(s3.get_object(Bucket=LIVE, Key=L.MANIFEST)["Body"].read())
        say("manifest: %s" % json.dumps({k: v for k, v in man.items() if k not in ("note", "by_filing_day")}), 2200)
        check(not re.search(r'"[0-9A-Z]{9}"', json.dumps(man)), "the published manifest holds counts and dates, no identifier")
        r.kv(failed_checks=len(fails), filings=len(subs), rows=n_rows, september_managers=len(orig), left=left, seconds=round(secs), file_mb=round(head["ContentLength"] / 1e6, 1))
        if fails:
            raise SystemExit(1)
        r.ok("the harvest is in the warehouse: %d filings, %d rows; the September quarter from %d managers" % (len(subs), n_rows, len(orig)))


if __name__ == "__main__":
    main()
