"""ops 7097 - the first fill of the Schedule 13D / 13G bank, on the runner. APPLY (the warehouse only), re-runnable:
the engine's own code reads EDGAR's form index since 2026-07-01 and every stake filing not yet read (through its one
gate, eight a second at most), and keeps the rows by month under data/warm/stakes-harvest/. No function is invoked;
nothing public is written but the bank's manifest (counts). A second run reads only what the first left.
"""
from collections import Counter
from pathlib import Path
import gzip
import json
import re
import sys
import time

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-stakes-harvest" / "source"))
NAME = "ops_7097_stakes_harvest_backfill"
SINCE = "2026-07-01"
MASKS = [(re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"), "[address]"), (re.compile(r"\b[0-9a-fA-F]{20,}\b"), "[hex]")]


def clean(text):
    text = str(text)
    for rx, to in MASKS:
        text = rx.sub(to, text)
    return text


def main():
    from ops_report import report
    import lambda_function as L
    fails = []
    with report(NAME) as r:
        def say(text, limit=1800):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1000])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7097 - Schedule 13D and 13G filings since %s, read once" % SINCE)
        t0 = time.time()
        out = L.run({"since": SINCE, "budget_s": 2700, "rate": 8}, None)
        for line in out.get("notes") or []:
            say(line)
        say("result: %s" % json.dumps({k: v for k, v in out.items() if k not in ("rows", "notes", "months", "not_served")}, default=str))
        check(bool(out.get("ok")), "the run ended in %.0f s: %s filings read now, %s left, not read %s" % (time.time() - t0, out.get("read_now"), out.get("left"), out.get("errors")))
        months = out.get("months") or {}
        for m in sorted(months):
            say("  %s: %d filings %s" % (m, months[m]["filings"], months[m]["by_form"]))
        check(sum(v["filings"] for v in months.values()) >= 5000, "%d filings are kept across %d months" % (sum(v["filings"] for v in months.values()), len(months)))
        if out.get("left"):
            say("%d filings are left: dispatch this op once more (it reads only those)" % out["left"])

        r.heading("A month read back")
        s3 = boto3.client("s3", region_name="us-east-1")
        newest = max(months) if months else None
        if newest:
            doc = json.loads(gzip.decompress(s3.get_object(Bucket=L.S3_BUCKET, Key=L.MONTH % newest)["Body"].read()))
            rows = doc["rows"]
            say("%s: %d rows; columns %s" % (newest, len(rows), doc["columns"]))
            new_13d = sorted((x for x in rows if x["form"] == "SCHEDULE 13D" and x["pct"] is not None), key=lambda x: -x["pct"])
            for x in new_13d[:12]:
                say("  new 13D filed %s: %s took %s%% of %s (%s shares)%s" % (x["filed"], x["filer"][:40], x["pct"], str(x["issuer"])[:40], "{:,.0f}".format(x["shares"] or 0),
                                                                          ("; " + x["purpose"][:140]) if x.get("purpose") else ""))
            blob = json.dumps(rows)
            ids = [w for w in set(re.findall(r"\b[A-Z0-9]{9}\b", blob)) if sum(c.isdigit() for c in w) >= 3 and any(c.isalpha() for c in w)]
            say("identifier-shaped words in the month (nine characters, three digits or more): %d" % len(ids))
            check("cusip" not in " ".join(doc["columns"]).lower() and len(ids) <= 0.002 * max(1, len(rows)), "no identifier column, and no more than a stray word shaped like one in %d rows" % len(rows))
            with_fig = sum(1 for x in rows if x["shares"] is not None and x["pct"] is not None)
            check(with_fig >= 0.9 * len(rows), "%d of %d rows carry shares and percent" % (with_fig, len(rows)))
            say("filer types: %s; groups %d; below 5%% (13G) %d" % (dict(Counter(x["filer_type"] for x in rows).most_common(8)), sum(1 for x in rows if x["group"]), sum(1 for x in rows if x["below_5"])))
        r.kv(failed_checks=len(fails), read_now=out.get("read_now"), left=out.get("left"), filings=sum(v["filings"] for v in months.values()))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
