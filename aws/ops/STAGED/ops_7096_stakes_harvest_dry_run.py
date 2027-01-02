"""ops 7096 - dry run of justhodl-stakes-harvest on the runner. Read-only, re-runnable: the engine's own code reads
EDGAR's form index and forty stake filings (through its one gate) and parses them in memory; nothing is written and no
function is invoked.

Checks: the index lists stake filings; the forty are read and parsed; each row has an issuer, a filer, a form and a
date; most carry shares and a percent; no identifier stands in a row; how many filings a backfill would read.
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-stakes-harvest" / "source"))
NAME = "ops_7096_stakes_harvest_dry_run"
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
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1000])
            if not ok:
                fails.append(text)
            return ok

        r.heading("The run (in memory): forty filings")
        t0 = time.time()
        out = L.run({"dry_run": True, "keep": True, "max": 40, "since": "2026-11-18"}, None)
        for line in out.get("notes") or []:
            say(line)
        say("result: %s" % json.dumps({k: v for k, v in out.items() if k not in ("rows", "notes", "months")}, default=str))
        rows = out.get("rows") or []
        check(out.get("ok") and out.get("listed", 0) >= 100 and len(rows) >= 30, "the index listed %s stake filings since 2026-11-18; %d of 40 asked were read and parsed in %.0f s; not read: %s" % (
            out.get("listed"), len(rows), time.time() - t0, out.get("errors")))
        for x in rows[:14]:
            say("  %s %s filed %s event %s: %s on %s (SEC number %s): %s shares, %s%%; %d persons, group %s, funds %s; amendment %s; below 5%% %s%s" % (
                x["form"], x["accession"], x["filed"], x["event"], x["filer"][:36], str(x["issuer"])[:34], x["issuer_cik"], "{:,.0f}".format(x["shares"]) if x["shares"] is not None else None, x["pct"],
                x["persons"], x["group"], x["funds"], x["amendment"], x["below_5"], ("; purpose: " + x["purpose"][:150]) if x.get("purpose") else ""))
        check(all(x["issuer"] and x["filer"] and x["form"] in L.P.FORMS and x["filed"] and x["issuer_cik"] for x in rows), "every row names its company (with its SEC number), its filer, its form and its day")
        with_fig = sum(1 for x in rows if x["shares"] is not None and x["pct"] is not None)
        check(with_fig >= 0.85 * max(1, len(rows)), "%d of %d rows carry both the shares and the percent" % (with_fig, len(rows)))
        say("rows with the event's date: %d of %d" % (sum(1 for x in rows if x["event"]), len(rows)))
        blob = json.dumps(rows)
        ids = [w for w in re.findall(r"\b[A-Z0-9]{9}\b", blob) if re.search(r"\d", w) and re.search(r"[A-Z]", w)]
        check(not ids and "cusip" not in blob.lower(), "no identifier stands in a row (%d identifier-shaped words: %s)" % (len(ids), ids[:6]))
        say("forms read: %s; filer types: %s" % (dict(Counter(x["form"] for x in rows)), dict(Counter(x["filer_type"] for x in rows).most_common(8))))

        r.heading("What a backfill would read")
        for since in ("2026-10-01", "2026-07-01"):
            log = []
            idx = L.read_index(since, datetime.now(timezone.utc).date(), log, 6)
            by = Counter((v[0], v[2][:7]) for v in idx.values())
            say("since %s: %d filings (%.0f minutes at eight a second); by form and month %s" % (since, len(idx), len(idx) / 8.0 / 60.0, {"%s %s" % k: v for k, v in sorted(by.items())}))
        r.kv(failed_checks=len(fails), listed=out.get("listed"), read=len(rows))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
