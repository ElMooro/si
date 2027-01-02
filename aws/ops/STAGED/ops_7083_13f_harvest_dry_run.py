"""ops 7083 - read-only: the 13F harvest's dry run on the runner. Nothing is written, no function is started.

  1. EDGAR's form index since the SEC's newest 13F data set: how many holdings reports, by form, by filing month
  2. a few filings read as filed (the largest managers first, then the oldest unread): time, size, rows, quarters
  3. what was read, put through justhodl-institutions' own reader as a window
  4. what a whole backfill would take

No identifier is printed: managers' names, counts and sums only.
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import io
import json
import re
import resource
import sys
import time
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-13f-harvest" / "source"))
NAME = "ops_7083_13f_harvest_dry_run"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
FIRST = [1067983, 2012383, 102909, 93751, 1423053, 1350694, 1037389, 1374170, 1595888, 895421, 70858, 19617]      # the largest and best-known filers, read first


def clean(text):
    return ADDR.sub("[address]", MASK.sub(r"\1***", str(text)))


def main():
    from ops_report import report
    import lambda_function as L
    import hv_parse as P
    fails = []
    with report(NAME) as r:
        def say(text, limit=1800):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1800])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7083 - the 13F harvest: dry run, %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        r.section("1. The form index since the data sets end")
        start, newest_set = L.first_day()
        say("the newest 13F data set in the warehouse: %s; a harvest starts %s" % (newest_set, start))
        log = []
        index = L.read_index(start, datetime.now(timezone.utc).date(), log)
        for line in log:
            say(line)
        by_form, by_month = Counter(x[0] for x in index), Counter(x[2][:7] for x in index)
        say("holdings reports since %s: %d (%s); by filing month %s; filers %d; newest filed %s" % (start, len(index), dict(by_form), dict(sorted(by_month.items())), len({x[1] for x in index}), max(x[2] for x in index) if index else None))
        check(len(index) >= 5000 and by_form.get("13F-HR", 0) >= 5000, "the index lists %d holdings reports filed since %s" % (len(index), start))

        r.section("2. Filings read as filed")
        t0 = time.time()
        out = L.run({"dry_run": True, "keep": True, "max": 72, "ciks": FIRST}, None)
        secs = time.time() - t0
        for line in out.get("notes") or []:
            say(line)
        say("result: %s" % json.dumps({k: v for k, v in out.items() if k not in ("kept", "notes", "samples")}, default=str), 2200)
        for s in out.get("samples") or []:
            say("  %s" % json.dumps(s))
        kept = out.get("kept") or {}
        subs = [x.split("\t") for x in kept.get("SUBMISSION.tsv", "").strip().split("\n") if x]
        covers = {x.split("\t")[0]: x.split("\t") for x in kept.get("COVERPAGE.tsv", "").strip().split("\n") if x}
        per, val = Counter(), Counter()
        bad_id = 0
        for line in kept.get("INFOTABLE.tsv", "").split("\n"):
            c = line.split("\t")
            if len(c) >= 9:
                per[c[0]] += 1
                val[c[0]] += float(c[5] or 0)
                bad_id += not re.fullmatch(r"[0-9A-Z]{9}", c[4])
        rows = sum(per.values())
        check(out.get("ok") and out.get("read_now", 0) >= 60 and not out.get("throttled"), "%d filings read in %.0f s (%.2f s a filing through the gate of %g a second), %d rows, peak memory %.0f MB; not read: %s" % (
            out.get("read_now", 0), secs, secs / max(out.get("read_now", 1), 1), L.RATE, rows, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, out.get("not_read_now")))
        big = sorted(((per[s[0]], val[s[0]], covers.get(s[0], [""] * 8)[5][:44], s[2], s[1], s[4], covers.get(s[0], [""] * 8)[6]) for s in subs), reverse=True)
        for n, v, name, form, filed, period, rep in big[:14]:
            say("  %-44s %-9s filed %s for %s: %6d rows, $%.1fbn as filed (%s)" % (name, form, filed, period, n, v / 1e9, rep))
        say("quarters of the filings read: %s; rows whose identifier is not nine characters: %d of %d" % (dict(Counter(s[4] for s in subs)), bad_id, rows))
        berk = [x for x in big if "BERKSHIRE" in x[2].upper() and x[5] == "2026-09-30"]
        if berk:
            check(15 <= berk[0][0] <= 300 and 1e11 < berk[0][1] < 6e11, "Berkshire's September-quarter report as filed: %d rows, $%.1fbn" % (berk[0][0], berk[0][1] / 1e9))
        check(bad_id <= 0.01 * max(rows, 1) and all(len(s) == len(P.SUB_COLS) for s in subs) and all(len(c) == len(P.COVER_COLS) for c in covers.values()), "every line has its table's columns; %d of %d rows carry a short identifier, kept as filed" % (bad_id, rows))

        r.section("3. Through the institutions engine's own reader")
        sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-institutions" / "source"))
        import inst_build as B
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
            for name, cols in L.TABLES:
                zf.writestr(name, "\t".join(cols) + "\n" + kept.get(name, ""))
        zf = zipfile.ZipFile(io.BytesIO(buf.getvalue()))
        fl = B.filings_of(zf)
        periods = {f[4] for f in fl}
        db = B.open_db(":memory:")
        got = B.load_window(db, zf, "harvest-%s.zip" % start, periods)
        say("the reader: %s; the file would be %.1f MB zipped for these %d filings" % (got, len(buf.getvalue()) / 1e6, len(fl)))
        check(got["filings"] == len(subs) and got["rows"] + got["rows_without_identifier"] == rows, "it reads the harvest as it reads the SEC's own file: %d filings, %d rows (%d without a nine-character identifier are left out by it)" % (got["filings"], got["rows"], got["rows_without_identifier"]))
        named = db.execute("SELECT COUNT(*), COUNT(DISTINCT acc) FROM cover WHERE name<>''").fetchone()
        check(named[0] == len(subs), "every filing has its manager's name: %s" % (named,))
        top = db.execute("SELECT issuer, COUNT(DISTINCT acc), SUM(value) FROM info GROUP BY issuer ORDER BY 3 DESC LIMIT 6").fetchall()
        say("largest holdings by the filers' own names: %s" % [(a, b, "$%.0fbn" % (c / 1e9)) for a, b, c in top])

        r.section("4. A whole backfill")
        todo = out.get("filings_in_index", 0)
        per_filing = (out.get("rows_now") or 0) / max(out.get("read_now", 1), 1)
        say("to read: %d filings. At %g a second the requests alone take %.0f minutes; the filings read here averaged %.0f rows (the largest managers were read first: the average over all filers is far lower)." % (
            todo, L.RATE, todo / L.RATE / 60.0, per_filing))
        say("the SEC's own data set of a quarter holds about 3.8 million rows in about 80 MB zipped: a harvest of the quarter is that size")
        r.kv(failed_checks=len(fails), index=len(index), read=out.get("read_now"), rows=rows, seconds=round(secs))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
