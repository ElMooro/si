#!/usr/bin/env python3
"""ops 7251 - APPLY, safe to run again: the first fill of the SEC fails archive's bank, from the runner.

The engine's own code (justhodl-sec-ftd-history, loaded from this checkout) banks every archive the SEC advertises
that the bucket does not hold yet - about 439 on the first run, one request each, slowly - and builds the table of
every settlement date since 22 March 2004. A second run banks only what is still missing (nothing, normally), so
this op may be run again to finish a fill that ran out of time. No Lambda is invoked.

Then it reads the table back: years, the largest dates, the newest dates, and embeds it (figures only) so the desk's
layer and its chart can be built on the real numbers. It also checks that a stranger cannot read an original.
"""
from pathlib import Path
import base64
import gzip
import json
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-sec-ftd-history" / "source"))
NAME = "ops_7251_sec_ftd_history_first_fill"
BUCKET = "justhodl-dashboard-live"
BUDGET = 25 * 60
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{40,}\b"), "<long token>"),
         (re.compile(r"\b\d{12}\b"), "<account>")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


def middle(values):
    v = sorted(x for x in values if x is not None)
    return v[len(v) // 2] if v else None


def main():
    import boto3
    from ops_report import report
    import ftd_archive as A
    import lambda_function as L
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7251 - first fill of the SEC fails archive's bank (apply; safe to run again)")
        r.section("A. the fill")
        t0 = time.time()
        try:
            out = L.run(s3, L.client(), time.time() + BUDGET, dry=False, log=lambda m: r.log("    " + clean(m)[:300]))
        except Exception as e:  # noqa: BLE001
            check(False, "the fill stopped after %.0f s: %s: %s (what was banked before it stays; run again to go on)" % (time.time() - t0, type(e).__name__, clean(e)[:300]))
            return
        r.log("returned in %.0f s: %s" % (time.time() - t0, clean(json.dumps(out))[:800]))
        check(out.get("ok") and not out.get("dry_run"), "the run went through: %s archives banked now (%s fetched from the SEC, %s requests), %s of %s held" % (
            out.get("banked_now"), out.get("fetched_now"), out.get("asked"), out.get("held"), out.get("advertised")))
        if not check(out.get("complete") and not out.get("partial"), "every advertised archive is banked" if out.get("complete") else "the fill is not finished (%s of %s): run this op again" % (out.get("held"), out.get("advertised"))):
            return

        r.section("B. the table")
        raw = s3.get_object(Bucket=BUCKET, Key=L.JOINED)["Body"].read()
        table = json.loads(gzip.decompress(raw))
        dates, cols = table["dates"], table["cols"]
        check(table.get("contract") == A.JOINED_CONTRACT and dates == sorted(set(dates)) and all(len(cols[k]) == len(dates) for k in A.COLS),
              "the table: %s settlement dates %s .. %s, %d columns, %s B packed; half months the SEC does not list: %s" % (format(len(dates), ","), dates[0], dates[-1], len(cols), format(len(raw), ","), table.get("missing_half_months")))
        check(dates[0] == A.FIRST_DATE, "it starts on the SEC's first date, %s" % dates[0])
        from datetime import date
        steps = [(a, b) for a, b in zip(dates, dates[1:]) if (date.fromisoformat(b) - date.fromisoformat(a)).days > 5]
        r.log("steps of more than five days between two dates: %s" % steps[:12])
        at = dates.index(A.ALL_FROM) if A.ALL_FROM in dates else None
        if at:
            check(all(cols["n"][i] == cols["n10k"][i] for i in range(at)) and cols["n"][at] > cols["n10k"][at],
                  "before %s every listed balance is 10,000 shares or more; from it all are listed (%s -> %s listed; of 10,000 or more %s -> %s)" % (
                      A.ALL_FROM, cols["n"][at - 1], cols["n"][at], cols["n10k"][at - 1], cols["n10k"][at]))
        r.log("year: dates | failing 10,000+ middle (low .. high) | all listed | new a day | 5 dates running | 13 running | 100,000+ | 1,000,000+ | shares 10,000+ (bn) | dollars (bn) | priced")
        for year in sorted({d[:4] for d in dates}):
            idx = [i for i, d in enumerate(dates) if d[:4] == year]
            pick = lambda k: [cols[k][i] for i in idx]  # noqa: E731
            usd = middle(pick("usd"))
            r.log("    %s: %3d | %5s (%5s .. %5s) | %5s | %4s | %5s | %5s | %5s | %4s | %6.2f | %s | %5s" % (
                year, len(idx), middle(pick("n10k")), min(pick("n10k")), max(pick("n10k")), middle(pick("n")), middle(pick("new")), middle(pick("n5")), middle(pick("n13")),
                middle(pick("n100k")), middle(pick("n1m")), (middle(pick("sh10k")) or 0) / 1e9, "   -  " if usd is None else "%6.2f" % (usd / 1e9), middle(pick("priced"))))
        order = sorted(range(len(dates)), key=lambda i: -cols["n10k"][i])[:14]
        r.log("the fourteen dates with the most securities failing 10,000 shares or more: %s" % [(dates[i], cols["n10k"][i]) for i in order])
        with_usd = [i for i in range(len(dates)) if cols["usd"][i] is not None]
        order = sorted(with_usd, key=lambda i: -cols["usd"][i])[:10]
        r.log("the ten dates with the most dollars failing: %s" % [(dates[i], "%.1fbn" % (cols["usd"][i] / 1e9)) for i in order])
        r.log("dollars start on %s; rows with a set-aside price on the worst date: %s" % (dates[with_usd[0]] if with_usd else None, max(cols["aside"])))
        for i in range(len(dates) - 4, len(dates)):
            r.log("    %s: %s" % (dates[i], {k: cols[k][i] for k in A.COLS}))

        r.section("C. what a stranger can read")
        for key, want in (("sec-ftd/original/%s" % table["newest_file"], 403), ("sec-ftd/state/%s.carry.gz" % table["newest_file"][:-4], 403), (L.JOINED, 200)):
            try:
                with urllib.request.urlopen(urllib.request.Request("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), method="HEAD"), timeout=30) as res:
                    code = res.status
            except urllib.error.HTTPError as e:
                code = e.code
            except Exception as e:  # noqa: BLE001
                code = type(e).__name__
            check(code == want, "%s answers a stranger %s (%s)" % (key.rsplit("/", 1)[0] + "/...", code, "refused, as it must be" if want == 403 else "public figures, by design"))
        state = json.loads(s3.get_object(Bucket=BUCKET, Key=L.STATE)["Body"].read())
        controls = {}
        for row in state["files"].values():
            controls[row["control"]] = controls.get(row["control"], 0) + 1
        r.log("the state: %d files, %s rows read in all; the files' own control lines: %s; superseded: %s" % (len(state["files"]), format(sum(x["rows"] for x in state["files"].values()), ","), controls, state.get("superseded")))
        text = json.dumps(table)
        check("cusip" not in text.lower(), "the published table names no identifier of a security")

        packed = base64.b64encode(raw).decode("ascii")
        r.lines.append("<!-- DATA joined %d bytes" % len(raw))
        r.lines.extend(packed[i:i + 160] for i in range(0, len(packed), 160))
        r.lines.append("DATA-END -->")
        r.kv(failures=len(fails), dates=len(dates), last=dates[-1])


if __name__ == "__main__":
    main()
