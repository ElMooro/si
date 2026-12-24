#!/usr/bin/env python3
"""ops 17709 - the famous investors books built again on repaired figures, on their first day (Khalid Dec 24 19:03 UTC).

ops 17708 found quarters that carried a whole year's profit and debt that missed a part.  Version 1.0.3 repairs both and lets the
dearer of two sources count.  The books of ops 17705 are minutes old and still stand at their first close, so they are replaced once;
the replaced files are kept in the private bucket.  Refuses to run when the live record is already past its first day."""
from datetime import datetime, timezone
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-investor-styles" / "source")]
NAME, BUCKET, PRIV = "ops_17709_investor_styles_books_again", "justhodl-dashboard-live", "justhodl-ops-private-857687956942"


def main():
    import boto3
    from ops_report import report
    import lambda_function as E
    import bank_enrich
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        old, st = E.get_json(E.DOC), E.get_json(E.BANK + "state.json.gz")
        led = [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix=E.BANK + "ledger/").get("Contents", [])]
        r.log("live from %s, saved day %s, ledgers %s" % (st["live_from"], st["day"], led))
        if st["day"] != st["live_from"] or len(led) != 1 or E.VERSION < "1.0.3":
            r.fail("the record is past its first day, or the code is old: nothing touched")
            sys.exit(1)
        at = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        for k in led + [E.BANK + "state.json.gz", E.DOC, E.TRADES]:
            s3.copy_object(Bucket=PRIV, Key="backups/investor-styles-%s/%s" % (at, k), CopySource={"Bucket": BUCKET, "Key": k})
        put, kept, real = E.put_json, {}, E.finish

        def finish(w, *a, **k):
            kept["w"] = w
            return real(w, *a, **k)
        E.finish = finish
        E.put_json = lambda key, doc, public=True, once=False: put(key, doc, public=public, once=False)
        doc, _, _ = E.seed(r.log)
        for i in doc["order"]:
            a, b = ({h["t"]: h["w"] for h in d["styles"][i]["holdings"]} for d in (old, doc))
            r.log("%s: %d held, in %s, out %s | %s | orders %s" % (i, len(b), sorted(set(b) - set(a)), sorted(set(a) - set(b)), ", ".join("%s %.0f%%" % (t, 100 * b[t]) for t in sorted(b, key=lambda t: -b[t])[:6]), [(o["do"], o["t"], o.get("gets")) for o in doc["styles"][i]["orders"]]))
        w, book = kept["w"], {x["symbol"]: x for x in bank_enrich.rows(["symbol", "pe", "ev_ebitda"])}
        mm = len(w.months) - 1
        for col in ("pe", "ev_ebitda"):
            q = [(w.f(mm, t, col) / book[t][col], t) for t in w.rows[mm] if w.f(mm, t, col) and (book.get(t) or {}).get(col) and book[t][col] > 0]
            q.sort()
            r.log("%s: %d companies, middle %.3f, tenth %.2f, ninetieth %.2f, cheaper than 0.6 of the book: %s" % (col, len(q), q[len(q) // 2][0], q[len(q) // 10][0], q[9 * len(q) // 10][0], [t for x, t in q if x < 0.6]))
        g = {t: [round(w.f(mm, t, c) or 0, 2) for c in ("pe", "ev_ebitda", "debt_cap", "debt_ebitda")] for t in ("TSCO", "TMUS", "APD", "GM", "CRM", "WSM") if t in w.rows[mm]}
        r.log("pe, ev/ebitda, debt share, debt/ebitda: %s" % g)
        r.ok("books as of %s, live from %s" % (doc["as_of"], doc["live_from"]))


if __name__ == "__main__":
    main()
