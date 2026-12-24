#!/usr/bin/env python3
"""ops 17709 - the famous investors books built again on repaired figures, on their first day (Khalid Dec 24 19:03 UTC).

ops 17708 found quarters that carried a whole year's profit and debt that missed a part.  Version 1.0.3 repairs both and lets the
dearer of two sources count.  The books of ops 17705 are minutes old and still stand at their first close, so they are replaced once;
the replaced files are kept in the private bucket.  Refuses to run when the live record is already past its first day."""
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
        old = E.get_json(E.DOC)
        kept, real = {}, E.finish

        def finish(w, *a, **k):
            kept["w"] = w
            return real(w, *a, **k)
        E.finish = finish
        doc, _, _ = E.seed(r.log, dry=True)                        # the books were saved by this op's first run (20:32 UTC); this one only compares
        import json
        ks = sorted(o["Key"] for o in s3.list_objects_v2(Bucket=PRIV, Prefix="backups/investor-styles-").get("Contents", []) if o["Key"].endswith(E.DOC))
        now, raw = old, s3.get_object(Bucket=PRIV, Key=ks[-1])["Body"].read()
        import gzip
        old = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        same = all([(h["t"], round(h["weight"], 4)) for h in now["styles"][i]["holdings"]] == [(h["t"], round(h["weight"], 4)) for h in doc["styles"][i]["holdings"]] for i in doc["order"])
        (r.ok if same else r.fail)("the saved books equal a second build: %s; saved version %s" % (same, now.get("version")))
        for i in doc["order"]:
            a, b = ({h["t"]: h["weight"] for h in d["styles"][i]["holdings"]} for d in (old, doc))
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
