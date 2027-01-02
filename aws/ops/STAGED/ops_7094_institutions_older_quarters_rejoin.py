"""ops 7094 - justhodl-institutions: the older quarters read once more, on the runner. APPLY, re-runnable; no function
is invoked.

Why: a stock whose shares took a new CUSIP (Exxon Mobil in 2026) showed 2 of 14 quarters, because an older quarter
was read against today's reference alone. Version 1.2.0 joins a company's earlier CUSIP to its ticker by the name
filers write, and sets right a CUSIP the reference gave to an unrelated company (Arista Networks). The function reads
three older quarters a run; this op reads all of them now with the engine's own code and keeps each as
data/warm/institutions/periods/<quarter>.json.gz (per ticker: holders, shares, dollars - no identifier). The
function's own run at 23:22 UTC then writes every ticker's file with its whole history.

  1. the names filers write now, from a dry run of the engine (nothing written)
  2. each older quarter kept before the rule: read again and kept; a quarter already kept under the rule is left
  3. Exxon Mobil and Arista quarter by quarter
"""
from pathlib import Path
import json
import resource
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-institutions" / "source"))
NAME = "ops_7094_institutions_older_quarters_rejoin"
LIVE = "justhodl-dashboard-live"
WATCH = ("XOM", "ANET", "AAPL", "CVX", "SNDK")


def main():
    import boto3
    from ops_report import report
    import lambda_function as L
    B = L.B
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text, limit=1800):
            r.log(str(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7094 - the older 13F quarters read once more (rule %s, engine %s)" % (B.HISTORY_RULE, B.VERSION))
        if B.HISTORY_RULE < 2:
            r.fail("the repo's engine does not carry the rule: nothing is done")
            raise SystemExit(1)

        r.section("1. The names filers write now")
        kept_names = (L.get_json(L.NAMES_KEY) or {}).get("names")
        if kept_names:
            names = kept_names
            say("read from the warehouse (the function has rebuilt under %s): %d names" % (B.VERSION, len(names)))
        else:
            t0 = time.time()
            out = L.run({"dry_run": True, "keep": True, "force": True, "history": 0}, None)
            names = out.get("names") or {}
            say("from a dry run of the engine on the runner (nothing written): %d names in %.0f s, peak %.0f MB; period %s" % (
                len(names), time.time() - t0, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, out.get("period")))
            for line in out.get("notes") or []:
                if "set right" in line:
                    say(line)
        check(len(names) > 3000 and any(v == "XOM" for v in names.values()), "%d names; Exxon Mobil is written %s, Arista %s" % (
            len(names), [k for k, v in names.items() if v == "XOM"], [k for k, v in names.items() if v == "ANET"]))
        if fails:
            r.kv(failed_checks=len(fails))
            raise SystemExit(1)

        r.section("2. The older quarters")
        ref = L.reference()
        by_cusip, ticker_names, us = ref[0], {t: m["name"] for t, m in ref[1].items()}, ref[2]
        windows = L.list_windows()
        stored = L.stored_quarters()
        # the engine's own twelve, and any quarter further back that is on file (2023-03-31 was, and stayed without Exxon Mobil on the first run of this op)
        older = [w for i, w in enumerate(w for w in reversed(windows[:-2]) if not w["end"].startswith("9999")) if i < L.HISTORY_QUARTERS or L.expected_quarter(w["name"]) in stored]
        say("13F windows in the warehouse: %d; quarters on file: %s" % (len(windows), sorted(stored)))
        written = 0
        for w in older:
            q = L.expected_quarter(w["name"])
            cur = stored.get(q) or {}
            if cur.get("complete"):
                say("%s: kept from a two-quarter read (the engine's own joining): left as it is" % q)
                continue
            if (cur.get("rule") or 1) >= B.HISTORY_RULE:
                say("%s: already kept under the rule (%d names joined)" % (q, len(cur.get("joined_by_name") or [])))
                continue
            t0 = time.time()
            try:
                doc = L.history_quarter(w, by_cusip, names, ticker_names, us)
            except Exception as exc:             # noqa: BLE001
                check(False, "%s: not read (%s %s)" % (w["name"], type(exc).__name__, str(exc)[:160]))
                continue
            if not doc or doc["period"] != q:
                check(False, "%s gave %s, expected %s: not kept" % (w["name"], doc and doc["period"], q))
                continue
            before = cur.get("tickers") or {}
            gained = sorted((t for t in doc["tickers"] if t not in before), key=lambda t: -(doc["tickers"][t][2] or 0))
            lost = sorted((t for t in before if t not in doc["tickers"]), key=lambda t: -(before[t][2] or 0))
            body = L.encode("x.gz", doc)
            s3.put_object(Bucket=LIVE, Key=L.WARM + "periods/%s.json.gz" % q, Body=body, ContentType="application/json", ContentEncoding="gzip", CacheControl="max-age=300")
            stored[q] = doc
            written += 1
            say("%s kept: %d filers, %d tickers (%d before), $%.2ftn ($%.2ftn before); joined by name %d %s; tickers gained %s; no longer there %s (%.0f s)" % (
                q, doc["filers"], len(doc["tickers"]), len(before), sum(v[2] or 0 for v in doc["tickers"].values()) / 1e12, sum(v[2] or 0 for v in before.values()) / 1e12,
                len(doc["joined_by_name"]), doc["joined_by_name"][:40], [(t, round((doc["tickers"][t][2] or 0) / 1e9, 1)) for t in gained[:10]],
                [(t, round((before[t][2] or 0) / 1e9, 1)) for t in lost[:8]], time.time() - t0), 2400)
        say("quarters written now: %d" % written)

        r.section("3. Quarter by quarter")
        quarters = sorted(stored)
        for t in WATCH:
            row = [(q, (stored[q]["tickers"].get(t) or [None])[0]) for q in quarters]
            say("%s: %d of %d quarters; holders %s" % (t, sum(1 for _q, n in row if n), len(quarters), row))
        xom = sum(1 for q in quarters if stored[q]["tickers"].get("XOM"))
        check(xom >= len(quarters) - 1, "Exxon Mobil is in %d of %d quarters" % (xom, len(quarters)))
        anet = sum(1 for q in quarters if stored[q]["tickers"].get("ANET"))
        check(anet >= len(quarters) - 1, "Arista Networks is in %d of %d quarters" % (anet, len(quarters)))
        blob = json.dumps({q: stored[q].get("joined_by_name") for q in quarters})
        check(not [w_ for w_ in blob.replace('"', " ").replace(",", " ").split() if len(w_) == 9 and any(c.isdigit() for c in w_) and w_.isalnum() and w_.isupper()], "no identifier stands among the names joined")
        r.kv(failed_checks=len(fails), quarters_written=written, exxon_quarters=xom, arista_quarters=anet, quarters=len(quarters))
        if fails:
            raise SystemExit(1)
        r.ok("the older quarters are kept under the rule; the function writes the ticker files at its own run")


if __name__ == "__main__":
    main()
