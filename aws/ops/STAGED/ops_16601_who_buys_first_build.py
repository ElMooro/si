"""ops 16601 (Nasdaq data task, Khalid Dec 24 00:10 UTC): after the Sharadar history load, check the private bank (counts only),
compare one day asked from Sharadar's service with the same day from its bulk file, then build data/who-buys.json here on the
runner with the engine's own code (its Lambda deploy waits behind a long fleet deploy). Prints counts, shares and the tested
record, never a licensed row."""
import json
import pathlib
import sys
import time
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-who-buys/source"):
    sys.path.insert(0, str(ROOT / p))


def main():
    from ops_report import report
    import lambda_function as L
    import sharadar_bank as B
    with report("ops_16601_who_buys_first_build") as r:
        s3 = B.s3c()
        st = B.state(s3)
        h = st.get("history") or {}
        for k, v in h.items():
            r.log("history %s: %s" % (k, json.dumps(v)))
        day = st.get("sep_last_day")
        old = B.get_json(s3, B.day_key("sep", day), {}) or {}
        api = {x["ticker"]: [B.num(x.get(c)) for c in B.SEP_COLS] for x in B.query("SEP", {"date.gte": day, "date.lte": day})}
        same = sum(1 for t in api if old.get(t) == api[t])
        r.kv(day=day, bulk_names=len(old), service_names=len(api), equal=same)
        (r.ok if api and same >= 0.97 * len(api) else r.warn)("service and bulk agree on %d of %d names" % (same, len(api)))
        t0 = time.time()
        d = L.build(s3, datetime.now(timezone.utc))
        r.kv(seconds=round(time.time() - t0), ok=d["ok"], counts=json.dumps(d["counts"]))
        r.log("now %s" % json.dumps(d["now"]))
        for k, v in d["record"].items():
            r.log("RECORD %s %s picks %s | %s | whole %s" % (k, v["verdict"], v["avg_picks"], v.get("words"), json.dumps(v.get("whole"))))
        r.log("timing %s" % json.dumps(d["timing"]))
        for x in [y for y in d["board"] if y["read"] in ("both", "leaving") or y["held"]][:40]:
            r.log("%-6s %-26s %-9s ins %s (%s/%s) funds %s %s own %s retail %s" % (x["t"], (x["name"] or "")[:26], x["read"], x["ins"], x["ib"], x["is"], x["fund"], x["fy"], (x["nb"], x["mv"], x["own"]), x["retail"]))
        for x in d["etfs"][:12]:
            r.log("ETF %s h %s y %s q %s put %s" % (x["t"], x["h"], x["fy"], (x["nb"], x["mv"]), x["put"]))
        hist = json.loads(s3.get_object(Bucket=L.BUCKET, Key=L.HIST)["Body"].read())
        r.log("months %s" % json.dumps(hist["months"][::12]))
        r.log("quarters %s" % json.dumps(hist["quarters"][::3]))
        (r.ok if d["ok"] else r.fail)("first build %s" % ("published" if d["ok"] else "too thin"))
        if not d["ok"]:
            sys.exit(1)


if __name__ == "__main__":
    main()
