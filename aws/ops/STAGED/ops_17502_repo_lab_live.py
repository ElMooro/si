#!/usr/bin/env python3
"""ops 17502 - the repo page's engine live (Khalid Dec 24 14:44 UTC: "Same for Repo engine enhance it and add as many visuals as
needed"): one run of the new code, then its figures beside the New York Fed's and FRED's own."""
from pathlib import Path
import base64
import gzip
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
FN, BUCKET, NYF = "justhodl-repo-market", "justhodl-dashboard-live", "https://markets.newyorkfed.org/api"


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    fails = []
    with report("ops_17502_repo_lab_live") as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
        s3 = boto3.client("s3", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=650, retries={"max_attempts": 0}))

        def read(k):
            b = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b), len(b)

        def web(u):
            with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) Chrome/131.0"}), timeout=60) as x:
                return json.loads(x.read())
        # the same code and settings as the deployment that waits behind other runs
        import _lambda_deploy_helpers as H
        z = H.build_zip(ROOT / "aws" / "lambdas" / FN / "source")

        def settle():
            for _ in range(40):
                time.sleep(3)
                q = lam.get_function_configuration(FunctionName=FN)
                if q.get("LastUpdateStatus") in (None, "Successful") and q.get("State") == "Active":
                    return q
            return q

        def put(call, **kw):
            for _ in range(8):
                try:
                    return call(FunctionName=FN, **kw)
                except lam.exceptions.ResourceConflictException:
                    time.sleep(10)
        put(lam.update_function_code, ZipFile=z)
        settle()
        put(lam.update_function_configuration, MemorySize=1536, Timeout=600)
        c = settle()
        check(c["MemorySize"] == 1536 and c["Timeout"] == 600, "new settings in place: %s MB, %s s, code of %s" % (c["MemorySize"], c["Timeout"], c["LastModified"]))
        t = time.time()
        x = lam.invoke(FunctionName=FN, Payload=b"{}", LogType="Tail")
        body, log = x["Payload"].read().decode(), base64.b64decode(x["LogResult"]).decode("utf-8", "replace")
        r.log("ran %.0f s: %s" % (time.time() - t, body[:900]))
        r.log(" ".join(q for q in log.splitlines() if q.startswith("REPORT"))[:400])
        m = re.search(r"Billed Duration: (\d+) ms", log)
        lab = json.loads(json.loads(body).get("body") or "{}").get("lab") or {}
        check(lab.get("ok") is True and not x.get("FunctionError"), "the picture part was written")
        if m:
            r.log("a month of daily runs: $%.3f" % (int(m[1]) / 1000 * 1.5 * 30.4 * 0.0000166667))
        d, n = read("data/repo-lab.json")
        h, k = read("data/repo-lab/history.json")
        desk, _ = read("data/repo-market.json")
        r.log("sizes %d and %d bytes; notes %s; say %s" % (n, k, d["notes"], d["say"]))
        r.log("events %s" % json.dumps([[e["date"], e["kind"], e["name"], d["meter"][e["id"]]["before"], d["meter"][e["id"]]["after"], d["meter"][e["id"]]["n"]] for e in d["events"]]))
        r.log("now %s; books %s" % (d["meter"]["now"], {a: [len(b["names"]), b["days"][-1], b.get("missing")] for a, b in d["books"].items()}))
        r.log("tests %s" % json.dumps([[q["name"], q["held"], q["one"].get("odds"), q["one"].get("usual"), q["two"].get("odds"), q["two"].get("usual")] for q in d["tests"]["rows"]]))
        r.log("falls %s" % json.dumps(d["falls"][-3:]))
        check(desk["generated_at"] if "generated_at" in desk else True, "the old desk's feed is still written")
        # beside the publishers' own figures
        lad = {q["id"]: q for q in d["ladder"]}
        for i, u in (("SOFR", "secured/sofr"), ("TGCR", "secured/tgcr"), ("BGCR", "secured/bgcr"), ("EFFR", "unsecured/effr"), ("OBFR", "unsecured/obfr")):
            o = web(NYF + "/rates/%s/last/1.json" % u)["refRates"][0]
            a = [lad[i].get(z) for z in ("date", "rate", "p1", "p25", "p75", "p99", "bn")]
            b = [o["effectiveDate"], o["percentRate"], o["percentPercentile1"], o["percentPercentile25"], o["percentPercentile75"], o["percentPercentile99"], o["volumeInBillions"]]
            check(a == b, "%s: page %s, New York Fed %s" % (i, a, b))
        ops = {q[0]: q for q in d["ops"]}
        res = web(NYF + "/rp/results/search.json?startDate=%s&endDate=%s" % (d["ops"][-15][0], d["ops"][-1][0]))["repo"]["operations"]
        same = bad = 0
        for day in sorted({o["operationDate"] for o in res}):
            took = sum(o["totalAmtAccepted"] for o in res if o["operationDate"] == day and o["operationType"].startswith("Rev") and o["operationMethod"] == "Fixed Rate") / 1e9
            lent = sum(o["totalAmtAccepted"] for o in res if o["operationDate"] == day and o["operationType"] == "Repo") / 1e9
            q = ops.get(day)
            if q and abs((q[4] or 0) - took) < 0.002 and abs((q[1] or 0) + (q[2] or 0) + (q[3] or 0) - lent) < 0.003:
                same += 1
            else:
                bad += 1
                r.log("%s: page %s, New York Fed lent %.3f took %.3f" % (day, q, lent, took))
        check(same >= 8 and not bad, "Fed operations: %d days equal, %d not" % (same, bad))
        T = {q["id"]: q for q in d["table"]}
        old, _ = read("data/warm/nyfed-research/dealer-fails-history.json")
        for c, i in (("treasury.deliver", "NYPD-PD_AFtD_T-A"), ("mbs.deliver", "NYPD-PD_AFtD_AG_MBS-A")):
            b, _ = read("data/repo-history/%s.json" % i)
            b = dict(zip(b["dates"], b["values"]))
            both = [(w, v / 1e3, b[w] / 1e9) for w, v in zip(old["weeks"], old["values"][c]) if w in b and v is not None and b[w] is not None]
            check(len(both) > 500 and sum(1 for q in both if abs(q[1] - q[2]) > 0.002) <= 0.01 * len(both), "failed deliveries %s: %d common weeks, %d differ" % (c, len(both), sum(1 for q in both if abs(q[1] - q[2]) > 0.002)))
        for i in ("gap", "ft", "dw", "sw", "spare", "uk", "ca", "rrp", "tri", "SPX"):
            r.log("%s: %s" % (i, {z: T[i].get(z) for z in ("v", "date", "year", "hi", "hi_day", "first", "rank")}))
        first = {i: q["d0"] for i, q in h["series"].items()}
        check(len(first) >= 23 and T["uk"]["first"] == "1996-01-04", "%d series in the history file" % len(first))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
