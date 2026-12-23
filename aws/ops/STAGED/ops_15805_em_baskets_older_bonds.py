#!/usr/bin/env python3
"""ops 15805 - the 2008-2014 bond holdings go into the engine's private bank and the baskets are worked out again (Khalid Dec 23 03:47 UTC).

ops 15804 fetched the months whose files carry the country in place of the sector.  Here they are read with the engine's own
reader (1.2.0) and added to em-baskets-bank/v1/h/EMB and EMHY (copies of both kept beside them first); then the engine runs once
and provider series rebuilds the search and chart series.  Prints no keys."""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws/lambdas/justhodl-em-baskets/source"))
import eb_holdings as H  # noqa: E402

NAME, FN, BUCKET, BANK, T0 = "ops_15805_em_baskets_older_bonds", "justhodl-em-baskets", "justhodl-dashboard-live", "em-baskets-bank/v1/h/", time.time()


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    fails = []
    want = re.search(r'VERSION = "[^"]+", "([^"]+)"', (ROOT / "aws/lambdas" / FN / "source/lambda_function.py").read_text()).group(1)
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1800])
            if not ok:
                fails.append(text)
            return ok
        s3 = boto3.client("s3", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=620, retries={"max_attempts": 0}))

        def doc(k):
            raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def put(k, d):
            s3.put_object(Bucket=BUCKET, Key=k, Body=gzip.compress(json.dumps(d, separators=(",", ":")).encode(), 6), ContentType="application/gzip")

        def deployed():
            try:
                g = lam.get_function(FunctionName=FN)
                z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
                return g["Configuration"].get("LastUpdateStatus") == "Successful" and '"%s"' % want in z.read("lambda_function.py").decode()
            except Exception:  # noqa: BLE001
                return False
        banks = {f: doc(BANK + f + ".json.gz") for f in ("EMB", "EMHY")}
        known = H.labels(banks.values())
        for f, bank in banks.items():
            q, n = doc("data/em-baskets/_dev/holes_%s.json.gz" % f), 0
            put(BANK + f + ".before-15805.json.gz", bank)
            for m, x in q["m"].items():
                if m in H.NOTHING or not x.get("rows"):
                    continue
                pay = {k: {"value": [row[i] for row in x["rows"]]} for i, k in enumerate(q["cols"])}
                pay["asOfDate"] = {"value": x["asOf"]}
                day, rows, odd = H.read({"componentsByNameMap": {"holdings": {"containersByNameMap": {"all": {"dataPointsByNameMap": pay}}}}}, known)
                if odd:
                    r.log("%s %s not known: %s" % (f, m, odd))
                if rows:
                    bank[day] = rows
                    n += 1
            put(BANK + f + ".json.gz", bank)
            ms = {d[:7] for d in bank}
            check(n > 20, "%s: %d months added, %d days kept, %d months" % (f, n, len(bank), len(ms)))
        while not deployed() and time.time() - T0 < 900:
            time.sleep(15)
        check(deployed(), "%s %s is deployed" % (FN, want))
        a = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=b"{}")
        out = a["Payload"].read().decode()
        r.log(base64.b64decode(a.get("LogResult", "")).decode()[-1500:])
        if not check(not a.get("FunctionError"), "the run finished: %s" % out[:1500]):
            sys.exit(1)
        d = doc("data/em-baskets.json")
        for k in d["order"]:
            x = d["lines"][k]
            r.log("%s | %s | now %s on %s | since %s, daily %s | %s | n %s (first %s)" % (k, x["short"], x["v"], x["date"], x["from"], x["daily_from"], json.dumps(x["moves"]), x.get("n"), x.get("n_first")))
        r.log(json.dumps({k: {n: [t["now"], t["verdict"]] for n, t in v.items()} for k, v in d["tests"].items()}))
        check(d["lines"]["FMUSD"]["from"] <= "2012-06" and d["lines"]["EMXUSD"]["from"] <= "2008-01", "bond baskets now begin %s and %s" % (d["lines"]["FMUSD"]["from"], d["lines"]["EMXUSD"]["from"]))
        check(all(c["corr"] >= 0.8 for c in d["checks"]), "against other publishers: %s" % json.dumps(d["checks"]))
        r.log("read: %s | notes: %s" % (" ".join(d["read"]), json.dumps(d["notes"])))
        t1 = datetime.now(timezone.utc).isoformat()
        lam.invoke(FunctionName="justhodl-provider-series", InvocationType="Event", Payload=json.dumps({"providers": ["embaskets"], "force": True}).encode())
        v = {}
        while time.time() - T0 < 1500:
            time.sleep(10)
            v = (doc("data/library/x/index.json").get("providers") or {}).get("embaskets") or {}
            if (v.get("built_at") or "") > t1:
                break
        check(v.get("status") == "built" and (v.get("built_at") or "") > t1, "search and chart: %s series" % v.get("series"))
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
