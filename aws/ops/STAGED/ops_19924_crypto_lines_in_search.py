#!/usr/bin/env python3
"""ops 19924 - the crypto pages' own lines go into the library and search (provider "cryptodesk"), with the day's option trades. Khalid, 2026-12-31 22:52 UTC: "all the crypto data from
all the top crypto paltforms that my system dont have". Prints ids, the last value of each line, counts."""
from pathlib import Path
import gzip
import json
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "aws/ops"))
from ops_report import report  # noqa: E402
import boto3  # noqa: E402
from botocore.config import Config  # noqa: E402

LAM = boto3.client("lambda", "us-east-1", config=Config(read_timeout=890, retries={"max_attempts": 0}))
S3 = boto3.client("s3", "us-east-1")


def get(k):
    b = S3.get_object(Bucket="justhodl-dashboard-live", Key=k)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


with report("ops_19924_crypto_lines_in_search") as r:
    bad = 0
    for f, e in [("justhodl-bitcoin-onchain", {}), ("justhodl-crypto-radar", {}), ("justhodl-crypto-markets", {}), ("justhodl-crypto-desk", {}), ("justhodl-provider-series", {"providers": ["cryptodesk"], "no_chain": True, "force": True}), ("justhodl-data-library", {}), ("justhodl-search-library", {}), ("justhodl-tool-verdicts", {})]:
        if len(sys.argv) > 1 and f.replace("justhodl-", "") not in sys.argv[1:]:
            continue
        t = time.time()
        try:
            x = LAM.invoke(FunctionName=f, Payload=json.dumps(e).encode())
            p, ok = x["Payload"].read().decode(), not x.get("FunctionError")
        except Exception as ex:  # noqa: BLE001
            p, ok = repr(ex), False
        bad += not ok
        r.log("%s %s %.0f s %s" % ("OK" if ok else "FAIL", f, time.time() - t, p[:500]))
    s = get("data/warm/crypto-desk/series.json.gz")["series"]
    r.log("lines %d: %s" % (len(s), [(q["id"], q["unit"], q["obs"][0][0], q["obs"][-1]) for q in s]))
    o = get("data/crypto-options-desk.json")["coins"]
    for c in o:
        t = o[c].get("tape") or {}
        r.log("%s trades %s" % (c, {k: v for k, v in t.items() if k not in ("big", "keep")}))
        r.log("%s largest %s" % (c, (t.get("big") or [])[:4]))
        bad += not t
    n = sum(1 for x in get("data/library/x/search.json.gz")["rows"] if x[-1] == "cryptodesk")
    r.log("in search: %d" % n)
    h = get("data/bitcoin-holders.json")["now"]
    r.log("holders jump %s lth_m %s" % (h.get("jump"), h["lth_m"]))
    assert not bad and n >= 40
