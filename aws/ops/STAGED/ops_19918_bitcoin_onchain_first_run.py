#!/usr/bin/env python3
"""ops 19918 - the Bitcoin on-chain engine's first real run in the cloud, then its bank goes into the library and search (provider "bitview"), and the crypto home page and tool
verdicts read it. Khalid, 2026-12-31 22:52 UTC: "all the crypto data from all the top crypto paltforms that my system dont have". Prints counts and today's readings only."""
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))
from ops_report import report  # noqa: E402
import boto3  # noqa: E402
from botocore.config import Config  # noqa: E402

LAM = boto3.client("lambda", "us-east-1", config=Config(read_timeout=890, retries={"max_attempts": 0}))
S3 = boto3.client("s3", "us-east-1")
B = "justhodl-dashboard-live"


def get(k):
    b = S3.get_object(Bucket=B, Key=k)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


with report("ops_19918_bitcoin_onchain_first_run") as r:
    bad = 0
    todo = [("justhodl-bitcoin-onchain", {}), ("justhodl-provider-series", {"providers": ["bitview"], "no_chain": True}), ("justhodl-data-library", {}), ("justhodl-search-library", {}),
            ("justhodl-crypto-markets", {}), ("justhodl-crypto-desk", {}), ("justhodl-tool-verdicts", {})]
    if len(sys.argv) > 1:
        todo = [t for t in todo if t[0].replace("justhodl-", "") in sys.argv[1:]]
    for f, e in todo:
        t = time.time()
        try:
            x = LAM.invoke(FunctionName=f, Payload=json.dumps(e).encode())
            p = x["Payload"].read().decode()
            ok = not x.get("FunctionError")
        except Exception as ex:  # noqa: BLE001
            ok, p = False, repr(ex)
        bad += not ok
        r.log("%s %s %.0f s %s" % ("OK" if ok else "FAIL", f, time.time() - t, p[:700]))
    st = get("data/warm/bitview/series.json.gz")
    r.log("bank %s series in %d parts to %s" % (st["n"], len(st["parts"]), st["as_of"]))
    h, c, n = (get("data/bitcoin-%s.json" % k) for k in ("holders", "cycle", "network"))
    r.log("HOLD %s" % h["now"])
    r.log("CYCLE %s edge %d hint %d of %d; on: %s" % (c["line"], c["edge"], c["hint"], c["n_tests"], [x["n"] for x in c["rows"] if x["state"] != "middle"]))
    r.log("NET %s" % {k: v for k, v in n["now"].items() if k != "rate"})
    m = get("data/crypto-mood.json")
    r.log("mood notes %s" % m.get("notes"))
    try:
        rows = [x for x in get("data/library/x/search.json.gz")["rows"] if x[-1] == "bitview"]
        r.log("library series %d: %s" % (len(rows), [(x[0], x[1]) for x in rows[::max(1, len(rows) // 12)]]))
        bad += len(rows) < 500
    except Exception as ex:  # noqa: BLE001
        r.log("library list not read: %r" % ex)
    assert not bad
