"""ops 10785 - read only: which input the Dec 29 smart money footprints run lacked, so its ETF table fell from about
4,000 to 2,844 rows and lost TQQQ, SQQQ and most 3x funds.

Reads the age of each input footprints reads, its own sources block, and which legs the ETF rows carry now and in the
Dec 28 copy. Changes nothing. Desktop thread claims ops 10780-10799; 10780-10785 used.
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_10785_footprints_inputs_read"
B = "justhodl-dashboard-live"
KEYS = ("data/campaign-scan/tape.json", "data/campaign-scan.json", "data/institutions/stocks.json", "data/institutions.json",
        "data/fund-owners/stocks.json", "data/etf-universe/funds.json", "data/ownership-feed/stocks.json",
        "data/dark-pool-weekly/stocks.json", "data/smart-money-footprints.json")


def legs(doc):
    cols = doc.get("columns") or []
    ix = {c: i for i, c in enumerate(cols)}
    out = {}
    for k in ("s_tape", "s_flows", "s_inst13f", "s_funds", "s_short"):
        if k in ix:
            out[k] = sum(1 for r in doc.get("rows") or [] if r[ix[k]] is not None)
    out["rows"] = len(doc.get("rows") or [])
    return out


def main():
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("Inputs")
        for k in KEYS:
            try:
                o = s3.head_object(Bucket=B, Key=k)
                r.ok("%s %s %d" % (k, o["LastModified"], o["ContentLength"]))
            except Exception as e:
                r.warn("%s %s" % (k, str(e)[:120]))
        try:
            vs = s3.list_object_versions(Bucket=B, Prefix="data/campaign-scan/tape.json", MaxKeys=6).get("Versions") or []
            for v in vs[:6]:
                r.ok("tape copy %s %d" % (v["LastModified"], v["Size"]))
        except Exception as e:
            r.warn(str(e)[:120])
        fp = json.loads(s3.get_object(Bucket=B, Key="data/smart-money-footprints.json")["Body"].read())
        r.kv(generated=fp.get("generated_at"), keys=",".join(fp.keys())[:300])
        for k in ("sources", "inputs", "quality", "stale"):
            if k in fp:
                r.ok("%s %s" % (k, json.dumps(fp[k])[:1500]))
        r.heading("ETF table legs")
        vs = [v for v in (s3.list_object_versions(Bucket=B, Prefix="data/smart-money-footprints/etfs.json", MaxKeys=4).get("Versions") or [])
              if v["Key"] == "data/smart-money-footprints/etfs.json"]
        for v in vs[:2]:
            d = json.loads(s3.get_object(Bucket=B, Key=v["Key"], VersionId=v["VersionId"])["Body"].read())
            r.ok("%s %s" % (v["LastModified"], json.dumps(legs(d))))
        r.ok("read done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
