#!/usr/bin/env python3
"""ops 18025 - every mapping of scripts/direct_sources/families.py against FRED's full history, and the Fed's new debt service
file. Public reads and the private FRED working file; writes only the report. Prints no keys."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts" / "direct_sources"))
import boto3
import check_families as CF
import match as M
import urllib.request

B = "justhodl-dashboard-live"
s3, ssm = boto3.client("s3", region_name="us-east-1"), boto3.client("ssm", region_name="us-east-1")


def get(u):
    with urllib.request.urlopen(urllib.request.Request(u, headers=M.UA), timeout=300) as r:
        return r.read()


def main():
    from ops_report import report
    with report("ops_18025_families") as r:
        fred = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key="data/warm/fred-direct/_fred_now.json.gz")["Body"].read()))
        m = json.loads((ROOT / "aws/lambdas/justhodl-direct-sources/source/ds_map.json").read_text())
        key = ssm.get_parameter(Name="/justhodl/bea-api-key", WithDecryption=True)["Parameter"]["Value"]
        r.section("families")
        CF.main(fred, set(m["series"]) | set(m["calc"]), get, s3, B, key, r.lines.append)
        r.section("debt service")
        for u in (M.FRB % "DSR", "https://www.federalreserve.gov/releases/dsr/"):
            try:
                b = get(u)
                if b[:2] == b"PK":
                    r.lines.append("- DSR: %s" % [(k, o[0], o[-2:]) for k, o in M.R.frb(b)][:12])
                else:
                    r.lines.append("- %s %d %s" % (u, len(b), " ".join(b.decode("latin-1").split())[1500:4500]))
            except Exception as e:  # noqa: BLE001
                r.lines.append("- %s %r" % (u, e))


if __name__ == "__main__":
    main()
