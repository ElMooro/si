"""ops 10765 (watchlist task): (1) takes out of Taiwan's statistics bank the index readings of 0 that stand for a month not yet published
(the industrial production table added today carried one for December 2026); a copy of the bank is kept first; (2) wires Burkina Faso's
capacity utilisation row again, whose first read in ops 10763 met a passing HTTP 500 while the seven others answered."""
import gzip
import importlib.util as iu
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
K = "data/warm/natstats/ns-taiwan-stats/series.json.gz"


def main():
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    raw = s3.get_object(Bucket=B, Key=K)["Body"].read()
    s3.put_object(Bucket=B, Key="data/backups/natstats-taiwan-before-10765-%d.json.gz" % time.time(), Body=raw)
    bank = json.loads(gzip.decompress(raw))
    gone = []
    for s in bank.get("series") or []:
        if s.get("unit") == "Index":
            keep = [o for o in s.get("obs") or [] if o[1] != 0]
            if len(keep) != len(s.get("obs") or []):
                gone.append((s["id"], len(s["obs"]) - len(keep), [o[0] for o in s["obs"] if o[1] == 0][:4]))
                s["obs"] = keep
    if gone:
        s3.put_object(Bucket=B, Key=K, Body=gzip.compress(json.dumps(bank, ensure_ascii=False, separators=(",", ":")).encode(), 6, mtime=0), ContentType="application/json", CacheControl="no-store")
    print("zero readings taken out:", gone)
    import boto3 as _b
    lam = _b.client("lambda", region_name="us-east-1")
    print("provider-series", lam.invoke(FunctionName="justhodl-provider-series", Payload=json.dumps({"providers": ["ns-taiwan-stats", "ns-bceao"], "no_chain": True}).encode())["Payload"].read()[:300])
    spec = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    w70 = iu.module_from_spec(spec)
    spec.loader.exec_module(w70)
    sys.argv = [sys.argv[0], "--picks", "aws/ops/STAGED/ops_10765_picks.json"]
    w70.main()


if __name__ == "__main__":
    main()
