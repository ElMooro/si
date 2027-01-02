#!/usr/bin/env python3
"""ops 15737 - read the four publishers changed since the first run (Kazakhstan, Latin America, the Bundesbank, New Zealand), rebuild their provider
series, then wire the blank ECONOMICS watchlist rows the third round answers (reviewed by hand, ops_15737_picks.json, then ops_15739_picks.json) with ops_10370's own
routine: alias map backed up, rows read back, silent ones out."""
import base64
import importlib.util as iu
import io
import json
import pathlib
import sys
import time
import urllib.request
import zipfile

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NEW = ["ns-germany-bundesbank", "ns-new-zealand", "ns-latin-america", "ns-mongolia"]
WRONG = ["ECONOMICS:MNMPRYY"]                                              # wired to grain mills, month on month, at 05:21 UTC on Dec 23
HEAVY = ["ns-imf-prices", "ns-imf-money", "ns-imf-trade", "ns-imf-gdp", "ns-un-accounts", "ns-ilo", "ns-africa", "ns-world-gem", "ns-uk-ons"]


def main():
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=905, retries={"max_attempts": 0}))
    src = ROOT / "aws/lambdas/justhodl-national-stats/source"
    t = time.time()
    while True:
        g = lam.get_function(FunctionName="justhodl-national-stats")
        z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
        if g["Configuration"].get("LastUpdateStatus") == "Successful" and all(z.read(f.name) == f.read_bytes() for f in list(src.glob("ns_*")) + [src / "lambda_function.py"]):
            break
        if time.time() - t > 2100:
            sys.exit("the function is not the committed one yet")
        time.sleep(20)
    for ev in ({"only": NEW + HEAVY, "force": True}, {"only": HEAVY}):         # the heaviest day there can be, then an ordinary one: the memory each takes
        x = lam.invoke(FunctionName="justhodl-national-stats", LogType="Tail", Payload=json.dumps(ev).encode())
        tail = base64.b64decode(x.get("LogResult") or "").decode("utf-8", "replace")
        print(x["Payload"].read()[:300], tail[tail.find("REPORT"):][50:260])
    for fn, ev in (("justhodl-provider-series", {"providers": NEW, "no_chain": True}),):
        print(fn, lam.invoke(FunctionName=fn, Payload=json.dumps(ev).encode())["Payload"].read()[:500])
    spec = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    W = iu.module_from_spec(spec)
    spec.loader.exec_module(W)
    s3 = boto3.client("s3", region_name="us-east-1")
    P = iu.spec_from_file_location("p79", ROOT / "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    p = iu.module_from_spec(P)
    P.loader.exec_module(p)
    cur = json.loads(s3.get_object(Bucket=p.BUCKET, Key=p.MAP_KEY)["Body"].read())
    s3.put_object(Bucket=p.BUCKET, Key="data/backups/alias-map-before-15737-%d.json" % time.time(), Body=json.dumps(cur).encode(), ContentType="application/json")
    for k in WRONG:
        print("taken out", k, cur["map"].pop(k, None))
    s3.put_object(Bucket=p.BUCKET, Key=p.MAP_KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
    sys.argv = [sys.argv[0], "--picks", str(ROOT / "aws/ops/STAGED/ops_15739_picks.json")]
    W.main()


if __name__ == "__main__":
    main()
