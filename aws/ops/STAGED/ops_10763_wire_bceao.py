"""ops 10763 (watchlist task; ops 10759 again after its reader came back empty): once national-stats 1.2.9 and provider-series know BCEAO, reads its newest quarterly bulletin,
builds the library series and wires the eight West African capacity utilisation rows (each equal to TradingView's for 2026 Q2) with ops_10370's own routine: alias map backed up, each row read back, a silent one taken out."""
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
NEW = ["ns-bceao"]


def main():
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=905, retries={"max_attempts": 0}))
    src = ROOT / "aws/lambdas/justhodl-provider-series/source/adapters.py"
    t = time.time()
    while True:
        g = lam.get_function(FunctionName="justhodl-provider-series")
        z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
        if g["Configuration"].get("LastUpdateStatus") == "Successful" and z.read("adapters.py") == src.read_bytes():
            break
        if time.time() - t > 2100:
            sys.exit("provider-series is not the committed one yet")
        time.sleep(20)
    ns = ROOT / "aws/lambdas/justhodl-national-stats/source"
    t = time.time()
    while True:
        g = lam.get_function(FunctionName="justhodl-national-stats")
        z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
        if g["Configuration"].get("LastUpdateStatus") == "Successful" and z.read("ns_more.py") == (ns / "ns_more.py").read_bytes() and z.read("lambda_function.py") == (ns / "lambda_function.py").read_bytes():
            break
        if time.time() - t > 2100:
            sys.exit("national-stats is not the committed one yet")
        time.sleep(20)
    print("natstats", lam.invoke(FunctionName="justhodl-national-stats", Payload=json.dumps({"only": NEW, "force": True}).encode())["Payload"].read()[:400])
    import boto3 as _b
    st = json.loads(_b.client("s3").get_object(Bucket="justhodl-dashboard-live", Key="data/national-stats.json")["Body"].read())
    print("status", [(p.get("series"), p.get("errors")) for p in st.get("publishers") or [] if p.get("slug") == "ns-bceao"])
    print("provider-series", lam.invoke(FunctionName="justhodl-provider-series", Payload=json.dumps({"providers": NEW, "no_chain": True}).encode())["Payload"].read()[:500])
    spec = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    w70 = iu.module_from_spec(spec)
    spec.loader.exec_module(w70)
    sys.argv = [sys.argv[0], "--picks", "aws/ops/STAGED/ops_10759_picks.json"]
    w70.main()


if __name__ == "__main__":
    main()
