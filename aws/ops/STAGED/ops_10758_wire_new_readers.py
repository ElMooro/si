"""ops 10758 (watchlist task): builds the library series of the three new national-stats publishers once provider-series knows them,
then wires the four rows whose figures equal TradingView's (Poland deposit rate, UK net secured lending, Hong Kong business outlook,
EU gas imports from Russia) with ops_10370's own routine: alias map backed up, each row read back, a silent one taken out."""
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
NEW = ["ns-poland-nbp", "ns-uk-boe", "ns-hong-kong-csd"]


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
    print("provider-series", lam.invoke(FunctionName="justhodl-provider-series", Payload=json.dumps({"providers": NEW, "no_chain": True}).encode())["Payload"].read()[:500])
    spec = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    w70 = iu.module_from_spec(spec)
    spec.loader.exec_module(w70)
    sys.argv = [sys.argv[0], "--picks", "aws/ops/STAGED/ops_10758_picks.json"]
    w70.main()


if __name__ == "__main__":
    main()
