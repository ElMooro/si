"""ops 15721 - read Taiwan's added table (currency outside banks), rebuild its provider series, then wire the blank ECONOMICS watchlist rows the
second round answers (reviewed by hand, ops_15721_picks.json) with ops_10370's own routine: alias map backed up, rows read back, silent ones out."""
import importlib.util as iu
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=905, retries={"max_attempts": 0}))
    for fn, ev in (("justhodl-national-stats", {"only": ["ns-taiwan"]}), ("justhodl-provider-series", {"providers": ["ns-taiwan", "ns-taiwan-stats", "ns-russia"], "no_chain": True})):
        print(fn, lam.invoke(FunctionName=fn, Payload=json.dumps(ev).encode())["Payload"].read()[:400])
    spec = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    W = iu.module_from_spec(spec)
    spec.loader.exec_module(W)
    sys.argv = [sys.argv[0], "--picks", str(ROOT / "aws/ops/STAGED/ops_15721_picks.json")]
    W.main()


if __name__ == "__main__":
    main()
