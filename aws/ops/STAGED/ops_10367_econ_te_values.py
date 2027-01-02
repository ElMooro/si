"""ops 10367 - READ-ONLY.  The 935 blank ECONOMICS watchlist rows (Dec 20 recount): dump the last value the system's
Trading Economics feed holds for each (data/te-feed.json prices: asof/cat/unit/value) so free official series can be
checked against it before wiring (Khalid Dec 20: "The economic figures fred and ecb should have").  Also dumps the
free_lanes alias entries those rows already carry, if any."""
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    import boto3
    import importlib.util as iu
    from ops_report import report
    spec = iu.spec_from_file_location("embedmod", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    A = iu.module_from_spec(spec)
    spec.loader.exec_module(A)
    ids = json.loads((ROOT / "aws/ops/STAGED/ops_10367_econ_rows.json").read_text())
    s3 = boto3.client("s3")
    with report("ops_10367_econ_te_values") as r:
        d = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/te-feed.json")["Body"].read())
        prices = d.get("prices") or {}
        am = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/warm/free-lanes/alias-map.json")["Body"].read())
        amap = am.get("map", am) if isinstance(am, dict) else {}
        out, have = {}, {}
        for i in ids:
            c = i.split(":", 1)[1]
            if c in prices:
                out[c] = prices[c]
            if i in amap:
                have[i] = amap[i]
        r.kv(rows=len(ids), with_te_value=len(out), with_alias=len(have))
        A.embed(r, "te", out)
        A.embed(r, "have", have)
        r.ok("%d of %d rows have a Trading Economics value to check against" % (len(out), len(ids)))


if __name__ == "__main__":
    main()
