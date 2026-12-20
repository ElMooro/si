"""ops 10350 - READ-ONLY. Which TradingView ECONOMICS codes the system's own Trading Economics feed (data/te-feed.json,
justhodl-te-feed, paid key already on file) carries, for the missing-ticker list Khalid asked for on Dec 20 ("Make a full
list of them and where we would get them from").  Embeds the feed's code list (codes only, no values) and its state."""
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
    s3 = boto3.client("s3")
    with report("ops_10350_te_feed_keys") as r:
        o = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/te-feed.json")
        d = json.loads(o["Body"].read())
        meta = {k: v for k, v in d.items() if not isinstance(v, (dict, list))}
        data = d.get("prices") or {}
        keys = sorted(data) if isinstance(data, dict) else []
        sample = data.get(keys[0]) if keys else None
        r.kv(last_modified=o["LastModified"].isoformat()[:19], codes=len(keys), countries_done=len(d.get("countries_done") or []) if isinstance(d.get("countries_done"), list) else d.get("countries_done"), swept_now=str(d.get("swept_now"))[:80])
        r.log("meta: %s" % json.dumps(meta)[:600])
        r.log("first codes: %s" % keys[:30])
        r.log("one entry's fields: %s" % (sorted(sample) if isinstance(sample, dict) else type(sample).__name__))
        A.embed(r, "tekeys", keys)
        r.ok("te-feed: %d codes" % len(keys))


if __name__ == "__main__":
    main()
