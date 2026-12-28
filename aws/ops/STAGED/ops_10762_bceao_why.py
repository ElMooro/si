"""ops 10762 (watchlist task): why the BCEAO rows came back empty in ops 10759: reads national-stats again for BCEAO with its log, then
prints the publisher's status line and its bank, and rebuilds its library series. Nothing else is changed."""
import base64
import gzip
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
B = "justhodl-dashboard-live"


def main():
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=905, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_10762_bceao_why") as r:
        x = lam.invoke(FunctionName="justhodl-national-stats", LogType="Tail", Payload=json.dumps({"only": ["ns-bceao"], "force": True}).encode())
        tail = base64.b64decode(x.get("LogResult") or "").decode("utf-8", "replace")
        r.log("natstats %s | %s" % (x["Payload"].read()[:500], tail[-3000:].replace("\n", " | ")))
        st = json.loads(s3.get_object(Bucket=B, Key="data/national-stats.json")["Body"].read())
        for p in st.get("publishers") or []:
            if p.get("slug") == "ns-bceao":
                r.log("STATUS %s" % json.dumps(p)[:1500])
        try:
            bank = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key="data/warm/natstats/ns-bceao/series.json.gz")["Body"].read()))
            for s in bank.get("series") or []:
                r.log("SER %s %s %s" % (s["id"], len(s.get("obs") or []), (s.get("obs") or [])[-3:]))
        except Exception as e:  # noqa: BLE001
            r.log("no bank %r" % e)
        r.log("provider-series %s" % lam.invoke(FunctionName="justhodl-provider-series", Payload=json.dumps({"providers": ["ns-bceao"], "no_chain": True}).encode())["Payload"].read()[:500])
        r.ok("done")


if __name__ == "__main__":
    main()
