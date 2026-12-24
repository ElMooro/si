"""ops 16801 (fold the weak institutional pages): read-only; trimmed copies of public documents, packed into the report for the tests' fixtures."""
import base64
import gzip
import json
import pathlib
import sys

import boto3

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"
DOCS = {"data/whales.json": 14, "data/institutions.json": 14, "data/institutions/m/1067983.json": 200, "data/institutions/m/1166559.json": 12, "data/institutions/m/1336528.json": 40, "data/institutions/m/2045724.json": 100,
        "data/ownership-feed.json": 25, "data/insider-clusters.json": 40, "data/insider-history.json": 400, "data/insider-industry-cluster.json": 60, "data/insider-sell-cluster.json": 25, "data/insider-buyback-confluence.json": 25,
        "data/insider-radar.json": 25, "data/insider-aggregate.json": 12, "data/institutional-footprint.json": 60, "data/history/institutional-footprint.json": 400, "data/smart-money-footprints/assets.json": 70, "data/smart-money-heat.json": 14,
        "data/cot-desk.json": 8, "data/nyfed-primary-dealer.json": 30, "data/dealer-survey.json": 12, "data/dix.json": 60, "data/dix-history.json": 30, "data/dark-pool-weekly.json": 60, "data/etf-universe.json": 40, "data/capital-flow-radar.json": 12,
        "data/flow-lookthrough.json": 6, "data/activist-13d.json": 12, "data/who-buys.json": 30, "data/crowding-board.json": 12, "data/13f-clone-alpha.json": 40, "data/13f-book.json": 6, "data/etf-flows/daily.json": 4,
        "data/stock-order.json": 30, "screener/smart-money.json": 50, "data/smart-money-13f.json": 40, "data/etf-true-flows.json": 5, "data/holdings-research.json": 20}


def trim(o, n):
    if isinstance(o, dict):
        ks = list(o)
        cut = ks if len(ks) <= 80 else ks[:max(n, 12)]
        return {k: trim(o[k], n) for k in cut}
    if isinstance(o, list):
        return [trim(x, n) for x in (o if len(o) <= n else o[:n])]
    return o if not isinstance(o, str) else o[:600]


def main():
    from ops_report import report
    s3 = boto3.client("s3")
    with report("ops_16801_institutional_fold_samples") as r:
        out = {}
        for k, n in DOCS.items():
            try:
                b = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
                b = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
                out[k] = trim(json.loads(b), n)
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (k, str(e)[:90]))
        m = json.loads((lambda b: gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)(s3.get_object(Bucket=BUCKET, Key="data/institutions/managers.json")["Body"].read()))
        ix = {c: i for i, c in enumerate(m["columns"])}
        out["managers"] = {"columns": ["cik", "name", "value", "n"], "rows": [[x[ix["cik"]], x[ix["name"]], x[ix["value"]], x[ix["n"]]] for x in m["rows"]]}
        p = base64.b64encode(gzip.compress(json.dumps(out, separators=(",", ":")).encode(), 9)).decode()
        r.log("packed %d documents, %d characters" % (len(out), len(p)))
        r.log("PACK:" + p + ":END")
        r.ok("read")


if __name__ == "__main__":
    main()
