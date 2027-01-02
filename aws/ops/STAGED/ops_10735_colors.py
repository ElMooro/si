"""ops 10735 (watchlist task, read only): which of the 1,057 missing tickers carry one of Khalid's TradingView color flags
(data/watch-barometers/colors.json), so the colored ones are worked first. Nothing is written."""
import gzip
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402


def main():
    import boto3
    b = boto3.client("s3").get_object(Bucket="justhodl-dashboard-live", Key="data/watch-barometers/colors.json")["Body"].read()
    doc = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    miss = set(json.loads((ROOT / "aws/ops/STAGED/ops_10735_missing_ids.json").read_text()))
    tags = doc.get("colors") or {}
    with report("ops_10735_colors") as r:
        r.log("shape %s %s" % (type(tags).__name__, json.dumps(tags)[:300]))
        hit = {}
        if isinstance(tags, dict):
            for k, v in tags.items():
                if isinstance(v, dict) and isinstance(v.get("s"), list):
                    v = v["s"]
                if isinstance(v, list):
                    for t in v:
                        tt = t if isinstance(t, str) else (t.get("s") or t.get("t") or t.get("ticker") if isinstance(t, dict) else None)
                        if tt in miss:
                            hit.setdefault(tt, []).append(k)
                elif isinstance(v, str) and k in miss:
                    hit.setdefault(k, []).append(v)
        for t, c in sorted(hit.items()):
            r.log("COLOR|%s|%s" % (t, ",".join(c)))
        r.kv(colored_missing=len(hit))
        r.ok("%d colored tickers among the missing" % len(hit))


if __name__ == "__main__":
    main()
