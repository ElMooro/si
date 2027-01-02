"""ops 10751 (watchlist task, read only): the barometers' own count of rows showing data across all his lists (rows, live), when it was
taken, and the names of the files under data/watch-barometers/ that keep the missing list, with their counts. Nothing is written."""
import gzip
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
B = "justhodl-dashboard-live"


def doc(s3, k):
    b = s3.get_object(Bucket=B, Key=k)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def main():
    import boto3
    s3 = boto3.client("s3")
    with report("ops_10751_recount_read") as r:
        d = doc(s3, "data/watch-barometers.json")
        r.log("index generated %s captured %s counts %s" % (d.get("generated_at"), d.get("captured"), {k: v for k, v in (d.get("counts") or {}).items() if k != "how"}))
        r.log("how %s" % str((d.get("counts") or {}).get("how"))[:600])
        pg = s3.get_paginator("list_objects_v2")
        for p in pg.paginate(Bucket=B, Prefix="data/watch-barometers/", Delimiter="/"):
            for o in p.get("Contents") or []:
                k = o["Key"]
                if any(w in k for w in ("miss", "stand", "name", "blank", "gap")):
                    try:
                        x = doc(s3, k)
                        brief = {kk: (len(vv) if isinstance(vv, (list, dict)) else vv) for kk, vv in (x.items() if isinstance(x, dict) else [])}
                    except Exception as e:  # noqa: BLE001
                        brief = repr(e)[:100]
                    r.log("FILE %s %s %s" % (k, o["LastModified"].isoformat(), str(brief)[:700]))
        r.ok("done")


if __name__ == "__main__":
    main()
