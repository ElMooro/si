#!/usr/bin/env python3
"""ops 16422 - read only: which government yields of the lists are still blank after today's read, and whether the search finds Taiwan's 2-year."""
import gzip
import json
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
NAME, BUCKET = "ops_16422_taiwan_blank_count", "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3, lam = boto3.client("s3", region_name="us-east-1"), boto3.client("lambda", region_name="us-east-1")

    def load(key):
        try:
            b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        except Exception:  # noqa: BLE001
            return {}
    with report(NAME) as r:
        idx = load("data/watch-barometers.json")
        ids = [x["id"] for x in idx.get("lists") or idx.get("index") or []]
        r.log("lists %d day %s written %s" % (len(ids), idx.get("day"), idx.get("generated_at") or idx.get("at")))
        blank, seen, n = {}, {}, 0
        with ThreadPoolExecutor(24) as ex:
            for i, z in zip(ids, ex.map(lambda i: load("data/watch-barometers/l/%s.json" % i), ids)):
                n += z.get("rows_n") or 0
                for b in z.get("blank") or []:
                    blank.setdefault(b, []).append(i)
                for x in z.get("rows") or []:
                    t = json.dumps(x, ensure_ascii=False)
                    if re.search(r"TW0?\d\dY|IS0?\d\dY|PH0?2Y|VN0?[23]Y", t):
                        seen.setdefault(str(x.get("id") or x.get("s") or x.get("t") or t[:40]), t[:260])
        yl = sorted(b for b in blank if re.search(r"TVC:[A-Z]{2}\d\d(M?Y)", b))
        r.log("blank ids in all: %d; with a government yield: %d\n%s" % (len(blank), len(yl), "\n".join("%s [%d lists]" % (b, len(blank[b])) for b in yl)))
        r.log("answering now: %d\n%s" % (len(seen), "\n".join(seen.values())))
        for q in ("taiwan 2 year", "TW02Y", "iceland 2 year"):
            try:
                p = lam.invoke(FunctionName="justhodl-symdir", Payload=json.dumps({"rawPath": "/search", "queryStringParameters": {"q": q, "limit": "6"}, "requestContext": {"http": {"method": "GET", "path": "/search"}}}).encode())
                r.log("search %s: %s" % (q, p["Payload"].read().decode()[:900]))
            except Exception as e:  # noqa: BLE001
                r.log("search %s: %s" % (q, str(e)[:200]))
        r.kv(blank=len(blank), blank_yields=len(yl), answering=len(seen))


if __name__ == "__main__":
    main()
