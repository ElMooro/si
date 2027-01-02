"""ops 17240 - READ-ONLY: with the symbol engine held since 14:07 UTC, what the owner's own requests got (path and status), and for the ones that failed whether a
stored copy of the same series or price history is in the bucket and how fresh it is. Sealed."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import hashlib
import json
import sys
import time
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/ops/STAGED", "aws/ops/ran"):
    sys.path.insert(0, str(ROOT / p))
import ops_17237_visitor_pages as v  # noqa: E402
import ops_17238_visitor_first_seen as f  # noqa: E402
LIVE = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    import sealed_report
    s3, OUT, now = boto3.client("s3", region_name="us-east-1"), {}, datetime.now(timezone.utc)
    held, own = datetime(2026, 12, 25, 14, 8, tzinfo=timezone.utc), (v.ORG, "starts_with", "string", "Troy")

    def get(key):
        try:
            o = s3.get_object(Bucket=LIVE, Key=key)
            raw = o["Body"].read()
            d = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
            rows = d.get("bars") or d.get("ohlc") or d.get("rows") or d.get("obs") or []
            last = rows[-1] if rows else None
            last = (last[0] if isinstance(last, list) else last.get("time") or last.get("date") or last.get("t")) if last else None
            return [key, o["LastModified"].isoformat()[:16], len(rows), str(last), len(raw)]
        except Exception as e:  # noqa: BLE001
            return [key, type(e).__name__]

    def stored(sym):
        out = [get("data/warm/us-equities-daily/%s.json.gz" % sym)]
        return out + [get("data/warm/tv-bars/universe/%s__%s.json.gz" % (x, sym)) for x in ("US", "I", "NASDAQ", "NYSE")]
    with report("ops_17240_what_fails_while_held") as r:
        r.heading("ops 17240 - what the owner's app gets while the symbol engine is held (read only)")
        OUT["by_path"] = f.many("own1", held, now, [own], (v.PATH, v.ST), limit=300)
        time.sleep(2)
        OUT["failed"] = f.many("own2", held, now, [own, (v.ST, "gte", "number", 429)], (v.U, v.ST), limit=400)
        time.sleep(2)
        OUT["failed_all"] = f.many("own3", held, now, [(v.ST, "gte", "number", 429)], (v.PATH, v.ST), limit=60)
        time.sleep(2)
        OUT["answered_by_app"] = f.many("own4", held, now, [own], (v.UA, v.Q + "headers.x-jh-app"), limit=20)
        syms, ids = Counter(), Counter()
        for n, u, *_ in (OUT["failed"].get("n") or {}).get("rows", []) if isinstance(OUT["failed"], dict) else []:
            q = parse_qs(urlparse(u).query)
            for k in ("ticker", "symbol"):
                if k in q:
                    syms[q[k][0].upper()] += n
            for k in ("id", "ids"):
                for x in (q.get(k) or [""])[0].split(","):
                    if x:
                        ids[x] += n
        for x in ("AAPL", "NVDA", "SPY", "KMT", "TSM"):
            syms[x] += 0
        for x in ("fred:UNRATE", "fred:DGS10", "US10Y", "ecb:HICP:HICP.M.U2.N.000000.4D0.ANR"):
            ids[x] += 0
        with ThreadPoolExecutor(16) as ex:
            OUT["bars"] = dict(zip(list(syms)[:80], ex.map(stored, list(syms)[:80])))
            OUT["series"] = dict(zip(list(ids)[:200], ex.map(lambda s: get("data/series-cache/%s/%s.json" % ((h := hashlib.sha1(s.encode()).hexdigest())[:2], h)), list(ids)[:200])))
        body = json.dumps(OUT, default=str).encode()
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(body)).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read only")


if __name__ == "__main__":
    raise SystemExit(main())
