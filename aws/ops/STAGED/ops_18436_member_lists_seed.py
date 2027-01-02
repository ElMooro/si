"""ops 18436 - failing-engines task, Jan 2: company book and index breadth stop when FMP refuses the S&P 500 member list
(FMP's 30-day allowance; 429 on Jan 1 and Jan 2). Both now keep a last good list privately and use it on such days
(company book 1.0.3, index breadth kept_members). This writes the first kept copies from company book's own document of
Dec 31 (503 members with FMP's sector on each row), so the fallback works before FMP answers again. Only two private
.json.gz files are written; nothing is invoked. Also reads the fleet's FMP hold state."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-index-breadth" / "source")]
B = "justhodl-dashboard-live"


def read(s3, key):
    raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def main():
    import boto3
    import breadth_model as M
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_18436_member_lists_seed") as r:
        r.heading("ops 18436 - first kept member lists")
        try:
            h = read(s3, "data/warm/fmp/_hold.json")
            r.log("FMP hold: %s" % json.dumps({k: h.get(k) for k in ("held", "since", "until", "next_try", "reason", "status") if k in h})[:300])
        except Exception as e:  # noqa: BLE001
            r.log("FMP hold file: %s" % type(e).__name__)
        doc = read(s3, "data/company-book.json")
        rows = [x for x in doc.get("index") or [] if x.get("t")]
        at = doc.get("as_of")
        r.kv(as_of=at, members=len(rows))
        if len(rows) < 480 or not at:
            r.fail("company book document too short")
            sys.exit(1)
        cb = {"at": at, "rows": [{"symbol": x["t"].replace("-", ".") if x["t"] in ("BRK-B", "BF-B") else x["t"], "name": x.get("n"), "sector": x.get("s")} for x in rows]}
        s3.put_object(Bucket=B, Key="company-book-bank/v1/_members.json.gz", Body=gzip.compress(json.dumps(cb, separators=(",", ":")).encode()),
                      ContentType="application/json", ContentEncoding="gzip", CacheControl="no-store")
        sp = sorted({M.canon(x["t"]) for x in rows if M.is_ticker(x["t"])})
        lists = {"sp500": sp}
        for sec, (_, fmp_sector) in M.SECTORS.items():
            lists[sec] = sorted({M.canon(x["t"]) for x in rows if M.is_ticker(x["t"]) and str(x.get("s") or "") == fmp_sector})
        stamp = at + "T00:00:00+00:00"
        key = "index-breadth-bank/v1/members.json.gz"
        try:
            old = read(s3, key)
            r.log("index breadth already keeps %d lists; left as it is" % len(old.get("lists") or {}))
        except Exception:  # noqa: BLE001
            s3.put_object(Bucket=B, Key=key, Body=gzip.compress(json.dumps({"lists": lists, "at": {k: stamp for k in lists}}, separators=(",", ":")).encode()),
                          ContentType="application/json", ContentEncoding="gzip", CacheControl="no-store")
            r.log("index breadth: sp500 %d and %d sector lists kept (%s)" % (len(sp), len(M.SECTORS), ", ".join("%s %d" % (k, len(v)) for k, v in lists.items() if k != "sp500")))
        r.ok("kept copies written")


if __name__ == "__main__":
    main()
