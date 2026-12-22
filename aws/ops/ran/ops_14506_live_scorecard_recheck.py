"""ops 14506 - one more run of the live scorecard engine after its small update, the same New York day as the first log.

Must log nothing new, keep the log unbroken and every logged call as it was, and list best trades and final decisions first.
Compares the calls (list, code, date, price at the log) before and after. Changes only the engine's own output documents.
"""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BUCKET, FN = "justhodl-dashboard-live", "justhodl-live-scorecard"
with report("ops_14506_live_scorecard_recheck") as r:
    import boto3
    from botocore.config import Config
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=600, retries={"max_attempts": 0}))

    def body(key):
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

    def calls(c):
        f = [c["fields"].index(x) for x in ("q", "k", "t0", "c")]
        return sorted([row[i] for i in f] for row in c["rows"])
    before = body("data/live-scorecard/calls.json")
    res = lam.invoke(FunctionName=FN, Payload=b"{}")
    out = json.loads(res["Payload"].read() or b"{}")
    r.log(json.dumps({k: out.get(k) for k in ("day", "logged", "counts", "chain", "headline", "notes", "elapsed", "errorMessage")})[:1500])
    after, doc = body("data/live-scorecard/calls.json"), body("data/live-scorecard.json")
    q = after["fields"].index("q")
    first = [row[q] for row in after["rows"][:12]]
    fails = []
    for ok, text in ((not res.get("FunctionError") and out.get("logged") is None, "nothing new logged the same day"), ((out.get("chain") or {}).get("ok") is True, "the log is unbroken"),
                     (calls(before) == calls(after), "all %d listed calls are as they were" % len(after["rows"])), (first[:10] == ["best_trades"] * 10 and first[10] == "dec_buy", "best trades and final decisions first: %s" % first),
                     (doc["opened_n"] == doc["counts"]["calls"], "the last entry's %s new calls show" % doc["opened_n"])):
        (r.ok if ok else r.fail)(text)
        if not ok:
            fails.append(text)
    if fails:
        sys.exit(1)
