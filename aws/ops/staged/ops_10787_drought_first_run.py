"""ops 10787 - the drought book's first run, so the Windows app's drought page check can pass.

justhodl-drought-book was deployed at 18:55 UTC on Dec 30 (the deploy lane was queued for an hour); ops 15100 gave up
waiting for it at 18:56, so data/drought-book.json was never written and the page in the app said it could not read it.
This op runs the engine once only if that file is missing or older than a day, then reads its counts. One run; the daily
schedule stays as it is. Desktop thread claims ops 10780-10799; 10780-10787 used.
"""
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_10787_drought_first_run"
B = "justhodl-dashboard-live"
KEY = "data/drought-book.json"


def age_h(s3):
    try:
        o = s3.head_object(Bucket=B, Key=KEY)
        return (datetime.now(timezone.utc) - o["LastModified"]).total_seconds() / 3600
    except Exception:
        return None


def main():
    import boto3
    from botocore.config import Config
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))
    bad = 0
    with report(NAME) as r:
        r.heading("Drought book")
        a = age_h(s3)
        r.kv(file_age_hours=None if a is None else round(a, 2))
        if a is None or a > 24:
            out = lam.invoke(FunctionName="justhodl-drought-book", InvocationType="RequestResponse", Payload=b"{}")
            body = out["Payload"].read().decode("utf-8", "replace")
            if out.get("FunctionError"):
                bad += 1
                r.fail("run " + body[:500])
            else:
                r.ok("run " + body[:500])
        else:
            r.ok("already written, not run")
        try:
            d = json.loads(s3.get_object(Bucket=B, Key=KEY)["Body"].read())
            r.kv(generated=d.get("generated_at"), as_of=d.get("as_of"), keys=",".join(d.keys())[:300])
            for k in ("states", "belts", "weeks", "history"):
                v = d.get(k)
                if isinstance(v, (list, dict)):
                    r.ok("%s %d" % (k, len(v)))
        except Exception as e:
            bad += 1
            r.fail("read: %s" % str(e)[:200])
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
