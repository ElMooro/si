"""ops 16038 - after the code clean-up: the two engines that now read their provider's key from the parameter store run once, and what they wrote is fresh."""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
JOBS = {"justhodl-finnhub-signals": "data/finnhub-signals.json", "justhodl-attention-signals": "data/attention-signals.json"}


def filled(x):
    """How many numbers and words a document holds."""
    if isinstance(x, dict):
        return sum(map(filled, x.values()))
    if isinstance(x, list):
        return sum(map(filled, x))
    return int(x not in (None, "", 0))


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=320, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    good = 0
    with report("ops_16038_two_engines_read_their_key") as r:
        r.heading("ops 16038 - two engines after the clean-up")
        for name, key in JOBS.items():
            before = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key=key)["Body"].read())
            began = datetime.now(timezone.utc)
            got = lam.invoke(FunctionName=name, Payload=b"{}")
            now = s3.get_object(Bucket="justhodl-dashboard-live", Key=key)
            doc = json.loads(now["Body"].read())
            fresh, error = now["LastModified"] >= began.replace(microsecond=0), got.get("FunctionError")
            code = lam.get_function(FunctionName=name)["Configuration"]
            r.log("%s: deployed %s, error %s, fresh %s, values %d (before %d)" % (name, code["LastModified"][:16], error, fresh, filled(doc), filled(before)))
            good += bool(fresh and not error and filled(doc) > 0.7 * filled(before))
        return 0 if good == len(JOBS) else 1


if __name__ == "__main__":
    raise SystemExit(main())
