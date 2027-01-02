"""GitHub's spare start asks first: python3 fresh.py <job> ends well when the job's AWS engine finished within the last 20 hours, badly otherwise."""
import datetime as dt
import json
import sys


def main(job, s3=None, now=None):
    if s3 is None:
        import boto3
        s3 = boto3.client("s3", region_name="us-east-1")
    try:
        d = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="daily-jobs-bank/v1/done/%s.json" % job)["Body"].read())
        old = ((now or dt.datetime.now(dt.timezone.utc)) - dt.datetime.fromisoformat(d["at"])).total_seconds() / 3600
    except Exception:  # noqa: BLE001 no word from AWS: the spare runs
        old = None
    ok = old is not None and 0 <= old < 20
    print("%s: %s" % (job, "done on AWS %.1f hours ago, nothing to do" % old if ok else "not done on AWS today, running here"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
