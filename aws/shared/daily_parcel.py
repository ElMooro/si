"""Runs one of the daily page jobs of scripts/ on the system's own clock (Khalid: everything runs and updates smoothly by itself).

GitHub starts its timers hours late, so these jobs' AWS engines are started by EventBridge Scheduler.  The job itself stays where it is written and
tested (scripts/<job>); every push packs it with what it needs into the private daily-jobs-bank/v1/ (scripts/daily_parcel).  Here the parcel is
fetched, checked against its own fingerprint, unpacked and run as it runs on GitHub.  A good end leaves a word in daily-jobs-bank/v1/done/, which
GitHub's spare start reads.  A bad end raises: the pages keep yesterday's files.  Starts no engine."""
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import time
import zipfile

BUCKET, BANK, AT = "justhodl-dashboard-live", "daily-jobs-bank/v1/", "/tmp/daily-parcel"


def unpack(s3, job, at=AT):
    """(the parcel's own page, the folder it is unpacked in)"""
    d = json.loads(s3.get_object(Bucket=BUCKET, Key=BANK + job + ".json")["Body"].read())
    to = os.path.join(at, d["sha256"][:20])
    if not os.path.isdir(to):
        b = s3.get_object(Bucket=BUCKET, Key=d["key"])["Body"].read()
        if hashlib.sha256(b).hexdigest() != d["sha256"]:
            raise RuntimeError("the parcel of %s is not the file that was packed" % job)
        shutil.rmtree(at, ignore_errors=True)
        zipfile.ZipFile(io.BytesIO(b)).extractall(to + ".part")
        tool = os.path.join(to + ".part", "bin", "node")
        if os.path.exists(tool):
            os.chmod(tool, 0o755)
        os.replace(to + ".part", to)
    return d, to


def start(job, context=None, s3=None, at=AT):
    if s3 is None:
        import boto3
        s3 = boto3.client("s3", region_name="us-east-1")
    t, (d, to) = time.time(), unpack(s3, job, at)
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([to + "/lib", to + "/aws/shared", "/var/runtime"]), PATH=to + "/bin" + os.pathsep + os.environ.get("PATH", ""), PYTHONUNBUFFERED="1", HOME="/tmp")
    left = context.get_remaining_time_in_millis() / 1000 - 10 if context else 890
    end = subprocess.run([sys.executable] + [os.path.join(to, d["run"][0])] + d["run"][1:], cwd=to, env=env, timeout=left).returncode
    if end:
        raise RuntimeError("%s ended with %s; yesterday's files stay" % (job, end))
    out = {"job": job, "at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()), "seconds": round(time.time() - t), "commit": d["commit"]}
    s3.put_object(Bucket=BUCKET, Key=BANK + "done/" + job + ".json", Body=json.dumps(out).encode(), ContentType="application/json", CacheControl="no-store")
    return out
