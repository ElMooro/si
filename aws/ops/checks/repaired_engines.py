"""Runs a list of repaired engines once, in order, and says which wrote a new document (Khalid, 2026-12-23 17:39 UTC page audit).

An engine whose new version is not in place yet is left alone, so an old version never overwrites a document. Nothing else is
changed: the figures are read back afterwards from the documents themselves.
"""
from concurrent.futures import ThreadPoolExecutor
import json
import re
import subprocess
import time

import boto3
from botocore.config import Config

BUCKET = "justhodl-dashboard-live"


def holds(commit, wanted):
    """True when the released commit contains the repair commit (or is it)."""
    if not commit:
        return False
    if commit.startswith(wanted) or wanted.startswith(commit[:8]):
        return True
    return subprocess.run(["git", "merge-base", "--is-ancestor", wanted, commit], capture_output=True).returncode == 0


def already_ran(report_path):
    """{engine: commit} of the engines an earlier run of the same script finished, read from its committed report."""
    try:
        text = open(report_path, encoding="utf-8").read()
    except OSError:
        return {}
    return dict(re.findall(r"✅ ([\w-]+): (?:\d+ s, version|done before, version) (\w{8})", text))


def run(r, stages, workers=6, payloads=None, until=3000, before=None):
    """stages: [[(engine, repair commit), ...], ...]; a stage starts when the one before is done."""
    subprocess.run(["git", "fetch", "-q", "--deepen=600", "origin", "main"], capture_output=True)
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}, max_pool_connections=workers + 2))
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=workers + 2))
    start, bad, waiting = time.time(), [], []

    def one(row):
        fn, wanted = row
        t0 = time.time()
        try:
            if t0 - start > until:
                return fn, None, "no time left in this run"
            commit = str(json.loads(s3.get_object(Bucket=BUCKET, Key="data/ops/releases/%s.json" % fn)["Body"].read()).get("commit") or "")
            if not holds(commit, wanted):
                return fn, None, "its new version is not in place yet (%s)" % commit[:8]
            if (before or {}).get(fn) == commit[:8]:
                return fn, True, "done before, version %s" % commit[:8]
            resp = lam.invoke(FunctionName=fn, Payload=json.dumps((payloads or {}).get(fn, {})).encode())
            out = resp["Payload"].read().decode()[:260]
            return fn, not resp.get("FunctionError"), "%d s, version %s: %s" % (time.time() - t0, commit[:8], out)
        except Exception as e:  # noqa: BLE001 - one engine's trouble must not hide the others
            return fn, False, "%s: %s" % (type(e).__name__, str(e)[:200])

    total = 0
    with ThreadPoolExecutor(max_workers=workers) as ex:
        for stage in stages:
            for fn, ok, text in ex.map(one, stage):
                total += 1
                (r.ok if ok else r.warn if ok is None else r.fail)("%s: %s" % (fn, text))
                if ok is None:
                    waiting.append(fn)
                elif not ok:
                    bad.append(fn)
    r.kv(engines=total, failed=json.dumps(bad), waiting=json.dumps(waiting))
