"""Run engines in order and wait for each one's document. STAGES is a list of stages; each stage a list of (function, event,
document key); a stage's engines run side by side. Each engine is started once, its document's write time says when it is done,
and on a miss its last log lines are printed (never for private engines). A function is started only once its code is newer than
code_after, so a run never uses the version before the fix."""
import concurrent.futures as cf
import json
import re
import time
from datetime import datetime, timedelta, timezone

B = "justhodl-dashboard-live"
PRIVATE = re.compile(r"brain|journal|khalid|position-sizer|ticket|portfolio-snapshot|user|auth|stripe", re.I)


def run(r, stages, code_after=None, wait=930, deploy_wait=1500, same=()):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 8, "mode": "adaptive"}, max_pool_connections=16)
    lam, s3, logs = (boto3.client(x, region_name="us-east-1", config=cfg) for x in ("lambda", "s3", "logs"))
    after = datetime.fromisoformat(code_after) if code_after else None
    bad = []

    def head(k):
        try:
            return s3.head_object(Bucket=B, Key=k)["LastModified"]
        except Exception:  # noqa: BLE001
            return None

    def one(x):
        fn, ev, key = x
        end = time.time() + deploy_wait
        while after and fn not in same:              # `same`: engines that only read corrected files, no new code to wait for
            c = lam.get_function_configuration(FunctionName=fn)
            m = datetime.strptime(c["LastModified"], "%Y-%m-%dT%H:%M:%S.%f%z")
            if m >= after and c.get("LastUpdateStatus") == "Successful":
                break
            if time.time() > end:
                return fn, False, "new code not deployed (still %s)" % c["LastModified"][:16]
            time.sleep(20)
        t0 = datetime.now(timezone.utc)
        lam.invoke(FunctionName=fn, InvocationType="Event", Payload=json.dumps(ev or {}).encode())
        end = time.time() + wait
        while time.time() < end:
            m = head(key)
            if m and m >= t0 - timedelta(seconds=1):
                return fn, True, "%s written after %ds" % (key, (datetime.now(timezone.utc) - t0).total_seconds())
            time.sleep(6)
        why = "no new document"
        if not PRIVATE.search(fn):
            try:
                evs = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=int(t0.timestamp() * 1000), limit=400)["events"]
                why += "; last lines: " + " | ".join(re.sub(r"(apikey|api_key|key|token|X-Amz-[A-Za-z]+)=[^&\s\"']+", r"\1=...", e["message"].strip())[:260] for e in evs[-7:])
            except Exception as e:  # noqa: BLE001
                why += " (%s)" % type(e).__name__
        return fn, False, why
    for i, st in enumerate(stages):
        with cf.ThreadPoolExecutor(len(st)) as ex:
            for fn, ok, say in ex.map(one, st):
                (r.ok if ok else r.warn)("stage %d %s: %s" % (i + 1, fn, say))
                if not ok:
                    bad.append(fn)

    def doc(key):
        import gzip
        raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    return bad, doc
