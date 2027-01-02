"""ops 8317 - hand-run justhodl-symdir mode=titles once (synchronous) after 1.10.1 and prove data/symdir/fred-titles.json
is rewritten: the object's head before and after (LastModified, ETag, metadata), the run's own summary and log tail,
and the ledger's entry count unchanged. One invoke; mode=titles starts no other engine."""
from pathlib import Path
import base64
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
FN = "justhodl-symdir"
KEY = "data/symdir/fred-titles.json"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))

    def head():
        h = s3.head_object(Bucket=B, Key=KEY)
        return {"last_modified": str(h["LastModified"]), "etag": h["ETag"], "size": h["ContentLength"], "metadata": h.get("Metadata"),
                "content_type": h.get("ContentType"), "cache_control": h.get("CacheControl")}

    with report("ops_8317_symdir_titles_stamp_proof") as r:
        r.heading("ops 8317 - symdir 1.10.1 titles stamp: live proof")
        c = lam.get_function_configuration(FunctionName=FN)
        r.log("function last modified %s, code sha %s" % (c.get("LastModified"), (c.get("CodeSha256") or "")[:12]))
        o = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"rawPath": "/health"}).encode())
        hv = json.loads(json.loads(o["Payload"].read()).get("body") or "{}").get("version")
        r.kv(deployed_version=hv)
        if hv != "1.10.1":
            r.fail("deployed version is %s, not 1.10.1 - not invoking titles" % hv)
            return
        before = head()
        n_before = len(json.loads(s3.get_object(Bucket=B, Key=KEY)["Body"].read()))
        r.log("before: %s entries=%d" % (json.dumps(before), n_before))
        t0 = time.time()
        o = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=json.dumps({"mode": "titles"}).encode())
        payload = o["Payload"].read().decode()[:600]
        r.log("titles run %.1fs status %s error %s -> %s" % (time.time() - t0, o.get("StatusCode"), o.get("FunctionError"), payload))
        for line in base64.b64decode(o.get("LogResult") or b"").decode(errors="replace").splitlines()[-8:]:
            r.log("  " + line[:260])
        after = head()
        n_after = len(json.loads(s3.get_object(Bucket=B, Key=KEY)["Body"].read()))
        r.log("after: %s entries=%d" % (json.dumps(after), n_after))
        r.kv(before_written=before["last_modified"], after_written=after["last_modified"], same_etag=before["etag"] == after["etag"],
             entries_before=n_before, entries_after=n_after, checked_at=(after["metadata"] or {}).get("checked-at"))
        if after["last_modified"] != before["last_modified"] and n_after >= n_before:
            r.ok("fred-titles.json rewritten at %s (content entries %d -> %d)" % (after["last_modified"], n_before, n_after))
        else:
            r.fail("fred-titles.json was not rewritten")


if __name__ == "__main__":
    main()
