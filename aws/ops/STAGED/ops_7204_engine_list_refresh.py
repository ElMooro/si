#!/usr/bin/env python3
"""ops 7204 - APPLY (one object): put the repository's current engine list where the engines read it.

data/engine-manifest.json in the bucket is the fleet's list of engines and the documents each one writes. The
freshness monitor takes its "expected documents" and its writers from it; the ask desk, the strategist, the feed
catalog, provider coverage and the audit loop read it too. It is uploaded by the push-triggered ops workflow only
(run-ops.yml, "Refresh engine manifest"), and pushes have carried [skip-ops] for weeks: the copy in the bucket is
from 2026-10-17 and does not know 117 documents the fleet writes today (ops 7203).

This op makes the same single write that workflow step makes - the committed engine-manifest.json, content type
application/json, cache 900 s - after showing both lists side by side. It refuses when the repository's list is
not the newer one, has another schema, or is much smaller.

The first section is the dry-run view (both lists, nothing written); the write follows only when every check passes.
Dispatched once.

Way back: the bucket keeps versions; the version it replaces is printed.
"""
from pathlib import Path
import hashlib
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7204_engine_list_refresh"
BUCKET, KEY = "justhodl-dashboard-live", "data/engine-manifest.json"


def facts(doc):
    engines = doc.get("engines") or []
    keys = {k for e in engines for k in e.get("keys") or []}
    return {"generated_at": str(doc.get("generated_at")), "schema": doc.get("schema_version"), "engines": len(engines), "documents": len(keys)}, keys


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7204 - the engine list in the bucket brought up to the repository's (one object)")
        body = (ROOT / "engine-manifest.json").read_bytes()
        new, new_keys = facts(json.loads(body))
        head = s3.head_object(Bucket=BUCKET, Key=KEY)
        old_bytes = s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read()
        old, old_keys = facts(json.loads(old_bytes))
        r.section("1. before (dry-run view: nothing written yet)")
        r.log(f"in the bucket: version {head.get('VersionId')}, written {head['LastModified'].isoformat()[:19]}, {len(old_bytes):,} B, "
              f"type {head.get('ContentType')}, cache {head.get('CacheControl')} | {json.dumps(old)}")
        r.log(f"in the repository: {len(body):,} B, sha256 {hashlib.sha256(body).hexdigest()[:16]} | {json.dumps(new)}")
        r.log(f"documents the bucket's list lacks: {len(new_keys - old_keys)} | documents only the bucket's list names: {len(old_keys - new_keys)}")
        r.log("    only in the bucket's: " + ", ".join(sorted(old_keys - new_keys)[:20]))
        if hashlib.sha256(body).hexdigest() == hashlib.sha256(old_bytes).hexdigest():
            r.ok("the bucket already holds the repository's list: nothing to write")
            return
        problems = []
        if new["schema"] != old["schema"]:
            problems.append(f"schema differs: {new['schema']} against {old['schema']}")
        if new["generated_at"] <= old["generated_at"]:
            problems.append("the repository's list is not newer than the bucket's")
        if new["engines"] < 0.9 * old["engines"] or new["documents"] < 0.9 * old["documents"]:
            problems.append("the repository's list is much smaller than the bucket's")
        if problems:
            for p in problems:
                r.fail(p)
            r.log("nothing written")
            return
        r.section("2. the write (the same one run-ops.yml makes)")
        s3.put_object(Bucket=BUCKET, Key=KEY, Body=body, ContentType="application/json", CacheControl="max-age=900")
        back = s3.get_object(Bucket=BUCKET, Key=KEY)
        got = back["Body"].read()
        same = hashlib.sha256(got).hexdigest() == hashlib.sha256(body).hexdigest()
        r.log(f"written: version {back.get('VersionId')}, {len(got):,} B, read back {'identical' if same else 'DIFFERENT'}")
        r.log(f"way back: restore version {head.get('VersionId')} of {KEY}")
        r.kv(engines=new["engines"], documents=new["documents"], documents_added=len(new_keys - old_keys), replaced_version=str(head.get("VersionId")))
        if same:
            r.ok("the bucket's engine list is the repository's")
        else:
            r.fail("read-back differs from what was written")


if __name__ == "__main__":
    main()
