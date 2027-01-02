"""ops 17102 - put justhodl-search-library 2.0.0 in place (its deploy waits hours in the queue) and prove one build:
about 6,500 gzipped files under fixed names in data/search-lib/v2/, nothing deleted, the 1.x build left as it was, and a
second run on the same library writes no index file at all. Cause of governor issue #205 (ops 17100, 17101)."""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
FN, LIVE, P = "justhodl-search-library", "justhodl-dashboard-live", "data/search-lib/"


def main():
    import boto3
    from ops_report import report
    import _lambda_deploy_helpers as H
    lam, s3 = boto3.client("lambda", region_name="us-east-1"), boto3.client("s3", region_name="us-east-1")

    def doc(k):
        try:
            b = s3.get_object(Bucket=LIVE, Key=k)["Body"].read()
        except s3.exceptions.NoSuchKey:
            return {}
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)

    def count(prefix):
        return sum(p.get("KeyCount", 0) for p in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix=prefix))

    def build(r, label):
        t = datetime.now(timezone.utc)
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        for _ in range(80):
            time.sleep(10)
            st = doc(P + "v2/_state.json")
            if st.get("generated_at", "") >= t.isoformat(timespec="seconds"):
                r.log("%s: %s build %s in place %s, %s files, %d s" % (label, st.get("version"), st.get("gen"), st.get("slot"), st.get("files"), (datetime.now(timezone.utc) - t).total_seconds()))
                return st
        r.fail("%s: no answer in 13 minutes" % label)
        sys.exit(1)

    with report("ops_17102_search_library_2_live") as r:
        r.heading("ops 17102 - the search library writes a quarter of the files, always under the same names")
        v1, v1n = doc(P + "manifest.json"), count(P + "g/")
        z = H.build_zip(ROOT / "aws" / "lambdas" / FN / "source")
        for _ in range(10):
            try:
                lam.update_function_code(FunctionName=FN, ZipFile=z)
                break
            except lam.exceptions.ResourceConflictException:
                time.sleep(15)
        for _ in range(60):
            time.sleep(5)
            c = lam.get_function_configuration(FunctionName=FN)
            if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
                break
        r.log("code in place, %d bytes, %s" % (len(z), c.get("LastModified")))
        a = build(r, "first build")
        m = doc(P + "v2/manifest.json")
        n = count(m["base"])
        h = s3.head_object(Bucket=LIVE, Key=m["base"] + "d/0.json")
        r.log("live: %s, %s documents, %d files under it, d/0.json %s %d bytes" % (m["base"], "{:,}".format(m["docs"]), n, h.get("ContentEncoding"), h["ContentLength"]))
        b = build(r, "second run")
        same = b["gen"] == a["gen"] and b["slot"] == a["slot"]
        old = doc(P + "manifest.json").get("gen") == v1.get("gen") and count(P + "g/") == v1n
        r.log("second run wrote no new build: %s; the 1.x build is untouched: %s (%d files)" % (same, old, v1n))
        if a.get("version") == "2.0.0" and n == a["files"] and n < 8000 and m["docs"] > 2000000 and same and old:
            r.ok("search library 2.0.0 live")
        else:
            r.fail("something above is not as it should be")
            sys.exit(1)


if __name__ == "__main__":
    main()
