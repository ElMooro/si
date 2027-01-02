"""ops 17106 - spend governor v1.7.0: the storage fuse holds the engine that WROTE the files (Khalid, 2026-12-24 03:23 UTC:
"Yes, change it").  Grants the governor read-only sight of the bucket's access log, proves the answer on Dec 22 and
Dec 23 (inventory truth, ops 17101: the search index builder on both), puts the code in place and proves it again from
inside the governor.  Warn and trip lines, holds, versioning step and exempt list are not touched.

UNDO: git revert the v1.7.0 commit and deploy justhodl-spend-governor (v1.6.1 picks by Lambda cost); then drop the two
policy statements StorageWritersLog and StorageWritersLive from role justhodl-spend-governor-role, policy
justhodl-spend-governor (the policy as it was is saved in the private bucket, spend-governor/backups/).
"""
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
from _lambda_deploy_helpers import build_zip  # noqa: E402

SRC = ROOT / "aws/lambdas/justhodl-spend-governor/source"
sys.path.insert(0, str(SRC))
import storage_writers as sw  # noqa: E402

REGION, ACCOUNT, FN = "us-east-1", "857687956942", "justhodl-spend-governor"
LIVE, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
ROLE, POLICY = "justhodl-spend-governor-role", "justhodl-spend-governor"
SIDS = ("StorageWritersLog", "StorageWritersLive")
EXPECT = "justhodl-search-library"
CFG = Config(retries={"max_attempts": 8, "mode": "standard"}, connect_timeout=10, read_timeout=920, max_pool_connections=60)
s3, lam, iam = (boto3.client(n, region_name=REGION, config=CFG) for n in ("s3", "lambda", "iam"))


def gov(payload, tail=False):
    for _ in range(20):
        try:
            x = lam.invoke(FunctionName=FN, Payload=json.dumps(dict(payload, source="ops")).encode(), LogType="Tail")
        except lam.exceptions.TooManyRequestsException:
            time.sleep(30)
            continue
        body = json.loads(x["Payload"].read() or b"{}")
        if x.get("FunctionError"):
            raise RuntimeError("governor error: %s" % json.dumps(body)[:400])
        if tail:
            import base64
            line = [t for t in base64.b64decode(x.get("LogResult", "")).decode("utf-8", "replace").splitlines() if t.startswith("REPORT")]
            body["_report"] = line[0][60:200] if line else ""
        return body
    raise RuntimeError("governor busy")


def show(r, seen):
    for x in seen[:6]:
        r.log("    %-40s %-7s %9s files added of %9s writes, %7.1f GB, %3d%%: %s" % (
            x["writer"][:40], x["kind"], "{:,}".format(x["files"]), "{:,}".format(x["writes"]), x["gb"], round(100 * x["share"]), x["verdict"]))


def main():
    with report("ops_17106_guard_holds_the_writer") as r:
        r.heading("ops 17106 - the storage fuse holds the engine that wrote the files")
        r.section("A. the answer on two known days, read from the runner")
        ok = True
        for day in ("2026-12-22", "2026-12-23"):
            m = sw.measure(s3, LIVE, day, ACCOUNT, REGION)
            r.log("%s: ok=%s %s; %s log files, %s read in %s s; about %s files added, %s GB" % (
                day, m["ok"], m["reason"] or "", "{:,}".format(m["log_files"]), m["read"], m.get("secs"), "{:,}".format(m["total_files"]), m["total_gb"]))
            fns = set()
            for x in m["writers"]:
                try:
                    lam.get_function_concurrency(FunctionName=x["writer"])
                    fns.add(x["writer"])
                except Exception:  # noqa: BLE001
                    pass
            picks, seen = sw.choose(m, "files", fns, {FN}, set(), 1, 0.2)
            show(r, seen)
            r.log("  would hold: %s" % picks)
            ok = ok and m["ok"] and picks == [EXPECT]
        if not ok:
            r.fail("the answer is not the known one: nothing changed")
            raise SystemExit(1)
        r.section("B. the governor's sight of the log (read-only)")
        doc = iam.get_role_policy(RoleName=ROLE, PolicyName=POLICY)["PolicyDocument"]
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        s3.put_object(Bucket=PRIVATE, Key="spend-governor/backups/role-policy-before-17106-%s.json" % stamp, Body=json.dumps(doc, indent=1).encode(), ContentType="application/json")
        lg = s3.get_bucket_logging(Bucket=LIVE)["LoggingEnabled"]
        arn = "arn:aws:s3:::" + lg["TargetBucket"]
        new = [{"Sid": SIDS[0], "Effect": "Allow", "Action": ["s3:ListBucket", "s3:GetObject"], "Resource": [arn, "%s/%s*" % (arn, lg["TargetPrefix"])]},
               {"Sid": SIDS[1], "Effect": "Allow", "Action": ["s3:GetBucketLogging", "s3:ListBucketVersions"], "Resource": "arn:aws:s3:::" + LIVE}]
        stmts = [s for s in doc["Statement"] if s.get("Sid") not in SIDS]
        iam.put_role_policy(RoleName=ROLE, PolicyName=POLICY, PolicyDocument=json.dumps(dict(doc, Statement=stmts + new)))
        r.ok("policy: %d statements before, %d now; the old one is saved" % (len(doc["Statement"]), len(stmts + new)))
        r.section("C. the code")
        while not 13 <= datetime.now(timezone.utc).minute <= 40:      # clear of the hourly tick at :07
            time.sleep(20)
        lam.update_function_code(FunctionName=FN, ZipFile=build_zip(SRC))
        lam.get_waiter("function_updated_v2").wait(FunctionName=FN)
        time.sleep(15)
        st = gov({"action": "status"})
        r.log("governor %s, stage %s" % (st.get("version"), st.get("stage")))
        for _ in range(5):
            t = gov({"action": "storage_selftest"})
            if t.get("ok") and t.get("writers_log") == "readable":
                break
            time.sleep(20)
        r.log("storage_selftest ok=%s, access log: %s, scenarios %s" % (t.get("ok"), t.get("writers_log"), json.dumps(t.get("scenarios"))))
        if st.get("version") != "1.7.0" or not t.get("ok") or t.get("writers_log") != "readable":
            r.fail("v1.7.0 is not proven live")
            raise SystemExit(1)
        r.section("D. the same two days, asked of the governor itself (holds nothing)")
        for day in ("2026-12-22", "2026-12-23"):
            w = gov({"action": "storage_writers", "day": day, "n": 1}, tail=True)
            r.log("%s: how=%s, would hold %s; the old rule: %s; read %s; note %s; %s" % (day, w["how"], w["names"], w["cost_rule"], json.dumps(w.get("read")), w["note"], w["_report"]))
            show(r, w["seen"])
            ok = ok and w["how"] == "written" and w["names"] == [EXPECT]
        after = gov({"action": "status"})
        r.log("ledger before %s, after %s" % (json.dumps(st.get("ledger_counts") or st.get("ledger"), default=str)[:200], json.dumps(after.get("ledger_counts") or after.get("ledger"), default=str)[:200]))
        r.kv(version=st.get("version"), ok=ok)
        if not ok:
            r.fail("live but the governor's own answer differs from the runner's")
            raise SystemExit(1)
        r.ok("the storage fuse now holds the engine that wrote the files; nothing was held by this run")


if __name__ == "__main__":
    main()
