"""ops 17205 (Khalid 2026-12-24 13:54 UTC) - the spend brakes proven live with made-up readings; no real money is spent, no page is touched.

  1. the governor answers with its new version, and one ordinary round runs clean
  2. made-up storms on its idle canary: a day's cap, a run storm, a file-writing storm; each is held, then released as it was
  3. the outside guard's download fuse on an old, empty, unused bucket: one address refused, then all public reads closed, then both undone
Numbers and names are sealed.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "scripts"):
    sys.path.insert(0, str(ROOT / p))
GOV, CANARY, PRIVATE = "justhodl-spend-governor", "justhodl-spend-governor-canary", "justhodl-ops-private-857687956942"
ACC = "-857687956942"
OLD = ["openbb-platform" + ACC, "khalid-charts" + ACC, "financial-intelligence" + ACC, "daily-liquidity-reports", "macro-data-lake", "ai-assistant-downloads", "openbb-dashboard-public"]


def cl(name, wait=300):
    import boto3
    from botocore.config import Config
    return boto3.client(name, region_name="us-east-1", config=Config(retries={"max_attempts": 2, "mode": "standard"}, read_timeout=wait))


def drill(s3):
    """The outside guard's own code, pointed at a bucket nobody uses, with its notes kept in memory."""
    import spend_backstop as sb
    name = made = None
    for b in OLD:
        try:
            s3.get_bucket_policy(Bucket=b)
        except Exception as e:  # noqa: BLE001
            if getattr(e, "response", {}).get("Error", {}).get("Code") == "NoSuchBucketPolicy":
                name = b
                break
    if not name:
        return {"ok": None, "why": "no unused bucket without a policy"}

    class Drill(sb.Run):
        def get(self, key):
            return None

        def put(self, key, doc):
            pass

        def event(self, kind, subject, body, lines=()):
            self.trouble.append(kind)
    live, sb.LIVE = sb.LIVE, name
    out = {"bucket": name}
    base = {"Version": "2012-10-17", "Statement": [{"Sid": "DrillOnly", "Effect": "Deny", "Principal": "*", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::%s/*" % name,
                                                    "Condition": {"Bool": {"aws:SecureTransport": "false"}}}]}
    try:
        s3.put_bucket_policy(Bucket=name, Policy=json.dumps(base))
        made = True
        run = Drill(datetime.now(timezone.utc), make=lambda n, region=None: s3 if n == "s3" else None)
        block0 = run.public_block()
        run.close({"gb_out": 120.0, "hours": 1.0, "usd_out": 10.8, "top_ips": [("192.0.2.1", 110.0)]})
        p = run.policy()["Statement"]
        out["one_address_refused"] = any(x.get("Sid") == sb.SID and "192.0.2.1" in json.dumps(x["Condition"]) for x in p) and len(p) == 2
        run.reopen("drill")
        out["and_let_back"] = [x["Sid"] for x in run.policy()["Statement"]] == ["DrillOnly"]
        # this unused bucket is already closed to the public, so open only the one switch the fuse turns, on a bucket whose policy lets nobody in
        s3.put_public_access_block(Bucket=name, PublicAccessBlockConfiguration=dict(block0, RestrictPublicBuckets=False))
        run.close({"gb_out": 120.0, "hours": 1.0, "usd_out": 10.8, "top_ips": [("192.0.2.1", 5.0)]})
        out["public_reads_closed"] = run.public_block()["RestrictPublicBuckets"] is True
        run.reopen("drill")
        out["and_opened"] = run.public_block()["RestrictPublicBuckets"] is False
        s3.put_public_access_block(Bucket=name, PublicAccessBlockConfiguration=block0)
        out["as_before"] = run.public_block() == block0
    finally:
        sb.LIVE = live
        if made:
            s3.delete_bucket_policy(Bucket=name)
    out["ok"] = all(out.get(k) for k in ("one_address_refused", "and_let_back", "public_reads_closed", "and_opened", "as_before"))
    return out


def main():
    from ops_report import report
    import sealed_report
    lam, s3 = cl("lambda"), cl("s3")

    def ask(payload):
        x = lam.invoke(FunctionName=GOV, Payload=json.dumps(payload).encode())
        body = json.loads(x["Payload"].read() or b"null")
        return {"failed": x["FunctionError"], "body": body} if x.get("FunctionError") else body
    reserved = lambda: lam.get_function_concurrency(FunctionName=CANARY).get("ReservedConcurrentExecutions")  # noqa: E731
    bad = []
    with report("ops_17205_brakes_proof") as r:
        r.heading("ops 17205 - the spend brakes, proven with made-up readings")
        res = {"canary_before": reserved()}
        res["tick"] = ask({"action": "tick"})
        res["status"] = st = ask({"action": "status"})
        r.log("governor version %s, stage %s" % (st.get("version"), st.get("stage")))
        if st.get("version") != "1.8.0" or st.get("stage") != "NORMAL":
            bad.append("status")
        for name in ("cap_selftest", "anomaly_selftest", "storm_selftest"):
            res[name] = x = ask({"action": name})
            r.log("%s: %s" % (name, "held and released" if x.get("ok") else "NOT PROVEN"))
            if not x.get("ok"):
                bad.append(name)
        res["logs_check"] = ask({"action": "logs_check"})
        res["s3_watch"] = x = ask({"action": "s3_watch", "hours": 1})
        r.log("the live look at the bucket's log: %s" % ("answered" if x.get("ok") else "no answer"))
        if not x.get("ok"):
            bad.append("s3_watch")
        res["drill"] = x = drill(s3)
        r.log("download fuse on an unused bucket: %s" % ("closed, opened, as before" if x.get("ok") else "NOT PROVEN"))
        if not x.get("ok"):
            bad.append("drill")
        res["canary_after"] = reserved()
        res["pool"] = lam.get_account_settings()["AccountLimit"]
        if res["canary_after"] != res["canary_before"]:
            bad.append("canary")
        res["state"] = json.loads(s3.get_object(Bucket=PRIVATE, Key="spend-governor/state.json")["Body"].read())
        res["state"].pop("ledger", None)
        r.lines.append("<!-- SEALED")
        r.lines.append(sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(res, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()))
        r.lines.append("SEALED-END -->")
        for b in bad:
            r.warn("not proven: %s" % b)
        r.ok("done")


if __name__ == "__main__":
    main()
