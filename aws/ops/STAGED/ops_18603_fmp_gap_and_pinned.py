"""ops 18603 - read-only: what the engines that ran around 23:27-23:35 UTC (2026-12-25, FMP key changed) wrote, against the time before; how the FMP walker and bank ended;
the three engines whose schedule runs a pinned version: does that version differ from the newest one in anything but the key.  Sealed; public: counts only."""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
B = "justhodl-dashboard-live"
DOCS = ["chart-patterns", "desk-returns", "insider-sell-cluster", "pairs-arb", "rating-change-cluster", "squeeze-pretrigger", "starmine", "sympathetic-momentum", "treasury-rehypo", "earnings-season"]


def shape(d, depth=0):
    if isinstance(d, dict):
        return {k: (shape(v, depth + 1) if depth < 1 else (len(v) if isinstance(v, (list, dict)) else v if isinstance(v, (int, float, bool)) or v is None else str(v)[:60])) for k, v in list(d.items())[:40]}
    if isinstance(d, list):
        return "list of %d" % len(d)
    return d if isinstance(d, (int, float, bool)) or d is None else str(d)[:100]


def main():
    import boto3
    from ops_report import report
    import sealed_report
    s3, lam, sch = (boto3.client(n, region_name="us-east-1") for n in ("s3", "lambda", "scheduler"))
    out = {}

    def read(key, ver=None):
        b = s3.get_object(Bucket=B, Key=key, **({"VersionId": ver} if ver else {}))["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report("ops_18603_fmp_gap_and_pinned") as r:
        r.heading("ops 18603 - the gap, and the pinned versions")
        for n in DOCS:
            key = "data/%s.json" % n
            vs = sorted((v for v in s3.list_object_versions(Bucket=B, Prefix=key).get("Versions", []) if v["Key"] == key), key=lambda v: v["LastModified"], reverse=True)[:3]
            out[n] = {"versions": [[v["LastModified"].strftime("%d %H:%M"), v["Size"]] for v in vs], "now": shape(read(key, vs[0]["VersionId"])), "before": shape(read(key, vs[1]["VersionId"])) if len(vs) > 1 else None}
        st = read("data/warm/fmp/_state/state.json")
        cat = (read("data/warm/fmp/catalog.json") or {}).get("datasets") or {}
        out["walker"] = {"last_run": st.get("last_run"), "key_status": st.get("key_status"), "lease": st.get("lease_until"), "hold": st.get("bandwidth_hold_until"),
                         "refused by the key": sorted(k for k, v in cat.items() if v.get("last_verdict") == "http401")}
        import re
        m = re.search(r'^ROOT\s*=\s*"([^"]+)"', (ROOT / "aws/lambdas/justhodl-fmp-bank/source/lambda_function.py").read_text(), re.M)
        b = read(m.group(1) + "_state/state.json")
        out["bank"] = {"last_run": b.get("last_run"), "key_status": b.get("key_status")}
        targets = {}
        for p in sch.get_paginator("list_schedules").paginate():
            for x in p["Schedules"]:
                if x["Target"]["Arn"].endswith(":live"):
                    targets[x["Name"]] = x["Target"]["Arn"].split(":")[-2]
        for n in ("justhodl-katlin", "justhodl-research-backtest", "justhodl-risk-gate"):
            v, new = lam.get_function_configuration(FunctionName=n, Qualifier="live"), lam.get_function_configuration(FunctionName=n)
            ev, en = ((x.get("Environment") or {}).get("Variables") or {} for x in (v, new))
            skip = ("FunctionArn", "Version", "LastModified", "RevisionId", "ResponseMetadata", "Environment", "MasterArn", "State", "StateReason", "StateReasonCode", "LastUpdateStatus", "Description", "ConfigSha256")
            out[n] = {"live": v["Version"], "same code": v["CodeSha256"] == new["CodeSha256"], "settings that differ": sorted(k for k in set(ev) | set(en) if ev.get(k) != en.get(k)),
                      "config that differs": sorted(k for k in set(v) | set(new) if k not in skip and v.get(k) != new.get(k)), "description": [v.get("Description"), new.get("Description")], "schedules": [k for k, f in targets.items() if f == n]}
        out["schedules at live"] = targets
        r.log("documents looked at: %d; walker key status: %s; bank: %s; pinned engines with the same code: %d of 3" % (len(DOCS), out["walker"]["key_status"], out["bank"]["key_status"], sum(out[n]["same code"] for n in ("justhodl-katlin", "justhodl-research-backtest", "justhodl-risk-gate"))))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
