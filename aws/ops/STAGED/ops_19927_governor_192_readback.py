"""ops 19927 - READ-ONLY read-back of spend governor 1.9.2 (daily health run 2027-01-01, after commit 5aef3640).

5aef3640 (deploy-lambdas 53133456295) carries the anomaly baselines through the month rollover: meter() keeps its per-day
record when the month key changes. Before it, the first windows of every month measured each engine against the
600-invocation floor (baseline_days 0), which held justhodl-symdir and justhodl-edgar-insiders 6 h at 03:07 UTC (#236).

This op invokes only {"action":"status"} and reads the function's configuration: version (1.9.2 expected), the meter's
daily record (still there, the same days the 11:23 read saw plus today's), the CAP six unchanged, no ANOM hold, stage.
Nothing is released, retimed, written or deleted.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

REGION = "us-east-1"
GOVERNOR = "justhodl-spend-governor"
EXPECTED_VERSION = "1.9.2"
EXPECTED_CAP = ["ecb-data-daily-updater", "google-trends-agent", "justhodl-event-coordinator", "justhodl-miss-calibrator", "justhodl-tv-bars", "ofrapi"]
PUSHED = "2027-01-01T11:41:00"


def selftest():
    assert EXPECTED_VERSION > "1.9.1" and len(EXPECTED_CAP) == 6


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report

    selftest()
    cfg = Config(retries={"max_attempts": 6, "mode": "standard"}, connect_timeout=10, read_timeout=120)
    lam = boto3.client("lambda", region_name=REGION, config=cfg)
    now = datetime.now(timezone.utc)

    def gov(payload, tries=6):
        for _ in range(tries):
            try:
                resp = lam.invoke(FunctionName=GOVERNOR, InvocationType="RequestResponse", Payload=json.dumps(payload).encode())
                body = json.loads(resp["Payload"].read() or b"{}")
                if resp.get("FunctionError"):
                    return {"error": json.dumps(body)[:600]}
                return body
            except lam.exceptions.TooManyRequestsException:
                time.sleep(30)
        return {"error": "governor busy after %d attempts" % tries}

    with report("ops_19927_governor_192_readback") as r:
        r.heading("ops 19927 - governor 1.9.2 read-back %s (version, meter daily record, CAP six, ANOM none; read-only)" % now.date())
        c = lam.get_function_configuration(FunctionName=GOVERNOR)
        lm = str(c.get("LastModified") or "")
        r.log("function LastModified %s | state %s | update %s | %s" % (lm, c.get("State"), c.get("LastUpdateStatus"), (c.get("Description") or "")[:90]))
        if lm[:19] < PUSHED:
            r.warn("LastModified %s is before the 11:41 push: main is ahead of AWS" % lm)
        st = gov({"action": "status"})
        if "error" in st:
            r.fail("status invoke failed: %s" % str(st["error"])[:500])
            sys.exit(1)
        mt = st.get("meter") or {}
        days = sorted((mt.get("daily") or {}).keys()) if isinstance(mt.get("daily"), dict) else []
        r.log("version %s | mode %s | stage %s since %s | cap $%s | MTD $%s forecast $%s" % (
            st.get("version"), st.get("mode"), st.get("stage"), st.get("stage_since"), st.get("cap"), st.get("budget_actual"), st.get("budget_forecast")))
        r.log("meter month %s | daily record days: %d %s" % (mt.get("month"), len(days), days))
        r.log("capped: %s | anomaly held: %s | January anomaly holds: %s" % (
            st.get("capped"), st.get("anomaly_held") or "none", json.dumps(((st.get("anomalies") or {}).get("holds") or {}), default=str)[:300]))
        ok = True
        if st.get("version") != EXPECTED_VERSION:
            r.warn("version %s - %s expected after 5aef3640" % (st.get("version"), EXPECTED_VERSION))
            ok = False
        if sorted(st.get("capped") or []) != EXPECTED_CAP:
            r.warn("CAP list changed: %s" % sorted(st.get("capped") or []))
            ok = False
        if st.get("anomaly_held"):
            r.warn("ANOM holds present: %s" % st.get("anomaly_held"))
            ok = False
        if not days:
            r.warn("the meter's daily record is empty after the deploy - it should hold today's day at least")
            ok = False
        r.kv(version=str(st.get("version")), stage=str(st.get("stage")), daily_days=str(len(days)), capped=str(len(st.get("capped") or [])),
             anomaly_held=str(len(st.get("anomaly_held") or [])), last_modified=lm)
        if ok:
            r.ok("governor %s live; daily record %d day(s); CAP six unchanged; no ANOM hold; nothing changed by this op" % (st.get("version"), len(days)))
        else:
            r.fail("read-back found a difference - see the warnings")
            sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
        print("selftest ok")
    else:
        main()
