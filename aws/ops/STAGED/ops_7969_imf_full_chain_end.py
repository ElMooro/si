"""ops 7969 - read-only final outcome (chain finished?) of the justhodl-imf-full v1.1.0 live run started by ops 7967: REPORT lines and the
engine's own result lines since the invoke (duration, status, chained), state (phase, queue, last_link, redrain
progress, failures) and the manifest (new as_of), plus the flows refreshed since the redrain began."""
from pathlib import Path
import json
import sys
import time
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
FN = "justhodl-imf-full"
SINCE_H = 3


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    name = Path(__file__).stem
    with report(name) as r:
        r.heading("%s - justhodl-imf-full v1.1.0 live outcome" % name.replace("_", " ", 1))
        r.section("runs (REPORT + result lines)")
        kw = dict(logGroupName="/aws/lambda/" + FN, startTime=int((now - timedelta(hours=SINCE_H)).timestamp() * 1000),
                  filterPattern='?REPORT ?"\\"ok\\"" ?Traceback ?chain_guard ?"Task timed out"', limit=200)
        n_to = n_ok = 0
        while True:
            o = logs.filter_log_events(**kw)
            for e in o.get("events", []):
                m = e["message"].strip()
                ts = time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000))
                if m.startswith("REPORT"):
                    dur = m.split("Duration:")[1].split("ms")[0].strip()
                    mem = m.split("Max Memory Used:")[1].split("MB")[0].strip() if "Max Memory Used:" in m else "?"
                    bad = "timeout" in m or "Status: error" in m
                    n_to += bad
                    n_ok += not bad
                    r.log("%s REPORT %.1fs mem=%sMB %s" % (ts, float(dur) / 1000, mem, "TIMEOUT/ERROR" if bad else "ended"))
                else:
                    r.log("%s %s" % (ts, m[:300]))
            if not o.get("nextToken"):
                break
            kw["nextToken"] = o["nextToken"]
        r.kv(links_ended=n_ok, links_timed_out=n_to)

        r.section("state + manifest")
        o = s3.get_object(Bucket=B, Key="data/warm/imf-full/_state/state.json")
        st = json.loads(o["Body"].read())
        r.kv(state_written=str(o["LastModified"]), version=st.get("version"), phase=st.get("phase"), queue=len(st.get("queue") or []),
             as_of=st.get("as_of"), have=len(st.get("have") or {}))
        r.log("last_link %s" % json.dumps(st.get("last_link")))
        r.log("redrain %s" % json.dumps(st.get("redrain")))
        r.log("queue head %s" % json.dumps((st.get("queue") or [])[:8]))
        r.log("failures %s" % json.dumps(st.get("failures"))[:1200])
        started = (st.get("redrain") or {}).get("started") or "9"
        fresh = sorted(((v.get("at"), k, v) for k, v in (st.get("have") or {}).items() if (v.get("at") or "") >= started))
        r.kv(refreshed_since_redrain=len(fresh), unchanged=sum(1 for _, _, v in fresh if v.get("unchanged")),
             mb=round(sum(v.get("raw_bytes") or 0 for _, _, v in fresh) / 1e6))
        for at, k, v in fresh[-15:]:
            r.log("%s %-34s %8.1fMB %5.0fs unchanged=%s" % (at, k, (v.get("raw_bytes") or 0) / 1e6, v.get("secs") or 0, v.get("unchanged")))
        cut = [(k, v.get("refresh_cut")) for k, v in (st.get("have") or {}).items() if (v.get("refresh_cut") or {}).get("at", "") >= started]
        r.log("refresh cut (copy kept): %s" % json.dumps(cut)[:800])
        o = s3.get_object(Bucket=B, Key="data/warm/imf-full/manifest.json")
        man = json.loads(o["Body"].read())
        man.pop("note", None)
        r.log("manifest written %s: %s" % (o["LastModified"], json.dumps(man)[:900]))
        if man.get("as_of", "") > "2026-12-07T23":
            r.ok("manifest as_of moved to %s" % man["as_of"])
        else:
            r.warn("manifest as_of still %s" % man.get("as_of"))
        tickets = s3.list_objects_v2(Bucket=B, Prefix="data/_state/chain-parked/" + FN + "/").get("KeyCount", 0)
        r.log("parked tickets for this engine: %s" % tickets)


if __name__ == "__main__":
    main()
