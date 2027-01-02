"""ops 7966 - read-only diagnosis of justhodl-imf-full's weekly timeouts: state.json (phase, queue head and attempts,
held flows with sizes and drain times, failures), manifest, REPORT lines for 21 days, function config, and a 45 s
timed stream of the queue-head flow from api.imf.org to measure its delivery rate (nothing written)."""
from pathlib import Path
import json
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
FN = "justhodl-imf-full"
API = "https://api.imf.org/external/sdmx/2.1"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    now = datetime.now(timezone.utc)

    with report("ops_7966_imf_full_diagnose") as r:
        r.heading("ops 7966 - justhodl-imf-full weekly timeout diagnosis")
        r.section("config")
        c = lam.get_function_configuration(FunctionName=FN)
        r.kv(timeout=c["Timeout"], memory=c["MemorySize"], modified=c["LastModified"], env_keys=",".join(sorted((c.get("Environment") or {}).get("Variables", {}).keys())))
        try:
            ei = lam.get_function_event_invoke_config(FunctionName=FN)
            r.kv(max_retry=ei.get("MaximumRetryAttempts"), max_age=ei.get("MaximumEventAgeInSeconds"))
        except Exception as exc:  # noqa: BLE001
            r.log("no event invoke config: %s" % str(exc)[:120])

        r.section("manifest")
        o = s3.get_object(Bucket=B, Key="data/warm/imf-full/manifest.json")
        r.log("written %s: %s" % (o["LastModified"], o["Body"].read().decode()[:900]))

        r.section("state")
        o = s3.get_object(Bucket=B, Key="data/warm/imf-full/_state/state.json")
        st = json.loads(o["Body"].read())
        have = st.get("have") or {}
        q = st.get("queue") or []
        r.kv(written=str(o["LastModified"]), phase=st.get("phase"), as_of=st.get("as_of"), lease_until=st.get("lease_until"),
             queue=len(q), have=len(have), vintages=sum(1 for v in have.values() if v.get("vintage")),
             failures=len(st.get("failures") or {}), universe=len(st.get("universe") or {}))
        r.log("last_discover %s catalog %s" % (json.dumps(st.get("last_discover")), st.get("catalog_endpoint")))
        r.log("queue head 25: %s" % json.dumps(q[:25]))
        for fid in [x[0] for x in q[:6]]:
            r.log("head %s have=%s" % (fid, json.dumps(have.get(fid))))
        r.log("failures: %s" % json.dumps(st.get("failures"))[:1500])
        nv = {k: v for k, v in have.items() if not v.get("vintage")}
        r.kv(non_vintage=len(nv), nv_gb=round(sum(v.get("raw_bytes") or 0 for v in nv.values()) / 1e9, 2),
             all_gb=round(sum(v.get("raw_bytes") or 0 for v in have.values()) / 1e9, 2))
        big = sorted(have.items(), key=lambda kv: -(kv[1].get("raw_bytes") or 0))[:25]
        for fid, v in big:
            r.log("big %-40s %8.1f MB raw %7.1f MB gz mode=%s vint=%s at=%s" % (fid, (v.get("raw_bytes") or 0) / 1e6, (v.get("gz_bytes") or 0) / 1e6, v.get("mode"), v.get("vintage"), v.get("at")))
        # drain cadence: sort by 'at', gap to the previous = approx per-flow time
        rows = sorted(((v.get("at") or "", fid, v) for fid, v in have.items()))
        prev = None
        r.log("most recent 60 drains (gap s = time since previous drain):")
        out = []
        for at, fid, v in rows:
            try:
                t = datetime.fromisoformat(at).timestamp()
            except Exception:  # noqa: BLE001
                t = None
            gap = round(t - prev) if (t and prev) else None
            prev = t or prev
            out.append("%s %-38s %7.1fMB gap=%s" % (at, fid, (v.get("raw_bytes") or 0) / 1e6, gap))
        for line in out[-60:]:
            r.log(line)
        by_day = {}
        for at, fid, v in rows:
            by_day[at[:10]] = by_day.get(at[:10], 0) + 1
        r.log("drains by day: %s" % json.dumps(by_day))

        r.section("REPORT lines 21 days")
        kw = dict(logGroupName="/aws/lambda/" + FN, startTime=int((now - timedelta(days=21)).timestamp() * 1000),
                  filterPattern='REPORT', limit=100)
        n = 0
        while n < 80:
            o = logs.filter_log_events(**kw)
            for e in o.get("events", []):
                n += 1
                m = e["message"]
                dur = m.split("Duration:")[1].split("ms")[0].strip() if "Duration:" in m else "?"
                stt = "timeout" if "timeout" in m else ("error" if "error" in m.lower() else "ok")
                r.log("%s dur=%sms %s" % (time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)), dur, stt))
            if not o.get("nextToken"):
                break
            kw["nextToken"] = o["nextToken"]
        kw = dict(logGroupName="/aws/lambda/" + FN, startTime=int((now - timedelta(days=21)).timestamp() * 1000),
                  filterPattern='?ok ?phase ?Traceback ?Error', limit=40)
        o = logs.filter_log_events(**kw)
        for e in o.get("events", [])[:40]:
            r.log("line %s %s" % (time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)), e["message"][:250].strip()))

        r.section("timed stream of queue head (45 s cap)")
        targets = [x[0] for x in q[:2]] or [k for k, _ in big[:1]]
        for fid in targets:
            url = API + "/data/" + fid
            t0 = time.time()
            n, first = 0, None
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "JustHodl Research", "Accept": "application/xml"})
                with urllib.request.urlopen(req, timeout=60) as resp:
                    r.log("%s status %s headers %s" % (fid, resp.status, {k: resp.headers.get(k) for k in ("Content-Length", "Content-Type", "Transfer-Encoding", "Content-Encoding")}))
                    while time.time() - t0 < 45:
                        ch = resp.read(1 << 20)
                        if first is None:
                            first = round(time.time() - t0, 1)
                        if not ch:
                            break
                        n += len(ch)
                el = time.time() - t0
                r.log("%s first_byte %ss read %.1f MB in %.1fs = %.2f MB/s (done=%s)" % (fid, first, n / 1e6, el, n / 1e6 / max(el, 0.1), el < 45))
            except Exception as exc:  # noqa: BLE001
                r.log("%s error after %.1fs: %s %s" % (fid, time.time() - t0, type(exc).__name__, str(exc)[:160]))


if __name__ == "__main__":
    main()
