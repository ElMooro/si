"""ops 7979 - outcome of the ops 7978 live runs (read-only): REPORT lines (duration, memory, status) of every
justhodl-eia-series and justhodl-provider-series invocation since 10:54 UTC Dec 15 (chained runs included), errors,
the states, and the documents each run rewrites (leaves.json, search, index.json, the rebuilt provider files)."""
from pathlib import Path
import gzip
import json
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
SINCE = datetime(2026, 12, 15, 10, 54, tzinfo=timezone.utc)


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")

    def jget(key):
        try:
            o = s3.get_object(Bucket=B, Key=key)
        except Exception:  # noqa: BLE001
            return None, None
        raw = o["Body"].read()
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        return json.loads(raw), o["LastModified"]

    def head(key):
        try:
            h = s3.head_object(Bucket=B, Key=key)
            return "%s %.1fMB" % (h["LastModified"].strftime("%m-%d %H:%M:%S"), h["ContentLength"] / 1e6)
        except Exception:  # noqa: BLE001
            return "missing"

    with report("ops_7979_series_engines_outcome") as r:
        r.heading("ops 7979 - eia-series / provider-series live outcome")
        for fn in ("justhodl-eia-series", "justhodl-provider-series"):
            r.section(fn)
            grp = "/aws/lambda/" + fn
            kw = dict(logGroupName=grp, startTime=int(SINCE.timestamp() * 1000), filterPattern='?REPORT ?Traceback ?ERROR ?"timed out" ?Error')
            bad = 0
            while True:
                o = logs.filter_log_events(**kw)
                for e in o.get("events", []):
                    m = e["message"]
                    t = time.strftime("%H:%M:%S", time.gmtime(e["timestamp"] / 1000))
                    if m.startswith("REPORT"):
                        parts = [p.strip() for p in m.split("\t") if p.strip().startswith(("Duration", "Max Memory", "Status", "Error"))]
                        err = any(p.startswith(("Status", "Error")) for p in parts)
                        bad += err
                        (r.warn if err else r.ok)("%s %s" % (t, " | ".join(parts)))
                    else:
                        bad += 1
                        r.warn("%s %s" % (t, m[:400].strip()))
                if not o.get("nextToken"):
                    break
                kw["nextToken"] = o["nextToken"]
            r.log("error lines / failed runs since 10:54: %d" % bad)
        r.section("eia-series documents")
        st, lm = jget("data/warm/eia-series/_state.json")
        st = st or {}
        rs = st.get("routes") or {}
        by = {}
        for v in rs.values():
            by[v.get("status")] = by.get(v.get("status"), 0) + 1
        r.log("state updated_at=%s lease_until=%s search_due=%s by status=%s" % (st.get("updated_at"), st.get("lease_until"), st.get("search_due"), by))
        fresh = sorted((v.get("built_at") or "", k) for k, v in rs.items() if (v.get("built_at") or "") >= SINCE.isoformat())
        r.log("routes built since 10:54: %d: %s" % (len(fresh), ", ".join(k for _, k in fresh[:60])))
        for k, v in rs.items():
            if v.get("status") == "building":
                r.log("  building %s %s" % (k, {x: v.get(x) for x in ("reason", "n", "k", "passes_done", "last_pass_s")}))
        lv, lvm = jget("data/library/eia/leaves.json")
        lv = lv or {}
        (r.ok if (lv.get("updated_at") or "") >= SINCE.isoformat() else r.warn)(
            "leaves.json updated_at=%s version=%s routes_built=%s series=%s" % (lv.get("updated_at"), lv.get("version"), lv.get("routes_built"), lv.get("series")))
        r.log("search.json.gz %s; codes/00 %s" % (head("data/library/eia/search.json.gz"), head("data/library/eia/codes/00.json.gz")))
        r.log("list aeo_2015 %s; list seds %s" % (head("data/library/eia/list/aeo_2015.json.gz"), head("data/library/eia/list/seds.json.gz")))
        r.section("provider-series documents")
        ps, _ = jget("data/warm/provider-series/_state.json")
        ps = ps or {}
        r.log("state updated_at=%s lease_until=%s" % (ps.get("updated_at"), ps.get("lease_until")))
        rebuilt = sorted((v.get("built_at") or "", k, v.get("seconds"), v.get("series")) for k, v in (ps.get("providers") or {}).items()
                         if (v.get("built_at") or v.get("checked_at") or "") >= SINCE.isoformat())
        r.log("providers written since 10:54: %d: %s" % (len(rebuilt), ", ".join("%s(%ss,%s)" % (k, s_, n) for _, k, s_, n in rebuilt)))
        errs = {k: (v.get("reason") or "")[:100] for k, v in (ps.get("providers") or {}).items() if v.get("status") not in ("built",)}
        r.log("not built: %s" % json.dumps(errs)[:800])
        ix, _ = jget("data/library/x/index.json")
        ix = ix or {}
        (r.ok if (ix.get("updated_at") or "") >= SINCE.isoformat() else r.warn)(
            "index.json updated_at=%s version=%s series=%s" % (ix.get("updated_at"), ix.get("version"), ix.get("series")))
        r.log("search.json.gz %s; snb list %s; snb shard 0 %s" % (head("data/library/x/search.json.gz"), head("data/library/x/snb/list.json.gz"), head("data/library/x/snb/s/0.json.gz")))


if __name__ == "__main__":
    main()
