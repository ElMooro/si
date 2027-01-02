"""ops 7976 - read-only probe of two engines dying on memory: justhodl-eia-series (OutOfMemory at 3008 MB since 1.1.0)
and justhodl-provider-series (Dec 14 run timed out with memory full).  Reads states, output sizes, the input sizes of the
Dec 13 adapters (coinmetrics, occ), REPORT lines of recent runs, and measures in this runner how much memory the EIA
search phase (every built route's list held at once) takes."""
from pathlib import Path
import gzip
import json
import resource
import sys
import time
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    now = datetime.now(timezone.utc)

    def jget(key):
        try:
            raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
        except Exception:  # noqa: BLE001
            return None
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        return json.loads(raw)

    def listing(prefix):
        out, tok = [], None
        while True:
            kw = {"Bucket": B, "Prefix": prefix}
            if tok:
                kw["ContinuationToken"] = tok
            o = s3.list_objects_v2(**kw)
            out += o.get("Contents") or []
            if not o.get("IsTruncated"):
                return out
            tok = o["NextContinuationToken"]

    def rss_mb():
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0

    with report("ops_7976_eia_provider_series_oom_probe") as r:
        r.heading("ops 7976 - eia-series and provider-series memory probe")
        try:
            r.log("account settings: %s" % json.dumps(lam.get_account_settings().get("AccountLimit"), default=str)[:300])
        except Exception as e:  # noqa: BLE001
            r.warn("account settings: %s" % e)
        for fn in ("justhodl-eia-series", "justhodl-provider-series"):
            c = lam.get_function_configuration(FunctionName=fn)
            r.log("%s memory=%s timeout=%s ephemeral=%s modified=%s" % (fn, c.get("MemorySize"), c.get("Timeout"), (c.get("EphemeralStorage") or {}).get("Size"), c.get("LastModified")))
            grp = "/aws/lambda/" + fn
            try:
                kw = dict(logGroupName=grp, startTime=int((now - timedelta(days=4)).timestamp() * 1000), filterPattern="REPORT")
                n = 0
                while True:
                    o = logs.filter_log_events(**kw)
                    for e in o.get("events", []):
                        m = e["message"]
                        n += 1
                        r.log("%s %s" % (time.strftime("%m-%d %H:%M", time.gmtime(e["timestamp"] / 1000)),
                                         " | ".join(p.strip() for p in m.split("\t") if p.strip().startswith(("Duration", "Max Memory", "Status", "Error")))))
                    if not o.get("nextToken") or n > 60:
                        break
                    kw["nextToken"] = o["nextToken"]
                kw = dict(logGroupName=grp, startTime=int((now - timedelta(days=3)).timestamp() * 1000),
                          filterPattern='?Traceback ?"timed out" ?ERROR ?Error')
                o = logs.filter_log_events(**kw)
                for e in o.get("events", [])[:12]:
                    r.log("ERR %s %s" % (time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)), e["message"][:400].strip()))
            except Exception as e:  # noqa: BLE001
                r.warn("logs %s: %s" % (fn, e))

        r.section("eia-series state and outputs")
        st = jget("data/warm/eia-series/_state.json") or {}
        rs = st.get("routes") or {}
        r.log("state updated_at=%s lease_until=%s search_due=%s routes=%d" % (st.get("updated_at"), st.get("lease_until"), st.get("search_due"), len(rs)))
        by = {}
        for k, v in rs.items():
            by[v.get("status")] = by.get(v.get("status"), 0) + 1
        r.log("by status: %s" % by)
        for k, v in sorted(rs.items(), key=lambda kv: -(kv[1].get("series") or 0))[:20]:
            r.log("  %s status=%s series=%s n=%s k=%s passes=%s last_pass_s=%s built_at=%s" % (k, v.get("status"), v.get("series"), v.get("n"), v.get("k"),
                                                                                              v.get("passes_done"), v.get("last_pass_s"), v.get("built_at")))
        for k, v in rs.items():
            if v.get("status") in ("building",) or (v.get("passes_done") and v.get("status") != "built"):
                r.log("  in work: %s %s" % (k, {x: v.get(x) for x in ("status", "reason", "n", "k", "passes_done", "work_sig", "sig")}))
        lv = jget("data/library/eia/leaves.json") or {}
        r.log("leaves.json updated_at=%s version=%s series=%s routes_built=%s" % (lv.get("updated_at"), lv.get("version"), lv.get("series"), lv.get("routes_built")))
        lists = listing("data/library/eia/list/")
        r.log("list files=%d total=%.1f MB gz; biggest: %s" % (len(lists), sum(o["Size"] for o in lists) / 1e6,
                                                                ", ".join("%s %.1fMB" % (o["Key"].rsplit("/", 1)[1], o["Size"] / 1e6) for o in sorted(lists, key=lambda o: -o["Size"])[:10])))
        for pre in ("data/library/eia/codes/", "data/library/eia/search.json.gz", "data/library/eia/_work/"):
            ob = listing(pre)
            r.log("%s files=%d total=%.1f MB" % (pre, len(ob), sum(o["Size"] for o in ob) / 1e6))
        cat = jget("data/warm/eia-bank/catalog.json") or {}
        ls = cat.get("leaf_state") or {}
        big = sorted(ls.items(), key=lambda kv: -int((kv[1] or {}).get("total") or 0))[:12]
        r.log("bank biggest routes: %s" % ", ".join("%s=%s%s" % (k, (v or {}).get("total"), "" if (v or {}).get("complete") else "(dl)") for k, v in big))
        # simulate the 1.1.x search phase: every built route's list held at once
        base = rss_mb()
        held, rows = {}, 0
        t = time.time()
        for o in sorted(lists, key=lambda o: o["Size"]):
            d = jget(o["Key"]) or {}
            held[o["Key"]] = d.get("rows") or []
            rows += len(held[o["Key"]])
        r.log("holding every list at once: rows=%d rss %.0f MB -> %.0f MB (%.0f s)" % (rows, base, rss_mb(), time.time() - t))
        del held

        r.section("provider-series state and inputs")
        ps = jget("data/warm/provider-series/_state.json") or {}
        r.log("state updated_at=%s lease_until=%s" % (ps.get("updated_at"), ps.get("lease_until")))
        for k, v in sorted((ps.get("providers") or {}).items(), key=lambda kv: -(kv[1].get("seconds") or 0))[:15]:
            r.log("  %s status=%s series=%s shards=%s seconds=%s built_at=%s reason=%s" % (k, v.get("status"), v.get("series"), v.get("shards"), v.get("seconds"),
                                                                                         v.get("built_at"), (v.get("reason") or "")[:100]))
        errs = {k: (v.get("reason") or "")[:120] for k, v in (ps.get("providers") or {}).items() if v.get("status") != "built"}
        r.log("not built: %s" % json.dumps(errs)[:1500])
        idx = jget("data/warm/coinmetrics/series.json.gz") or {}
        r.log("coinmetrics index: %s" % json.dumps({k: v for k, v in idx.items() if k != "parts"}, default=str)[:600])
        parts = listing("data/warm/coinmetrics/")
        r.log("coinmetrics files=%d total=%.1f MB gz; %s" % (len(parts), sum(o["Size"] for o in parts) / 1e6,
                                                           ", ".join("%s %.1fMB %s" % (o["Key"].rsplit("/", 1)[1], o["Size"] / 1e6, o["LastModified"].strftime("%m-%d %H:%M")) for o in parts[:40])))
        occ = listing("data/warm/occ")
        r.log("occ files=%d total=%.1f MB" % (len(occ), sum(o["Size"] for o in occ) / 1e6))
        x = listing("data/library/x/")
        per = {}
        for o in x:
            p = o["Key"][len("data/library/x/"):].split("/", 1)[0]
            per.setdefault(p, [0, 0, None])
            per[p][0] += 1
            per[p][1] += o["Size"]
            lm = o["LastModified"].strftime("%m-%d %H:%M")
            per[p][2] = max(per[p][2] or "", lm)
        r.log("library/x biggest: %s" % ", ".join("%s files=%d %.1fMB last=%s" % (k, v[0], v[1] / 1e6, v[2]) for k, v in sorted(per.items(), key=lambda kv: -kv[1][1])[:15]))
        # one coinmetrics part: how much memory as objects, and as JSON text
        if idx.get("parts"):
            base = rss_mb()
            raw = s3.get_object(Bucket=B, Key=idx["parts"][0])["Body"].read()
            doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
            ser = doc.get("series") or []
            pts = sum(len(s.get("obs") or []) for s in ser)
            r.log("part 0: gz %.1f MB, series=%d points=%d, rss %.0f -> %.0f MB" % (len(raw) / 1e6, len(ser), pts, base, rss_mb()))
            txt = sum(len(json.dumps(s.get("obs"), separators=(",", ":"))) for s in ser)
            r.log("part 0 obs as JSON text: %.1f MB" % (txt / 1e6))


if __name__ == "__main__":
    main()
