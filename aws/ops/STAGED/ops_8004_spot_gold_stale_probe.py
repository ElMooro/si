"""ops 8004 - read-only: why spot gold (TVC:GOLD) stops at 2026-12-11 on the watchlist route, and how many other banked
TradingView ids have stopped the same way.

Reads every bank the symbol directory tries for TVC:GOLD (warehouse keys, tv-bars universe, FMP lane bank), the
universe index entry and its failures, the tv-bars schedules, and the live /series answer. Counts universe ids whose
last bar is more than 4 days old. Also reads TradingView's own description of each blank INDEX: breadth id in the
watchlist (symbol search), to learn which index and which average each one is before any is derived. Writes nothing.
"""
from pathlib import Path
from datetime import datetime, timezone, timedelta
import gzip
import hashlib
import importlib.util
import json
import sys
import urllib.parse

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
IDS = ["TVC:GOLD", "TVC:SILVER", "TVC:USOIL", "TVC:UKOIL", "TVC:DXY", "TVC:VIX", "FX:EURUSD", "OANDA:XAUUSD"]


def _doc(s3, bucket, key):
    try:
        o = s3.get_object(Bucket=bucket, Key=key)
    except Exception:  # noqa: BLE001
        return None, None
    raw = o["Body"].read()
    try:
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw), o["LastModified"].isoformat()
    except Exception:  # noqa: BLE001
        return {"unreadable": True}, o["LastModified"].isoformat()


def _last(doc):
    rows = (doc or {}).get("bars") or (doc or {}).get("ohlc") or (doc or {}).get("rows") or (doc or {}).get("observations") or []
    if not rows:
        return None, 0
    r = rows[-1]
    t = r[0] if isinstance(r, list) else (r.get("time") or r.get("date") or r.get("t"))
    if isinstance(t, (int, float)):
        t = datetime.fromtimestamp(t / 1000 if t > 1e12 else t, tz=timezone.utc).strftime("%Y-%m-%d")
    return str(t)[:10], len(rows)


def main():
    import boto3
    from ops_report import report
    spec = importlib.util.spec_from_file_location("p7987", ROOT / "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    P = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(P)
    s3 = boto3.client("s3", region_name="us-east-1")
    B = P.BUCKET
    with report("ops_8004_spot_gold_stale_probe") as r:
        for sid in IDS:
            safe = __import__("re").sub(r"[^A-Za-z0-9_.\-!]", "__", sid)
            keys = ["data/warm/tv-bars/universe/%s.json.gz" % safe, "data/warm/fmp-tv/%s.json.gz" % safe.upper()]
            for s in (sid, "tv:" + sid):
                h = hashlib.sha1(s.encode()).hexdigest()
                keys.append("data/series-cache/%s/%s.json" % (h[:2], h))
            for k in keys:
                d, lm = _doc(s3, B, k)
                if d is None:
                    continue
                last, n = _last(d)
                r.log("%s bank %s last=%s n=%s modified=%s source=%s" % (sid, k, last, n, lm, str(d.get("source") or d.get("provider") or "")[:80]))
            try:
                j = json.loads(P.http(P.PROXY + "/series?id=" + urllib.parse.quote(sid, safe=""), timeout=60))
                o = j.get("ohlc") or j.get("data") or j.get("points") or []
                r.log("%s /series last=%s n=%s source=%s via=%s" % (sid, (o[-1][0] if o else None), len(o), j.get("source"), j.get("via")))
            except Exception as e:  # noqa: BLE001
                r.log("%s /series error %s" % (sid, str(e)[:120]))
        idx, lm = _doc(s3, B, "data/warm/tv-bars/universe/_index.json")
        syms = (idx or {}).get("symbols") or {}
        r.log("universe index modified=%s symbols=%d updated_at=%s" % (lm, len(syms), (idx or {}).get("updated_at")))
        for sid in IDS:
            r.log("index %s %s failure=%s" % (sid, syms.get(sid), ((idx or {}).get("failures") or {}).get(sid)))
        cut = (datetime.now(timezone.utc) - timedelta(days=4)).strftime("%Y-%m-%d")
        stale = sorted(s for s, m in syms.items() if (m.get("last") or "")[:10] < cut)
        asof = {}
        for m in syms.values():
            asof[(m.get("as_of") or "")[:10]] = asof.get((m.get("as_of") or "")[:10], 0) + 1
        r.kv(universe=len(syms), stale_4d=len(stale))
        r.log("index as_of days (newest 12): %s" % sorted(asof.items())[-12:])
        r.log("stale sample: %s" % stale[:60])
        fails = (idx or {}).get("failures") or {}
        r.log("failures %d, newest: %s" % (len(fails), sorted(fails.items(), key=lambda x: str(x[1].get("at")))[-8:]))
        st, lm2 = _doc(s3, B, "data/warm/tv-bars/_state.json")
        r.log("state modified=%s keys=%s" % (lm2, sorted((st or {}).keys())[:30]))
        ev = boto3.client("events", region_name="us-east-1")
        for rule in ev.list_rule_names_by_target(TargetArn="arn:aws:lambda:us-east-1:857687956942:function:justhodl-tv-bars").get("RuleNames", []):
            d = ev.describe_rule(Name=rule)
            tg = ev.list_targets_by_rule(Rule=rule).get("Targets", [])
            r.log("rule %s %s %s input=%s" % (rule, d.get("State"), d.get("ScheduleExpression"), [t.get("Input") for t in tg]))
        sch = boto3.client("scheduler", region_name="us-east-1")
        for page in sch.get_paginator("list_schedules").paginate():
            for s in page.get("Schedules", []):
                if "tv-bars" in s["Name"]:
                    d = sch.get_schedule(Name=s["Name"], GroupName=s.get("GroupName", "default"))
                    r.log("schedule %s %s %s input=%s" % (s["Name"], d.get("State"), d.get("ScheduleExpression"), (d.get("Target") or {}).get("Input")))
        census = P.unpack(ROOT / "aws/ops/reports/latest/ops_7984_true_watchlist_recount.md", "census")
        blank = sorted(k for k, v in census.items() if k.startswith("INDEX:") and v[0] == "none" and "-" not in k)
        desc = {}
        for sid in blank:
            code = sid.split(":", 1)[1]
            try:
                j = json.loads(P.http("https://symbol-search.tradingview.com/symbol_search/v3/?text=%s&exchange=INDEX&hl=0&lang=en&domain=production"
                                      % urllib.parse.quote(code), headers={"Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/"}, timeout=30))
                hits = [h for h in (j.get("symbols") or []) if str(h.get("symbol", "")).upper() == code.upper()]
                desc[sid] = (hits[0].get("description") if hits else None)
            except Exception as e:  # noqa: BLE001
                desc[sid] = "ERR %s" % type(e).__name__
            __import__("time").sleep(0.4)
        r.kv(index_blank=len(blank), described=sum(1 for v in desc.values() if v and not str(v).startswith("ERR")))
        for k in blank:
            r.log("desc %s = %s" % (k, desc[k]))
        r.ok("probe ran")


if __name__ == "__main__":
    main()
