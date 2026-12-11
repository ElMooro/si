#!/usr/bin/env python3
"""ops 7356 - READ-ONLY: measure what the signal grading loop has to work with (fix 1 of the 2026-12-11 audit).

Counts only: the signals and outcomes tables (status, direction, origin, symbol shapes, field presence), whether each
pending symbol has a per-symbol history in the price bank, the bank and splits-bank layout, grouped-file write times,
the checker/scorecard/calibrator settings and recent checker durations. Nothing is written to AWS; nothing is invoked.
"""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7356_grading_loop_probe"
BUCKET = "justhodl-dashboard-live"
EOD = "data/warm/polygon-full/eod/"


def main():
    import boto3
    from boto3.dynamodb.conditions import Attr  # noqa: F401
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    ddb = boto3.client("dynamodb", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    ssm = boto3.client("ssm", region_name="us-east-1")

    def gz(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        try:
            b = gzip.decompress(b)
        except OSError:
            pass
        return json.loads(b)

    with report(NAME) as r:
        r.heading("ops 7356 - grading loop probe (read-only)")

        r.section("tables")
        for t in ("justhodl-signals", "justhodl-outcomes"):
            d = ddb.describe_table(TableName=t)["Table"]
            r.log("%s items~%s bytes~%s billing=%s gsi=%s keys=%s" % (t, d.get("ItemCount"), d.get("TableSizeBytes"),
                  (d.get("BillingModeSummary") or {}).get("BillingMode", "PROVISIONED"),
                  [(g["IndexName"], [k["AttributeName"] for k in g["KeySchema"]]) for g in d.get("GlobalSecondaryIndexes", [])],
                  [k["AttributeName"] for k in d["KeySchema"]]))
            try:
                pb = ddb.describe_continuous_backups(TableName=t)["ContinuousBackupsDescription"]
                r.log("  pitr=%s" % (pb.get("PointInTimeRecoveryDescription") or {}).get("PointInTimeRecoveryStatus"))
            except Exception as e:  # noqa: BLE001
                r.log("  pitr read failed %s" % type(e).__name__)

        r.section("signals table scan")
        proj = "signal_id, signal_type, #s, measure_against, predicted_direction, prediction_origin, benchmark, logged_at, check_timestamps, baseline_mark, baseline_price, entry_mark, schema_version, instrument, check_windows"
        def seg(i, n=16):
            out, kw = [], {"TableName": "justhodl-signals", "ProjectionExpression": proj, "ExpressionAttributeNames": {"#s": "status"}, "Segment": i, "TotalSegments": n}
            while True:
                p = ddb.scan(**kw)
                out.extend(p["Items"])
                if "LastEvaluatedKey" not in p:
                    return out
                kw["ExclusiveStartKey"] = p["LastEvaluatedKey"]
        with ThreadPoolExecutor(16) as ex:
            items = [x for part in ex.map(seg, range(16)) for x in part]
        def v(it, k):
            x = it.get(k)
            if not x:
                return None
            return list(x.values())[0]
        r.log("signals scanned %d" % len(items))
        st = Counter(v(i, "status") for i in items)
        r.log("status %s" % dict(st.most_common()))
        dirs = Counter((v(i, "status"), v(i, "predicted_direction")) for i in items)
        r.log("status x direction %s" % dict(dirs.most_common(30)))
        r.log("prediction_origin %s" % dict(Counter(v(i, "prediction_origin") for i in items).most_common()))
        r.log("schema_version %s" % dict(Counter(v(i, "schema_version") for i in items).most_common()))
        for f in ("baseline_mark", "entry_mark", "instrument", "benchmark", "check_timestamps", "baseline_price", "logged_at"):
            r.log("field %s present in %d" % (f, sum(1 for i in items if f in i)))
        r.log("benchmark values %s" % dict(Counter(v(i, "benchmark") for i in items).most_common(10)))
        sym = Counter(v(i, "measure_against") for i in items if v(i, "status") in ("pending", "partial"))
        allsym = Counter(v(i, "measure_against") for i in items)
        shapes = Counter()
        for s in allsym:
            s = str(s or "")
            shapes["plain" if re.fullmatch(r"[A-Z]{1,5}", s) else ("dot" if "." in s else "caret" if s.startswith("^") else "dash" if "-" in s else "eq" if "=" in s else "other")] += allsym[s if s else None] if s else allsym[None]
        r.log("symbol shapes (all signals) %s" % dict(shapes))
        r.log("distinct symbols all=%d pending/partial=%d" % (len(allsym), len(sym)))
        r.log("top non-plain symbols %s" % [(s, c) for s, c in allsym.most_common() if s and not re.fullmatch(r"[A-Z]{1,5}", str(s))][:40])
        lg = sorted(v(i, "logged_at") or "" for i in items if v(i, "logged_at"))
        r.log("logged_at min %s max %s" % (lg[0] if lg else None, lg[-1] if lg else None))
        by_month = Counter((v(i, "logged_at") or "")[:7] for i in items)
        r.log("logged by month %s" % dict(sorted(by_month.items())))
        pend_month = Counter((v(i, "logged_at") or "")[:7] for i in items if v(i, "status") in ("pending", "partial"))
        r.log("pending/partial by month %s" % dict(sorted(pend_month.items())))
        wins = Counter()
        for i in items:
            cw = i.get("check_windows", {}).get("L") or []
            wins[tuple(sorted(str(list(x.values())[0]) for x in cw))] += 1
        r.log("window sets %s" % dict(wins.most_common(15)))
        types = Counter(v(i, "signal_type") for i in items)
        r.log("signal types %d; top %s" % (len(types), types.most_common(25)))
        # samples
        groups = {"pending": [i for i in items if v(i, "status") == "pending"][:2],
                  "complete": [i for i in items if v(i, "status") == "complete"][:1],
                  "no_status": [i for i in items if v(i, "status") is None][:2],
                  "ma_ticker": [i for i in items if v(i, "measure_against") == "ticker"][:1],
                  "ma_tvb": [i for i in items if v(i, "measure_against") == "ticker_vs_benchmark"][:1],
                  "btc": [i for i in items if v(i, "measure_against") == "BTC-USD"][:1],
                  "bench_true": [i for i in items if (i.get("benchmark") or {}).get("BOOL") is True][:1],
                  "graded": [i for i in items if v(i, "status") == "graded"][:1]}
        r.log("no_status signal types %s" % Counter(v(i, "signal_type") for i in items if v(i, "status") is None).most_common(15))
        r.log("measure_against=ticker types %s" % Counter(v(i, "signal_type") for i in items if v(i, "measure_against") in ("ticker", "ticker_vs_benchmark", "basket_vs_benchmark")).most_common(15))
        for want, smp in groups.items():
            for i in smp:
                full = ddb.get_item(TableName="justhodl-signals", Key={"signal_id": i["signal_id"]})["Item"]
                txt = json.dumps(full, default=str)
                r.log("sample %s keys=%s" % (want, sorted(full.keys())))
                r.log("  %s" % txt[:1800])

        r.section("price bank coverage")
        eod_keys = set()
        kw = {"Bucket": BUCKET, "Prefix": EOD}
        while True:
            p = s3.list_objects_v2(**kw)
            for o in p.get("Contents", []):
                k = o["Key"][len(EOD):]
                if k.endswith(".json.gz") and "/" not in k:
                    eod_keys.add(k[:-8])
            if not p.get("IsTruncated"):
                break
            kw["ContinuousToken" if False else "ContinuationToken"] = p["NextContinuationToken"]
        r.log("eod per-symbol files %d" % len(eod_keys))
        have = sum(c for s, c in allsym.items() if s in eod_keys)
        r.log("signals whose symbol has a bank file %d of %d; pending/partial %d of %d" % (
            have, sum(allsym.values()), sum(c for s, c in sym.items() if s in eod_keys), sum(sym.values())))
        miss = Counter({s: c for s, c in allsym.items() if s not in eod_keys})
        r.log("top missing symbols %s" % miss.most_common(40))
        for t in ("SPY", "ACLX", "CCMP", "PKK", "AAPL", "NVDA"):
            try:
                d = gz(EOD + t + ".json.gz")
                rows = d.get("rows") or []
                r.log("%s keys=%s n=%s first=%s last=%s row0=%s rowN=%s" % (t, sorted(k for k in d if k != "rows"), len(rows), d.get("first"), d.get("last"), rows[:1], rows[-1:]))
            except Exception as e:  # noqa: BLE001
                r.log("%s unread %s" % (t, type(e).__name__))
        for k in (EOD + "manifest.json", EOD + "_state/state.json", "data/warm/polygon-full/manifest.json", "data/warm/polygon-full/_state/state.json"):
            try:
                d = gz(k)
                r.log("%s top=%s" % (k, {a: (b if not isinstance(b, (list, dict)) else "%s[%d]" % (type(b).__name__, len(b))) for a, b in list(d.items())[:30]}))
            except Exception as e:  # noqa: BLE001
                r.log("%s unread %s" % (k, type(e).__name__))

        r.section("splits bank")
        sk, kw = [], {"Bucket": BUCKET, "Prefix": "data/warm/polygon-bank/splits/"}
        while True:
            p = s3.list_objects_v2(**kw)
            sk.extend((o["Key"], o["Size"], o["LastModified"].isoformat()) for o in p.get("Contents", []))
            if not p.get("IsTruncated"):
                break
            kw["ContinuationToken"] = p["NextContinuationToken"]
        r.log("split files %d first=%s last=%s" % (len(sk), sk[:2], sk[-3:]))
        if sk:
            d = gz(sk[-2][0] if len(sk) > 1 else sk[-1][0])
            rows = d if isinstance(d, list) else (d.get("results") or [])
            r.log("split doc type=%s keys=%s n=%d sample=%s" % (type(d).__name__, sorted(d.keys()) if isinstance(d, dict) else None, len(rows), rows[:3]))

        r.section("grouped files write times")
        for day in ("2021-09-01", "2022-06-01", "2023-06-01", "2024-06-03", "2025-06-02", "2026-06-01", "2026-09-01", "2026-10-01", "2026-11-02", "2026-12-01", "2026-12-09", "2026-12-10"):
            k = "data/warm/polygon-full/grouped/%s/%s.json.gz" % (day[:4], day)
            try:
                h = s3.head_object(Bucket=BUCKET, Key=k)
                r.log("%s size=%d lm=%s meta=%s" % (day, h["ContentLength"], h["LastModified"].isoformat(), h.get("Metadata")))
            except Exception as e:  # noqa: BLE001
                r.log("%s missing %s" % (day, type(e).__name__))
        cnt = Counter()
        kw = {"Bucket": BUCKET, "Prefix": "data/warm/polygon-full/grouped/"}
        lmd = Counter()
        while True:
            p = s3.list_objects_v2(**kw)
            for o in p.get("Contents", []):
                cnt[o["Key"].split("/")[4] if len(o["Key"].split("/")) > 5 else "?"] += 1
                lmd[o["LastModified"].strftime("%Y-%m")] += 1
            if not p.get("IsTruncated"):
                break
            kw["ContinuationToken"] = p["NextContinuationToken"]
        r.log("grouped per year %s; by write month %s" % (dict(cnt), dict(sorted(lmd.items()))))

        r.section("outcomes table")
        oproj = "outcome_id, signal_type, window_key, correct, is_legacy, #st, predicted_dir, logged_at, checked_at, prediction_origin"
        def oseg(i, n=16):
            out, kw = [], {"TableName": "justhodl-outcomes", "ProjectionExpression": oproj, "ExpressionAttributeNames": {"#st": "status"}, "Segment": i, "TotalSegments": n}
            while True:
                p = ddb.scan(**kw)
                out.extend(p["Items"])
                if "LastEvaluatedKey" not in p:
                    return out
                kw["ExclusiveStartKey"] = p["LastEvaluatedKey"]
        with ThreadPoolExecutor(16) as ex:
            oitems = [x for part in ex.map(oseg, range(16)) for x in part]
        r.log("outcomes scanned %d" % len(oitems))
        r.log("correct %s" % dict(Counter(json.dumps(i.get("correct")) for i in oitems).most_common()))
        r.log("is_legacy %s" % dict(Counter(json.dumps(i.get("is_legacy")) for i in oitems).most_common()))
        r.log("status %s" % dict(Counter(v(i, "status") for i in oitems).most_common()))
        r.log("window %s" % dict(Counter(v(i, "window_key") for i in oitems).most_common(12)))
        r.log("predicted_dir %s" % dict(Counter(v(i, "predicted_dir") for i in oitems).most_common(12)))
        r.log("checked month %s" % dict(sorted(Counter((v(i, "checked_at") or "")[:7] for i in oitems).items())))
        r.log("outcome_id with suffix after window %d" % sum(1 for i in oitems if "#bank" in (v(i, "outcome_id") or "")))
        for i in oitems[:2]:
            full = ddb.get_item(TableName="justhodl-outcomes", Key={"outcome_id": i["outcome_id"]})["Item"]
            r.log("outcome sample keys=%s %s" % (sorted(full.keys()), json.dumps(full, default=str)[:1800]))

        r.section("functions")
        for fn in ("justhodl-outcome-checker", "justhodl-signal-scorecard", "justhodl-calibrator", "justhodl-signal-logger"):
            try:
                c = lam.get_function_configuration(FunctionName=fn)
                r.log("%s mem=%s timeout=%s arch=%s last=%s" % (fn, c["MemorySize"], c["Timeout"], c.get("Architectures"), c.get("LastModified")))
            except Exception as e:  # noqa: BLE001
                r.log("%s %s" % (fn, type(e).__name__))
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-outcome-checker", filterPattern="REPORT",
                                        startTime=int((datetime.now(timezone.utc) - timedelta(days=4)).timestamp() * 1000))
            for e in ev.get("events", [])[-8:]:
                m = re.search(r"Duration: ([\d.]+) ms.*Max Memory Used: (\d+)", e["message"])
                r.log("checker run %s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).isoformat(timespec="minutes"), m.groups() if m else e["message"][:120]))
        except Exception as e:  # noqa: BLE001
            r.log("logs %s" % type(e).__name__)
        try:
            ps = ssm.get_parameters_by_path(Path="/justhodl/calibration", Recursive=True)["Parameters"]
            r.log("ssm calibration params %s" % [(p["Name"], len(p["Value"]), p.get("Tier")) for p in ps])
        except Exception as e:  # noqa: BLE001
            r.log("ssm %s" % type(e).__name__)
        for k in ("calibration/weights.json", "calibration/latest.json"):
            try:
                h = s3.head_object(Bucket=BUCKET, Key=k)
                d = gz(k)
                r.log("%s size=%d lm=%s top=%s" % (k, h["ContentLength"], h["LastModified"].isoformat(), sorted(d.keys())[:30] if isinstance(d, dict) else type(d).__name__))
            except Exception as e:  # noqa: BLE001
                r.log("%s %s" % (k, type(e).__name__))


if __name__ == "__main__":
    main()
