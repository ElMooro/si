#!/usr/bin/env python3
"""ops 7444 - smart money audit (read-only). For every engine that tracks institutions, funds, insiders, stakes,
Congress, off-exchange and short activity, futures positioning, options flow, price-and-volume accumulation, buybacks
and crypto whales: is the function there, did it run in the last 14 days and fail, is its schedule enabled, how old
is each document it writes, and how do the signal types it logs grade against SPY in the grading ledger's summary.
Findings are recorded and the run ends green; exit 1 only when it cannot run at all."""
from pathlib import Path
from datetime import datetime, timedelta, timezone
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7444_smart_money_audit"
BUCKET = "justhodl-dashboard-live"

GROUPS = {
    "13F institutions": "13f-book 13f-positions 13f-harvest institutions sec-13f smart-money-13f smart-money-holdings smart-money-tracker smart-money-cluster 13f-clone-alpha 13f-price-divergence institutional-footprint sec-datasets",
    "Funds and ETFs": "fund-owners etf-universe etf-bank etf-issuers etf-assets etf-true-flows etf-fund-flows etf-flows flow-lookthrough ark-holdings ici-flows etf-issuer-holdings",
    "Insiders": "insider-trades edgar-insiders insider-cluster-scanner insider-aggregate insider-radar insider-buys-enriched insider-sell-cluster insider-industry-cluster insider-buyback-confluence",
    "Stakes and activists": "stakes-harvest ownership-feed activist-13d activist-filings-scanner activist-radar",
    "Congress": "congress-direct congress-alpha political-trades political-stocks house-ptr-extract political-intel",
    "Off-exchange and short": "dark-pool dark-pool-weekly finra-short finra-full short-interest short-book short-pressure borrow-bank borrow-desk fails-to-deliver equity-ftd sec-ftd-history dix",
    "Futures positioning": "cot-extremes-scanner cot-tracker cot-feed cftc-full-datasets cftc-deep-view crypto-cot",
    "Options flow": "options-flow options-flow-scanner polygon-options-flow options-bank options-gamma dealer-gex options-analytics cboe-options-chain",
    "Accumulation (price and volume)": "accumulation-radar accum-composite distribution-composite stealth-accumulation stealth-flow campaign-scan leaders strength phase-detector fortress bottom flow-confluence",
    "Buybacks and share count": "buyback-engine buyback-scanner buyback-yield-ranking share-flows share-flows-desk",
    "Crypto whales": "whales crypto-exchange-flows exchange-flows crypto-etf-flows",
}
KEY_RE = re.compile(r"""["'](data/[A-Za-z0-9_./\-]+?\.json(?:\.gz)?)["']""")
WORDS = ("insider", "13f", "13d", "dark", "accum", "distrib", "cluster", "congress", "political", "smart", "stealth",
         "whale", "cot", "cftc", "short", "ftd", "fails", "option", "flow", "buyback", "activist", "institution",
         "fund", "etf", "wyckoff", "campaign", "leader", "strength", "squeeze", "gex", "owner", "stake", "footprint")


def src_of(fn):
    d = ROOT / "aws" / "lambdas" / fn / "source"
    txt = ""
    for f in sorted(d.glob("*.py")) if d.is_dir() else []:
        try:
            txt += f.read_text(encoding="utf-8", errors="replace") + "\n"
        except Exception:                                   # noqa: BLE001
            pass
    return txt


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    cfgc = Config(retries={"max_attempts": 4, "mode": "adaptive"})
    s3 = boto3.client("s3", region_name="us-east-1", config=cfgc)
    lam = boto3.client("lambda", region_name="us-east-1", config=cfgc)
    cw = boto3.client("cloudwatch", region_name="us-east-1", config=cfgc)
    sch = boto3.client("scheduler", region_name="us-east-1", config=cfgc)
    ev = boto3.client("events", region_name="us-east-1", config=cfgc)
    try:
        s3.head_object(Bucket=BUCKET, Key="data/signal-grades/summary.json")
    except Exception as e:                                  # noqa: BLE001
        print("cannot reach the bucket: %s" % e)
        return 1
    now = datetime.now(timezone.utc)

    # Scheduler schedules by target function
    sched_by_fn = {}
    try:
        tok = None
        while True:
            kw = {"MaxResults": 100}
            if tok:
                kw["NextToken"] = tok
            resp = sch.list_schedules(**kw)
            for s in resp.get("Schedules", []):
                arn = ((s.get("Target") or {}).get("Arn") or "")
                fn = arn.split(":function:")[-1].split(":")[0] if ":function:" in arn else ""
                if fn:
                    sched_by_fn.setdefault(fn, []).append("%s=%s" % (s.get("Name"), s.get("State")))
            tok = resp.get("NextToken")
            if not tok:
                break
    except Exception as e:                                  # noqa: BLE001
        print("scheduler list failed: %s" % e)

    # all lambda sources once, for signal-type ownership
    all_src = {}
    for d in (ROOT / "aws" / "lambdas").iterdir():
        if d.is_dir():
            all_src[d.name] = src_of(d.name)

    summary = json.loads(s3.get_object(Bucket=BUCKET, Key="data/signal-grades/summary.json")["Body"].read())
    by_type = summary.get("by_signal_type") or {}

    engines = []
    for group, names in GROUPS.items():
        for short in names.split():
            engines.append((group, "justhodl-" + short))
    fn_set = {e[1] for e in engines}

    rows = []
    q = []
    for i, (_, fn) in enumerate(engines):
        for m in ("Invocations", "Errors"):
            q.append({"Id": "m%d%s" % (i, m[0].lower()), "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": m,
                      "Dimensions": [{"Name": "FunctionName", "Value": fn}]}, "Period": 86400, "Stat": "Sum"}})
    metric = {}
    for k in range(0, len(q), 400):
        resp = cw.get_metric_data(MetricDataQueries=q[k:k + 400], StartTime=now - timedelta(days=14), EndTime=now)
        for r_ in resp.get("MetricDataResults", []):
            metric[r_["Id"]] = list(zip(r_.get("Timestamps", []), r_.get("Values", [])))

    with report(NAME) as r:
        r.heading("7444 - smart money audit (read-only)")
        for i, (group, fn) in enumerate(engines):
            row = {"group": group, "engine": fn}
            try:
                c = lam.get_function_configuration(FunctionName=fn)
                row["deployed"] = str(c.get("LastModified"))[:16]
                row["state"] = c.get("State")
            except lam.exceptions.ResourceNotFoundException:
                row["deployed"] = None
            except Exception as e:                          # noqa: BLE001
                row["deployed"] = "err %s" % type(e).__name__
            inv = metric.get("m%di" % i, [])
            err = metric.get("m%de" % i, [])
            row["inv14"] = int(sum(v for _, v in inv))
            row["err14"] = int(sum(v for _, v in err))
            ran = [t for t, v in inv if v > 0]
            row["last_run_day"] = max(ran).strftime("%Y-%m-%d") if ran else None
            failed = [t for t, v in err if v > 0]
            row["last_error_day"] = max(failed).strftime("%Y-%m-%d") if failed else None
            sch_list = list(sched_by_fn.get(fn, []))
            try:
                pol = json.loads(lam.get_policy(FunctionName=fn)["Policy"])
                for st in pol.get("Statement", []):
                    src_arn = (((st.get("Condition") or {}).get("ArnLike") or {}).get("AWS:SourceArn") or "")
                    if ":rule/" in src_arn:
                        rule = src_arn.split(":rule/")[-1]
                        try:
                            d = ev.describe_rule(Name=rule)
                            sch_list.append("rule %s=%s %s" % (rule, d.get("State"), d.get("ScheduleExpression") or "event"))
                        except Exception:                   # noqa: BLE001
                            pass
            except Exception:                               # noqa: BLE001
                pass
            row["schedules"] = sch_list
            src = all_src.get(fn, "")
            keys = sorted(set(KEY_RE.findall(src)))[:30]
            ages = []
            for k in keys:
                try:
                    h = s3.head_object(Bucket=BUCKET, Key=k)
                    ages.append((k, round((now - h["LastModified"]).total_seconds() / 86400, 1), h["ContentLength"]))
                except Exception:                           # noqa: BLE001
                    ages.append((k, None, 0))
            row["docs"] = ages
            have = [a for a in ages if a[1] is not None]
            row["newest_doc_days"] = min(a[1] for a in have) if have else None
            rows.append(row)

        # signal types: who logs them, how they grade
        owned = {}
        for st in by_type:
            if not st:
                continue
            owners = [n for n, t in all_src.items() if ('"%s"' % st) in t or ("'%s'" % st) in t]
            owned[st] = owners
        sm_types = []
        for st, g in by_type.items():
            owners = owned.get(st, [])
            if any(o in fn_set for o in owners) or any(w in st.lower() for w in WORDS):
                sm_types.append({"signal_type": st, "owners": owners[:6], "n": g.get("n"), "signals": g.get("signals"),
                                 "hit_rate": g.get("hit_rate"), "wilson_lower": g.get("wilson_lower"),
                                 "avg_signed_return_pct": g.get("avg_signed_return_pct"),
                                 "n_alpha_vs_spy": g.get("n_alpha_vs_spy"), "avg_alpha_vs_spy_pct": g.get("avg_alpha_vs_spy_pct"),
                                 "windows": g.get("windows")})
        sm_types.sort(key=lambda x: -(x["n"] or 0))

        r.section("engines")
        for row in rows:
            r.log("%-34s dep=%s inv14=%s err14=%s last=%s newest_doc=%s sched=%s" % (
                row["engine"], row.get("deployed"), row["inv14"], row["err14"], row["last_run_day"],
                row["newest_doc_days"], ";".join(row["schedules"])[:120]))
        r.section("signal types (smart money words or owned by an audited engine)")
        for t in sm_types:
            r.log("%-40s n=%s hit=%s alpha=%s owners=%s" % (t["signal_type"], t["n"], t["hit_rate"], t["avg_alpha_vs_spy_pct"], ",".join(t["owners"][:3])))
        r.section("machine readable")
        blob = json.dumps({"generated_at": now.isoformat(), "ledger_summary_at": summary.get("generated_at"),
                           "engines": rows, "signal_types": sm_types}, default=str, separators=(",", ":"))
        r.log("JSON_BEGIN")
        for k in range(0, len(blob), 3000):
            r.log(blob[k:k + 3000])
        r.log("JSON_END")
        r.kv(engines=len(rows), missing=sum(1 for x in rows if not x.get("deployed")),
             no_run_14d=sum(1 for x in rows if not x["last_run_day"]), signal_types=len(sm_types))
        r.ok("audit finished")
    return 0


if __name__ == "__main__":
    if main():
        sys.exit(1)
    sys.exit(0)
