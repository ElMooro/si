#!/usr/bin/env python3
"""ops 7910 - first momentum heat map and money flow heat map (commit 3f326365), read and checked.

Khalid, 2026-12-14: "Add momentum to watch and also add Momentum heatmap that shows sectors and stocks with most and
least momentum also add another heatmap for stocks and etfs concentration and which are they buying and selling the
most the ones with money flowing in and flowing out of".

Waits until justhodl-market-map carries the new code, runs it once (it also runs itself every 5 minutes in the
session), then checks data/momentum-map.json and data/money-flow-map.json.
"""
from datetime import datetime, timezone
from pathlib import Path
import json, sys, time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7910_momentum_flow_check"
B = "justhodl-dashboard-live"
FN = "justhodl-market-map"
CODE_AT = datetime(2026, 12, 14, 21, 8, tzinfo=timezone.utc)


def main():
    from ops_report import report
    import boto3
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    lm = lambda: datetime.fromisoformat(lam.get_function_configuration(FunctionName=FN)["LastModified"].replace("+0000", "+00:00"))
    get = lambda k: json.loads(s3.get_object(Bucket=B, Key=k)["Body"].read())

    with report(NAME) as r:
        r.heading("ops 7910 - momentum heat map and money flow heat map")
        deadline = time.time() + 1500
        while lm() < CODE_AT and time.time() < deadline:
            time.sleep(30)
        if lm() < CODE_AT:
            r.fail("%s still carries old code (%s)" % (FN, lm().isoformat()))
            return
        r.log("code updated %s" % lm().isoformat())
        started = datetime.now(timezone.utc)
        res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
        import base64
        tail = base64.b64decode(res.get("LogResult", "")).decode("utf-8", "replace")
        for ln in tail.splitlines():
            if any(w in ln for w in ("[momentum-map]", "[money-flow-map]", "[leaders-map]", "[map]", "Error", "Task timed out")):
                r.log(ln[:300])
        (r.ok if not res.get("FunctionError") else r.fail)("run finished %s" % (res.get("FunctionError") or "cleanly"))

        r.section("Momentum heat map")
        h = s3.head_object(Bucket=B, Key="data/momentum-map.json")
        (r.ok if h["LastModified"] >= started else r.fail)("momentum map written %s, %d KB" % (h["LastModified"].isoformat(), h["ContentLength"] // 1024))
        m = get("data/momentum-map.json")
        r.kv(stocks=m.get("n_stocks"), etfs=m.get("n_etfs"), as_of=m.get("as_of"), session=m.get("session"), live=m.get("live"), day_live=m.get("n_day_live"))
        r.log("benchmark %s" % json.dumps(m.get("benchmark")))
        for s in m.get("sectors") or []:
            r.log("%-24s n=%-4s median rank %-5s cap %-5s strong %s%% weak %s%% top %s bottom %s" % (s["name"], s["n"], s["median_rs"], s["cap_rs"], s["strong_pct"], s["weak_pct"], s["top"][:3], s["bottom"][:3]))
        r.log("lists %s" % json.dumps(m.get("lists"))[:1500])
        t = {x["t"]: x for x in m.get("tiles") or []}
        for k in ("AAPL", "NVDA", "MSFT", "BRK-B", "SPY", "QQQ", "GLD", "TLT"):
            r.log("%s %s" % (k, json.dumps(t.get(k))[:300]))
        sp = sum(1 for x in t.values() if x.get("sp"))
        (r.ok if (m.get("n_stocks") or 0) > 2000 and sp >= 480 and (m.get("n_etfs") or 0) > 1000 else r.fail)("momentum map filled (%d S&P 500 names)" % sp)
        bad = [k for k, x in t.items() if x.get("rs") is None or not (0 <= x["rs"] <= 100)]
        (r.ok if not bad else r.fail)("every rank between 0 and 100 (%d outside)" % len(bad))

        r.section("Money flow heat map")
        h = s3.head_object(Bucket=B, Key="data/money-flow-map.json")
        r.log("money flow map written %s, %d KB, inputs %s" % (h["LastModified"].isoformat(), h["ContentLength"] // 1024, h.get("Metadata")))
        f = get("data/money-flow-map.json")
        r.kv(stocks=f.get("n_stocks"), etfs=f.get("n_etfs"), as_of=f.get("as_of"))
        b = dict(f.get("benchmark") or {})
        b.pop("spy", None)
        r.log("benchmark %s" % json.dumps(b))
        c = f.get("concentration") or {}
        r.log("concentration %s" % json.dumps({k: v for k, v in c.items() if not isinstance(v, list)}))
        r.log("by class %s" % json.dumps(c.get("by_class"))[:800])
        r.log("lists %s" % json.dumps(f.get("lists"))[:1800])
        (r.ok if (f.get("n_stocks") or 0) > 1500 and (f.get("n_etfs") or 0) > 1500 and (b.get("members") or 0) >= 480 else r.fail)("money flow map filled")


if __name__ == "__main__":
    main()
