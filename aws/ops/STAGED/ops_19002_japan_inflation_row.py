#!/usr/bin/env python3
"""ops 19002 - runs the metric vault once after the Japan inflation row got a living source (the central banks document, as on the Bank of
Japan page) and reads the row back: value, month, and that the strict check of the engines that use it accepts it. Also says how far the
other copies of the stopped series reach (read only)."""
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME, BUCKET = "ops_19002_japan_inflation_row", "justhodl-dashboard-live"


def main():
    import boto3
    from macro_observations import CURATED_YOY, valid_yoy_row
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")

    def doc(key):
        r = s3.get_object(Bucket=BUCKET, Key=key)
        b = r["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b), r["LastModified"].isoformat()
    with report(NAME) as rep:
        for key in ("data/warm/direct/s/JPNCPIALLMINMEI.json.gz", "data/direct-late.json"):
            try:
                d, at = doc(key)
                if "late" in key:
                    print("late", json.dumps((d.get("series") or {}).get("JPNCPIALLMINMEI"))[:400])
                else:
                    obs = d.get("observations") or d.get("rows") or []
                    print("direct", at, len(obs), json.dumps(obs[-2:] + obs[:1]), [k for k in d][:12])
            except Exception as e:
                print("other", key, type(e).__name__, str(e)[:100])
        before, since = doc("data/tradingview.json")
        old = {r.get("symbol"): r for r in before["symbols"]}
        lam.invoke(FunctionName="justhodl-tradingview", InvocationType="Event", Payload=b"{}")
        now, at = before, since
        for _ in range(60):
            time.sleep(15)
            now, at = doc("data/tradingview.json")
            if at > since:
                break
        new = {r.get("symbol"): r for r in now["symbols"]}
        cb = next(r for r in doc("data/central-banks.json")[0]["rows"] if r.get("area") == "JP")
        boj = doc("data/boj-detail.json")[0]["inflation"]
        r = new.get("JPIRYY") or {}
        print("row", at, now.get("version"), json.dumps({k: r.get(k) for k in ("value", "unit", "status", "observation_date", "asof", "source", "series_id", "definition", "quality", "resolution_note")}))
        print("bank page", json.dumps(boj)[:300], "| document", cb.get("cpi"), cb.get("cpi_month"))
        lost = [s for s in CURATED_YOY if s != "JPIRYY" and (old.get(s) or {}).get("value") is not None and (new.get(s) or {}).get("value") is None]
        ok = (at > since and r.get("value") == cb["cpi"] == boj.get("cpi_yoy_pct") and r.get("observation_date") == cb["cpi_month"] + "-01"
              and r.get("status") == "LIVE" and valid_yoy_row(r, "JPIRYY") and not lost)
        print("other rows lost", lost, "live", sum(x.get("status") == "LIVE" for x in old.values()), "->", sum(x.get("status") == "LIVE" for x in new.values()))
        rep.kv(value=str(r.get("value")), month=str(r.get("observation_date")), status=str(r.get("status")), ok=str(ok))
    print("GREEN" if ok else "RED")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
