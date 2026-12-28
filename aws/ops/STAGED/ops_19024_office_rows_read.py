#!/usr/bin/env python3
"""ops 19024 - read only: the rows filled from the statistics offices, read back from the live watchlist data and held against what each office published."""
import gzip
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "lambdas" / "justhodl-tradingview" / "source")]
NAME, BUCKET, VERSION = "ops_19024_office_rows_read", "justhodl-dashboard-live", "3.36.0"
WANT = {"GBMPRYY": (5.0, "2026-11-01"), "CAMPRYY": (8.6, "2026-11-01"), "INMPRYY": (11.6, "2026-11-01"), "KRMPRYY": (6.6, "2026-11-01"), "DERSYY": (-2.1, "2026-10-01"), "FRRSYY": (0.83, "2026-11-01"),
        "CNPPIYY": (5.3, "2026-11-01"), "CNMPRYY": (5.3, "2026-11-01"), "CNIPYY": (4.6, "2026-11-01"), "CNRSYY": (0.5, "2026-11-01"), "HKEXPYY": (65.6, "2026-10-01"),
        "TWGDPYY": (14.39, "2026-07-01"), "HKGDPYY": (5.2, "2026-07-01"), "HKRSYY": (0.3, "2026-10-01"), "TWIPYY": (29.38, "2026-11-01"), "TWMPRYY": (20.14, "2026-11-01"),
        "TWIRYY": (2.53, "2026-11-01"), "SAMPRYY": (9.1, "2026-10-01"), "SAIPYY": (2.1, "2026-10-01"), "SGIPYY": (6.1, "2026-10-01"), "MORSYY": (9.1, "2026-07-01"),
        "PHIPYY": (10.3, "2026-10-01"), "FRMPRYY": (7.8, "2026-11-01"), "ITMPRYY": (15.2, "2026-11-01")}


def main():
    import boto3
    import yearly_rows as Y
    from ops_report import report
    s3, logs = boto3.client("s3", region_name="us-east-1"), boto3.client("logs", region_name="us-east-1")
    with report(NAME) as rep:
        b = s3.get_object(Bucket=BUCKET, Key="data/tradingview.json")["Body"].read()
        v = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        done = VERSION in str(v.get("marker"))
        print("vault", v.get("marker"), v.get("generated_at"))
        try:
            for e in logs.filter_log_events(logGroupName="/aws/lambda/justhodl-tradingview", startTime=int((time.time() - 5400) * 1000), filterPattern='"yearly banks"')["events"]:
                print("log", e["message"].strip()[:500])
        except Exception as e:  # noqa: BLE001
            print("log", str(e)[:120])
        rows = {r["symbol"]: r for r in v["symbols"]}
        good = 0
        for s, (val, day) in WANT.items():
            r = rows.get(s) or {}
            ok = done and isinstance(r.get("value"), (int, float)) and abs(r["value"] - val) < 0.06 and r.get("observation_date") == day
            good += ok
            print("OK " if ok else "NO ", s, json.dumps({k: r.get(k) for k in ("value", "prev", "observation_date", "status", "source", "resolution_note")}))
        names = list(Y.NATIONAL) + list(Y.OFFICE) + list(Y.WORKED) + [a + f for t in (Y.EUROSTAT, Y.EUROSTAT_ALL) for f, x in t.items() for a in x[2].split()]
        mine = [s for s in names if s in rows]
        got = [s for s in mine if str(rows[s].get("resolved_via")).startswith("yearly:") and rows[s].get("status") == "LIVE"]
        print("this round", len(got), "of", len(mine), "left", [(s, rows[s].get("status"), rows[s].get("value"), rows[s].get("source")) for s in mine if s not in got])
        for s in got:
            print("row", s, rows[s]["value"], rows[s].get("prev"), rows[s]["observation_date"], rows[s]["source"])
        fam = [r for s, r in rows.items() if Y.split(s)[1]]
        old = [r["symbol"] for r in fam if r.get("status") != "LIVE"]
        print("rows", len(rows), "live", sum(r.get("status") == "LIVE" for r in rows.values()), "family", len(fam), "live", len(fam) - len(old), "official", sum(str(r.get("resolved_via")).startswith("yearly:") for r in fam))
        print("not live", len(old), " ".join(old))
        rep.kv(done=done, matched=good, wanted=len(WANT), filled=len(got))
    print("GREEN" if done and good == len(WANT) else "LOOK")


if __name__ == "__main__":
    main()
