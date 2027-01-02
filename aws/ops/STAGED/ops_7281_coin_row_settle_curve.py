#!/usr/bin/env python3
"""ops 7281 - READ ONLY, re-runnable: at what hour is FMP's coin day final? Read from what the warehouse already keeps.

ops 7270 / 7271: FMP's row of a coin's day read twenty minutes after midnight UTC carries well under half of the dollars
it carries a day later. To move the coin bank behind FMP's hour, that hour has to be known. Probing FMP at a few hours
tells one night; the bucket already holds many readings: the FMP price bank rewrites a coin's file when its turn comes,
at whatever hour that is, and the bucket keeps a file's older versions. Every version is a reading of "the row of the
day before, as FMP gave it N hours after that day ended".

For each dollar coin the FMP price bank keeps: every version of its file (when written, the rows of its two newest
days), put beside the same days in the newest version. Then, by hours since the day ended: how much of the final
dollars the reading carried, and whether its close was the final close.
The coin bank's own files (written 00:20 UTC every day) add the reading at twenty minutes.
Nothing is written. No function is invoked. No provider is asked.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7281_coin_row_settle_curve"
BUCKET = "justhodl-dashboard-live"
ROOTS = (("data/warm/fmp/historical-price-eod-full/", "price bank"), ("data/warm/exchange-bars/", "coin bank"))
MAJORS = ("BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "DOGEUSD", "ADAUSD", "AVAXUSD", "LINKUSD", "LTCUSD", "BNBUSD", "TRXUSD", "DOTUSD", "AAVEUSD", "UNIUSD", "NEARUSD", "ATOMUSD",
          "XLMUSD", "BCHUSD", "HBARUSD", "ALGOUSD", "FILUSD", "APTUSD", "ARBUSD", "OPUSD", "SUIUSD", "ETCUSD", "ICPUSD", "INJUSD", "SHIBUSD", "PEPEUSD")


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        say = lambda t: r.log(str(t)[:1700])      # noqa: E731
        r.heading("ops 7281 - when FMP's coin day is final, from the versions the bucket keeps (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))

        def rows_of(raw):
            doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
            got = doc if isinstance(doc, list) else (doc.get("rows") or doc.get("historical") or doc.get("data") or [])
            return {str(x.get("date"))[:10]: x for x in got if isinstance(x, dict) and x.get("date") and isinstance(x.get("close"), (int, float))}

        readings = []          # (hours since the day ended, share of final dollars, close gap, who, coin, day)
        for root, who in ROOTS:
            kept = 0
            for coin in MAJORS:
                key = root + coin + ".json.gz"
                try:
                    vs = [v for v in s3.list_object_versions(Bucket=BUCKET, Prefix=key, MaxKeys=40).get("Versions", []) if v["Key"] == key]
                except Exception:  # noqa: BLE001
                    continue
                if not vs:
                    continue
                kept += 1
                vs.sort(key=lambda v: v["LastModified"])
                try:
                    newest = rows_of(s3.get_object(Bucket=BUCKET, Key=key, VersionId=vs[-1]["VersionId"])["Body"].read())
                except Exception:  # noqa: BLE001
                    continue
                final_through = (vs[-1]["LastModified"] - timedelta(hours=30)).date().isoformat()      # a day over for 30 h in the newest version counts as final
                for v in vs[:-1][-12:]:
                    try:
                        rows = rows_of(s3.get_object(Bucket=BUCKET, Key=key, VersionId=v["VersionId"])["Body"].read())
                    except Exception:  # noqa: BLE001
                        continue
                    for day in sorted(rows)[-3:]:
                        if day > final_through or day not in newest:
                            continue
                        end = datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc) + timedelta(days=1)
                        hours = (v["LastModified"] - end).total_seconds() / 3600.0
                        if hours < -24 or hours > 60:
                            continue
                        a, b = rows[day], newest[day]
                        if not (isinstance(a.get("volume"), (int, float)) and isinstance(b.get("volume"), (int, float)) and b["volume"] > 0 and b["close"] > 0):
                            continue
                        readings.append((round(hours, 2), a["volume"] / b["volume"], abs(a["close"] / b["close"] - 1), who, coin, day))
            say("%s: %d of %d large coins kept" % (who, kept, len(MAJORS)))
        say("%d readings of a day's row beside its final row (%d from the price bank, %d from the coin bank)" % (
            len(readings), sum(1 for x in readings if x[3] == "price bank"), sum(1 for x in readings if x[3] == "coin bank")))
        r.section("by hours since the day ended")
        bands = [(-24, 0), (0, 1), (1, 2), (2, 3), (3, 4), (4, 6), (6, 8), (8, 12), (12, 18), (18, 24), (24, 60)]
        for lo, hi in bands:
            got = sorted(x for x in readings if lo <= x[0] < hi)
            if not got:
                say("   %3d to %2d h: no reading" % (lo, hi))
                continue
            share = sorted(x[1] for x in got)
            final = sum(1 for x in got if 0.97 <= x[1] <= 1.03 and x[2] <= 0.001)
            say("   %3d to %2d h: %3d readings; share of the final dollars - lowest %.2f, median %.2f, highest %.2f; already the final row (dollars within 3%%, the same close): %d of %d; e.g. %s" % (
                lo, hi, len(got), share[0], share[len(share) // 2], share[-1], final, len(got),
                ["%s %s +%.1fh x%.2f" % (x[4], x[5][5:], x[0], x[1]) for x in got[:3]]))
        r.section("hour by hour, from 18 to 26 hours after the day ended, and by the clock the file was written")
        for lo in range(18, 26):
            got = sorted(x for x in readings if lo <= x[0] < lo + 1)
            if got:
                final = [x for x in got if 0.97 <= x[1] <= 1.03 and x[2] <= 0.001]
                rest = sorted(x[1] for x in got if x not in final)
                say("   +%d h: %d readings, %d the final row; the others carry %s of the final dollars (lowest / median / highest)" % (
                    lo, len(got), len(final), ("%.2f / %.2f / %.2f" % (rest[0], rest[len(rest) // 2], rest[-1])) if rest else "-"))
        by_day = {}
        for x in readings:
            if 18 <= x[0] < 26 and x[3] == "price bank":
                by_day.setdefault(x[5], []).append(x)
        for day in sorted(by_day)[-8:]:
            got = sorted(by_day[day])
            say("   day %s: %s" % (day, "; ".join("%s +%.1fh x%.2f%s" % (x[4][:-3], x[0], x[1], "" if x[2] <= 0.001 else " close %.2f%% off" % (100 * x[2])) for x in got[:10])))
        early = sorted((x[0], x[4], x[5]) for x in readings if 0.97 <= x[1] <= 1.03 and x[2] <= 0.001 and x[0] >= 0)
        late = sorted(((x[0], x[4], x[5]) for x in readings if not (0.97 <= x[1] <= 1.03 and x[2] <= 0.001) and x[0] >= 0), reverse=True)
        say("the earliest reading that already was the final row: %s" % (["+%.1f h %s %s" % x for x in early[:5]] or "none"))
        say("the latest reading that was NOT yet the final row: %s" % (["+%.1f h %s %s" % x for x in late[:5]] or "none"))
        r.kv(readings=len(readings))
    return 0


if __name__ == "__main__":
    sys.exit(main())
