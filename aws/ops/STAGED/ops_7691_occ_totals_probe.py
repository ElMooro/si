#!/usr/bin/env python3
"""ops 7691 - READ-ONLY probe: OCC daily volume totals (marketdata.theocc.com/mdapi/daily-volume-totals), structure and depth.

ops 7689 found that endpoint answers JSON without a key (totals by exchange with calls, puts and ratio). This probe prints one
whole answer and asks dates back to 2000 to see how far its history goes. Writes nothing.
"""
from pathlib import Path
import json
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7691_occ_totals_probe"
API = "https://marketdata.theocc.com/mdapi/"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research)", "Accept": "application/json"}


def get(path):
    t = time.time()
    try:
        with urllib.request.urlopen(urllib.request.Request(API + path, headers=UA), timeout=60) as r:
            return r.status, r.read(), time.time() - t
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:300], time.time() - t
    except Exception as e:  # noqa: BLE001
        return None, str(e)[:200].encode(), time.time() - t


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7691 - OCC daily volume totals")
        st, b, sec = get("daily-volume-totals?report_date=2026-12-10")
        r.log("2026-12-10: %s %d bytes %.1fs" % (st, len(b), sec))
        try:
            j = json.loads(b)
            ent = j.get("entity") or {}
            r.log("entity keys: %s" % {k: (type(v).__name__, len(v) if hasattr(v, "__len__") else None) for k, v in ent.items()})
            for k, v in ent.items():
                r.log("%s: %s" % (k, json.dumps(v)[:2500]))
        except Exception as e:  # noqa: BLE001
            r.log("not json: %s %s" % (e, b[:300]))
        for d in ["2026-12-11", "2026-12-12", "2025-12-10", "2024-12-10", "2023-12-11", "2020-01-02", "2015-01-02", "2010-01-04",
                  "2005-01-03", "2000-01-03"]:
            st, b, sec = get("daily-volume-totals?report_date=" + d)
            try:
                ent = json.loads(b).get("entity") or {}
                tv = ent.get("total_volume") or []
                tot = sum((x.get("volume") or 0) for x in tv if isinstance(x, dict))
                r.log("%s: %s %d bytes %.1fs, keys %s, exchanges %d, total %s, status %s" % (
                    d, st, len(b), sec, list(ent)[:12], len(tv), tot, json.loads(b).get("statusType")))
            except Exception:  # noqa: BLE001
                r.log("%s: %s %d bytes: %s" % (d, st, len(b), b[:200]))
            time.sleep(1)
        for path in ["monthly-volume-totals?report_date=2026-11-01", "volume-totals?report_date=2026-12-10&report_type=M",
                     "daily-volume-totals?report_date=2026-12-10&report_type=M", "weekly-volume-totals?report_date=2026-12-11",
                     "open-interest-totals?report_date=2026-12-10", "daily-open-interest?report_date=2026-12-10",
                     "daily-volume-totals?report_date=2026-11-01&monthly=true"]:
            st, b, sec = get(path)
            r.log("%s -> %s %d bytes: %s" % (path, st, len(b), b[:600].decode("utf-8", "replace")))
            time.sleep(1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
