"""ops 18403 (read only) - port cargo: the IMF's Daily_Ports_Data now refuses "newest row" (where 1=1, order by
date DESC, 1 record) after about a minute; its date field is DateOnly. This op times other ways to find the newest
date: a narrowed window, a max() statistic, the year/month fields, and today's count. About 8 requests."""
from pathlib import Path
import json
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
DAILY = "https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/Daily_Ports_Data/FeatureServer/0"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research)"}


def ask(params):
    enc = urllib.parse.urlencode({**params, "f": "pjson"})
    t0 = time.time()
    try:
        with urllib.request.urlopen(urllib.request.Request(DAILY + "/query?" + enc, headers=UA), timeout=90) as r:
            j = json.loads(r.read().decode())
    except Exception as e:
        j = {"error": {"message": type(e).__name__ + " " + str(e)[:100]}}
    return j, round(time.time() - t0, 1)


def main():
    from ops_report import report
    today = datetime.now(timezone.utc).date()
    lo = today - timedelta(days=21)
    tries = {
        "window_21d_desc": {"where": "date >= DATE '%s'" % lo, "outFields": "date,portid", "orderByFields": "date DESC", "resultRecordCount": 1, "returnGeometry": "false"},
        "window_21d_ts_desc": {"where": "date >= timestamp '%s'" % lo, "outFields": "date,portid", "orderByFields": "date DESC", "resultRecordCount": 1, "returnGeometry": "false"},
        "max_stat": {"where": "1=1", "outStatistics": json.dumps([{"statisticType": "max", "onStatisticField": "date", "outStatisticFieldName": "newest"}])},
        "max_stat_window": {"where": "date >= DATE '%s'" % lo, "outStatistics": json.dumps([{"statisticType": "max", "onStatisticField": "date", "outStatisticFieldName": "newest"}])},
        "year_month_desc": {"where": "year = %d" % today.year, "outFields": "date,year,month,day", "orderByFields": "month DESC, day DESC", "resultRecordCount": 1, "returnGeometry": "false"},
        "window_count": {"where": "date >= DATE '%s'" % lo, "returnCountOnly": "true"},
        "old_newest_row": {"where": "1=1", "outFields": "*", "orderByFields": "date DESC", "resultRecordCount": 1, "returnGeometry": "false"},
    }
    with report("ops_18403_port_cargo_newest_row_probe") as r:
        r.heading("ops 18403 - ways to find the IMF ports layer's newest date")
        for name, p in tries.items():
            j, s = ask(p)
            feats = j.get("features") or []
            r.kv(way=name, seconds=s, error=(j.get("error") or {}).get("message") if j.get("error") else None,
                 count=j.get("count"), first=json.dumps((feats[0].get("attributes") if feats else None))[:200])
            time.sleep(2)


if __name__ == "__main__":
    main()
