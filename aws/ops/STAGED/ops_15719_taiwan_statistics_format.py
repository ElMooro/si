"""ops 15719 - READ-ONLY: which question makes Taiwan's statistics office send the whole history of a table."""
import json
import pathlib
import sys
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws/lambdas/justhodl-national-stats/source"))
from ops_report import report  # noqa: E402
import ns_read as R  # noqa: E402

B = "https://nstatdb.dgbas.gov.tw/dgbasAll/webMain.aspx?sdmx/A030101015/1+2.1+2+3+4..M."
with report("15719_taiwan_statistics_format") as r:
    r.heading("Taiwan statistics: the question for the whole history")
    for q in ("&startTime=1950&endTime=2026", "&startTime=1990&endTime=2026", "&startTime=1959-1&endTime=2026-12", "&startTime=2000-M1&endTime=2026-M12", "", "&endTime=2026"):
        try:
            t = urllib.request.urlopen(urllib.request.Request(B + q, headers=R.UA), timeout=40).read().decode("utf-8", "replace")
            try:
                d = json.loads(t)["data"]
                w = d["structure"]["dimensions"]["observation"][0]["values"]
                r.log("%s: %d series, %d dates, %s to %s" % (q or "(none)", len(d["dataSets"][0]["series"]), len(w), w[0]["id"], w[-1]["id"]))
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %d bytes, %s %s" % (q or "(none)", len(t), type(ex).__name__, t[:160]))
        except Exception as ex:  # noqa: BLE001
            r.log("%s: %s %s" % (q or "(none)", type(ex).__name__, str(ex)[:120]))
    r.ok("asked")
