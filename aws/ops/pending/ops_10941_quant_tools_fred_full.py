"""ops 10941 - read-only: full daily FRED history for the quant tools study (the data proxy's /fred route stops at 5,000
rows, so ops 10940 got daily series only from 2007). Reads FRED's API with the system's key (managed_secret), falling back
to fredgraph.csv. Writes aws/ops/reports/10941-quant-fred.json.gz. Changes nothing. Exits 1 only when nothing could be read.
"""
import csv
import gzip
import io
import json
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

NAME = "ops_10941_quant_tools_fred_full"
SERIES = ["DTB3", "DGS3MO", "DGS1", "DGS2", "DGS5", "DGS10", "DGS30", "T10Y3M", "VIXCLS", "BAMLH0A0HYM2", "BAMLC0A0CM",
          "BAMLCC0A0CMTRIV", "BAMLHYH0A0HYM2TRIV", "BAMLEMCBPITRIV", "DCOILWTICO", "DTWEXBGS", "DTWEXM", "DFF", "BAA10Y"]


def http(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": "JustHodl-QuantStudy/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def fred(sid, key):
    if key:
        try:
            d = json.loads(http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": "1990-01-01"})))
            pts = []
            for o in d.get("observations", []):
                try:
                    pts.append([o["date"], float(o["value"])])
                except (TypeError, ValueError, KeyError):
                    pass
            if pts:
                return pts, "api"
        except Exception:  # noqa: BLE001
            pass
    try:
        raw = http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=1990-01-01" % sid)
        pts = []
        for r in list(csv.reader(io.StringIO(raw.decode("utf-8", "replace"))))[1:]:
            try:
                pts.append([r[0], float(r[1])])
            except (IndexError, ValueError):
                pass
        return pts, "csv"
    except Exception as e:  # noqa: BLE001
        return [], type(e).__name__


def main():
    try:
        from managed_secret import managed_secret
        key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",)) or ""
    except Exception:  # noqa: BLE001
        key = ""
    out = {}
    with report(NAME) as r:
        r.heading("Quant tools study: full daily FRED history")
        for s in SERIES:
            pts, how = fred(s, key)
            if pts:
                out[s] = pts
            r.log("%s: %s, %d rows %s..%s" % (s, how, len(pts), pts[0][0] if pts else "", pts[-1][0] if pts else ""))
            time.sleep(0.4)
        (ROOT / "aws" / "ops" / "reports" / "10941-quant-fred.json.gz").write_bytes(
            gzip.compress(json.dumps(out, separators=(",", ":")).encode(), 9))
        r.kv(series=len(out), asked=len(SERIES))
        if not out:
            r.fail("nothing read")
            sys.exit(1)
        r.ok("%d of %d series" % (len(out), len(SERIES)))
    sys.exit(0)


if __name__ == "__main__":
    main()
