"""ops 11600 - read-only: inputs for the third batch of hedge fund tools (Khalid, 2026-12-19 12:57 UTC: "Add more proven
hedge funds and institutional investors tools that my system dont have. Start with the most popular ones").

Reads free public sources only, nothing paid, no account:
  * FRED (API with the system's key, fredgraph.csv as fallback): VXVCLS (3-month VIX), WALCL, WTREGEN, RRPONTSYD,
    WRESBAL, DFII10, VIXCLS, BAA10Y, DGS10, DTB3, T10Y3M, DTWEXBGS, DTWEXM
  * Cboe's daily index history files: SKEW, VIX, VIX3M, VIX9D, VVIX
  * the Federal Reserve's FOMC meeting calendars (historical pages 1994-2020 and the current calendar page), kept as raw
    HTML for the study to read the scheduled meeting dates from

Writes aws/ops/reports/11600-hf3-inputs.json.gz. Changes nothing in the account. Exits 1 only when nothing could be read.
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

NAME = "ops_11600_hf_tools3_inputs"
FRED = ["VXVCLS", "WALCL", "WTREGEN", "RRPONTSYD", "WRESBAL", "DFII10", "VIXCLS", "BAA10Y", "DGS10", "DTB3", "T10Y3M",
        "DTWEXBGS", "DTWEXM"]
CBOE = ["SKEW", "VIX", "VIX3M", "VIX9D", "VVIX"]
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"}


def http(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2 + 3 * k)
    raise last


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
    out = {"fred": {}, "cboe": {}, "fomc_html": {}}
    with report(NAME) as r:
        r.heading("Hedge fund tools batch 3: study inputs (FRED, Cboe, Federal Reserve calendars)")
        for s in FRED:
            pts, how = fred(s, key)
            if pts:
                out["fred"][s] = pts
            r.log("FRED %s: %s, %d rows %s..%s" % (s, how, len(pts), pts[0][0] if pts else "", pts[-1][0] if pts else ""))
            time.sleep(0.4)
        for s in CBOE:
            try:
                raw = http("https://cdn.cboe.com/api/global/us_indices/daily_prices/%s_History.csv" % s).decode("utf-8", "replace")
                out["cboe"][s] = raw
                lines = raw.strip().splitlines()
                r.log("Cboe %s: %d lines, first %s, last %s" % (s, len(lines), lines[1][:40] if len(lines) > 1 else "", lines[-1][:40]))
            except Exception as e:  # noqa: BLE001
                r.log("Cboe %s: %s" % (s, type(e).__name__))
        pages = [("hist%d" % y, "https://www.federalreserve.gov/monetarypolicy/fomchistorical%d.htm" % y) for y in range(1994, 2021)]
        pages.append(("current", "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm"))
        for k, u in pages:
            try:
                html = http(u, timeout=45).decode("utf-8", "replace")
                out["fomc_html"][k] = html
                r.log("Fed %s: %d chars, 'Meeting' x%d" % (k, len(html), html.count("Meeting")))
            except Exception as e:  # noqa: BLE001
                r.log("Fed %s: %s" % (k, type(e).__name__))
            time.sleep(0.6)
        (ROOT / "aws" / "ops" / "reports" / "11600-hf3-inputs.json.gz").write_bytes(
            gzip.compress(json.dumps(out, separators=(",", ":")).encode(), 9))
        r.kv(fred=len(out["fred"]), cboe=len(out["cboe"]), fed_pages=len(out["fomc_html"]))
        if not (out["fred"] or out["cboe"] or out["fomc_html"]):
            r.fail("nothing read")
            sys.exit(1)
        r.ok("FRED %d, Cboe %d, Fed pages %d" % (len(out["fred"]), len(out["cboe"]), len(out["fomc_html"])))
    sys.exit(0)


if __name__ == "__main__":
    main()
