#!/usr/bin/env python3
"""ops 7677 - READ-ONLY probe: NY Fed primary dealer statistics, how to keep all 1,539 series current.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart.
justhodl-nyfed-markets-full banked all 1,539 primary dealer series once (done by mid-August) and never refreshes a key once it
is done, so the stored series stop at early August. This probe asks the NY Fed Markets API (public, keyless) which call gives
every series' recent weeks in one go, and reads the catalog's descriptions so the library can name each series:
  /pd/list/timeseries.json            catalog (keyid + description)
  /pd/latest/SBN2024.json             latest week, every series
  /pd/get/all/timeseries.csv          every series, current series break
  /pd/get/SBN2024/timeseries/PDABTOT.json   one series, current break (what a per-key refresh would cost)
Nothing is written.
"""
from pathlib import Path
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7677_nyfed_pd_refresh_probe"
BASE = "https://markets.newyorkfed.org/api"
UA = {"User-Agent": "JustHodl data library (personal, non-commercial)", "Accept": "*/*"}


def fetch(path, timeout=90):
    t = time.time()
    req = urllib.request.Request(BASE + path, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        b = r.read()
        return r.status, b, round(time.time() - t, 2)


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7677 - NY Fed primary dealer refresh probe")
        for path in ("/pd/list/timeseries.json", "/pd/list/seriesbreaks.json", "/pd/latest/SBN2024.json",
                     "/pd/get/SBN2024/timeseries/PDABTOT.json", "/pd/get/all/timeseries.csv"):
            r.section(path)
            try:
                st, b, s = fetch(path)
                r.log("status %s, %d bytes, %.1f s" % (st, len(b), s))
                txt = b.decode("utf-8", "replace")
                if path.endswith(".csv"):
                    lines = txt.splitlines()
                    r.log("lines %d; head: %s" % (len(lines), lines[:4]))
                    r.log("tail: %s" % lines[-3:])
                    dates = sorted({ln.split(",")[0] for ln in lines[1:] if ln})
                    r.log("dates %d, first %s last %s" % (len(dates), dates[:1], dates[-1:]))
                    keys = {ln.split(",")[1] for ln in lines[1:] if ln.count(",") >= 2}
                    r.log("distinct keys %d" % len(keys))
                else:
                    d = json.loads(txt)
                    pd = d.get("pd") if isinstance(d, dict) else None
                    r.log("top keys %s; pd keys %s" % (list(d)[:8], list(pd)[:8] if isinstance(pd, dict) else None))
                    for k, v in (pd or {}).items():
                        if isinstance(v, list):
                            r.log("%s: %d rows; first rows %s" % (k, len(v), json.dumps(v[:3])[:900]))
                            r.log("%s: last row %s" % (k, json.dumps(v[-1:])[:400]))
            except Exception as e:  # noqa: BLE001
                r.log("error %s: %s" % (type(e).__name__, str(e)[:200]))
            time.sleep(0.5)
    return 0


if __name__ == "__main__":
    sys.exit(main())
