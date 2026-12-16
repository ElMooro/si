"""ops 8068 - read-only FRED probe for the risk on / risk off flow map (Khalid, 2026-12-16: "Inflows between money market,
bonds and stocks bcs that would tell us if they are risk on or risk off"). Lists title, frequency, units and first/last
date for the Fed Z.1 and H.6 series the smart money heat maps would read back to 1996, plus a few searches. No writes."""
import json
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

IDS = ["MMMFFAQ027S", "BOGZ1FL634090005Q", "BOGZ1FA634090005Q", "WRMFNS", "WIMFNS", "WRMFSL", "WIMFSL", "MMMFFAA027N",
       "BOGZ1FA653064100Q", "BOGZ1FL653064100Q", "BOGZ1FA654004005Q", "BOGZ1FA654022005Q", "BOGZ1FA653063005Q",
       "BOGZ1FA563064100Q", "BOGZ1FL563064100Q", "BOGZ1FA564004005Q", "BOGZ1FA564022005Q", "BOGZ1FA563063005Q",
       "BOGZ1FA653164205Q", "BOGZ1FL653164205Q", "BOGZ1FA563164103Q", "BOGZ1FA153064105Q", "BOGZ1FA153061105Q",
       "BOGZ1FL153064105Q", "BOGZ1FA154004005Q", "BOGZ1FA154022005Q", "BOGZ1FA893064105Q", "BOGZ1FA153034005Q",
       "BOGZ1FA153030005Q", "BOGZ1FL153034005Q", "BOGZ1FA654090005Q", "BOGZ1FL654090005Q", "BOGZ1FA564090005Q",
       "BOGZ1FL564090005Q", "BOGZ1FA653064000Q"]
SEARCH = ["money market funds total financial assets", "mutual funds corporate equities asset transactions",
          "exchange-traded funds corporate equities asset transactions", "mutual funds debt securities asset transactions",
          "exchange-traded funds debt securities asset transactions", "households money market fund shares transactions",
          "households mutual fund shares transactions", "mutual fund shares liability transactions"]


def get(url):
    for i in range(3):
        try:
            with urllib.request.urlopen(url, timeout=30) as resp:
                return json.loads(resp.read())
        except Exception as e:  # noqa: BLE001
            err = e
            time.sleep(3 * (i + 1))
    raise err


with report("ops_8068_fund_flow_series_probe") as r:
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(
        Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"]
    r.log("key read from the parameter store (not shown)")
    base = "https://api.stlouisfed.org/fred/"
    found = 0
    for sid in IDS:
        try:
            d = get(base + "series?" + urllib.parse.urlencode({"series_id": sid, "api_key": key, "file_type": "json"}))
            s = d["seriess"][0]
            r.log("%s | %s | %s | %s | %s..%s" % (sid, s["title"][:110], s["frequency_short"], s["units_short"][:30],
                                                s["observation_start"], s["observation_end"]))
            found += 1
        except Exception as e:  # noqa: BLE001
            r.log("%s | missing (%s)" % (sid, str(e)[:60]))
        time.sleep(0.6)
    for q in SEARCH:
        try:
            d = get(base + "series/search?" + urllib.parse.urlencode(
                {"search_text": q, "api_key": key, "file_type": "json", "limit": 12, "order_by": "popularity"}))
            r.log("## search: %s" % q)
            for s in d.get("seriess", []):
                r.log("   %s | %s | %s | %s..%s" % (s["id"], s["title"][:110], s["frequency_short"],
                                                   s["observation_start"], s["observation_end"]))
        except Exception as e:  # noqa: BLE001
            r.log("search %s failed %s" % (q, str(e)[:60]))
        time.sleep(0.6)
    r.kv(series_found=found, series_asked=len(IDS))
    r.ok("probe done")
