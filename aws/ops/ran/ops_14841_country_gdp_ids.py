#!/usr/bin/env python3
"""ops 14841 - yearly GDP of 17 countries, asked by TradingView's names and refused there: the same World Bank series that TradingView shows
(NY.GDP.MKTP.CD, as ECONOMICS:WWGDP and EUGDP already read). Adds only ids the map lacks; the map before is kept in data/backups/."""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time
import urllib.error
import urllib.request

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
BUCKET, KEY = "justhodl-dashboard-live", "data/warm/free-lanes/alias-map.json"
P = "https://justhodl-data-proxy.raafouis.workers.dev"
H = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131 Safari/537.36 jh-ops", "Origin": "https://justhodl.ai", "Referer": "https://justhodl.ai/"}
C = {"AR": ("ARG", "Argentina"), "BD": ("BGD", "Bangladesh"), "DE": ("DEU", "Germany"), "EG": ("EGY", "Egypt"), "ES": ("ESP", "Spain"), "HK": ("HKG", "Hong Kong"),
     "ID": ("IDN", "Indonesia"), "IN": ("IND", "India"), "PE": ("PER", "Peru"), "PK": ("PAK", "Pakistan"), "PT": ("PRT", "Portugal"), "TR": ("TUR", "Turkey"),
     "AT": ("AUT", "Austria"), "AU": ("AUS", "Australia"), "CH": ("CHE", "Switzerland"), "GB": ("GBR", "United Kingdom"), "GR": ("GRC", "Greece")}


def get(u, h=None):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=h or {}), timeout=90) as x:
            return json.loads(x.read())
    except urllib.error.HTTPError as e:
        return {"http": e.code}
    except Exception as e:  # noqa: BLE001
        return {"http": type(e).__name__}


def main():
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_14841_country_gdp_ids") as r:
        r.heading("ops 14841 - yearly GDP of 17 countries")
        before = {c: get(P + "/series?id=ECONOMICS:%sGDP" % c, H) for c in C}
        new = {}
        for c, (iso, name) in C.items():
            j = get("https://api.worldbank.org/v2/country/%s/indicator/NY.GDP.MKTP.CD?format=json&per_page=100" % iso)
            v = [(x["date"], x["value"]) for x in (j[1] if isinstance(j, list) and len(j) > 1 and j[1] else []) if x.get("value") is not None]
            o = before[c].get("obs") or []
            r.log("%s now %s %s | World Bank %d years, newest %s" % (name, o[-1] if o else before[c].get("http"), str(before[c].get("source"))[:60], len(v), v[0] if v else None))
            if len(v) >= 20:
                new["ECONOMICS:%sGDP" % c] = {"kind": "worldbank", "ind": "NY.GDP.MKTP.CD", "iso3": iso, "name": "%s GDP" % name, "rule": "B",
                                              "why": "%s GDP in US dollars, yearly: World Bank NY.GDP.MKTP.CD, the measure behind ECONOMICS:WWGDP and EUGDP (ops 14841)" % name}
        raw = s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read()
        doc = json.loads(raw)
        add = {k: v for k, v in new.items() if k not in doc["map"]}
        s3.put_object(Bucket=BUCKET, Key="data/backups/alias-map-before-14841-%s.json" % datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"), Body=raw, ContentType="application/json")
        doc["map"].update(add)
        s3.put_object(Bucket=BUCKET, Key=KEY, Body=json.dumps(doc, separators=(",", ":")).encode(), ContentType="application/json")
        r.log("added %d" % len(add))
        time.sleep(620)                                    # the lane reads its map again every ten minutes
        bad = []
        for c in C:
            j = get(P + "/series?id=ECONOMICS:%sGDP&nocache=1" % c, H)
            o = j.get("obs") or []
            r.log("ECONOMICS:%sGDP %d from %s to %s, %s" % (c, len(o), o[0][0] if o else j.get("http"), o[-1] if o else "", str(j.get("source"))[:70]))
            if not o:
                bad.append(c)
        if bad:
            r.fail("still empty: %s" % bad)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
