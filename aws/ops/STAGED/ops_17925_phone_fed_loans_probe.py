#!/usr/bin/env python3
"""ops 17925 - read only: which weekly lines of the Federal Reserve's H.4.1 (and the older monthly ones) hold discount window loans, the emergency
programmes of 2008, 2020 and 2023 and the securities held outright, with the days each runs from and to. Titles and dates only, no figures."""
import json
import re
import urllib.parse
import urllib.request
import time

import boto3

KEY = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"].strip()


def ask(path, **q):
    for k in range(4):
        try:
            with urllib.request.urlopen(f"https://api.stlouisfed.org/fred/{path}?" + urllib.parse.urlencode({**q, "api_key": KEY, "file_type": "json"}), timeout=60) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            err = type(e).__name__
            time.sleep(2 * k + 1)
    print("no answer", path, {k: v for k, v in q.items()}, err)
    return {}


def main():
    seen, n = {}, 0
    for off in range(0, 6000, 1000):
        l = ask("release/series", release_id=20, limit=1000, offset=off).get("seriess") or []
        for s in l:
            seen[s["id"]] = s
        if len(l) < 1000:
            break
    print("H.4.1 lines", len(seen))
    for q in ("discount window borrowings depository institutions", "term auction credit", "primary dealer credit facility", "commercial paper funding facility", "money market mutual fund liquidity facility", "term asset-backed securities loan facility",
              "paycheck protection program liquidity facility", "bank term funding program", "total borrowings from the federal reserve", "main street lending", "municipal liquidity facility", "corporate credit facility", "maiden lane", "american international group credit",
              "other credit extensions federal reserve", "seasonal credit federal reserve", "asset-backed commercial paper money market"):
        for s in ask("series/search", search_text=q, limit=25, order_by="popularity", sort_order="desc").get("seriess") or []:
            seen.setdefault(s["id"], s)
    pat = re.compile(r"loan|borrow|credit|facilit|liquidity|maiden|term auction|american international|bear|commercial paper|seasonal|secondary|held outright|inflation comp|maturing|remaining maturity", re.I)
    for i, s in sorted(seen.items(), key=lambda x: (x[1]["title"], x[0])):
        t = s["title"]
        if pat.search(t) and s["frequency_short"] in ("W", "M", "D", "BW") and not re.search(r"change from|commercial banks|year ago|consumer|district|Bank of (?!.*System)|Reserve Bank of|Federal Reserve Bank", t, re.I):
            print("LINE", i, s["frequency_short"], s["observation_start"], s["observation_end"], s["units_short"], s["seasonal_adjustment_short"], "|", t[:190])


if __name__ == "__main__":
    main()
