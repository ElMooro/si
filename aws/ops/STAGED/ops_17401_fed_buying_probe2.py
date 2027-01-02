#!/usr/bin/env python3
"""ops 17401 - READ-ONLY at every source.  Second look for the Fed Treasury buying engine (Khalid Dec 24 14:21 UTC): may the page
ask the New York Fed itself for today's result (cross-origin header), the Desk's current purchase FAQ, and the older weekly
holdings record on FRED.  Working files for this task only (data/fed-buying/_dev/).  Prints no keys."""
import gzip
import html
import json
import pathlib
import re
import sys
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
BUCKET, DEV = "justhodl-dashboard-live", "data/fed-buying/_dev/"
API, NY = "https://markets.newyorkfed.org/api", "https://www.newyorkfed.org"
MED = NY + "/medialibrary/media/markets/treasury-securities-schedule"
PAGE = NY + "/markets/domestic-market-operations/monetary-policy-implementation/treasury-securities/treasury-securities-operational-details"
FRED = "https://api.stlouisfed.org/fred/%s?file_type=json&series_id=%s&api_key=%s"
IDS = "RAGSOTBO TREAST WSHOBL WSHOTS TREAS15 TREAS1590 TREAS911Y TREAS1T5 TREAS5T10 TREAS10Y FYGFDPUN MTSDS133FMS WRESBAL DGS10".split()


def ask(u, origin=False):
    h = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) JustHodl-research/1.0", "Accept-Encoding": "gzip"}
    if origin:
        h["Origin"] = "https://justhodl.ai"
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=h), timeout=40) as r:
            b = r.read()
            return r.status, dict(r.headers), gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
    except Exception as ex:  # noqa: BLE001
        return type(ex).__name__ + " " + str(getattr(ex, "code", "")), {}, b""


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")
    ssm = boto3.client("ssm", "us-east-1")

    def keep(name, b):
        s3.put_object(Bucket=BUCKET, Key=DEV + name + ".json", Body=gzip.compress(b, 6), ContentType="application/json", ContentEncoding="gzip", CacheControl="no-cache")
    with report("ops_17401_fed_buying_probe2") as r:
        for u in (API + "/tsy/all/results/details/last/3.json", API + "/soma/summary.json", API + "/tsy/all/announcements/summary/latest.json", MED + "/current-schedule.csv"):
            st, h, b = ask(u, True)
            r.log("%s %s %d cross-origin: %s | cache %s | %s" % (u[-50:], st, len(b), h.get("Access-Control-Allow-Origin"), h.get("Cache-Control"), h.get("Last-Modified")))
        st, h, b = ask(PAGE)
        t = b.decode("utf-8", "replace")
        links = sorted(set(re.findall(r'href="([^"]*(?:faq|polic|statement)[^"]*)"', t, re.I)))
        r.log("links %s" % links)
        for n, l in enumerate([x for x in links if "faq" in x.lower()][:4] + ["/markets/opolicy/operating_policy_251210"]):
            u = l if l.startswith("http") else NY + l
            st, h, b = ask(u)
            r.log("faq%d %s %s %d" % (n, u, st, len(b)))
            if b:
                keep("faq%d" % n, b)
        try:
            key = ssm.get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"]
        except Exception as ex:  # noqa: BLE001
            key = None
            r.log("fred key: %s" % type(ex).__name__)
        for i in IDS if key else []:
            st, h, b = ask(FRED % ("series", i, key))
            s = (json.loads(b).get("seriess") or [{}])[0] if b else {}
            r.log("%s %s %s" % (i, st, {k: s.get(k) for k in ("title", "frequency_short", "units_short", "observation_start", "observation_end")}))
            st, h, b = ask(FRED % ("series/observations", i, key))
            if b:
                keep("fred_" + i, json.dumps([[o["date"], o["value"]] for o in json.loads(b)["observations"] if o["date"] >= "1994"]).encode())
        r.ok("done")


if __name__ == "__main__":
    main()
