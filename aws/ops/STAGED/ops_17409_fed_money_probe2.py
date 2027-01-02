#!/usr/bin/env python3
"""ops 17409 - read-only: the Fed's own file of dollar swaps with foreign central banks December 2007 to February 2010, the weekly
and quarterly records of repo, reverse repo and swaps, and the mortgage bond swaps, for the Fed Treasury buying page (Khalid
Dec 27 17:10 UTC). Writes nothing in AWS; official public figures come back in one packed parcel."""
from pathlib import Path
import base64
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "STAGED"))
from ops_17500_repo_lab_survey import B, get  # noqa: E402

FRED = "https://api.stlouisfed.org/fred/series/observations?file_type=json&api_key=%s&series_id=%s"
IDS = "ROWSLAQ027S BOGZ1FL712151115Q WLRRAL WLRRAFOIAL WLRRAOL SWPT WORAL RRPONTSYD RRPONTTLD RRPTMTTLD RRPTTLD SRFTSYD RRPONTSYOFFR RRPONTSYAWARD WCBLSA SWP15 SWP1690 WALCL GDP".split()


def main():
    from ops_report import report
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"]
    out = {"fred": {}}
    with report("ops_17409_fed_money_probe2") as r:
        for f in ("cbls.csv", "cbls_definitions.csv"):
            t = get("https://www.federalreserve.gov/regreform/files/" + f).decode("utf-8-sig", "replace")
            out[f] = t
            r.log("%s %d %s ... %s" % (f, len(t), t[:900], t[-300:]))
        for i in IDS:
            try:
                rows = [[o["date"], float(o["value"])] for o in json.loads(get(FRED % (key, i), tries=2))["observations"] if o["value"] not in (".", "")]
                out["fred"][i] = rows
                r.log("OBS %s %d %s %s" % (i, len(rows), rows[:1], rows[-2:]))
            except Exception as ex:  # noqa: BLE001
                r.log("no %s %s" % (i, type(ex).__name__))
            time.sleep(0.4)
        b = s3.get_object(Bucket=B, Key="data/warm/nyfed-markets/hist/ambs_ops.json.gz")["Body"].read()
        rows = json.loads(gzip.decompress(b))["payload"]["ambs"]["auctions"]
        out["ambs"] = [x for x in rows if x.get("operationType") in ("Coupon Swap", "Dollar Roll")]
        r.log("mortgage swaps %d %s" % (len(out["ambs"]), json.dumps(out["ambs"][:2])[:1500]))
        for p in ("/ambs/coupon/swaps/results/summary/search.json?startDate=2009-01-01", "/ambs/swaps/all/results/summary/search.json?startDate=2005-01-01", "/ambs/roll/all/results/summary/search.json?startDate=2005-01-01"):
            r.log("%s %s" % (p, get("https://markets.newyorkfed.org/api" + p, tries=1)[:300]))
        raw = gzip.compress(json.dumps(out, separators=(",", ":")).encode(), 9)
        t = base64.b64encode(raw).decode()
        r.log("parcel %d bytes" % len(raw))
        r.lines += ["<!-- PARCEL"] + [t[i:i + 200] for i in range(0, len(t), 200)] + ["PARCEL-END -->"]


if __name__ == "__main__":
    main()
