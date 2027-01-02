"""ops 10352 - READ-ONLY. Is the Trading Economics key on file still accepted?  ops 10351 got HTTP 401 "You must provide
valid credentials" on /historical.  Asks the same /country endpoint justhodl-te-feed uses (one call), the guest key on
the same endpoint as a control, and reads how old te-feed's values and the te-mirror docs are.  Never logs the key."""
import json
import pathlib
import sys
import urllib.error
import urllib.request
from collections import Counter

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def call(url, key):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=30) as h:
            d = json.loads(h.read().decode())
            return "200 rows=%d" % (len(d) if isinstance(d, list) else -1)
    except urllib.error.HTTPError as x:
        return "HTTP %s %s" % (x.code, x.read()[:120].decode("utf-8", "replace").replace(key, "***"))
    except Exception as x:  # noqa: BLE001
        return type(x).__name__


def main():
    import boto3
    from ops_report import report
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/te_api", WithDecryption=True)["Parameter"]["Value"]
    s3 = boto3.client("s3")
    with report("ops_10352_te_key_state") as r:
        r.kv(country_with_key=call("https://api.tradingeconomics.com/country/germany?c=%s&f=json" % key, key),
             country_guest=call("https://api.tradingeconomics.com/country/germany?c=guest:guest&f=json", "guest:guest"),
             key_shape="%d chars, has colon: %s" % (len(key), ":" in key))
        p = boto3.client("ssm", region_name="us-east-1").describe_parameters(
            ParameterFilters=[{"Key": "Name", "Values": ["/justhodl/te_api"]}])["Parameters"]
        r.kv(key_last_changed=p[0]["LastModifiedDate"].isoformat()[:10] if p else "missing")
        feed = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/te-feed.json")["Body"].read())["prices"]
        m = Counter(str(v.get("asof"))[:7] for v in feed.values())
        r.log("te-feed values by month of their own date (newest 12): %s" % sorted(m.items())[-12:])
        newest = []
        pg = s3.get_paginator("list_objects_v2")
        for page in pg.paginate(Bucket="justhodl-dashboard-live", Prefix="data/warm/te-mirror/"):
            newest += [o["LastModified"] for o in page.get("Contents") or []]
        r.kv(te_mirror_docs=len(newest), te_mirror_newest_write=max(newest).isoformat()[:19] if newest else "none")
        r.ok("read-only")


if __name__ == "__main__":
    main()
