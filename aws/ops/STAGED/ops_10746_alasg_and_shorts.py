"""ops 10746 (watchlist task): puts EURONEXT:ALASG back on Euronext's own history (ops 10741 read 509 days for it but its read-back
failed once, so the entry was taken off; the series service now answers it), backup kept; and reads why BITFINEX:BTCUSDSHORTS
fails while BTCUSDLONGS charts (market-stats bank files and summary). Prints no keys."""
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B, KEY = "justhodl-dashboard-live", "data/warm/free-lanes/alias-map.json"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3")
    picks = json.loads((ROOT / "aws/ops/STAGED/ops_10731_picks.json").read_text())
    with report("ops_10746_alasg_and_shorts") as r:
        cur = json.loads(s3.get_object(Bucket=B, Key=KEY)["Body"].read())
        s3.put_object(Bucket=B, Key="data/backups/alias-map-before-10746-%s.json" % time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()), Body=json.dumps(cur).encode(), ContentType="application/json")
        had = cur["map"].get("EURONEXT:ALASG")
        if not had:
            cur["map"]["EURONEXT:ALASG"] = picks["EURONEXT:ALASG"]
            s3.put_object(Bucket=B, Key=KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        r.log("ALASG entry %s" % ("already there" if had else "added"))
        for k in ["data/warm/free-lanes/index-breadth/BITFINEX__BTCUSDSHORTS.json", "data/warm/free-lanes/index-breadth/BITFINEX__BTCUSDLONGS.json", "data/warm/free-lanes/market-stats.json"]:
            try:
                o = s3.get_object(Bucket=B, Key=k)
                d = json.loads(o["Body"].read())
                r.log("KEY|%s|%s|%s" % (k, o["LastModified"], json.dumps(d)[:400]))
            except Exception as e:  # noqa: BLE001
                r.log("KEY|%s|%s" % (k, str(e)[:80]))
        r.ok("done")


if __name__ == "__main__":
    main()
