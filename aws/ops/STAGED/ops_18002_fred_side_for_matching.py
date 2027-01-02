#!/usr/bin/env python3
"""ops 18002 - today's FRED answer for every FRED id the platform uses (scripts/direct_sources/used.json), kept in one private
working file so that each publisher's own numbers can be compared with it. Paced at 1.4 requests a second. Writes only
data/warm/fred-direct/_fred_now.json.gz (private, emptied when the comparison is finished). Prints no keys."""
from pathlib import Path
import gzip
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
import boto3

B, OUT = "justhodl-dashboard-live", "data/warm/fred-direct/_fred_now.json.gz"
s3 = boto3.client("s3", region_name="us-east-1")


def ask(sid, key):
    q = urllib.parse.urlencode({"series_id": sid, "api_key": key, "file_type": "json", "limit": 100000})
    for i in range(4):
        try:
            with urllib.request.urlopen("https://api.stlouisfed.org/fred/series/observations?" + q, timeout=60) as r:
                d = json.load(r)
            return [[o["date"], float(o["value"])] for o in d["observations"] if o["value"] not in (".", "")]
        except urllib.error.HTTPError as e:
            if e.code == 400:
                return None
            time.sleep(12 * (i + 1))
        except Exception:  # noqa: BLE001
            time.sleep(4)
    return "failed"


def main():
    from ops_report import report
    with report("ops_18002_fred_side_for_matching") as r:
        key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"]
        u = json.loads((ROOT / "scripts/direct_sources/used.json").read_text())
        out, gone, bad, t0 = {}, [], [], time.time()
        for sid in u["engines"] + u["pages"]:
            if time.time() - t0 > 3300:
                bad.append(sid)
                continue
            t = time.time()
            v = ask(sid, key)
            if v is None:
                gone.append(sid)
            elif v == "failed":
                bad.append(sid)
            else:
                out[sid] = v
            if len(out) % 400 == 0 and out:
                print(len(out), int(time.time() - t0), flush=True)
            time.sleep(max(0, 0.7 - (time.time() - t)))
        s3.put_object(Bucket=B, Key=OUT, Body=gzip.compress(json.dumps(out, separators=(",", ":")).encode()), ContentType="application/gzip")
        r.section("result")
        r.log("%d series read, %d readings, %d seconds" % (len(out), sum(map(len, out.values())), time.time() - t0))
        r.log("no longer at FRED: %s" % " ".join(gone))
        r.log("did not answer: %s" % " ".join(bad))


if __name__ == "__main__":
    main()
