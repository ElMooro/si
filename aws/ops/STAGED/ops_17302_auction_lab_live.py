#!/usr/bin/env python3
"""ops 17302 - the Treasury auctions page's engine live (Khalid Dec 24 14:21 UTC): puts the years before 1996 in the private bank, the
new code in place, runs the desk once, and sets every figure of the newest sales beside Treasury's own result files."""
from pathlib import Path
import base64
import gzip
import json
import re
import sys
import time
import urllib.request
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
FN, BUCKET = "justhodl-auction-desk", "justhodl-dashboard-live"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"


def main():
    from ops_report import report
    import _lambda_deploy_helpers as H
    import boto3
    from botocore.config import Config
    fails = []
    with report("ops_17302_auction_lab_live") as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
        s3 = boto3.client("s3", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=320, retries={"max_attempts": 0}))

        def read(k):
            o = s3.get_object(Bucket=BUCKET, Key=k)
            b = o["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b), len(b)
        s3.put_object(Bucket=BUCKET, Key="auction-lab-bank/v1/early.json.gz", Body=(ROOT / "aws/ops/STAGED/ops_17302_early.json.gz").read_bytes(), ContentType="application/gzip")
        lam.update_function_code(FunctionName=FN, ZipFile=H.build_zip(ROOT / "aws/lambdas" / FN / "source"))
        lam.get_waiter("function_updated_v2").wait(FunctionName=FN, WaiterConfig={"Delay": 2, "MaxAttempts": 60})
        a = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=b"{}")
        out = a["Payload"].read().decode()
        tail = base64.b64decode(a.get("LogResult") or "").decode("utf-8", "replace")
        rep = re.findall(r"REPORT.*", tail)
        r.log("run: %s" % (rep[-1:] or tail[-300:]))
        check(not a.get("FunctionError"), "engine ran: %s" % out[:200])
        lab = (json.loads(out) if out.startswith("{") else {}).get("lab") or {}
        check("error" not in lab and lab.get("rows", 0) > 11000, "page part: %s" % json.dumps(lab)[:1200])
        d, n = read("data/auction-lab.json")
        h, m = read("data/auction-lab/history.json")
        ev, _ = read("data/market-events.json")
        bank, _ = read("auction-lab-bank/v1/spx.json.gz")
        r.log("sizes %d and %d bytes, S&P closes %d from %s to %s, events %d, notes %s, who %s" % (n, m, len(bank["rows"]), bank["rows"][0], bank["rows"][-1], len(ev["events"]), d["notes"], (d["who"] or {}).get("notes", [])[-1:]))
        r.log("now %s | record %s | says %s" % (json.dumps(d["now"]), d["record"], json.dumps(d["says"])))
        r.log("events: %s" % json.dumps([[e["d"], e["group"], e["name"]] for e in ev["events"]]))
        r.log("groups: %s" % json.dumps([[g["g"], g["w"], g["k"], g["n"], g["mean"], g["usual"], g["luck"]] for g in d["groups"]["notes"] if g["k"] in ("s", "spr")]))
        # Treasury's own result files, one per sale
        with urllib.request.urlopen(urllib.request.Request("https://www.treasurydirect.gov/TA_WS/securities/auctioned?format=json&days=45", headers={"User-Agent": UA}), timeout=60) as x:
            raw = json.loads(x.read())
        mine = {(c["d"], c["cusip"]): c for q in d["days"] for c in q["cards"]}
        same = bad = files = 0
        for q in raw:
            c, f = mine.get((q["auctionDate"][:10], q["cusip"])), q.get("xmlFilenameCompetitiveResults")
            if not c or not f:
                continue
            try:
                with urllib.request.urlopen(urllib.request.Request("https://www.treasurydirect.gov/xml/" + f, headers={"User-Agent": UA}), timeout=40) as x:
                    t = {e.tag.split("}")[-1]: (e.text or "").strip() for e in ET.fromstring(x.read()).iter()}
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %s" % (f, repr(ex)[:120]))
                continue
            files += 1

            def num(*names):
                for k in names:
                    try:
                        return float(t[k])
                    except (KeyError, ValueError):
                        pass
                return None
            if files == 1:
                r.log("tags of one file: %s" % sorted(t)[:90])
            comp = num("CompetitiveAccepted")
            want = {"cov": num("BidToCoverRatio"), "pd": num("PrimaryDealerAccepted"), "dir": num("DirectBidderAccepted"), "ind": num("IndirectBidderAccepted"), "y": num("HighInvestmentRate") if c["k"] == "B" else num("HighYield", "HighDiscountMargin")}
            for k in ("pd", "dir", "ind"):
                want[k] = 100 * want[k] / comp if want[k] is not None and comp else None
            for k, tol in (("cov", 0.0051), ("y", 0.0051), ("pd", 0.11), ("dir", 0.11), ("ind", 0.11)):
                if want[k] is None or c.get(k) is None:
                    continue
                if abs(want[k] - c[k]) <= tol:
                    same += 1
                else:
                    bad += 1
                    r.log("differs %s %s %s: page %s, Treasury %s" % (c["d"], c["title"], k, c[k], want[k]))
            time.sleep(0.15)
        check(files >= 20 and bad == 0, "%d Treasury result files, %d figures equal, %d differ" % (files, same, bad))
        # the published cover on the page against the newest per-maturity rows
        r.log("board: %s" % json.dumps([[b["title"], b["d"], b["bn"], b["cov"], b["y"], b["s"]] for b in d["board"]]))
        r.log("ahead: %s" % json.dumps([[x["d"], x["title"], x["bn"]] for x in d["ahead"]["sales"]]))
        for k in ("data/auction-lab.json", "data/market-events.json"):
            try:
                with urllib.request.urlopen(urllib.request.Request("https://justhodl.ai/%s?n=%d" % (k, time.time()), headers={"User-Agent": UA}), timeout=40) as x:
                    r.log("%s through the site: %s, %d bytes" % (k, x.status, len(x.read())))
            except Exception as ex:  # noqa: BLE001
                check(False, "%s through the site: %s" % (k, repr(ex)[:200]))
        try:
            c, _ = read("data/auction-crisis.json")
            r.log("auction-crisis: composite %s, written %s, keys %s" % (c.get("composite_score"), c.get("generated_at"), json.dumps({k: (v if not isinstance(v, (dict, list)) else "%s of %d" % (type(v).__name__, len(v))) for k, v in c.items()})[:2500]))
        except Exception as ex:  # noqa: BLE001
            r.log("auction-crisis: %s" % repr(ex)[:200])
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
