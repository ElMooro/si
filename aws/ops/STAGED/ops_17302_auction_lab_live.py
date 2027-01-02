#!/usr/bin/env python3
"""ops 17302 - the Treasury auctions page's engine live (Khalid Dec 24 14:21 UTC): puts the years before 1996 in the private bank, the
new code in place, runs the desk once, and sets every figure of the newest sales beside Treasury's own result files."""
from pathlib import Path
import gzip
import json
import sys
import time
import urllib.request
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
FN, BUCKET = "justhodl-auction-desk", "justhodl-dashboard-live"
FULL = '{"1979C":2,"1979B":2,"1980B":130,"1980C":37,"1981B":128,"1981C":40,"1982B":124,"1982C":37,"1983B":125,"1983C":40,"1984B":128,"1984C":40,"1985C":41,"1985B":124,"1986B":120,"1986C":39,"1987B":119,"1987C":35,"1988B":123,"1988C":35,"1989B":124,"1989C":36,"1990B":127,"1990C":36,"1991B":121,"1991C":40,"1992B":123,"1992C":40,"1993B":125,"1993C":37,"1994B":127,"1994C":34,"1995B":130,"1995C":34,"1996B":133,"1996C":37,"1997B":125,"1997C":35,"1997T":4,"1998B":124,"1998T":4,"1998C":29,"1999B":129,"1999T":4,"1999C":22,"2000B":120,"2000T":3,"2000C":22,"2001B":137,"2001T":3,"2001C":23,"2002B":165,"2002T":3,"2002C":20,"2003B":170,"2003T":3,"2003C":29,"2004B":175,"2004C":36,"2004T":6,"2005B":176,"2005C":36,"2005T":8,"2006B":172,"2006C":38,"2006T":8,"2007B":174,"2007T":8,"2007C":38,"2008B":213,"2008T":8,"2008C":42,"2009B":206,"2009T":8,"2009C":69,"2010B":220,"2010T":9,"2010C":72,"2011B":185,"2011C":72,"2011T":12,"2012B":180,"2012C":72,"2012T":12,"2013B":183,"2013C":72,"2013T":12,"2014B":174,"2014C":72,"2014T":12,"2014F":12,"2015B":176,"2015C":72,"2015T":12,"2015F":12,"2016B":170,"2016C":72,"2016T":12,"2016F":12,"2017B":181,"2017C":72,"2017T":12,"2017F":12,"2018B":188,"2018C":72,"2018T":12,"2018F":12,"2019B":227,"2019C":72,"2019T":12,"2019F":12,"2020B":398,"2020C":80,"2020T":12,"2020F":12,"2021B":336,"2021C":84,"2021T":12,"2021F":12,"2022B":275,"2022C":84,"2022T":12,"2022F":12,"2023B":320,"2023C":84,"2023T":12,"2023F":12,"2024B":332,"2024C":84,"2024T":12,"2024F":12,"2025B":336,"2025C":84,"2025T":12,"2025F":12,"2026B":308,"2026C":81,"2026T":12,"2026F":12}'   # sales by year and kind in Treasury's own file, read Dec 24 (ops 17300)
MONTHS = '{"2023-01B":25,"2023-01C":7,"2023-01T":1,"2023-01F":1,"2023-02B":23,"2023-02C":7,"2023-02T":1,"2023-02F":1,"2023-03B":26,"2023-03C":7,"2023-03T":1,"2023-03F":1,"2023-04B":22,"2023-04C":7,"2023-04T":1,"2023-04F":1,"2023-05B":30,"2023-05C":7,"2023-05T":1,"2023-05F":1,"2023-06B":30,"2023-06C":7,"2023-06T":1,"2023-06F":1,"2023-07B":27,"2023-07C":7,"2023-07T":1,"2023-07F":1,"2023-08B":30,"2023-08C":7,"2023-08F":1,"2023-08T":1,"2023-09B":25,"2023-09C":7,"2023-09T":1,"2023-09F":1,"2023-10B":29,"2023-10C":7,"2023-10T":1,"2023-10F":1,"2023-11B":28,"2023-11C":7,"2023-11F":1,"2023-11T":1,"2023-12B":25,"2023-12C":7,"2023-12T":1,"2023-12F":1,"2024-01B":29,"2024-01C":7,"2024-01T":1,"2024-01F":1,"2024-02B":27,"2024-02C":7,"2024-02F":1,"2024-02T":1,"2024-03B":25,"2024-03C":7,"2024-03T":1,"2024-03F":1,"2024-04B":28,"2024-04C":7,"2024-04T":1,"2024-04F":1,"2024-05B":28,"2024-05C":7,"2024-05T":1,"2024-05F":1,"2024-06B":25,"2024-06C":7,"2024-06T":1,"2024-06F":1,"2024-07B":29,"2024-07C":7,"2024-07T":1,"2024-07F":1,"2024-08B":28,"2024-08C":7,"2024-08T":1,"2024-08F":1,"2024-09B":27,"2024-09C":7,"2024-09T":1,"2024-09F":1,"2024-10B":30,"2024-10C":7,"2024-10T":1,"2024-10F":1,"2024-11B":27,"2024-11C":7,"2024-11T":1,"2024-11F":1,"2024-12B":29,"2024-12C":7,"2024-12T":1,"2024-12F":1,"2025-01B":29,"2025-01C":7,"2025-01T":1,"2025-01F":1,"2025-02B":25,"2025-02C":7,"2025-02T":1,"2025-02F":1,"2025-03B":28,"2025-03C":7,"2025-03T":1,"2025-03F":1,"2025-04B":29,"2025-04C":7,"2025-04T":1,"2025-04F":1,"2025-05B":28,"2025-05C":7,"2025-05T":1,"2025-05F":1,"2025-06B":28,"2025-06C":7,"2025-06T":1,"2025-06F":1,"2025-07B":30,"2025-07C":7,"2025-07T":1,"2025-07F":1,"2025-08B":25,"2025-08C":7,"2025-08T":1,"2025-08F":1,"2025-09B":29,"2025-09C":7,"2025-09T":1,"2025-09F":1,"2025-10B":28,"2025-10C":7,"2025-10T":1,"2025-10F":1,"2025-11B":25,"2025-11C":7,"2025-11T":1,"2025-11F":1,"2025-12B":32,"2025-12C":7,"2025-12T":1,"2025-12F":1,"2026-01B":25,"2026-01C":7,"2026-01T":1,"2026-01F":1,"2026-02B":25,"2026-02C":7,"2026-02T":1,"2026-02F":1,"2026-03B":28,"2026-03C":7,"2026-03T":1,"2026-03F":1,"2026-04B":28,"2026-04C":7,"2026-04T":1,"2026-04F":1,"2026-05B":26,"2026-05C":7,"2026-05T":1,"2026-05F":1,"2026-06B":28,"2026-06C":7,"2026-06T":1,"2026-06F":1,"2026-07B":28,"2026-07C":7,"2026-07T":1,"2026-07F":1,"2026-08B":27,"2026-08C":7,"2026-08T":1,"2026-08F":1,"2026-09B":28,"2026-09C":7,"2026-09T":1,"2026-09F":1,"2026-10B":22,"2026-10C":7,"2026-10T":1,"2026-10F":1,"2026-11B":22,"2026-11C":7,"2026-11T":1,"2026-11F":1,"2026-12B":21,"2026-12C":4,"2026-12F":1,"2026-12T":1}'
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"


def main():
    from ops_report import report
    import boto3
    fails = []
    with report("ops_17302_auction_lab_live") as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
        s3 = boto3.client("s3", region_name="us-east-1")

        def read(k):
            o = s3.get_object(Bucket=BUCKET, Key=k)
            b = o["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b), len(b)
        import _lambda_deploy_helpers as H
        from botocore.config import Config
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=320, retries={"max_attempts": 0}))
        s3.put_object(Bucket=BUCKET, Key="auction-lab-bank/v1/early.json.gz", Body=(ROOT / "aws/ops/STAGED/ops_17302_early.json.gz").read_bytes(), ContentType="application/gzip")
        lam.update_function_code(FunctionName=FN, ZipFile=H.build_zip(ROOT / "aws/lambdas" / FN / "source"))
        lam.get_waiter("function_updated_v2").wait(FunctionName=FN, WaiterConfig={"Delay": 2, "MaxAttempts": 60})
        a = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        r.log("ran again: %s" % json.dumps(json.loads(a["Payload"].read()).get("lab"))[:300])
        # the engine first ran at 15:06 UTC on Dec 24 (46.8 s billed at 1024 MB, 451 MB used); this pass compares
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
            c, f = mine.get((str(q.get("competitiveAuctionCloseDate") or q.get("auctionDate"))[:10], q.get("cusip"))), q.get("treasuryAuctionResultsXmlFileName") or q.get("xmlFilenameCompetitiveResults")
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
            comp = num("SubtotalCompetitiveParAwardedInsideOfOfferingAmount")
            want = {"cov": num("BidToCoverRatio"), "pd": num("PrimaryDealersCompetitiveParAwarded"), "dir": num("DirectBiddersCompetitiveParAwarded"), "ind": num("IndirectBiddersCompetitiveParAwarded"), "y": num("InvestmentRate") if c["k"] == "B" else num("HighRate"), "bn": num("OfferingAmount")}
            for k in ("pd", "dir", "ind"):
                want[k] = 100 * want[k] / comp if want[k] is not None and comp else None
            want["spr"] = 100 * (num("HighRate") - num("MedianRate")) if num("HighRate") is not None and num("MedianRate") is not None else None
            if files == 1:
                r.log("one file read as: %s" % want)
            if want["bn"] and want["bn"] > 1e6:
                want["bn"] /= 1e9
            for k, tol in (("bn", 0.06), ("spr", 0.11), ("cov", 0.0051), ("y", 0.0051), ("pd", 0.11), ("dir", 0.11), ("ind", 0.11)):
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
        cols, seen = h["cols"], {}
        for a, k in zip(cols["d"], cols["k"]):
            seen[a[:4] + k] = seen.get(a[:4] + k, 0) + 1
        full = json.loads(FULL)
        r.log("sales by year and kind that Treasury lists and the page lacks: %s" % {k: [full.get(k, 0), seen.get(k, 0)] for k in sorted(set(full) | set(seen)) if full.get(k, 0) != seen.get(k, 0)})
        mon = {}
        for a, k in zip(cols["d"], cols["k"]):
            if a >= "2023":
                mon[a[:7] + k] = mon.get(a[:7] + k, 0) + 1
        fm = json.loads(MONTHS)
        r.log("by month since 2023, read on Dec 24 against the page: %s" % {k: [fm.get(k, 0), mon.get(k, 0)] for k in sorted(set(fm) | set(mon)) if fm.get(k, 0) != mon.get(k, 0)})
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
            r.log("crisis weighting: %s | quality %s" % (json.dumps(c.get("weighting_quality"))[:1500], json.dumps(c.get("quality"))[:900]))
            r.log("auction-crisis: composite %s, written %s, keys %s" % (c.get("composite_score"), c.get("generated_at"), json.dumps({k: (v if not isinstance(v, (dict, list)) else "%s of %d" % (type(v).__name__, len(v))) for k, v in c.items()})[:2500]))
        except Exception as ex:  # noqa: BLE001
            r.log("auction-crisis: %s" % repr(ex)[:200])
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
