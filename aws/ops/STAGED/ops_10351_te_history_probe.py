"""ops 10351 - READ-ONLY probe. Does the Trading Economics key already on file (/justhodl/te_api, used daily by
justhodl-te-feed) serve history for the indicators behind the 551 blank watchlist ECONOMICS rows that te-feed holds only
as latest values?  Asks /historical/country/{country}/indicator/{category} for 5 of them.  Never logs the key or a URL."""
import importlib.util as iu
import json
import pathlib
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    import boto3
    from ops_report import report
    s = iu.spec_from_file_location("tef", ROOT / "aws/lambdas/justhodl-te-feed/source/lambda_function.py")
    TF = iu.module_from_spec(s)
    s.loader.exec_module(TF)
    rev = {v: k for k, v in TF.CC.items()}
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/te_api", WithDecryption=True)["Parameter"]["Value"]
    feed = json.loads(boto3.client("s3").get_object(Bucket="justhodl-dashboard-live", Key="data/te-feed.json")["Body"].read())["prices"]
    with report("ops_10351_te_history_probe") as r:
        for code in ("AECOP", "DEGDPYY", "BRCPI", "ZAUR", "INIP"):
            e = feed.get(code)
            if not e:
                r.log("%s: not in te-feed" % code)
                continue
            cty = rev.get(code[:2])
            url = "https://api.tradingeconomics.com/historical/country/%s/indicator/%s?c=%s&f=json" % (
                urllib.parse.quote(cty or ""), urllib.parse.quote(e["cat"]), key)
            t0 = time.time()
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=30) as h:
                    rows = json.loads(h.read().decode())
                    hdr = {k: v for k, v in h.headers.items() if "limit" in k.lower() or "quota" in k.lower()}
                pts = [(str(x.get("DateTime"))[:10], x.get("Value")) for x in rows if isinstance(x, dict)]
                r.log("%-8s %s / %s: %d rows %s..%s last %s (feed latest %s %s) headers %s (%.1fs)" % (
                    code, cty, e["cat"], len(pts), pts[0][0] if pts else "-", pts[-1][0] if pts else "-",
                    pts[-1][1] if pts else "-", e["asof"], e["value"], hdr, time.time() - t0))
            except urllib.error.HTTPError as x:
                r.log("%-8s %s / %s: HTTP %s %s" % (code, cty, e["cat"], x.code, x.read()[:160].decode("utf-8", "replace").replace(key, "***")))
            time.sleep(1.5)
        r.ok("probe done")


if __name__ == "__main__":
    main()
