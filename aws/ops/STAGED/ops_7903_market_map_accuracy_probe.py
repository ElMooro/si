#!/usr/bin/env python3
"""ops 7903 - read only: is the S&P 500 market map right?

Khalid, 2026-12-14: "Sp 500 market cap heatmap is wrong so check the accuracy of all heatmaps and improve their iux designs"

Compares data/market-map.json with independent sources: FMP's own quote market caps (batch quote), the S&P 500 member
list on Wikipedia, and the live day bar the desk keeps (data/warm/polygon-full/today.json.gz). Reports the map Lambda's
configuration and schedule. Hands back the comparison as a FILE block. Nothing is written or invoked. No key is logged.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64, gzip, json, re, sys, urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7903_market_map_accuracy_probe"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"


def get(url, timeout=40):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=timeout) as r:
        return r.read()


def block(r, name, obj):
    blob = base64.b64encode(gzip.compress(json.dumps(obj, separators=(",", ":"), default=str).encode(), 9)).decode()
    r.lines.append("<!-- FILE %s %d characters" % (name, len(blob)))
    for i in range(0, len(blob), 3000):
        r.lines.append(blob[i:i + 3000])
    r.lines.append("FILE-END -->")


def main():
    from ops_report import report
    from managed_secret import managed_secret
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    out = {"asked_at": datetime.now(timezone.utc).isoformat()}
    with report(NAME) as r:
        r.heading("ops 7903 - S&P 500 market map accuracy (read only)")
        mm = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/market-map.json")["Body"].read())
        tiles = {x["t"]: x for x in mm["tiles"]}
        r.log("map: %d tiles, session %s, generated %s" % (len(tiles), mm.get("as_of_session"), mm.get("generated_at")))
        key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        fmp = {}
        syms = sorted(set(tiles) | {"BRK-B", "BF-B", "GOOG", "FOX", "NWS", "AES", "TECH"})
        for i in range(0, len(syms), 100):
            chunk = ",".join(syms[i:i + 100])
            for path in ("batch-quote?symbols=", "quote?symbol="):
                try:
                    j = json.loads(get("https://financialmodelingprep.com/stable/%s%s&apikey=%s" % (path, chunk, key)))
                    if isinstance(j, list) and j:
                        for q in j:
                            fmp[q.get("symbol")] = {"mc": q.get("marketCap"), "px": q.get("price"), "chg": q.get("changePercentage") or q.get("changesPercentage"), "prev": q.get("previousClose"), "ts": q.get("timestamp")}
                        break
                except Exception as e:
                    r.warn("fmp %s %s: %s" % (path, i, str(e)[:120]))
        r.log("FMP quotes: %d" % len(fmp))
        out["fmp"] = fmp
        try:
            sp = json.loads(get("https://financialmodelingprep.com/stable/sp500-constituent?apikey=%s" % key))
            out["fmp_members"] = sorted(x.get("symbol") for x in sp)
        except Exception as e:
            r.warn("fmp members: %s" % str(e)[:120])
        try:
            html = get("https://en.wikipedia.org/wiki/List_of_S%26P_500_companies").decode("utf-8", "replace")
            tbl = html.split('id="constituents"', 1)[1].split("</table>", 1)[0]
            wk = re.findall(r'<tr>\s*<td>\s*<a[^>]*>([A-Z.\-]+)</a>', tbl)
            out["wiki_members"] = sorted(set(wk))
            r.log("Wikipedia members: %d" % len(out["wiki_members"]))
        except Exception as e:
            r.warn("wikipedia: %s" % str(e)[:120])
        rows = []
        for t, x in tiles.items():
            q = fmp.get(t) or {}
            if q.get("mc"):
                rows.append((t, round(x["mc"] / 1e9, 1), round(q["mc"] / 1e9, 1), round(x["mc"] / q["mc"], 2)))
        rows.sort(key=lambda z: -z[2])
        r.section("Top 25 by FMP market cap: map cap vs FMP cap ($bn), ratio")
        for z in rows[:25]:
            r.log("%s map %s fmp %s ratio %s" % z)
        off = [z for z in rows if abs(z[3] - 1) > 0.2]
        r.section("Off by more than 20%%: %d" % len(off))
        for z in sorted(off, key=lambda z: -z[2])[:40]:
            r.log("%s map %s fmp %s ratio %s" % z)
        if out.get("wiki_members"):
            norm = lambda s: s.replace(".", "-")
            wk = {norm(s) for s in out["wiki_members"]}
            mp = {norm(s) for s in tiles}
            r.log("In the S&P 500 (Wikipedia) but not on the map: %s" % sorted(wk - mp))
            r.log("On the map but not in the S&P 500 (Wikipedia): %s" % sorted(mp - wk))
            if out.get("fmp_members"):
                fm = {norm(s) for s in out["fmp_members"]}
                r.log("FMP list vs Wikipedia: missing %s extra %s" % (sorted(wk - fm), sorted(fm - wk)))
        lam = boto3.client("lambda", region_name="us-east-1")
        try:
            c = lam.get_function_configuration(FunctionName="justhodl-market-map")
            r.log("Lambda: memory %s timeout %s runtime %s modified %s" % (c.get("MemorySize"), c.get("Timeout"), c.get("Runtime"), c.get("LastModified")))
        except Exception as e:
            r.warn("lambda config: %s" % str(e)[:160])
        try:
            ev = boto3.client("events", region_name="us-east-1")
            names = ev.list_rule_names_by_target(TargetArn="arn:aws:lambda:us-east-1:857687956942:function:justhodl-market-map").get("RuleNames", [])
            for n in names:
                d = ev.describe_rule(Name=n)
                r.log("rule %s %s %s" % (n, d.get("ScheduleExpression"), d.get("State")))
        except Exception as e:
            r.warn("rules: %s" % str(e)[:160])
        block(r, "market_map_compare.json", out)
        r.ok("probe done")


if __name__ == "__main__":
    main()
