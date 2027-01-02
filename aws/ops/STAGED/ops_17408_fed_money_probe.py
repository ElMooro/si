#!/usr/bin/env python3
"""ops 17408 - read-only: every repo, reverse repo and swap record the Fed publishes and how far back each goes, for the Fed
Treasury buying page (Khalid Dec 27 17:10 UTC: "make sure you include Repo, Reverse Repo, swaps and all their historical chart and
numbers"). Writes nothing in AWS; official public figures come back in one packed parcel."""
from collections import Counter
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

API = "https://markets.newyorkfed.org/api"
FRED = "https://api.stlouisfed.org/fred/%s?file_type=json&api_key=%s&%s"
SEARCH = ("repurchase agreements federal reserve wednesday level", "reverse repurchase agreements wednesday level", "central bank liquidity swaps", "monetary authority security repurchase agreements",
          "monetary authority liquidity swap", "repurchase agreements foreign official assets federal reserve", "federal reserve repurchase agreements weekly reserve bank credit", "temporary open market operations", "monetary authority swap lines", "H.4.1 repurchase agreements maturing")
IDS = ("WORAL WLRRAL WLRRAFOIAL WLRRAOL SWPT RRPONTSYD RRPONTSYAWARD RPONTSYD RPONTTLD RPTTLD RRPTTLD RPTSYD SWPT15 WREPO WARAL H41RESPPALGTRFNWW H41RESPPALGTRONWW H41RESPPALGTRNWW RESPPALGTRFNWW RESPPALGTRONWW RESPPLLRFNWW "
       "BOGZ1FL712051000Q BOGZ1FL712051003Q BOGZ1FL712051005Q BOGZ1FL712151003Q BOGZ1FL712151103Q BOGZ1FL712150003Q BOGZ1FL713068703Q BOGZ1FL713068005Q BOGZ1FL713168703Q BOGZ1FL263169003Q WALCL IORB").split()


def main():
    from ops_report import report
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"]

    def obj(k):
        try:
            b = s3.get_object(Bucket=B, Key=k)["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        except Exception as ex:  # noqa: BLE001
            return {"_err": str(ex)[:100]}
    out = {}
    with report("ops_17408_fed_money_probe") as r:
        for f in ("repo_ops", "fxs_all", "ambs_ops"):
            d = obj("data/warm/nyfed-markets/hist/%s.json.gz" % f)
            r.log("%s as of %s, %s, keys %s" % (f, d.get("as_of"), d.get("endpoint") or d.get("_err"), {k: list(v)[:4] if isinstance(v, dict) else str(v)[:60] for k, v in (d.get("payload") or {}).items()}))
            rows = d.get("payload") or {}
            while isinstance(rows, dict) and rows:
                rows = next(iter(rows.values()))
            rows = rows or []
            r.log("  %d rows; first %s" % (len(rows), json.dumps(rows[-1:])[:900]))
            r.log("  last %s" % json.dumps(rows[:1])[:900])
            if f == "ambs_ops":
                r.log("  kinds %s" % Counter("%s|%s|%s" % (x.get("operationType"), x.get("operationDirection"), str(x.get("operationDate"))[:4]) for x in rows).most_common(90))
            if f == "repo_ops":
                r.log("  kinds %s" % Counter("%s|%s|%s" % (x.get("operationType"), x.get("operationMethod"), x.get("term")) for x in rows).most_common(30))
                r.log("  notes %s" % Counter(str(x.get("note"))[:160] for x in rows).most_common(15))
                out["rp"] = [[x.get("operationDate"), x.get("settlementDate"), x.get("maturityDate"), x.get("operationType"), x.get("operationMethod"), x.get("termCalenderDays"), x.get("totalAmtSubmitted"), x.get("totalAmtAccepted"), x.get("participatingCpty"), x.get("acceptedCpty"), x.get("operationId"),
                              x.get("releaseTime"), x.get("closeTime"), str(x.get("note") or "")[:80], [[y.get("securityType"), y.get("amtSubmitted"), y.get("amtAccepted"), y.get("percentOfferingRate"), y.get("percentAwardRate"), y.get("percentWeightedAverageRate"), y.get("percentStopOutRate"), y.get("minimumBidRate")] for y in x.get("details") or []]] for x in rows]
        for p in ("/rp/all/all/results/last/6.json", "/rp/reverserepo/propositions/search.json?startDate=2026-12-15", "/fxs/list/counterparties.json", "/fxs/all/latest.json", "/fxs/usdollar/last/3.json", "/fxs/nonusdollar/last/3.json", "/fxs/all/last/5.json"):
            b = get(API + p, tries=1)
            r.log("%s %d %s" % (p, len(b), b[:1500].decode("utf-8", "replace")))
        for k in ("usdollar", "nonusdollar", "all"):
            b = get(API + "/fxs/%s/search.json?startDate=2000-01-01&endDate=2026-12-31" % k, timeout=120, tries=2)
            try:
                rows = json.loads(b)["fxSwaps"]["operations"]
            except Exception:  # noqa: BLE001
                r.log("fxs %s %s" % (k, b[:300]))
                continue
            r.log("fxs %s %d %s .. %s; keys %s" % (k, len(rows), rows[-1].get("tradeDate"), rows[0].get("tradeDate"), list(rows[0])))
            r.log("  %s" % Counter("%s|%s|%s" % (x.get("operationType"), x.get("counterparty"), x.get("isSmallValue")) for x in rows).most_common(60))
            if k == "all":
                out["fx"] = rows
        seen = {}
        for q in SEARCH:
            b = get(FRED % ("series/search", key, "search_text=%s&limit=60&order_by=popularity&sort_order=desc" % q.replace(" ", "+")), tries=2)
            try:
                for s in json.loads(b)["seriess"]:
                    seen[s["id"]] = [s["title"], s["frequency_short"], s["units_short"], s["observation_start"], s["observation_end"]]
            except Exception:  # noqa: BLE001
                r.log("search failed: " + q)
            time.sleep(0.4)
        want = [i for i, s in seen.items() if any(w in s[0].lower() for w in ("repurchase", "swap", "repo"))]
        for i in sorted(want):
            r.log("FRED %s %s" % (i, seen[i]))
        out["fred"] = {}
        for i in sorted(set(IDS) | {i for i in want if any(w in seen[i][0].lower() for w in ("monetary authority", "federal reserve", "liquidity swap", "temporary open market"))}):
            b = get(FRED % ("series/observations", key, "series_id=" + i), tries=1)
            time.sleep(0.4)
            try:
                rows = [[o["date"], float(o["value"])] for o in json.loads(b)["observations"] if o["value"] not in (".", "")]
            except Exception:  # noqa: BLE001
                r.log("no %s" % i)
                continue
            r.log("OBS %s %s %d %s %s" % (i, (seen.get(i) or [""])[0], len(rows), rows[:1], rows[-2:]))
            if len(out["fred"]) < 60:
                out["fred"][i] = rows
        raw = gzip.compress(json.dumps(out, separators=(",", ":")).encode(), 9)
        r.log("parcel %d bytes" % len(raw))
        t = base64.b64encode(raw).decode()
        r.lines += ["<!-- PARCEL"] + [t[i:i + 200] for i in range(0, len(t), 200)] + ["PARCEL-END -->"]


if __name__ == "__main__":
    main()
