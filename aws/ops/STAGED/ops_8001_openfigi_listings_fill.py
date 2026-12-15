"""ops 8001 - Khalid (Dec 15 20:11 UTC): "i should have a fiji key ... supposed to help with different names for tickers".

OpenFIGI (keyed, SSM /justhodl/openfigi/api-key) for the blank watchlist rows that are listings - shares, ETFs and
funds on German venues, Xetra, London, Aquis, Cboe Canada (NEO), Milan, SIX, Toronto, NYSE/Nasdaq codes and
Luxembourg ISINs. For each id, OpenFIGI says what the ticker (or ISIN) is on which venue. Then:

  exact   the venue has a Yahoo suffix (FWB .F, BER .BE, MUN .MU, DUS .DU, SWB .SG, XETR .DE, LSE .L, NEO .NE,
          MIL .MI, SIX .SW, TSX .TO): the same ticker on the same venue, read from Yahoo through JustHodl's proxy.
  proxy   the venue has no free quote (Tradegate, gettex, Aquis, Luxembourg): the same share (same OpenFIGI
          share-class id) on its main listing (Xetra, London, Milan, SIX, Paris, Amsterdam), labelled as that
          listing's price.

Accepted only if Yahoo returns at least 5 daily bars in the last month. Entries go into the alias map as kind
"yahoo", then are warmed and read back through /series. Ids OpenFIGI cannot find are listed with the reason
(OpenFIGI: no match - usually a delisted fund or a matured bond ETF).
"""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
VENUE = {   # tv prefix -> (OpenFIGI exchange codes for the exact venue, Yahoo suffix or None)
    "FWB": ({"GF"}, ".F"), "BER": ({"GB"}, ".BE"), "MUN": ({"GM"}, ".MU"), "DUS": ({"GD"}, ".DU"),
    "SWB": ({"GS"}, ".SG"), "XETR": ({"GY"}, ".DE"), "LSE": ({"LN"}, ".L"), "NEO": ({"CF", "QH", "DV"}, ".NE"),
    "MIL": ({"IM"}, ".MI"), "SIX": ({"SW", "SE", "VX"}, ".SW"), "TSX": ({"CT"}, ".TO"),
    "TRADEGATE": (set(), None), "GETTEX": (set(), None), "AQUISUK": (set(), None), "AQUIS": (set(), None),
    "AQUISEU": (set(), None), "LUXSE": (set(), None), "NYSE": ({"UN", "US"}, ""), "NASDAQ": ({"UW", "UQ", "US"}, ""),
    "AMEX": ({"UP", "US"}, ""),
}
MAIN = [("GY", ".DE"), ("LN", ".L"), ("IM", ".MI"), ("SW", ".SW"), ("FP", ".PA"), ("NA", ".AS"), ("GF", ".F")]


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def main():
    from ops_report import report
    import boto3
    import openfigi
    from botocore.config import Config
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    lam = boto3.client("lambda", region_name="us-east-1",
                       config=Config(read_timeout=300, connect_timeout=20, retries={"max_attempts": 0}))
    with report("ops_8001_openfigi_listings_fill") as r:
        census = P.unpack(ROOT / "aws/ops/reports/latest/ops_7984_true_watchlist_recount.md", "census")
        blank = sorted(k for k, v in census.items() if v[0] == "none")
        ids = [t for t in blank if re.match(r"^[A-Z_]+:[A-Z0-9.]+$", t) and t.split(":")[0] in VENUE]
        s3 = boto3.client("s3")
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        amap = cur["map"]
        ids = [t for t in ids if t not in amap]
        r.kv(listing_ids=len(ids))
        key = openfigi.get_api_key()
        r.kv(openfigi_keyed=bool(key))
        jobs = []
        for t in ids:
            ns, code = t.split(":")
            if re.match(r"^[A-Z]{2}[A-Z0-9]{9}\d$", code):
                jobs.append({"idType": "ID_ISIN", "idValue": code})
            else:
                jobs.append({"idType": "TICKER", "idValue": code.replace(".", " ")})
        res = openfigi.mapping(jobs, api_key=key) or [{"error": "request failed"}] * len(jobs)

        yahoo_cache = {}

        def ybars(sym):
            if sym not in yahoo_cache:
                try:
                    yahoo_cache[sym] = len(P.yahoo_closes(sym))
                except Exception:  # noqa: BLE001
                    yahoo_cache[sym] = 0
                time.sleep(0.3)
            return yahoo_cache[sym]

        found, unresolved, added = {}, {}, {}
        for t, item in zip(ids, res):
            ns, code = t.split(":")
            rows = item.get("data") if isinstance(item, dict) else None
            if not rows:
                unresolved[t] = "OpenFIGI: " + str((item or {}).get("warning") or (item or {}).get("error") or "no data")[:60]
                continue
            codes = sorted({x.get("exchCode") for x in rows if x.get("exchCode")})
            types = sorted({x.get("securityType") or "" for x in rows})[:3]
            name = next((x.get("name") for x in rows if x.get("name")), "")
            found[t] = {"name": name, "types": types, "exch": codes[:30]}
            exact_codes, suffix = VENUE[ns]
            pick = None
            if suffix and any(x.get("exchCode") in exact_codes for x in rows):
                sym = code + suffix
                if ybars(sym) >= 5:
                    pick = (sym, "exact", "same ticker on the same venue (%s), OpenFIGI: %s" % (ns, name))
            if not pick:
                # same share class elsewhere: main listing tickers for this share
                main = {}
                for x in rows:
                    if x.get("exchCode") in dict(MAIN) and x.get("ticker"):
                        main.setdefault(x["exchCode"], x["ticker"].replace(" ", "-"))
                for ex, suf in MAIN:
                    if ex in main and ybars(main[ex] + suf) >= 5:
                        pick = (main[ex] + suf, "proxy",
                                "same share (OpenFIGI: %s) on its %s listing; %s's own quote is not free" % (name, suf, ns))
                        break
            if pick:
                added[t] = {"kind": "yahoo", "symbol": pick[0], "name": name or t, "rule": "openfigi-" + pick[1],
                            "why": pick[2]}
            else:
                unresolved[t] = "OpenFIGI %s %s on %s, no free listing quote" % (name[:30], types, ",".join(codes[:6]))
            r.log("%-20s %-5s %-14s %s | %s" % (t, pick[1] if pick else "-", pick[0] if pick else "", name[:40], ",".join(codes[:10])))
        r.kv(openfigi_found=len(found), unresolved=len(unresolved), added_exact=sum(e["rule"].endswith("exact") for e in added.values()),
             added_proxy=sum(e["rule"].endswith("proxy") for e in added.values()))
        if added:
            s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-8001.json",
                          Body=json.dumps(cur).encode(), ContentType="application/json")
            cur2 = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
            cur2["map"].update(added)
            cur2.update(built_by=(cur2.get("built_by") or "") + " + 8001",
                        built_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
            s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur2, indent=1).encode(),
                          ContentType="application/json", CacheControl="no-store")
            time.sleep(660)

            def warm(tid):
                try:
                    lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                               Payload=json.dumps({"mode": "fmp-warm", "ids": [tid], "nocache": True, "budget_s": 240}).encode())
                except Exception:  # noqa: BLE001
                    pass
            with ThreadPoolExecutor(max_workers=3) as ex:
                list(ex.map(warm, sorted(added)))
        ok, bad = {}, {}
        with ThreadPoolExecutor(max_workers=3) as ex:
            for tid, good, why in ex.map(lambda t: (t,) + tuple(P.chart_accepts(t)[:2]), sorted(added)):
                (ok if good else bad)[tid] = why
        for tid in sorted(bad):
            r.log("NOT charted %s: %s" % (tid, bad[tid]))
        r.kv(charted=len(ok), not_charted=len(bad))
        A.embed(r, "final", {"added": added, "charted": ok, "not_charted": bad, "found": found, "unresolved": unresolved})
        r.ok("OpenFIGI listing pass done")


if __name__ == "__main__":
    main()
