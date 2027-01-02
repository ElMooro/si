"""ops 10703 (watchlist task, read only): second FRED pass with each family's official wording (monetary base, unemployment
level, production of total industry, capacity utilization ...), because FRED's search needs every word to appear.
First pass text: the 684 still-blank ECONOMICS rows searched on FRED by their real name.

Khalid Dec 20 20:54 UTC: "And are you sure fred, ecb and other government agencies dont reliese them for free?"  The
earlier library search kept only series whose title names the row's country, which drops US series (titled without
"United States") and kept copies.  This pass asks FRED's own search (fred/series/search, title words, most popular
first) for each row: the indicator words alone for US rows, the indicator words plus the country's name elsewhere.  A
candidate is read when its title shares an indicator word, names the country (non-US rows) and runs past 2025-06.
Its last values are checked against TradingView's current figure as the level and as the change the row's name asks
for (YoY / MoM), with unit factors 10^3k for big figures (ops 10373's judge):
  exact  latest value equals TradingView's;  lag  an earlier one of the last three equals it (FRED is a release behind
or ahead).  Every row keeps what FRED offered (best titles and their last dates) for the per-row reason.
The FRED key is read from Parameter Store and never printed.  Embeds pack "f700"."""
import importlib.util as iu
import json
import pathlib
import re
import sys
import time
import urllib.parse

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def load(path, name):
    spec = iu.spec_from_file_location(name, ROOT / path)
    m = iu.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


M = load("aws/ops/STAGED/ops_10373_econ_free_match2.py", "m73")
A = load("aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py", "embedmod")
STOP = set("the of and in to from rate index total change s a by n yoy mom qoq".split())
TWO = {"united", "south", "north", "new", "euro", "sri", "saudi", "hong", "costa", "el", "czech", "sierra", "dominican", "ivory",
       "papua", "burkina", "puerto", "cayman", "san", "bosnia", "trinidad", "antigua", "cape", "central", "equatorial", "solomon", "faroe"}
SYN = {"m0": "monetary base", "cpi": "consumer price", "ppi": "producer price", "gdp": "gross domestic product",
       "unemployed": "unemployed persons", "bankruptcies": "bankruptcies insolvencies", "permits": "building permits"}


FAMILY = [(r"\bM0\b|Money Supply M0", ["monetary base", "currency in circulation", "reserve money"]),
          (r"Unemployed Persons", ["unemployment level", "unemployed persons", "registered unemployed"]),
          (r"Industrial Production", ["production of total industry", "industrial production"]),
          (r"Manufacturing Production", ["production manufacturing", "manufacturing production"]),
          (r"Capacity Utilization", ["capacity utilization", "capacity utilisation"]),
          (r"Business Confidence", ["business confidence", "business tendency surveys confidence"]),
          (r"Consumer Confidence", ["consumer confidence", "consumer opinion surveys"]),
          (r"Retail Sales", ["retail trade", "retail sales"]),
          (r"Core Inflation", ["consumer price excluding food energy", "core inflation"]),
          (r"Deposit Interest Rate", ["deposit rate"]),
          (r"Interest Rate$", ["policy rate", "central bank rate", "discount rate"]),
          (r"Interbank Rate", ["interbank rate", "3-month interbank"]),
          (r"Central Bank Balance Sheet", ["central bank total assets", "central bank assets"]),
          (r"Loan Growth|Loans To Private Sector", ["credit to private non-financial sector", "loans private sector"]),
          (r"Leading Economic Index", ["composite leading indicator", "leading indicator"]),
          (r"Money Supply M1", ["M1"]), (r"Money Supply M2", ["M2"]), (r"Money Supply M3", ["M3"]),
          (r"Balance Of Trade", ["trade balance", "net exports goods"]),
          (r"Government Debt To GDP", ["government debt to gdp", "general government gross debt"]),
          (r"Housing Starts", ["housing starts", "dwellings started"]),
          (r"Building Permits", ["building permits", "permits issued"]),
          (r"Car Registrations|Vehicle Sales", ["car registrations", "vehicle sales"]),
          (r"House Price", ["residential property prices", "house price"]),
          (r"Inflation Rate", ["consumer price inflation", "consumer price index"]),
          (r"Gold Reserves", ["gold reserves"]),
          (r"Export Prices", ["export prices", "export price index"]),
          (r"Import Prices", ["import prices", "import price index"]),
          (r"Wage Growth", ["wages", "earnings"]),
          (r"Job Vacancies", ["job vacancies"])]


def country_of(desc):
    w = desc.split()
    n = 2 if w and w[0].lower() in TWO and len(w) > 1 else 1
    if w[:2] == ["United", "Arab"]:
        n = 3
    if w and w[0] == "Bosnia":
        n = 3
    return " ".join(w[:n])


def words(s):
    return [x for x in re.split(r"[^a-z0-9]+", (s or "").lower()) if x and len(x) > 1 and x not in STOP]


def main():
    import boto3
    from ops_report import report
    rows = json.loads((ROOT / "aws/ops/STAGED/ops_10703_rows.json").read_text())
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"]
    state = {"last": 0.0, "calls": 0, "errors": 0}

    def fred(path, **q):
        q.update(api_key=key, file_type="json")
        wait = 0.52 - (time.time() - state["last"])
        if wait > 0:
            time.sleep(wait)
        state["last"] = time.time()
        state["calls"] += 1
        try:
            return json.loads(M.get("https://api.stlouisfed.org/fred/%s?%s" % (path, urllib.parse.urlencode(q)), timeout=40))
        except Exception as ex:  # noqa: BLE001
            state["errors"] += 1
            if "429" in repr(ex):
                time.sleep(20)
            return {"error": repr(ex).replace(key, "***")[:80]}

    t0 = time.time()
    with report("ops_10703_econ_fred_family_search") as r:
        res = {}
        for i, row in sorted(rows.items()):
            if time.time() - t0 > 3000:
                res[i] = {"reason": "not reached (time)"}
                continue
            desc, tvv = row.get("desc") or "", row.get("tvv")
            if not desc or tvv is None:
                res[i] = {"reason": "TradingView gives no name or figure to check against"}
                continue
            cc = i.split(":")[1][:2]
            ctry = country_of(desc)
            ind = desc[len(ctry):].strip()
            iw = words(ind)
            for k, v in SYN.items():
                if k in iw:
                    iw += v.split()
            text = ind if cc == "US" else "%s %s" % (ind, ctry)
            text = re.sub(r"\b(YoY|MoM|QoQ)\b", "", text).strip()
            texts = []
            for rx, terms in FAMILY:
                if re.search(rx, desc, re.I):
                    texts = [(t if cc == "US" else "%s %s" % (t, ctry)) for t in terms[:2]]
                    for t in terms[:2]:
                        iw += words(t)
                    break
            if not texts:
                res[i] = {"reason": "no official wording to add beyond the first pass", "desc": desc, "tvv": tvv}
                continue
            sers, seen_ids = [], set()
            for tx in texts:
                d = fred("series/search", search_text=tx, limit=25, order_by="popularity", sort_order="desc")
                for s_ in d.get("seriess") or []:
                    if s_["id"] not in seen_ids:
                        seen_ids.add(s_["id"])
                        sers.append(s_)
            cands = []
            for s in sers:
                title = s.get("title") or ""
                tl = title.lower()
                tw = set(words(title))
                hit = len(set(iw) & tw)
                if hit == 0:
                    continue
                if cc != "US" and ctry.lower() not in tl and M.ISO.get(cc, "~").lower() not in tl:
                    continue
                if cc == "US" and re.search(r"\bfor (?!the united states|united states|u\.s\.)[A-Z]", title):
                    continue
                cands.append((hit, s))
            cands.sort(key=lambda z: -z[0])
            offered = [[s["id"], s.get("title", "")[:80], s.get("observation_end")] for _, s in cands[:4]]
            live = [(h, s) for h, s in cands if str(s.get("observation_end") or "") >= "2025-06"][:5]
            best = None
            how_list = [h for h in M.wants(desc)]
            for h, s in live:
                o = fred("series/observations", series_id=s["id"], observation_start="2022-01-01")
                pts = [(x["date"], float(x["value"])) for x in o.get("observations") or [] if x.get("value") not in (None, ".", "")]
                for how in how_list + ([] if "yoy" in how_list else []):
                    tp = M.transform(pts, how)
                    j = M.judge(tp, tvv, {}, None)
                    if j:
                        tier = "exact" if j[0] >= 3 else "lag"
                        cand = {"tier": tier, "sid": "fred:" + s["id"], "title": s.get("title", "")[:110], "how": how, "scale": j[1],
                                "last": j[2], "value": round(j[3], 4), "units": s.get("units_short"), "hit": h, "freq": s.get("frequency_short")}
                        rank = (j[0], h)
                        if best is None or rank > best["rank"]:
                            best = dict(cand, rank=rank)
            out = {"desc": desc, "tvv": tvv, "offered": offered, "live": len(live)}
            if best:
                best.pop("rank")
                out["best"] = best
            elif not sers:
                out["reason"] = "FRED search finds nothing by that name"
            elif not cands:
                out["reason"] = "FRED has no series by that name for this country"
            elif not live:
                out["reason"] = "FRED's series by that name stopped before mid 2025 (%s)" % ", ".join("%s to %s" % (o[0], str(o[2])[:7]) for o in offered[:2])
            else:
                out["reason"] = "FRED's current series by that name do not equal TradingView's %s (%s)" % (tvv, ", ".join(o[0] for o in offered[:3]))
            res[i] = out
        tiers = {}
        for v in res.values():
            t = (v.get("best") or {}).get("tier") or re.sub(r"\(.*", "", v.get("reason", "?"))[:50]
            tiers[t] = tiers.get(t, 0) + 1
        r.kv(rows=len(rows), calls=state["calls"], errors=state["errors"], elapsed_s=int(time.time() - t0))
        r.log("tiers: %s" % json.dumps(tiers))
        for i, v in sorted(res.items()):
            b = v.get("best")
            if b:
                r.log("%-5s %-20s %-46s tv %s | %s %s x%s %s=%s | %s" % (b["tier"], i, v["desc"][:46], v["tvv"], b["sid"], b["how"], b["scale"],
                                                                         b["last"], b["value"], b["title"][:60]))
        A.embed(r, "f703", res)
        r.ok("%s" % json.dumps(tiers))


if __name__ == "__main__":
    main()
