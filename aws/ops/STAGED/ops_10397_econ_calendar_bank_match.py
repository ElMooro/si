"""ops 10397 (watchlist task, read only): the 862 blank ECONOMICS rows matched against Khalid's OWN banked FMP economic calendar.

Khalid Dec 20 18:38 UTC: "Are you sure the 858 data you are trying to get from Trading Economics isnt available from any
other source in my data.html".  ops 10395 searched the symbol directory and found few true matches.  This pass reads the
private bank of justhodl-surprise-index (surprise-bank/<YYYY-MM>.json.gz: every release FMP's economic calendar lists
since 2014-01, every country, actual / estimate / previous / unit), groups the releases into one series per country +
event (the "(Oct)" style month tag dropped), and for each row picks the event whose name fits the row's indicator best:
  exact  one of the event's last 3 actual figures equals TradingView's value (units scaled by 10^3k)
  near   within 3% (or 0.2 points for small figures): same measure, a revision or a rounding
  name   TradingView gives no value (licensed PMIs): name fit only, Trading Economics feed value used where data/te-feed.json has one
Embeds pack "s97" with each row's best event and the top names seen; wiring comes after review."""
import gzip
import json
import pathlib
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"
import importlib.util as iu  # noqa: E402


def load(path, name):
    spec = iu.spec_from_file_location(name, ROOT / path)
    m = iu.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


A = load("aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py", "embedmod")
M = load("aws/ops/STAGED/ops_10373_econ_free_match2.py", "m73")
SCALES = (1, 1e3, 1e6, 1e9, 1e12, 1e-3, 1e-6)
CHG = ("yoy", "mom", "qoq")
STOP = set("the of and in to from rate s a by n sa nsa final prel flash adv change total index".split())
BRAND = set("global hcob caixin jibun au bank judo rbc nbs official markit hsbc riyad nbd absa stanbic ibc cips sbp ivey jp morgan nikkei".split())
CC_ALIAS = {"GB": ("GB", "UK"), "EU": ("EU", "EA", "EMU", "EZ"), "WW": ("WW", "WORLD")}
CODE_NAMES = {"MPMI": "manufacturing pmi", "SPMI": "services pmi", "COMPPMI": "composite pmi", "NMPMI": "non manufacturing pmi",
              "NBSGPMI": "nbs general pmi", "CPMI": "construction pmi", "UP": "unemployed persons"}
SYN = {"unemployed": ["unemployment"], "persons": [], "bot": ["balance", "trade"], "cpi": ["inflation", "consumer", "price"],
       "inflation": ["cpi"], "gdp": ["gross", "domestic", "product"], "pmi": ["pmi"], "m0": ["monetary", "base"],
       "ppi": ["producer", "price"], "confidence": ["sentiment"], "sentiment": ["confidence"], "sales": ["sales"]}


def words(s):
    w = [x for x in re.split(r"[^a-z0-9]+", (s or "").lower()) if x and len(x) > 1 and x not in STOP]
    return w


def ind_words(desc, cc_names):
    w = words(desc)
    for n in cc_names:
        for x in words(n):
            if x in w:
                w.remove(x)
    return w


def chg_of(ws):
    return {c for c in CHG if c in ws}


def sim(a, b):
    """Token F1 between the row's indicator words and an event's words, change tags must agree."""
    ca, cb = chg_of(a), chg_of(b)
    if ca != cb:
        return 0.0
    sa, sb = set(a) - set(CHG), set(b) - set(CHG)
    ea = set(sa)
    for x in sa:
        ea.update(SYN.get(x, []))
    hit = len(ea & sb)
    if not sa or not sb or hit == 0:
        return 0.0
    p = hit / len(sb)
    r = min(1.0, len([x for x in sa if x in sb or any(y in sb for y in SYN.get(x, []))]) / len(sa))
    return 2 * p * r / (p + r)


def num(v):
    try:
        return None if v is None or v == "" else float(v)
    except (TypeError, ValueError):
        return None


def main():
    import boto3
    from ops_report import report
    rows = json.loads((ROOT / "aws/ops/STAGED/ops_10397_econ_rows.json").read_text())
    s3 = boto3.client("s3")
    t0 = time.time()
    with report("ops_10397_econ_calendar_bank_match") as r:
        keys, tok = [], None
        while True:
            kw = {"Bucket": BUCKET, "Prefix": "surprise-bank/"}
            if tok:
                kw["ContinuationToken"] = tok
            resp = s3.list_objects_v2(**kw)
            keys += [o["Key"] for o in resp.get("Contents") or [] if o["Key"].endswith(".json.gz")]
            if not resp.get("IsTruncated"):
                break
            tok = resp["NextContinuationToken"]

        def get(k):
            raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        with ThreadPoolExecutor(max_workers=16) as ex:
            parts = list(ex.map(get, sorted(keys)))
        allrows = [x for p in parts for x in (p or [])]
        r.kv(months=len(keys), first=sorted(keys)[0][-15:-8] if keys else None, last=sorted(keys)[-1][-15:-8] if keys else None,
             releases=len(allrows))
        series = {}
        units = {}
        for x in allrows:
            cc = str(x.get("country") or "").upper()
            ev = re.sub(r"\s*\((?:[A-Z][a-z]{2}|Q[1-4]|[A-Z][a-z]{2}/[A-Z][a-z]{2}|\d{4})\)\s*$", "", str(x.get("event") or "")).strip()
            ev = re.sub(r"\s*\((?:[A-Z][a-z]{2}|Q[1-4])\)\s*", " ", ev).strip()
            a = num(x.get("actual"))
            if not cc or not ev or a is None:
                continue
            d = str(x.get("date") or "")[:10]
            series.setdefault((cc, ev), {})[d] = a
            units[(cc, ev)] = x.get("unit")
        countries = sorted({k[0] for k in series})
        r.kv(series=len(series), countries=len(countries))
        r.log("countries: %s" % " ".join(countries))
        by_cc = {}
        for k in series:
            by_cc.setdefault(k[0], []).append(k)
        prices = {}
        try:
            prices = json.loads(s3.get_object(Bucket=BUCKET, Key="data/te-feed.json")["Body"].read()).get("prices") or {}
        except Exception:  # noqa: BLE001
            pass

        res = {}
        for i, row in sorted(rows.items()):
            code = i.split(":", 1)[1]
            cc = code[:2]
            desc = row.get("desc") or ""
            tvv = row.get("tvv")
            if not desc:
                tail = code[2:]
                desc = CODE_NAMES.get(tail, tail.replace("ISM:", "ism ").replace("_", " ").lower())
                cnames = []
            else:
                cnames = [desc.split()[0], " ".join(desc.split()[:2]), " ".join(desc.split()[:3])]
            iw = ind_words(desc, cnames[:1]) if desc else []
            # strip the whole country name: drop leading words that appear in no event of that country? keep simple:
            iw = [x for x in iw if x not in {"united", "states", "kingdom", "arab", "emirates", "euro", "area", "south", "north",
                                              "new", "zealand", "hong", "kong", "saudi", "arabia", "korea", "africa"}]
            te = prices.get(code) or {}
            tev = M.te_full(te)
            cands = []
            for c2 in CC_ALIAS.get(cc, (cc,)):
                for k in by_cc.get(c2, []):
                    s = sim(iw, [x for x in words(k[1]) if x not in BRAND])
                    if s >= 0.5:
                        cands.append((s, k))
            cands.sort(key=lambda z: -z[0])
            best = None
            for s, k in cands[:25]:
                pts = sorted(series[k].items())
                if len(pts) < 6 or pts[-1][0] < "2025-06":
                    continue
                tail3 = [v for _, v in pts[-3:]]
                tier, sc_hit = None, None
                ref = tvv if tvv is not None else tev
                if ref is not None:
                    for sc in SCALES:
                        for v in tail3:
                            vv = v * sc
                            if M.close(vv, ref):
                                tier, sc_hit = "exact", sc
                                break
                            if tier is None and ((abs(ref) < 50 and abs(vv - ref) <= 0.2) or (ref and abs(vv - ref) / abs(ref) <= 0.03)):
                                tier, sc_hit = "near", sc
                        if tier == "exact":
                            break
                    if tier and tvv is None:
                        tier = "te_" + tier
                elif s >= 0.8:
                    tier, sc_hit = "name", 1
                if not tier:
                    continue
                rank = ({"exact": 4, "te_exact": 3, "near": 2, "te_near": 2, "name": 1}[tier], s, len(pts))
                if best is None or rank > best["rank"]:
                    best = {"rank": rank, "tier": tier, "cc": k[0], "event": k[1], "sim": round(s, 2), "scale": sc_hit,
                            "n": len(pts), "first": pts[0][0], "last": pts[-1][0], "last_v": pts[-1][1], "unit": units.get(k)}
            out = {"desc": desc, "tvv": tvv, "tev": tev, "top": [[round(s, 2), k[1], len(series[k]), max(series[k])] for s, k in cands[:4]]}
            if best:
                best.pop("rank")
                out["best"] = best
            res[i] = out
        tiers = {}
        for v in res.values():
            t = (v.get("best") or {}).get("tier", "none" if v["top"] else "no event by that name")
            tiers[t] = tiers.get(t, 0) + 1
        r.kv(rows=len(res), elapsed_s=int(time.time() - t0), **{("t_" + k): n for k, n in tiers.items()})
        for i, v in sorted(res.items()):
            b = v.get("best")
            if b:
                r.log("%-8s %-20s %-48s tv %s te %s | %s:%s n%d %s..%s last %s x%s sim %s" % (
                    b["tier"], i, v["desc"][:48], v["tvv"], v["tev"], b["cc"], b["event"][:50], b["n"], b["first"], b["last"],
                    b["last_v"], b["scale"], b["sim"]))
        A.embed(r, "s97", res)
        r.ok("%s of %d rows" % (json.dumps(tiers), len(res)))


if __name__ == "__main__":
    main()
