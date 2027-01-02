"""ops 10395 (watchlist task, read only): the 862 blank ECONOMICS rows searched by real name in Khalid's OWN series library.

Khalid Dec 20 18:38 UTC: "Are you sure the 858 data you are trying to get from Trading Economics isnt available from any
other source in my data.html".  For each row: TradingView's own name and current value (scanner), a Trading Economics value
where data/te-feed.json has one; JustHodl's symbol directory searched with several spellings of the name (full name, name
without YoY/MoM/QoQ, country + indicator words), every provider it holds (FRED, OECD, IMF, Eurostat, ECB, World Bank, BoE,
BoJ, StatCan, Census, BLS, EIA, the data library's provider series ...).  A candidate is read only when its title names the
same country and shares an indicator word.  Tiers, after the change the name asks for (and level vs YoY both tried):
  exact  latest (or one of the last 3) value equals TradingView's, units scaled by 10^3k
  near   within 3% (or 0.2 points for small figures) of TradingView's: same measure, likely a revision or vintage
Each row keeps its best candidate or the reason none fits.  Embeds pack "s95"; wiring is ops 10370 --picks after review."""
import importlib.util as iu
import json
import pathlib
import re
import sys
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"


def load(path, name):
    spec = iu.spec_from_file_location(name, ROOT / path)
    m = iu.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


M = load("aws/ops/STAGED/ops_10373_econ_free_match2.py", "m73")
A = load("aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py", "embedmod")
TWO = {"united", "south", "north", "new", "euro", "sri", "saudi", "hong", "costa", "el", "czech", "sierra", "dominican", "ivory",
       "papua", "burkina", "puerto", "cayman", "san", "bosnia", "trinidad", "antigua", "cape", "central", "equatorial", "solomon"}
STOP = set("yoy mom qoq the of and in to from rate index total change s a by".split())
SCALES = (1, 1e3, 1e6, 1e9, 1e-3, 1e-6)
CHANGE = re.compile(r"\b(yoy|mom|qoq)\b", re.I)


def country_of(desc):
    w = desc.split()
    if not w:
        return ""
    n = 2 if w[0].lower() in TWO and len(w) > 1 else 1
    if w[0].lower() == "united" and len(w) > 2 and w[1].lower() == "arab":
        n = 3
    if w[0].lower() == "bosnia":
        n = min(3, len(w))
    return " ".join(w[:n])


def words(s):
    return {x for x in re.split(r"[^a-z0-9]+", (s or "").lower()) if x and x not in STOP and len(x) > 1}


def near(a, b):
    if a is None or b is None:
        return False
    if abs(b) < 20:
        return abs(a - b) <= 0.2
    return abs(a - b) <= 0.03 * abs(b)


def fetch(sid):
    d = json.loads(M.get(PROXY + "/series?id=" + urllib.parse.quote(sid, safe=""), timeout=60))
    pts = []
    for row in d.get("ohlc") or []:
        try:
            pts.append((str(row[0])[:10], float(row[4])))
        except (IndexError, TypeError, ValueError):
            continue
    if not pts:
        for o in d.get("obs") or []:
            try:
                pts.append((str(o[0])[:10], float(o[1])))
            except (IndexError, TypeError, ValueError):
                continue
    return sorted(pts), (d.get("name") or d.get("title") or "")


def search(q, prov=None):
    p = {"q": q, "limit": 25}
    if prov:
        p["prov"] = prov
    try:
        d = json.loads(M.get(PROXY + "/symsearch?" + urllib.parse.urlencode(p), timeout=40))
    except Exception:  # noqa: BLE001
        return []
    out = []
    for row in d.get("rows") or []:
        sid = str(row.get("id") or "")
        pre = sid.split(":")[0]
        if pre and pre == pre.lower() and ":" in sid:
            out.append((sid, str(row.get("title") or row.get("name") or row.get("t") or "")))
    return out


def main():
    import boto3
    from ops_report import report
    rows = json.loads((ROOT / "aws/ops/STAGED/ops_10395_econ_rows.json").read_text())
    ids = sorted(rows)
    s3 = boto3.client("s3")
    t0 = time.time()
    with report("ops_10395_econ_library_search") as r:
        prices = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/te-feed.json")["Body"].read()).get("prices") or {}
        tv = {}
        for i in range(0, len(ids), 200):
            body = json.dumps({"symbols": {"tickers": ids[i:i + 200], "query": {"types": []}}, "columns": ["close", "description"]}).encode()
            for mk in ("economics2", "global"):
                try:
                    d = json.loads(M.get("https://scanner.tradingview.com/%s/scan" % mk, data=body, headers={
                        "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"}))
                    for row in d.get("data") or []:
                        tv.setdefault(row["s"], row["d"])
                except Exception:  # noqa: BLE001
                    pass
        r.kv(rows=len(ids), tv_values=sum(1 for i in ids if (tv.get(i) or [None])[0] is not None))

        def one(i):
            try:
                return one_(i)
            except Exception as ex:  # noqa: BLE001
                return i, {"reason": "error %s" % repr(ex)[:80]}

        def one_(i):
            code = i.split(":")[1]
            cc = code[:2]
            t = tv.get(i) or [None, None]
            tvv = t[0]
            desc = rows[i] or t[1] or ""
            te = prices.get(code) or {}
            tev = M.te_full(te)
            if not desc:
                return i, {"reason": "no name from TradingView", "tvv": tvv}
            if tvv is None:
                return i, {"reason": "TradingView gives no current value to check against", "desc": desc}
            ctry = country_of(desc)
            core = CHANGE.sub(" ", desc).strip()
            ind = words(core) - words(ctry)
            iso3 = M.ISO.get(cc, "")
            qs = [desc, core, "%s %s" % (ctry, " ".join(sorted(ind)))]
            if iso3:
                qs.append("%s %s" % (iso3, " ".join(sorted(ind))))
            cands, seen = [], set()
            for q in qs:
                for sid, title in search(q) + search(q, "lib"):
                    if sid in seen:
                        continue
                    seen.add(sid)
                    lab = (title + " " + sid).lower()
                    toks = set(re.split(r"[^a-z0-9]+", lab))
                    if not (ctry.lower() in lab or cc.lower() in toks or (iso3 and iso3.lower() in toks)):
                        continue
                    if not (ind & words(lab)):
                        continue
                    cands.append((sid, title))
            if not cands:
                return i, {"reason": "no series in the library names %s with this indicator" % ctry, "desc": desc, "tvv": tvv,
                           "searched": len(seen)}
            hows = list(dict.fromkeys(list(M.wants(desc)) + [None, "yoy"]))
            best, seen_vals = None, []
            for sid, title in cands[:14]:
                if time.time() - t0 > 3000:
                    break
                try:
                    pts, name = fetch(sid)
                except Exception:  # noqa: BLE001
                    continue
                if not pts:
                    continue
                seen_vals.append((sid, pts[-1][0], round(pts[-1][1], 4)))
                if pts[-1][0] < "2024-06":
                    continue
                for how in hows:
                    tp = M.transform(pts, how)
                    for sc in SCALES:
                        for k, (d, v) in enumerate(reversed(tp[-3:])):
                            vv = v * sc
                            tier = 2 if M.close(vv, tvv) else (1 if near(vv, tvv) else 0)
                            if not tier:
                                continue
                            te_ok = bool(tev is not None and M.close(vv, tev))
                            score = tier * 10 + (3 if k == 0 else 1) + (2 if te_ok else 0) + (1 if sc == 1 else 0) + (1 if how == M.wants(desc)[-1] else 0)
                            if best is None or score > best["score"]:
                                best = {"score": score, "tier": "exact" if tier == 2 else "near", "sid": sid, "title": (name or title)[:120],
                                        "how": how, "scale": sc, "date": d, "value": round(vv, 4), "te": te_ok}
            if best:
                return i, {"best": best, "desc": desc, "tvv": tvv, "cands": len(cands)}
            return i, {"reason": "series found (%d) but none equals TradingView's %s" % (len(cands), tvv), "desc": desc, "tvv": tvv,
                       "seen": seen_vals[:4]}

        res = {}
        with ThreadPoolExecutor(max_workers=12) as ex:
            for i, v in ex.map(one, ids):
                res[i] = v
        exact = [i for i, v in res.items() if (v.get("best") or {}).get("tier") == "exact"]
        nearl = [i for i, v in res.items() if (v.get("best") or {}).get("tier") == "near"]
        reasons = {}
        for v in res.values():
            if not v.get("best"):
                k = re.sub(r"\d+|names .*? with", "N", v.get("reason", "?"))[:60]
                reasons[k] = reasons.get(k, 0) + 1
        r.kv(checked=len(res), exact=len(exact), near=len(nearl), elapsed_s=int(time.time() - t0))
        r.log("reasons: %s" % json.dumps(reasons))
        for i in sorted(exact + nearl)[:120]:
            b = res[i]["best"]
            r.log("%-5s %-18s %s | tv %s | %s %s x%s %s=%s | %s" % (b["tier"], i, res[i]["desc"][:45], res[i]["tvv"], b["sid"][:60], b["how"], b["scale"], b["date"], b["value"], b["title"][:50]))
        A.embed(r, "s95", res)
        r.ok("%d exact, %d near of %d rows" % (len(exact), len(nearl), len(ids)))


if __name__ == "__main__":
    main()
