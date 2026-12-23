"""ops 10719 (watchlist task, read only): the parts of the 68 still-blank spreads, looked up by what each really is in sources
JustHodl already has. TradingView's current value for each part; JustHodl's official-publisher library (data/warm/natstats/*)
searched by country + measure + equal value; the bond war room's banked 2-year yields; CoinMarketCap's bitcoin and ether
market value (whole-market total x share); the Nasdaq-100 through the data proxy's Yahoo route. Nothing is written."""
import gzip
import importlib.util as iu
import json
import math
import pathlib
import re
import sys
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
spec = iu.spec_from_file_location("m73", ROOT / "aws/ops/STAGED/ops_10373_econ_free_match2.py")
M = iu.module_from_spec(spec)
spec.loader.exec_module(M)
LEGS = ["ECONOMICS:ARM3", "ECONOMICS:ATFER", "ECONOMICS:ATM2", "ECONOMICS:AUM3", "ECONOMICS:BDED", "ECONOMICS:BDFER", "ECONOMICS:BDM2",
        "ECONOMICS:CNCBBS", "ECONOMICS:CNED", "ECONOMICS:CNFER", "ECONOMICS:DZED", "ECONOMICS:DZFER", "ECONOMICS:EGED", "ECONOMICS:EGFER",
        "ECONOMICS:EGM2", "ECONOMICS:ESED", "ECONOMICS:ESFER", "ECONOMICS:ESM3", "ECONOMICS:FRED", "ECONOMICS:FRFER", "ECONOMICS:FRGDP",
        "ECONOMICS:FRM3", "ECONOMICS:GBED", "ECONOMICS:GBFER", "ECONOMICS:GBM2", "ECONOMICS:GBM3", "ECONOMICS:GRFER", "ECONOMICS:GRM2",
        "ECONOMICS:GRM3", "ECONOMICS:IDFER", "ECONOMICS:IDM2", "ECONOMICS:ITED", "ECONOMICS:ITFER", "ECONOMICS:ITGDP", "ECONOMICS:JPFER",
        "ECONOMICS:JPGDP", "ECONOMICS:JPM3", "ECONOMICS:KEGDP", "ECONOMICS:KEM3", "ECONOMICS:LKED", "ECONOMICS:LKFER", "ECONOMICS:LKM2",
        "ECONOMICS:PKM3", "ECONOMICS:TNED", "ECONOMICS:TNFER", "ECONOMICS:TRFER", "ECONOMICS:TRM2", "ECONOMICS:TRM3"]
OTHER = ["TVC:NDQ", "CRYPTOCAP:BTC", "CRYPTOCAP:ETH", "TVC:PE02Y", "TVC:IS02Y", "TVC:RO02Y", "TVC:CH02Y", "TVC:AU02Y", "TVC:HK02Y",
         "TVC:TW02Y", "TVC:DXY", "TVC:BTPBUND", "SPARKS:LITHIUM", "SPARKS:PHARMA", "NASDAQ:CRSPLCT", "BCS:SPCLX_UTILS"]
WORDS = {"FER": r"reserve", "M2": r"\bm2\b|broad money|money supply|monetary aggregate", "M3": r"\bm3\b|broad money|money supply|monetary aggregate",
         "ED": r"external debt|foreign debt", "GDP": r"\bgdp\b|gross domestic product", "CBBS": r"central bank|monetary authorit|total assets"}


def http(url, data=None, headers=None, timeout=60):
    h = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36"}
    h.update(headers or {})
    try:
        with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=h), timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, b""
    except Exception as e:  # noqa: BLE001
        return None, repr(e).encode()[:200]


def tv_values(ids):
    out = {}
    body = json.dumps({"symbols": {"tickers": ids, "query": {"types": []}}, "columns": ["close", "description"]}).encode()
    for mk in ("economics2", "global", "cfd", "crypto", "america"):
        st, raw = http("https://scanner.tradingview.com/%s/scan" % mk, data=body, headers={
            "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"})
        if st == 200:
            for row in json.loads(raw).get("data") or []:
                out.setdefault(row["s"], row["d"])
    return out


def series_list(doc):
    """yield (id, name, [(date, value)]) from a national-stats bank, whatever its exact shape."""
    items = doc.get("series") if isinstance(doc, dict) and "series" in doc else doc
    if isinstance(items, dict):
        items = [dict(v, id=k) if isinstance(v, dict) else {"id": k, "obs": v} for k, v in items.items()]
    for s in items or []:
        if not isinstance(s, dict):
            continue
        obs = s.get("obs") or s.get("data") or s.get("points") or []
        pts = []
        if isinstance(obs, dict):
            obs = sorted(obs.items())
        for o in obs:
            try:
                d, v = (o[0], o[1]) if isinstance(o, (list, tuple)) else (o.get("date") or o.get("d"), o.get("value") if "value" in o else o.get("v"))
                if v is not None:
                    pts.append((str(d)[:10], float(v)))
            except Exception:  # noqa: BLE001
                continue
        if pts:
            yield str(s.get("id") or ""), str(s.get("name") or s.get("title") or ""), pts


def close(a, t):
    return t != 0 and abs(a - t) <= max(abs(t) * 0.003, 0)


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_10719_spread_parts_match") as r:
        tv = tv_values(LEGS + OTHER)
        r.kv(parts=len(LEGS) + len(OTHER), tv_values=len(tv))
        # official-publisher library
        keys = []
        for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix="data/warm/natstats/"):
            keys += [o["Key"] for o in pg.get("Contents", []) if o["Key"].endswith("series.json.gz")]
        r.log("natstats banks: %d" % len(keys))
        lib = []
        shown = False
        for k in keys:
            try:
                doc = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key=k)["Body"].read()))
            except Exception as ex:  # noqa: BLE001
                r.log("bank %s unreadable %r" % (k, ex))
                continue
            if not shown:
                r.log("bank shape %s: %s" % (k, json.dumps(doc)[:300]))
                shown = True
            slug = k.split("/")[3]
            for sid, name, pts in series_list(doc):
                lib.append((slug, sid, name, pts))
        r.log("library series read: %d" % len(lib))
        found = {}
        for leg in LEGS:
            code = leg.split(":")[1]
            cc, meas = code[:2], code[2:]
            iso3 = M.ISO.get(cc, "")
            t = (tv.get(leg) or [None])[0]
            word = re.compile(WORDS.get(meas, r"$^"), re.I)
            cands = []
            if t is None:
                found[leg] = {"tv": None}
                continue
            for slug, sid, name, pts in lib:
                lab = sid + " " + name
                if iso3 and iso3 not in sid.upper() and iso3 not in lab.upper():
                    continue
                if not word.search(lab):
                    continue
                last = pts[-1]
                for sc in (1, 1e3, 1e6, 1e9, 1e-3):
                    if close(last[1] * sc, t):
                        cands.append({"target": "lib:%s/%s" % (slug, sid), "name": name[:120], "scale": sc, "last": last, "n": len(pts)})
            found[leg] = {"tv": t, "desc": (tv.get(leg) or [None, None])[1], "cands": cands[:6]}
            r.log("%s tv=%s %s -> %s" % (leg, t, (tv.get(leg) or [None, None])[1], json.dumps(cands[:3])[:420]))
        # yields banked by the bond war room
        for leg in [x for x in OTHER if re.match(r"TVC:[A-Z]{2}02Y", x)]:
            bank = "official-yields:%s-2y-tv" % leg[4:6].lower()
            st, raw = http(PROXY + "/series?id=" + urllib.parse.quote(bank, safe=""))
            try:
                d = json.loads(raw)
                obs = d.get("obs") or []
                found[leg] = {"tv": (tv.get(leg) or [None])[0], "bank": bank, "n": len(obs), "last": obs[-1] if obs else None, "err": str(d.get("error") or "")[:100]}
            except Exception:  # noqa: BLE001
                found[leg] = {"tv": (tv.get(leg) or [None])[0], "bank": bank, "st": st}
            r.log("%s %s" % (leg, json.dumps(found[leg])[:300]))
        # bitcoin and ether market value from CoinMarketCap's whole-market figures
        try:
            ks = []
            for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix="data/warm/provider-bank/cmc/global-metrics/daily/"):
                ks += [o["Key"] for o in pg.get("Contents", [])]
            d = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key=sorted(ks)[-1])["Body"].read())).get("data") or {}
            q = d.get("quote", {}).get("USD", {})
            tot = q.get("total_market_cap")
            for leg, dom in (("CRYPTOCAP:BTC", d.get("btc_dominance")), ("CRYPTOCAP:ETH", d.get("eth_dominance"))):
                v = tot * dom / 100.0 if tot and dom else None
                t = (tv.get(leg) or [None])[0]
                found[leg] = {"tv": t, "cmc": v, "day": d.get("last_updated"), "diff_pct": round(100 * (v - t) / t, 3) if v and t else None}
                r.log("%s %s" % (leg, json.dumps(found[leg])))
        except Exception as ex:  # noqa: BLE001
            r.log("cmc %r" % ex)
        # Nasdaq-100 through the proxy's Yahoo route
        for leg, y in (("TVC:NDQ", "^NDX"), ("TVC:DXY", "DX-Y.NYB")):
            st, raw = http(PROXY + "/yf-ohlc?symbol=" + urllib.parse.quote(y) + "&range=5d")
            try:
                d = json.loads(raw)
                cl = None
                res = ((d.get("chart") or {}).get("result") or [None])[0] if isinstance(d, dict) and "chart" in d else None
                if res:
                    cl = [c for c in res["indicators"]["quote"][0]["close"] if c is not None][-1]
                elif isinstance(d, dict) and d.get("bars"):
                    cl = d["bars"][-1].get("close")
                elif isinstance(d, list) and d:
                    cl = d[-1].get("close") if isinstance(d[-1], dict) else d[-1][4]
                t = (tv.get(leg) or [None])[0]
                found[leg] = {"tv": t, "yahoo": y, "close": cl, "diff_pct": round(100 * (cl - t) / t, 3) if cl and t else None}
            except Exception as ex:  # noqa: BLE001
                found[leg] = {"st": st, "err": repr(ex)[:100], "raw": raw[:160].decode("utf-8", "replace")}
            r.log("%s %s" % (leg, json.dumps(found[leg])[:300]))
        for leg in ("SPARKS:LITHIUM", "SPARKS:PHARMA", "NASDAQ:CRSPLCT", "BCS:SPCLX_UTILS"):
            found[leg] = {"tv": tv.get(leg)}
            r.log("%s tv=%s" % (leg, tv.get(leg)))
        r.kv(econ_with_candidates=sum(1 for l in LEGS if (found.get(l) or {}).get("cands")))
        r.log("PACK " + json.dumps(found, separators=(",", ":")))
        r.ok("read only")


if __name__ == "__main__":
    main()
