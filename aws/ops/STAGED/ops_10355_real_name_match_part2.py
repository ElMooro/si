"""ops 10355 - part 2 of ops 10354 (same code). ops 10354 - READ-ONLY.  Khalid 2026-12-20 12:45 UTC: "even the paid only a lot of them we can find on free sources
such as yajoo ... you arent reading the ticker right as ok what that ticker is supposed to be in real life not as what
tradingview named it".  For each blank watchlist index / rate / currency id (part SLICE of 3): its real name from the
system's TradingView search (/tv-search on the data proxy), Yahoo's search under that name, the candidate's last month of
daily closes, and a check: when TradingView's scanner prices the id the closes must agree within 1.5%; otherwise the
Yahoo name must equal the real name word for word (total return / net / currency words included).  Embeds the matches
for the wiring op; writes nothing."""
import json
import pathlib
import re
import sys
import time
import urllib.parse

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
SLICE = (1, 3)
SKIP_NS = set("ECONOMICS ISM INTOTHEBLOCK GLASSNODE INDEX USI BITFINEX BITMEX CRYPTOCAP FTX CMCMARKETS ACTIVTRADES PEPPERSTONE "
              "OANDA CAPITALCOM SWISSQUOTE WHSELFINVEST SPARKS TRADEGATE SWB FWB BER GETTEX MUN DUS XETR HAM LSIN LUXSE "
              "AQUISUK AQUIS AQUISEU EUROTLX".split())
SCAN = ("global", "cfd", "futures", "forex", "bonds", "economics2")
STOP = set("the index ind indx idx inc co corp".split())
ABBR = {"tr": "total return", "ntr": "net total return", "nr": "net return", "gr": "gross return", "pr": "price return",
        "tri": "total return", "grs": "gross", "net": "net", "eur": "eur", "usd": "usd", "hkd": "hkd", "cny": "cny",
        "intl": "international", "us": "us", "u.s.": "us", "&": "and", "s&p": "s&p"}


def norm(s):
    s = str(s or "").lower().replace("®", "").replace("™", "")
    s = re.sub(r"[()\-,/.:]", " ", s)
    out = []
    for w in s.split():
        w = ABBR.get(w, w)
        out += [x for x in w.split() if x not in STOP]
    return " ".join(out)


def main():
    import importlib.util as iu
    from ops_report import report
    s = iu.spec_from_file_location("p", ROOT / "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    P = iu.module_from_spec(s)
    s.loader.exec_module(P)
    a = iu.spec_from_file_location("e", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    A = iu.module_from_spec(a)
    a.loader.exec_module(A)
    cen = {}
    for f in ("ops_10348_full_recount_half_1.md", "ops_10349_full_recount_half_2.md"):
        cen.update(P.unpack(ROOT / "aws/ops/reports/latest" / f, "census"))
    ids = sorted(i for i, v in cen.items() if v[0] not in ("quote", "bars") and ":" in i and not any(c in i for c in "/*+()")
                 and not i.startswith("1-") and i.split(":")[0] not in SKIP_NS and not re.search(r"\d!$|20\d\d$", i)
                 and not re.fullmatch(r"TVC:[A-Z]{2}\d{2}(MY|Y)", i))
    ids = ids[SLICE[0]::SLICE[1]]
    with report("ops_10354_real_name_match_part%d" % (SLICE[0] + 1)) as r:
        r.kv(part="%d of %d" % (SLICE[0] + 1, SLICE[1]), ids=len(ids))
        scan = {}
        for m in SCAN:
            for k in range(0, len(ids), 200):
                body = json.dumps({"symbols": {"tickers": ids[k:k + 200], "query": {"types": []}}, "columns": ["close"]}).encode()
                try:
                    d = json.loads(P.http("https://scanner.tradingview.com/%s/scan" % m, data=body, headers={"Content-Type": "application/json"}, timeout=30))
                    for x in d.get("data") or []:
                        if x.get("d") and x["d"][0] is not None:
                            scan.setdefault(x["s"], x["d"][0])
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(0.8)
        r.kv(scanner_priced=len(scan))
        out, t0 = {}, time.time()
        for n, tid in enumerate(ids):
            if time.time() - t0 > 40 * 60:
                r.warn("time cap at %d of %d" % (n, len(ids)))
                break
            ns, code = tid.split(":", 1)
            rec = {"name": None, "type": None, "cands": [], "pick": None, "why": None}
            out[tid] = rec
            try:
                d = json.loads(P.http(P.PROXY + "/tv-search?" + urllib.parse.urlencode({"text": code, "exchange": ns}), timeout=25))
                hit = next((x for x in d.get("symbols") or [] if x.get("symbol", "").upper() == code.upper()), None)
            except Exception:  # noqa: BLE001
                hit = None
            if not hit or not hit.get("description"):
                rec["why"] = "no real name"
                continue
            rec["name"], rec["type"] = hit["description"], hit.get("type")
            try:
                y = json.loads(P.http("https://query2.finance.yahoo.com/v1/finance/search?" + urllib.parse.urlencode(
                    {"q": hit["description"][:80], "quotesCount": 8, "newsCount": 0}), timeout=20))
                cands = [(q.get("symbol"), q.get("shortname") or q.get("longname"), q.get("longname"), q.get("quoteType"))
                         for q in y.get("quotes") or [] if q.get("symbol")]
            except Exception:  # noqa: BLE001
                cands = []
            rec["cands"] = [c[:2] + (c[3],) for c in cands[:5]]
            target = norm(hit["description"])
            tv = scan.get(tid)
            for sym, sn, ln, qt in cands:
                if qt not in ("INDEX", "CURRENCY", "MUTUALFUND", "ETF", None) and hit.get("type") in ("index", "forex"):
                    continue
                exact = norm(ln) == target or norm(sn) == target
                if tv is None and not exact:
                    continue
                try:
                    cl = P.yahoo_closes(sym)
                except Exception:  # noqa: BLE001
                    cl = []
                if len(cl) < 12:
                    continue
                gap = abs(cl[-1] / tv - 1) if tv else None
                if gap is not None and gap > 0.015:
                    continue
                rec["pick"] = {"symbol": sym, "yname": ln or sn, "yahoo_last": cl[-1], "tv": tv,
                               "gap": round(gap, 4) if gap is not None else None, "by": "close" if gap is not None else "name"}
                break
            if not rec["pick"]:
                rec["why"] = "no Yahoo series that matches" + ("" if tv else " by name (no TradingView close to compare)")
            time.sleep(0.3)
        m = {t: v["pick"] for t, v in out.items() if v["pick"]}
        r.kv(tried=len(out), matched=len(m), by_close=sum(1 for v in m.values() if v["by"] == "close"),
             by_name=sum(1 for v in m.values() if v["by"] == "name"), real_names=sum(1 for v in out.values() if v["name"]))
        for t, v in sorted(m.items())[:60]:
            r.log("match %-30s -> %-22s %s (%s)" % (t, v["symbol"], (v["yname"] or "")[:50], v["by"]))
        A.embed(r, "rn", out)
        r.ok("%d of %d matched to a free Yahoo series" % (len(m), len(out)))


if __name__ == "__main__":
    main()
