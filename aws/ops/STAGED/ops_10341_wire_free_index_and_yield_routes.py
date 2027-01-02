"""ops 10341 - wire more blank watchlist rows to free series the system already reaches.

Khalid 2026-12-18 14:51 UTC: "Make sure to map all the free ones.  Thats why i told you yesterday we had a erong mapping
for the missing ones more than anything".

Two groups:

1. Government yields (TVC:<cc><nn>Y, TVC:<cc><nn>MY) that no official free source matches (ops 10336), plus every such
   yield that appears as a leg inside a blank spread or ratio row (TVC:CN02Y-TVC:US02Y ...).  The bond war room banks the
   TradingView scanner's daily close for these as official-yields:<cc>-<n>y-tv / <cc>-<n>m-tv (1.5.0 adds 1-year and
   1/3/6-month bills).  Each gets a route alias to that bank.  The alias lane only serves 8 rows or more, so a route whose
   bank is still young serves nothing yet and the id falls through to its other lanes as before; it fills by itself as
   the bank grows one point a day.  Ids that already chart are never touched: banked bars come before any free lane.

2. Index rows whose TradingView code names an index Yahoo or FMP carries under its own code (S&P 500 sectors, S&P 500
   total return, S&P GSCI, Dow Jones utilities / completion, CRSP and KBW indexes, Euronext 100, VIX9D for the renamed
   VXST, SKEW).  The map is by definition of the index; when the TradingView scanner still prices the row, its close must
   agree within 1.5%, and rows marked check-only are wired only on that agreement.  A row that does not chart with at
   least 8 daily bars after the warm is taken back out of the map.

Backs up the alias map first (data/backups/alias-map-before-10341-<stamp>.json).  Reads S3 and the data proxy; writes
only the alias map.
"""
import importlib.util
import json
import pathlib
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
WR = ROOT / "aws" / "lambdas" / "justhodl-bond-warroom" / "source" / "lambda_function.py"
BLANK = ROOT / "aws" / "ops" / "STAGED" / "ops_10317_blank_watchlist_ids.json"
OY = "data/warm/official-yields/"


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def series(proxy, tid):
    req = urllib.request.Request(proxy + "/series?id=" + urllib.parse.quote(tid, safe=""),
                                 headers={"User-Agent": "Mozilla/5.0 (JustHodl ops)"})
    try:
        with urllib.request.urlopen(req, timeout=90) as h:
            d = json.loads(h.read())
    except urllib.error.HTTPError as e:
        return False, "HTTP %s" % e.code, None
    except Exception as e:  # noqa: BLE001
        return False, type(e).__name__, None
    rows = d.get("ohlc") or []
    if d.get("id") != tid or d.get("via") or len(rows) < 8:
        return False, "id=%s via=%s rows=%d" % (d.get("id"), d.get("via"), len(rows)), None
    return True, "%d rows %s..%s last %s (%s)" % (len(rows), rows[0][0], rows[-1][0], rows[-1][4], d.get("source")), rows


def warroom_tables():
    src = WR.read_text()
    tvs = re.search(r"^TV_SYMBOLS\s*=\s*\{(.*?)^\}", src, re.S | re.M).group(1)
    page = set(re.findall(r'"([A-Z]{2}\d{2}M?Y)":', tvs))
    slug = dict(re.findall(r'"([A-Z]{2}\d{2}Y)": "([a-z]{2}-\d+y)"', re.search(r"^TV_SLUG = \{(.*?)\}", src, re.S | re.M).group(1)))
    cc = re.findall(r'"([A-Z]{2})"', re.search(r"^EXTRA_CC = \[(.*?)\]", src, re.S | re.M).group(1))
    n = [int(x) for x in re.search(r"^EXTRA_N = \(([^)]*)\)", src, re.M).group(1).split(",") if x.strip()]
    m = [int(x) for x in re.search(r"^EXTRA_M = \(([^)]*)\)", src, re.M).group(1).split(",") if x.strip()]
    return page, slug, set(cc), set(n), set(m)


def yield_slug(key, page, tv_slug, cc, en, em):
    if key in tv_slug:
        return tv_slug[key] + "-tv"
    if key in page or key[:2] not in cc:
        return None
    t = int(key[2:4])
    if key.endswith("MY"):
        return "%s-%dm-tv" % (key[:2].lower(), t) if t in em else None
    return "%s-%dy-tv" % (key[:2].lower(), t) if t in en else None


# tv id -> (symbol, name, check_only)
INDEX = {
    "SPCFD:S5CONS": ("^SP500-30", "S&P 500 Consumer Staples sector index", False),
    "SPCFD:S5HLTH": ("^SP500-35", "S&P 500 Health Care sector index", False),
    "SPCFD:S5INDU": ("^SP500-20", "S&P 500 Industrials sector index", False),
    "SPCFD:S5MATR": ("^SP500-15", "S&P 500 Materials sector index", False),
    "SPCFD:S5REAS": ("^SP500-60", "S&P 500 Real Estate sector index", False),
    "SPCFD:S5TELS": ("^SP500-50", "S&P 500 Communication Services sector index", False),
    "SPCFD:S5UTIL": ("^SP500-55", "S&P 500 Utilities sector index", False),
    "SPCFD:SPXTR": ("^SP500TR", "S&P 500 total return index", False),
    "SPCFD:SPGSCI": ("^SPGSCI", "S&P GSCI commodity index", False),
    "SPCFD:SPN": ("^GSPE", "S&P 500 Energy sector index", True),
    "DJCFD:DJU": ("^DJU", "Dow Jones Utility Average", False),
    "DJCFD:DWCPF": ("^DWCPF", "Dow Jones U.S. Completion Total Stock Market index", False),
    "DJCFD:DJCIGC": ("^DJCIGC", "Dow Jones Commodity Index Gold", False),
    "DJCFD:DJCIEN": ("^DJCIEN", "Dow Jones Commodity Index Energy", False),
    "NYSE:XII": ("^XII", "NYSE International 100 index", True),
    "FRED:NDQ100": ("^NDX", "Nasdaq-100 index", True),
    "CBOE:SKEW": ("^SKEW", "Cboe SKEW index", False),
    "CBOE:IRX.P": ("^IRX", "13-week Treasury bill yield (Cboe)", True),
    "CBOE:VXST": ("^VIX9D", "Cboe 9-day volatility index (VXST was renamed VIX9D)", False),
    "EURONEXT:E100": ("^N100", "Euronext 100 index", False),
    "TSX:TXGM": ("^SPTTGD", "S&P/TSX Global Gold index", True),
    "NASDAQ:KRX": ("^KRX", "KBW Nasdaq Regional Banking index", False),
    "NASDAQ:GBKX": ("^GBKX", "KBW Nasdaq Global Bank index", False),
}
for _c, _n in (("CRSPID1", "CRSP US Total Market"), ("CRSPIDT", "CRSP US Total Market total return"),
               ("CRSPLCVT", "CRSP US Large Cap Value total return"), ("CRSPMC1", "CRSP US Mid Cap"),
               ("CRSPMCT", "CRSP US Mid Cap total return"), ("CRSPMIG1", "CRSP US Mid Cap Growth"),
               ("CRSPMIGT", "CRSP US Mid Cap Growth total return"), ("CRSPMT1", "CRSP US Micro Cap"),
               ("CRSPSC1", "CRSP US Small Cap"), ("CRSPSCG1", "CRSP US Small Cap Growth"),
               ("CRSPSCGT", "CRSP US Small Cap Growth total return"), ("CRSPSCV1", "CRSP US Small Cap Value"),
               ("CRSPSX1", "CRSP US Large Mid Cap")):
    INDEX["NASDAQ:" + _c] = ("^" + _c, _n + " index", False)


def tv_closes(ids):
    """Existing system use of TradingView's scanner (as the bond war room does), several screener markets."""
    out = {}
    for market in ("global", "cfd", "america"):
        left = [i for i in ids if i not in out]
        for i in range(0, len(left), 100):
            body = json.dumps({"symbols": {"tickers": left[i:i + 100], "query": {"types": []}},
                               "columns": ["close", "description"]}).encode()
            try:
                req = urllib.request.Request("https://scanner.tradingview.com/%s/scan" % market, data=body, headers={
                    "Content-Type": "application/json", "User-Agent": "Mozilla/5.0 (JustHodl ops)"})
                with urllib.request.urlopen(req, timeout=30) as h:
                    d = json.loads(h.read())
            except Exception:  # noqa: BLE001
                continue
            for row in d.get("data") or []:
                if row.get("d") and row["d"][0] is not None:
                    out[row["s"]] = row["d"]
            time.sleep(1)
    return out


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    lam = boto3.client("lambda", region_name="us-east-1",
                       config=Config(read_timeout=300, connect_timeout=20, retries={"max_attempts": 0}))
    s3 = boto3.client("s3")

    def warm(tid):
        try:
            res = lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                             Payload=json.dumps({"mode": "fmp-warm", "ids": [tid], "nocache": True, "budget_s": 120}).encode())
            return res.get("FunctionError") or "ok"
        except Exception as e:  # noqa: BLE001
            return type(e).__name__

    def bank_points(slug):
        try:
            j = json.loads(s3.get_object(Bucket=P.BUCKET, Key=OY + slug + ".json")["Body"].read())
        except Exception:  # noqa: BLE001
            return None, None
        obs = [o for o in j.get("observations") or [] if o.get("value") is not None]
        return len(obs), (obs[-1]["date"], obs[-1]["value"]) if obs else None

    with report("ops_10341_wire_free_index_and_yield_routes") as r:
        d = json.loads(BLANK.read_text())
        ids = d if isinstance(d, list) else (d.get("ids") or list(d))
        blank = [i if isinstance(i, str) else i.get("id") for i in ids]
        page, tv_slug, cc, en, em = warroom_tables()

        r.section("government yield routes to the bond war room's daily bank")
        legs = set()
        for b in blank:
            for m in re.finditer(r"TVC:([A-Z]{2}\d{2}(?:MY|Y))(?![A-Z0-9])", b):
                legs.add(m.group(1))
        yields = {}
        for key in sorted(legs):
            slug = yield_slug(key, page, tv_slug, cc, en, em)
            if not slug:
                continue
            n, last = bank_points(slug)
            yields["TVC:" + key] = {"slug": slug, "bank_points": n, "bank_last": last, "blank_row": ("TVC:" + key) in blank}
        r.kv(yield_legs=len(legs), routable=len(yields), banked_now=sum(1 for v in yields.values() if v["bank_points"]),
             eight_plus=sum(1 for v in yields.values() if (v["bank_points"] or 0) >= 8))

        r.section("index rows: TradingView close check")
        tv = tv_closes(sorted(INDEX))
        idx = {}
        for tid, (sym, name, check_only) in sorted(INDEX.items()):
            if tid not in blank:
                r.log("skip %s: not blank" % tid)
                continue
            try:
                ys = P.yahoo_closes(sym)
            except Exception:  # noqa: BLE001
                ys = []
            t = tv.get(tid)
            y = ys[-1] if ys else None
            gap = abs(y / t[0] - 1) if (t and y and t[0]) else None
            if t and gap is not None and gap > 0.015:
                verdict = "disagree"
            elif check_only and gap is None:
                verdict = "unchecked"
            else:
                verdict = "wire"
            idx[tid] = {"symbol": sym, "name": name, "tv": t[0] if t else None, "tv_name": (t[1] if t else None),
                        "yahoo_last": y, "yahoo_1mo_bars": len(ys), "gap": round(gap, 4) if gap is not None else None,
                        "verdict": verdict}
            r.log("%-22s %-10s tv=%s yahoo=%s (%d bars) gap=%s -> %s" % (tid, sym, t[0] if t else None, y, len(ys),
                  idx[tid]["gap"], verdict))
            time.sleep(1)

        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-10341-%s.json" % stamp,
                      Body=json.dumps(cur).encode(), ContentType="application/json")
        mp = cur.setdefault("map", {})
        new = {}
        for tid, v in yields.items():
            if tid in mp:
                continue
            new[tid] = {"kind": "route", "target": "official-yields:" + v["slug"],
                        "name": "%s government yield, daily close banked by the bond war room" % tid.split(":")[1],
                        "why": "TradingView scanner close banked daily by justhodl-bond-warroom; serves once 8 days are banked (ops 10341)"}
        for tid, v in idx.items():
            if v["verdict"] == "wire" and tid not in mp:
                new[tid] = {"kind": "yahoo", "symbol": v["symbol"], "name": v["name"],
                            "why": "same index under its Yahoo/FMP code%s (ops 10341)" % (
                                ", TradingView close agrees within %.2f%%" % (100 * v["gap"]) if v["gap"] is not None else "")}
        mp.update(new)
        cur["built_by"] = (cur.get("built_by") or "") + " + 10341"
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(),
                      ContentType="application/json", CacheControl="no-store")
        r.kv(wired_routes=sum(1 for v in new.values() if v["kind"] == "route"),
             wired_index=sum(1 for v in new.values() if v["kind"] == "yahoo"), alias_size=len(mp))

        r.section("wait for the map reread")
        probe = next((t for t in ("NASDAQ:KRX", "SPCFD:SPXTR", "DJCFD:DJU") if t in new), None)
        t0, live = time.time(), False
        while probe and time.time() - t0 < 25 * 60:
            warm(probe)
            ok, msg, _ = series(P.PROXY, probe)
            if ok:
                live = True
                break
            r.log("waiting: %s" % msg[:120])
            time.sleep(90)
        r.kv(map_live=live, waited_s=int(time.time() - t0))

        r.section("read back")
        res = {}
        for tid, e in sorted(new.items()):
            if e["kind"] == "route" and (yields[tid]["bank_points"] or 0) < 8:
                res[tid] = {"kind": "route", "chart": None, "msg": "bank has %s points; serves at 8" % yields[tid]["bank_points"]}
                continue
            w = warm(tid)
            ok, msg, rows = series(P.PROXY, tid)
            res[tid] = {"kind": e["kind"], "warm": w, "chart": ok, "msg": msg}
            r.log("%s %-26s %s" % ("chart" if ok else "NOCHT", tid, msg[:150]))
            time.sleep(2)

        drop = [t for t, v in res.items() if v["kind"] == "yahoo" and v["chart"] is False]
        if drop:
            cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
            for t in drop:
                cur.get("map", {}).pop(t, None)
            cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(),
                          ContentType="application/json", CacheControl="no-store")
        ic = sum(1 for v in res.values() if v["kind"] == "yahoo" and v["chart"])
        iw = sum(1 for v in res.values() if v["kind"] == "yahoo")
        rc = sum(1 for v in res.values() if v["kind"] == "route" and v["chart"])
        rw = sum(1 for v in res.values() if v["kind"] == "route")
        r.kv(index_chart=ic, index_wired=iw, index_dropped=len(drop), routes_chart_now=rc, routes_wired=rw,
             routes_waiting=sum(1 for v in res.values() if v["kind"] == "route" and v["chart"] is None))
        A.embed(r, "w41", {"yields": yields, "index": idx, "new": new, "res": res, "dropped": drop})
        if iw == 0 or ic >= 0.6 * iw:
            r.ok("%d of %d index rows chart; %d yield routes chart now, %d wait for 8 banked days" % (
                ic, iw, rc, rw - rc))
        else:
            r.fail("only %d of %d index rows chart" % (ic, iw))


if __name__ == "__main__":
    main()
