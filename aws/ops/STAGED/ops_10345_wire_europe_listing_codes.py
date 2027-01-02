"""ops 10345 - wire blank watchlist rows on European exchanges (German venues, Aquis, London, Euronext, SIX, Milan) to the
same security's free Yahoo listing.

Khalid 2026-12-18 14:51 UTC: "Make sure to map all the free ones."  The Dec 19 recount (ops 10342/10343) left about 170
European exchange codes blank; Yahoo carries most of these funds and shares under the same local code with a venue suffix
(XETR:CFMM -> CFMM.DE; TRADEGATE/GETTEX/FWB/SWB/BER/MUN/DUS/HAM share the German venue code, tried on Xetra first; Aquis
UK BUYBL -> BUYB.L; SIX X.EUR -> X.SW; Euronext -> .PA/.AS/.BR/.LS/.IR; Milan -> .MI).

Rule: Yahoo must give at least 12 daily bars in the last month.  When TradingView's scanner still prices the row, the two
closes must agree within 2.5%.  German venue / Aquis / London codes are the same security by code and may go in without a
scanner close; Euronext, SIX and Milan codes need the scanner close to agree (a code there can name an index).  A row
that does not chart with 8 or more bars after the warm is taken back out.  Backs up the alias map first.  Few symdir
calls (one warm + one read per wired row): symdir is pacing under its $50 monthly cap.
"""
import importlib.util
import json
import pathlib
import sys
import time
import urllib.parse

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
BLANK = ROOT / "aws" / "ops" / "STAGED" / "ops_10317_blank_watchlist_ids.json"
GERMAN = {"XETR": [".DE"], "FWB": [".DE", ".F"], "SWB": [".DE", ".SG"], "BER": [".DE", ".BE"], "MUN": [".DE", ".MU"],
          "DUS": [".DE", ".DU"], "HAM": [".DE", ".HM"], "GETTEX": [".DE", ".MU"], "TRADEGATE": [".DE", ".F"]}
CHECKED = {"EURONEXT": [".PA", ".AS", ".BR", ".LS", ".IR"], "SIX": [".SW"], "MIL": [".MI"]}
SCAN_MARKETS = ("global", "germany", "uk", "switzerland", "france", "netherlands", "italy", "belgium", "portugal", "ireland")


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


W = load("w10341", "aws/ops/STAGED/ops_10341_wire_free_index_and_yield_routes.py")


def candidates(tid):
    ns, code = tid.split(":", 1)
    if ns in GERMAN:
        return [code + s for s in GERMAN[ns]], False
    if ns == "AQUISUK" and code.endswith("L"):
        return [code[:-1] + ".L"], False
    if ns == "AQUIS" and code.endswith(".GB"):
        return [code[:-3] + ".L"], False
    if ns in ("LSE", "LSIN"):
        return [code + ".L", code + ".IL"], False
    if ns in CHECKED:
        base = code.split(".")[0]
        return [base + s for s in CHECKED[ns]], True
    return [], None


def tv_closes(P, ids):
    out = {}
    for market in SCAN_MARKETS:
        left = [i for i in ids if i not in out]
        for k in range(0, len(left), 100):
            body = json.dumps({"symbols": {"tickers": left[k:k + 100], "query": {"types": []}},
                               "columns": ["close", "description", "currency"]}).encode()
            try:
                d = json.loads(P.http("https://scanner.tradingview.com/%s/scan" % market, data=body,
                                      headers={"Content-Type": "application/json"}, timeout=30))
            except Exception:  # noqa: BLE001
                continue
            for row in d.get("data") or []:
                if row.get("d") and row["d"][0] is not None:
                    out[row["s"]] = row["d"]
            time.sleep(1)
    return out


def yahoo(P, sym):
    try:
        d = json.loads(P.http(P.PROXY + "/yf-ohlc?" + urllib.parse.urlencode(
            {"symbol": sym, "range": "1mo", "interval": "1d", "nowarehouse": "1"}), timeout=40))
    except Exception:  # noqa: BLE001
        return [], {}
    meta = d.get("meta") or {}
    return [float(b["close"]) for b in d.get("bars") or [] if b.get("close") is not None], meta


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

    with report("ops_10345_wire_europe_listing_codes") as r:
        blank = json.loads(BLANK.read_text())
        rows = [i for i in blank if ":" in i and not any(c in i for c in "/*+()") and not i.startswith("1-")
                and candidates(i)[1] is not None]
        r.kv(european_blank_rows=len(rows))
        tv = tv_closes(P, rows)
        r.kv(scanner_priced=len(tv))
        found = {}
        for tid in rows:
            cands, needs_check = candidates(tid)
            t = tv.get(tid)
            pick = None
            for sym in cands:
                closes, meta = yahoo(P, sym)
                time.sleep(0.8)
                if len(closes) < 12:
                    continue
                gap = abs(closes[-1] / t[0] - 1) if (t and t[0]) else None
                if gap is not None and gap > 0.025:
                    r.log("disagree %-22s %-12s tv=%s yahoo=%s gap=%.3f" % (tid, sym, t[0], closes[-1], gap))
                    continue
                if needs_check and gap is None:
                    r.log("unchecked %-22s %-12s yahoo=%s (no scanner close; left out)" % (tid, sym, closes[-1]))
                    continue
                pick = {"symbol": sym, "yahoo_last": closes[-1], "bars_1mo": len(closes), "tv": t[0] if t else None,
                        "tv_name": t[1] if t else None, "gap": round(gap, 4) if gap is not None else None,
                        "yname": meta.get("longName") or meta.get("shortName") or meta.get("name")}
                break
            if pick:
                found[tid] = pick
                r.log("match %-22s -> %-12s %s gap=%s %s" % (tid, pick["symbol"], pick["yahoo_last"], pick["gap"],
                                                              (pick["tv_name"] or pick["yname"] or "")[:50]))
        r.kv(matched=len(found))
        if not found:
            r.ok("no European listing matched")
            return

        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-10345-%s.json" % stamp,
                      Body=json.dumps(cur).encode(), ContentType="application/json")
        mp = cur.setdefault("map", {})
        new = {}
        for tid, v in found.items():
            if tid in mp:
                continue
            new[tid] = {"kind": "yahoo", "symbol": v["symbol"], "name": v["tv_name"] or v["yname"] or tid,
                        "why": "same security's Yahoo listing%s (ops 10345)" % (
                            ", TradingView close agrees within %.2f%%" % (100 * v["gap"]) if v["gap"] is not None
                            else ", same venue code")}
        mp.update(new)
        cur["built_by"] = (cur.get("built_by") or "") + " + 10345"
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(),
                      ContentType="application/json", CacheControl="no-store")
        r.kv(wired=len(new), alias_size=len(mp))

        probe = sorted(new)[0]
        t0, live = time.time(), False
        while time.time() - t0 < 15 * 60:
            warm(probe)
            ok, msg, _ = W.series(P.PROXY, probe)
            if ok:
                live = True
                break
            r.log("waiting: %s" % msg[:120])
            time.sleep(90)
        r.kv(map_live=live)

        res = {}
        for tid in sorted(new):
            w = warm(tid)
            ok, msg, _ = W.series(P.PROXY, tid)
            res[tid] = {"chart": ok, "msg": msg, "warm": w}
            r.log("%s %-24s %s" % ("chart" if ok else "NOCHT", tid, msg[:140]))
            time.sleep(1.5)
        drop = [t for t, v in res.items() if not v["chart"]]
        if drop:
            cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
            for t in drop:
                cur.get("map", {}).pop(t, None)
            cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(),
                          ContentType="application/json", CacheControl="no-store")
        ok_n = sum(1 for v in res.values() if v["chart"])
        r.kv(chart=ok_n, dropped=len(drop))
        A.embed(r, "w45", {"found": found, "new": new, "res": res, "dropped": drop})
        r.ok("%d of %d European listing rows chart from Yahoo" % (ok_n, len(new)))


if __name__ == "__main__":
    main()
