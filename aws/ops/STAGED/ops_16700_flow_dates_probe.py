#!/usr/bin/env python3
"""ops 16700 - READ-ONLY at every source.  Inputs for the quarter-end and options expiry engine (Khalid Dec 24 00:10 UTC: "add
a specific engine for it is end of quarter balancing anf buying and selling and huge options expiration dates").

  A. Fed Z.1 pension lines, funding rates, yields, VIX (FRED)
  B. daily closes: S&P 500, Nasdaq 100, Russell 2000, funds, gold, dollar (Yahoo)
  C. Kenneth French's daily portfolios by past return and by size (no survivor bias)
  D. JPMorgan's hedged equity funds: option positions they filed with the SEC
  E. open interest by expiry and strike from the dealer gamma engine's banked chains (totals only)
Answers go in working files for this task only (data/flow-dates/_dev/).  Prints no keys."""
import csv
import gzip
import io
import json
import pathlib
import re
import sys
import time
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
BUCKET, DEV = "justhodl-dashboard-live", "data/flow-dates/_dev/"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36", "Accept-Encoding": "gzip"}
SEC = {"User-Agent": "JustHodl.ai research engine (personal use)", "Accept-Encoding": "gzip"}
P = "BOGZ1"
FRED = ["%sFL574090045Q" % P, "%sFL224090045Q" % P, "%sFL573073045Q" % P, "%sFL573073005Q" % P, "%sFL223073045Q" % P, "%sFL223073005Q" % P,
        "%sLM573064143Q" % P, "%sLM573064243Q" % P, "%sLM223064145Q" % P, "%sLM223064243Q" % P, "%sFL223064045Q" % P,
        "%sFU573064143Q" % P, "%sFU573064243Q" % P, "%sFU223064145Q" % P, "%sFU223064243Q" % P, "%sFU223064045Q" % P,
        "%sLM593064105Q" % P, "%sFL594090005Q" % P, "%sFU593064105Q" % P,
        "DGS10", "DGS2", "DGS30", "DTB3", "DFF", "EFFR", "SOFR", "IORB", "IOER", "RRPONTSYD", "DFEDTAR", "DFEDTARU", "VIXCLS", "BAA10Y", "DCPF1M", "DCPN30", "USREC", "BAMLHYH0A0HYM2TRIV", "BAMLCC0A0CMTRIV"]
YAHOO = ["^GSPC", "^SP500TR", "^NDX", "^RUT", "^VIX", "^TNX", "SPY", "QQQ", "IWM", "TLT", "IEF", "AGG", "LQD", "HYG", "GLD", "GC=F", "DX-Y.NYB", "EFA", "EEM", "XLK", "XLF", "XLE", "XLU", "XLP", "XLV", "XLI", "XLB", "XLY", "BTC-USD", "VFINX", "VUSTX", "VBMFX", "VFIIX", "VWESX", "VBINX", "BND", "RSP", "^MOVE"]
FF = ["10_Portfolios_Prior_12_2_Daily_CSV.zip", "Portfolios_Formed_on_ME_Daily_CSV.zip", "F-F_Research_Data_Factors_daily_CSV.zip", "F-F_ST_Reversal_Factor_daily_CSV.zip", "6_Portfolios_ME_Prior_12_2_Daily_CSV.zip", "10_Portfolios_Prior_60_13_Daily_CSV.zip"]


def ask(url, timeout=90, headers=None, tries=2):
    err = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers or UA), timeout=timeout) as r:
                b = r.read()
                return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except Exception as ex:  # noqa: BLE001
            err = getattr(ex, "code", None) or type(ex).__name__
            if err in (400, 401, 403, 404):
                break
            time.sleep(3)
    raise RuntimeError(str(err))


def main():
    import boto3
    from managed_secret import managed_secret
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")
    key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))

    def put(name, obj):
        b = gzip.compress(json.dumps(obj, separators=(",", ":"), default=str).encode(), 6)
        s3.put_object(Bucket=BUCKET, Key=DEV + name + ".json", Body=b, ContentType="application/json", ContentEncoding="gzip", CacheControl="no-cache")
        return len(b)

    with report("ops_16700_flow_dates_probe") as r:
        r.heading("A. FRED")
        got = {}

        def fred(i):
            t = ""
            try:
                m = json.loads(ask("https://api.stlouisfed.org/fred/series?file_type=json&series_id=%s&api_key=%s" % (i, key)))
                t = m["seriess"][0]["title"]
                o = json.loads(ask("https://api.stlouisfed.org/fred/series/observations?file_type=json&series_id=%s&api_key=%s&observation_start=1985-01-01" % (i, key)))
                return i, t, [[x["date"], float(x["value"])] for x in o["observations"] if x["value"] not in (".", "")], None
            except Exception as ex:  # noqa: BLE001
                return i, t, [], str(ex)[:60]
        with ThreadPoolExecutor(3) as pool:
            for i, t, v, e in pool.map(fred, FRED):
                if v:
                    got[i] = {"t": t, "v": v}
                r.log("%s | %s | %s %s %s | %s" % (i, t, len(v), v[0] if v else "", v[-1] if v else "", e or "ok"))
        q = json.loads(ask("https://api.stlouisfed.org/fred/series/search?file_type=json&limit=60&search_text=%s&api_key=%s" % ("claims+of+pension+fund+on+sponsor+defined+benefit+level", key)))
        for x in q.get("seriess") or []:
            r.log("  found %s | %s | %s" % (x["id"], x["title"][:150], x["observation_end"]))
        put("fred", got)

        r.heading("B. Yahoo")
        def yahoo(s):
            try:
                u = "https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=-315619200&period2=%d&interval=1d" % (urllib.request.quote(s), time.time() + 86400)
                x = json.loads(ask(u))["chart"]["result"][0]
                c = x["indicators"]["quote"][0]["close"]
                a = ((x["indicators"].get("adjclose") or [{}])[0] or {}).get("adjclose") or [None] * len(c)
                h, lo, v, op = (x["indicators"]["quote"][0].get(k) or [None] * len(c) for k in ("high", "low", "volume", "open"))
                off = x["meta"].get("gmtoffset") or 0
                rows = [[datetime.fromtimestamp(t + off, timezone.utc).date().isoformat(), p, q_, hi, l_, vo, o_] for t, p, q_, hi, l_, vo, o_ in zip(x["timestamp"], c, a, h, lo, v, op) if p]
                return s, rows, None
            except Exception as ex:  # noqa: BLE001
                return s, [], str(ex)[:80]
        yy = {}
        with ThreadPoolExecutor(4) as pool:
            for s, rows, e in pool.map(yahoo, YAHOO):
                if rows:
                    full = s in ("^GSPC", "SPY", "QQQ")
                    yy[s] = [x if full else x[:3] for x in rows if x[0] >= "1985"]
                r.log("%s: %d bars %s .. %s %s" % (s, len(rows), rows[0][0] if rows else "", rows[-1][0] if rows else "", e or ""))
        r.log("yahoo file %d bytes" % put("yahoo", yy))

        r.heading("C. Kenneth French")
        ff = {}
        for f in FF:
            try:
                z = zipfile.ZipFile(io.BytesIO(ask("https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/" + f)))
                t = z.read(z.namelist()[0]).decode("latin-1")
                ff[f] = "\n".join(x for x in t.splitlines() if not re.match(r"\s*\d{8}", x) or x.strip()[:8] >= "19850101")
                d = re.findall(r"(?m)^\s*(\d{8})", t)
                r.log("%s: %d letters, %s .. %s" % (f, len(t), d[0], max(d)))
            except Exception as ex:  # noqa: BLE001
                r.warn("%s %s" % (f, str(ex)[:80]))
        put("french", ff)

        r.heading("D. JPMorgan hedged equity funds at the SEC")
        out = {}
        try:
            m = json.loads(ask("https://www.sec.gov/files/company_tickers_mf.json", headers=SEC))
            fi = {n: k for k, n in enumerate(m["fields"])}
            for row in m["data"]:
                s = row[fi["symbol"]]
                if s in ("JHEQX", "JHQAX", "JHQDX", "JHDAX", "JHQTX", "JHTAX", "JHQPX", "JHQCX"):
                    out[s] = {"cik": row[fi["cik"]], "series": row[fi["seriesId"]]}
                    r.log("%s %s" % (s, out[s]))
            for ser in sorted({v["series"] for v in out.values()}):
                a = ask("https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany&CIK=%s&type=NPORT-P&dateb=&owner=include&count=40&output=atom" % ser, headers=SEC).decode("utf-8", "replace")
                acc = re.findall(r"<accession-number>([\d-]+)</accession-number>", a)
                fd = re.findall(r"<filing-date>([\d-]+)</filing-date>", a)
                r.log("%s: %d filings %s" % (ser, len(acc), list(zip(acc, fd))[:4]))
                cik = next(v["cik"] for v in out.values() if v["series"] == ser)
                for n, (ac, d) in enumerate(zip(acc, fd)):
                    if n >= 30:
                        break
                    time.sleep(0.25)
                    try:
                        x = ask("https://www.sec.gov/Archives/edgar/data/%s/%s/primary_doc.xml" % (cik, ac.replace("-", "")), headers=SEC).decode("utf-8", "replace")
                    except Exception as ex:  # noqa: BLE001
                        r.log("  %s %s" % (ac, ex))
                        continue
                    g = lambda tag, s=x: (re.search(r"<%s>([^<]*)</%s>" % (tag, tag), s) or [None, None])[1]
                    opts = []
                    for b in re.findall(r"<invstOrSec>.*?</invstOrSec>", x, re.S):
                        if "optionSwaptionWarrantDeriv" not in b:
                            continue
                        h = lambda tag, s=b: (re.search(r"<%s>([^<]*)</%s>" % (tag, tag), s) or [None, None])[1]
                        opts.append([h("name"), h("balance"), h("valUSD"), h("putOrCall"), h("writtenOrPur"), h("shareNo"), h("exercisePrice"), h("expDt")])
                    out.setdefault("filings", []).append({"series": ser, "name": g("seriesName"), "acc": ac, "filed": d, "period": g("repPdDate"), "net": g("netAssets"), "opts": opts})
                    if n < 3:
                        r.log("  %s %s period %s net %s options %s" % (g("seriesName"), d, g("repPdDate"), g("netAssets"), opts[:6]))
        except Exception as ex:  # noqa: BLE001
            r.warn("SEC %s" % repr(ex)[:200])
        put("jhedge", out)

        r.heading("E. banked chains")
        day, ch = None, {}
        ks = [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix="gamma-vol-bank/chains/", MaxKeys=1000).get("Contents") or []]
        days = sorted({k.split("/")[2] for k in ks})
        r.log("days %s, symbols on the last %s" % (days, sorted(k.split("/")[3] for k in ks if days[-1] in k)))
        for u in ("SPX", "SPY", "QQQ", "NDX", "IWM"):
            for day in reversed(days):
                try:
                    d = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key="gamma-vol-bank/chains/%s/%s.json.gz" % (day, u))["Body"].read()))
                    break
                except Exception:  # noqa: BLE001
                    d = None
            if not d:
                continue
            r.log("%s %s: keys %s spot %s, %d expiries, first %s" % (u, day, list(d)[:12], d.get("spot"), len(d["expiries"]), str(d["expiries"][0])[:300]))
            ch[u] = {"day": day, "spot": d.get("spot"), "exp": []}
            for e in d["expiries"]:
                iso = datetime.fromtimestamp(int(e[0]), timezone.utc).date().isoformat() if isinstance(e[0], (int, float)) else str(e[0])[:10]
                rows = e[1]
                c, p_ = sum(x[2] or 0 for x in rows if x[1]), sum(x[2] or 0 for x in rows if not x[1])
                ch[u]["exp"].append([iso, len(rows), c, p_, sorted(([x[0], "C" if x[1] else "P", x[2]] for x in rows if x[2]), key=lambda z: -z[2])[:14]])
                r.log("  %s: %d rows, calls %d puts %d, biggest %s" % (iso, len(rows), c, p_, ch[u]["exp"][-1][4][:8]))
        put("chains", ch)
        r.ok("done")


if __name__ == "__main__":
    main()
    sys.exit(0)
