"""ops 7074 - read-only probe before the ETF bank is written: the exact shape of each source it will read.
Re-runnable. Nothing is written, nothing is invoked.

  a. why the issuer-holdings engine fails on every fund
  b. FMP's whole-universe ETF holdings file in the bank: how fresh, how many funds
  c. ETF Global in the Polygon bank: the by-date flow files, one fund's holdings file, every fund's profile
  d. issuers: State Street's catalogue row, the iShares workbook, ProShares by range, Direxion's header, Invesco
  e. FINRA's weekly ATS file asked the way it accepts
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import csv
import gzip
import io
import json
import re
import sys
import time
import urllib.error
import urllib.request
import zipfile

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7074_etf_sources_dry_probe"
BUCKET = "justhodl-dashboard-live"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
IDKEY = re.compile(r"cusip|isin|figi|sedol", re.I)
US = ("NASDAQ", "NYSE", "AMEX", "CBOE", "BATS", "ARCA")


def clean(text):
    return ADDR.sub("[address]", MASK.sub(r"\1***", str(text)))


def get(url, headers=None, timeout=40, binary=False, data=None, method=None):
    t0 = time.time()
    h = {"User-Agent": UA, "Accept": "*/*", "Accept-Encoding": "gzip"}
    h.update(headers or {})
    try:
        req = urllib.request.Request(url, headers=h, data=data, method=method)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            if resp.headers.get("Content-Encoding") == "gzip":
                raw = gzip.decompress(raw)
            return resp.status, (raw if binary else raw.decode("utf-8", "replace")), time.time() - t0, dict(resp.headers)
    except urllib.error.HTTPError as exc:
        body = b""
        try:
            body = exc.read(500)
        except Exception:                       # noqa: BLE001
            pass
        return exc.code, (body if binary else body.decode("utf-8", "replace")), time.time() - t0, {}
    except Exception as exc:                    # noqa: BLE001
        return 0, (b"" if binary else "%s %s" % (type(exc).__name__, str(exc)[:120])), time.time() - t0, {}


def noids(row):
    return {k: v for k, v in row.items() if not IDKEY.search(k)}


def main():
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1900])

        def body(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return gzip.decompress(raw) if key.endswith(".gz") else raw

        def listing(prefix, cap=20000):
            out, token = [], None
            while len(out) < cap:
                kw = {"Bucket": BUCKET, "Prefix": prefix, "MaxKeys": 1000}
                if token:
                    kw["ContinuationToken"] = token
                resp = s3.list_objects_v2(**kw)
                out += [(o["Key"], o["Size"], o["LastModified"]) for o in resp.get("Contents", [])]
                token = resp.get("NextContinuationToken")
                if not token:
                    break
            return out

        r.heading("a. The issuer-holdings engine's failures")
        try:
            doc = json.loads(body("data/etf-issuer-holdings.json"))
            fails = doc.get("failures") or {}
            say("%d failures; reasons: %s" % (len(fails), dict(Counter(re.sub(r"\d+", "N", str(v))[:90] for v in fails.values()).most_common(6))))
        except Exception as exc:                # noqa: BLE001
            say("%s %s" % (type(exc).__name__, exc))

        r.heading("b. FMP's whole-universe files in the bank")
        try:
            for folder in ("data/warm/fmp-bank/etf-holder-bulk/", "data/warm/fmp-bank/profile-bulk/", "data/warm/fmp/batch-etf-quotes/", "data/warm/fmp/institutional-ownership-latest/",
                           "data/warm/fmp/etf-list/", "data/warm/fmp/insider-trading-latest/"):
                fl = sorted(listing(folder, cap=3000), key=lambda x: x[2])
                say("%s %d objects, %.1f MB; newest: %s" % (folder, len(fl), sum(f[1] for f in fl) / 1e6, ", ".join("%s (%.1f MB, %s)" % (f[0][len(folder):], f[1] / 1e6, f[2].strftime("%m-%d %H:%M")) for f in fl[-4:])))
            fl = sorted(listing("data/warm/fmp-bank/etf-holder-bulk/", cap=3000), key=lambda x: x[2])
            data_files = [f for f in fl if f[1] > 50000]
            if data_files:
                newest = data_files[-1][0]
                stem = newest.rsplit("/", 1)[0] + "/"
                same = [f for f in data_files if f[0].startswith(stem)] if stem != "data/warm/fmp-bank/etf-holder-bulk/" else data_files[-8:]
                say("reading %d file(s) under %s" % (len(same), stem))
                funds, lastup, rows, hdr = Counter(), Counter(), 0, None
                for f in same[-12:]:
                    text = body(f[0]).decode("utf-8", "replace")
                    if text.lstrip().startswith("[") or text.lstrip().startswith("{"):
                        d = json.loads(text)
                        d = d if isinstance(d, list) else (d.get("rows") or d.get("data") or [])
                        for row in d:
                            rows += 1
                            funds[row.get("symbol")] += 1
                            lastup[str(row.get("lastUpdated") or row.get("updatedAt"))[:7]] += 1
                        hdr = hdr or (list(d[0].keys()) if d else None)
                    else:
                        rd = csv.DictReader(io.StringIO(text))
                        hdr = hdr or rd.fieldnames
                        for row in rd:
                            rows += 1
                            funds[row.get("symbol")] += 1
                            lastup[str(row.get("lastUpdated"))[:7]] += 1
                say("columns %s; rows %d; funds %d; last-updated months %s" % (hdr, rows, len(funds), dict(sorted(lastup.items())[-6:])))
                say("holdings counted for SPY %d, IVV %d, QQQ %d, ARKK %d, JEPI %d, VOO %d, SCHD %d" % tuple(funds.get(t, 0) for t in ("SPY", "IVV", "QQQ", "ARKK", "JEPI", "VOO", "SCHD")))
        except Exception as exc:                # noqa: BLE001
            say("fmp bank: %s %s" % (type(exc).__name__, str(exc)[:200]))
        prof = []
        try:
            import fmp_bank
            prof = fmp_bank.snapshot("profile") or []
            etfs = [p for p in prof if p.get("isEtf") in (True, "true", "True") and str(p.get("exchange") or "") in US]
            fam = Counter(" ".join(str(p.get("companyName") or "").split()[:1]) for p in etfs)
            say("US-listed funds in FMP's profile file %d; first word of the name: %s" % (len(etfs), dict(fam.most_common(60))))
            say("bank as_of %s" % (fmp_bank.as_of(),))
        except Exception as exc:                # noqa: BLE001
            say("profile: %s %s" % (type(exc).__name__, str(exc)[:200]))

        r.heading("c. ETF Global in the Polygon bank")
        try:
            fl = sorted(listing("data/warm/polygon-bank/etf-global-fund-flows-by-date/"), key=lambda x: x[0])
            say("by-date files: %s" % ", ".join("%s %.1f MB %s" % (f[0].split("/")[-1], f[1] / 1e6, f[2].strftime("%m-%d %H:%M")) for f in fl))
            for f in fl[-2:]:
                rows = json.loads(body(f[0]))
                rows = rows if isinstance(rows, list) else (rows.get("results") or rows.get("rows") or [])
                by = Counter(x.get("effective_date") for x in rows)
                days = sorted(by)
                say("%s: %d rows, %d days %s .. %s; funds a day (last 6): %s" % (f[0].split("/")[-1], len(rows), len(days), days[0], days[-1], [(d, by[d]) for d in days[-6:]]))
                last = [x for x in rows if x.get("effective_date") == days[-1]]
                tot = sum(float(x.get("fund_flow") or 0) for x in last)
                moved = sum(1 for x in last if float(x.get("fund_flow") or 0) != 0)
                lag = Counter("%s->%s" % (x.get("effective_date"), x.get("processed_date")) for x in last)
                say("   newest day %s: %d funds, %d with a flow, net %.0f; effective->processed %s" % (days[-1], len(last), moved, tot, dict(lag.most_common(3))))
                top = sorted(last, key=lambda x: -abs(float(x.get("fund_flow") or 0)))[:6]
                say("   largest: %s" % [(x["composite_ticker"], round(float(x["fund_flow"]) / 1e6, 1)) for x in top])
            for t in ("IVV", "ARKK"):
                key = "data/warm/polygon-bank/etf-global-constituents/%s.json.gz" % t
                h = s3.head_object(Bucket=BUCKET, Key=key)
                rows = json.loads(body(key))
                rows = rows if isinstance(rows, list) else (rows.get("results") or rows.get("rows") or [])
                by = Counter(x.get("effective_date") for x in rows)
                days = sorted(by)
                say("%s constituents: %.1f MB gz, written %s, %d rows, %d days %s .. %s; rows on the last days %s; first row date %s, last row date %s" % (
                    t, h["ContentLength"] / 1e6, h["LastModified"].strftime("%m-%d %H:%M"), len(rows), len(days), days[0], days[-1], [(d, by[d]) for d in days[-3:]],
                    rows[0].get("effective_date"), rows[-1].get("effective_date")))
                latest = [x for x in rows if x.get("effective_date") == days[-1]]
                say("   newest day: weight sum %.4f, asset classes %s, e.g. %s" % (sum(float(x.get("weight") or 0) for x in latest),
                    dict(Counter(x.get("asset_class") for x in latest).most_common(5)), json.dumps(noids(max(latest, key=lambda x: float(x.get("weight") or 0))))[:420]))
            man = None
            try:
                man = json.loads(body("data/warm/polygon-bank/manifest.json"))
                say("bank manifest keys: %s" % ", ".join(list(man.keys())[:14]))
                ds = man.get("datasets") or {}
                for nm in ("etf-global-constituents", "etf-global-fund-flows", "etf-global-fund-flows-by-date", "etf-global-profiles"):
                    if nm in ds:
                        say("   %s: %s" % (nm, json.dumps(ds[nm])[:600]))
            except Exception as exc:            # noqa: BLE001
                say("manifest: %s" % exc)
            # every fund's newest profile row
            keys = [f[0] for f in listing("data/warm/polygon-bank/etf-global-profiles/", cap=8000) if f[0].endswith(".json.gz")]
            t0 = time.time()

            def newest(key):
                try:
                    rows = json.loads(body(key))
                    rows = rows if isinstance(rows, list) else (rows.get("results") or rows.get("rows") or [])
                    return max(rows, key=lambda x: str(x.get("effective_date") or "")) if rows else None
                except Exception:               # noqa: BLE001
                    return None
            with ThreadPoolExecutor(32) as ex:
                profs = [p for p in ex.map(newest, keys) if p]
            say("profiles read: %d of %d in %.0f s" % (len(profs), len(keys), time.time() - t0))
            say("newest profile date by month: %s" % dict(sorted(Counter(str(p.get("effective_date"))[:7] for p in profs).items())[-6:]))
            live = [p for p in profs if str(p.get("effective_date") or "") >= "2026-11-01"]
            aum = Counter()
            n = Counter()
            for p in live:
                aum[p.get("issuer")] += float(p.get("aum") or 0)
                n[p.get("issuer")] += 1
            say("funds with a November profile: %d, total AUM $%.2ftn; issuers %d" % (len(live), sum(aum.values()) / 1e12, len(aum)))
            say("issuers by AUM (name, funds, $bn): %s" % [(k, n[k], round(v / 1e9, 1)) for k, v in aum.most_common(45)])
            for field in ("asset_class", "product_type", "management_classification", "leverage_style", "region", "development_class"):
                say("%s: %s" % (field, dict(Counter(p.get(field) for p in live).most_common(14))))
            say("category (top 30): %s" % dict(Counter("%s / %s" % (p.get("asset_class"), p.get("category")) for p in live).most_common(30)))
            say("focus (top 30): %s" % dict(Counter(p.get("focus") for p in live).most_common(30)))
            # FMP names against ETF Global issuers, to tell the issuer from the name when ETF Global is gone
            byt = {p.get("composite_ticker"): p for p in live}
            fm = {p.get("symbol"): p for p in prof if p.get("isEtf") in (True, "true", "True") and str(p.get("exchange") or "") in US}
            both = set(byt) & set(fm)
            say("funds in both ETF Global and FMP's US funds: %d; ETF Global only %d; FMP only %d" % (len(both), len(set(byt) - set(fm)), len(set(fm) - set(byt))))
            word = {}
            for t in both:
                w = str(fm[t].get("companyName") or "").split()[:1]
                word.setdefault(w[0] if w else "", Counter())[byt[t].get("issuer")] += 1
            say("first word of FMP's name -> ETF Global issuer (top): %s" % {w: dict(c.most_common(2)) for w, c in sorted(word.items(), key=lambda kv: -sum(kv[1].values()))[:40]})
        except Exception as exc:                # noqa: BLE001
            say("etf global: %s %s" % (type(exc).__name__, str(exc)[:300]))

        r.heading("d. Issuers")
        st, text, secs, _ = get("https://www.ssga.com/bin/v1/ssmp/fund/fundfinder?country=us&language=en&role=intermediary&product=etfs&ui=fund-finder")
        try:
            rows = json.loads(text)["data"]["funds"]["etfs"]["datas"]
            row = next(x for x in rows if x.get("fundTicker") == "SPY")
            say("State Street: %d funds; SPY row: %s" % (len(rows), json.dumps({k: v for k, v in row.items() if k != "documentPdf"})[:1500]))
            say("   documents: %s" % json.dumps(row.get("documentPdf"))[:900])
            say("   domiciles %s; as-of dates %s" % (dict(Counter(x.get("domicile") for x in rows)), dict(Counter(str((x.get("asOfDate") or [None, None])[1]) for x in rows).most_common(4))))
        except Exception as exc:                # noqa: BLE001
            say("State Street %d: %s %s" % (st, type(exc).__name__, str(exc)[:200]))
        url = ("https://www.blackrock.com/varnish-api/blk-one01-product-data/product-data/api/v1/get-fund-document?appSubType=ISHARES&appType=PRODUCT_PAGE"
               "&component=fundDownload&locale=en_US&portfolioId=%s&targetSite=us-ishares&userType=individual")
        for pid, t in (("239726", "IVV"), ("333011", "IBIT")):
            st, raw, secs, hd = get(url % pid, binary=True, timeout=90)
            say("iShares workbook %s: %d, %.2f MB in %.1f s, type %s" % (t, st, len(raw) / 1e6, secs, hd.get("Content-Type")))
            if st == 200:
                text = raw.decode("utf-8", "replace")
                sheets = re.findall(r'<ss:Worksheet ss:Name="([^"]+)"', text) or re.findall(r'Worksheet[^>]*Name="([^"]+)"', text)
                say("   sheets %s" % sheets)
                for nm in ("Holdings", "Historical"):
                    m = re.search(r'Worksheet[^>]*Name="%s".*?</(?:ss:)?Worksheet>' % nm, text, re.S)
                    if m:
                        rws = re.findall(r"<(?:ss:)?Row[^>]*>(.*?)</(?:ss:)?Row>", m.group(0), re.S)
                        out = []
                        for rw in rws[:12 if nm == "Holdings" else 4]:
                            cells = [re.sub(r"<[^>]+>", "", c).strip() for c in re.findall(r"<(?:ss:)?Data[^>]*>(.*?)</(?:ss:)?Data>", rw, re.S)]
                            out.append(" | ".join(cells)[:260])
                        say("   %s: %d rows; %s" % (nm, len(rws), " || ".join(out)[:1500]))
        st, text, secs, hd = get("https://accounts.profunds.com/etfdata/ByFund/TQQQ-historical_nav.csv", headers={"Range": "bytes=0-1500", "Accept-Encoding": "identity"})
        say("ProShares by range: %d, %d bytes, Content-Range %s; %s" % (st, len(text), hd.get("Content-Range"), " || ".join(text.split("\n")[:3])[:500]))
        st, text, secs, _ = get("https://www.direxion.com/holdings/SOXL.csv")
        say("Direxion SOXL: %d; %s" % (st, " || ".join(x[:150] for x in text.split("\n")[:7])))
        inv = {"Origin": "https://www.invesco.com", "Referer": "https://www.invesco.com/"}
        for t in ("RSP", "BKLN", "PDBC"):
            st, text, secs, _ = get("https://dng-api.invesco.com/cache/v1/accounts/en_US/shareclasses/%s/prices?idType=ticker&variationType=priceListing&productType=ETF" % t, headers=inv)
            say("Invesco %s prices: %d %s" % (t, st, " ".join(text.split())[:300]))
        st, text, secs, _ = get("https://www.ftportfolios.com/Retail/Etf/EtfSummary.aspx?Ticker=CIBR")
        if st == 200:
            plain = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", text))
            for word in ("Outstanding Shares", "Closing NAV", "Total Net Assets", "Current Fund Data"):
                i = plain.find(word)
                say("First Trust CIBR '%s': %s" % (word, plain[i:i + 90] if i >= 0 else None))
        st, text, secs, _ = get("https://assets.ark-funds.com/fund-documents/funds-etf-csv/ARK_NEXT_GENERATION_INTERNET_ETF_ARKW_HOLDINGS.csv")
        say("ARK ARKW own file: %d; first data line date: %s" % (st, (text.split("\n")[1].split(",")[0] if st == 200 and "\n" in text else None)))

        r.heading("e. FINRA weekly ATS data")
        fh = {"Accept": "application/json", "Content-Type": "application/json"}
        for label, payload in (("by symbol, newest listed week", {"limit": 4, "compareFilters": [
                {"compareType": "EQUAL", "fieldName": "weekStartDate", "fieldValue": "2026-11-02"}, {"compareType": "EQUAL", "fieldName": "tierIdentifier", "fieldValue": "T1"},
                {"compareType": "EQUAL", "fieldName": "summaryTypeCode", "fieldValue": "ATS_W_SMBL"}]}),
                               ("AAPL by firm", {"limit": 4, "compareFilters": [
                {"compareType": "EQUAL", "fieldName": "weekStartDate", "fieldValue": "2026-11-02"}, {"compareType": "EQUAL", "fieldName": "tierIdentifier", "fieldValue": "T1"},
                {"compareType": "EQUAL", "fieldName": "summaryTypeCode", "fieldValue": "ATS_W_SMBL_FIRM"}, {"compareType": "EQUAL", "fieldName": "issueSymbolIdentifier", "fieldValue": "AAPL"}]}),
                               ("off-exchange non-ATS by symbol", {"limit": 3, "compareFilters": [
                {"compareType": "EQUAL", "fieldName": "weekStartDate", "fieldValue": "2026-11-02"}, {"compareType": "EQUAL", "fieldName": "tierIdentifier", "fieldValue": "T1"},
                {"compareType": "EQUAL", "fieldName": "summaryTypeCode", "fieldValue": "OTC_W_SMBL"}]})):
            st, text, secs, hd = get("https://api.finra.org/data/group/otcMarket/name/weeklySummary", headers=fh, data=json.dumps(payload).encode(), method="POST")
            say("%s: %d, total %s; %s" % (label, st, hd.get("Record-Total") or hd.get("record-total"), " ".join(text.split())[:900]))
        payload = {"limit": 5000, "offset": 0, "compareFilters": [
            {"compareType": "EQUAL", "fieldName": "weekStartDate", "fieldValue": "2026-11-02"}, {"compareType": "EQUAL", "fieldName": "tierIdentifier", "fieldValue": "T1"},
            {"compareType": "EQUAL", "fieldName": "summaryTypeCode", "fieldValue": "ATS_W_SMBL"}]}
        st, text, secs, hd = get("https://api.finra.org/data/group/otcMarket/name/weeklySummary", headers={"Accept": "text/plain", "Content-Type": "application/json"}, data=json.dumps(payload).encode(), method="POST")
        say("a page of 5,000 as text: %d, %.1f KB in %.1f s, total %s; %s" % (st, len(text) / 1024, secs, hd.get("Record-Total") or hd.get("record-total"), " || ".join(text.split("\n")[:2])[:400]))
        r.kv(done=True)


if __name__ == "__main__":
    main()
