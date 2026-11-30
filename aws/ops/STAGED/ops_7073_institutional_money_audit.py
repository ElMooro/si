"""ops 7073 - read-only audit: what the system holds on ETF flows, ETF holdings and institutional buying / selling,
and which sources answer from the runner. Re-runnable. Nothing is written, nothing is invoked.

Khalid, 2026-11-29 22:04 ET: "add these to my system from as many sources as possible: etf flows and holding and
institutional money and actions buying and selling is extremely important to me and i want to implement it to the fullest".

  A. every published document on the subject: size, age, what is in it
  B. the warehouse: the Polygon bank's ETF Global folders, the SEC data sets bank, the FMP bank's folders
  C. the SEC's newest 13F data set (every filer): tables, columns, counts, and how much of it can be named by ticker
  D. what FMP answers on ETFs, funds, institutions and insiders (status, size, field names; the key is never printed)
  E. does FMP's daily market value of a fund follow the fund's true shares outstanding? (measured against the issuers' own)
  F. free sources asked without a key: issuers' files, the SEC, FINRA, Nasdaq
  G. is the AWS account entitled to any AWS Data Exchange product (ETF Global's listing)?
"""
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import csv
import gzip
import io
import json
import os
import re
import sys
import tempfile
import time
import urllib.error
import urllib.request
import zipfile

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7073_institutional_money_audit"
BUCKET = "justhodl-dashboard-live"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
IDS = re.compile(r"\b(?:[A-Z]{2}[A-Z0-9]{9}\d|[0-9A-Z]{8}\d)\b")          # ISIN- and CUSIP-shaped tokens


def clean(text):
    return ADDR.sub("[address]", MASK.sub(r"\1***", str(text)))


def noid(text):
    return IDS.sub("[id]", clean(text))


def get(url, headers=None, timeout=40, binary=False, limit=None, data=None, method=None):
    """-> (status, body or '', seconds). Never raises."""
    t0 = time.time()
    h = {"User-Agent": UA, "Accept": "*/*", "Accept-Encoding": "gzip"}
    h.update(headers or {})
    try:
        req = urllib.request.Request(url, headers=h, data=data, method=method)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read(limit) if limit else resp.read()
            if resp.headers.get("Content-Encoding") == "gzip":
                try:
                    raw = gzip.decompress(raw)
                except Exception:               # noqa: BLE001  a cut read of a gzip stream
                    try:
                        import zlib
                        raw = zlib.decompressobj(31).decompress(raw)
                    except Exception:           # noqa: BLE001
                        pass
            return resp.status, (raw if binary else raw.decode("utf-8", "replace")), time.time() - t0
    except urllib.error.HTTPError as exc:
        body = b""
        try:
            body = exc.read(600)
        except Exception:                       # noqa: BLE001
            pass
        return exc.code, (body if binary else body.decode("utf-8", "replace")), time.time() - t0
    except Exception as exc:                    # noqa: BLE001
        return 0, (b"" if binary else "%s %s" % (type(exc).__name__, str(exc)[:120])), time.time() - t0


def shape(v, depth=0):
    if isinstance(v, dict):
        return "{%d}" % len(v)
    if isinstance(v, list):
        return "[%d]" % len(v)
    if isinstance(v, str):
        return "'%s'" % v[:26]
    return str(v)[:20]


DOCS = """etf-flows etf-fund-flows provider-fund-flow-research etf-true-flows etf-creations/index etf-shares-history
etf-shares-snapshots/latest etf-global etf-desk etf-desk-research etf-derived etf-holdings-complete etf-holdings-index
etf-flow-hist/_index etf-global-desk-meta flow-lookthrough etf-issuer-holdings etf-holdings-research impact/etf-holdings-index
etf-census etf-census-matrix crypto-etf-flows global-flow-desk global-flow-map-funds cross-asset-flow-state money-flow-state
sector-flow-state share-flows stealth-flow capital-flow capital-flow-radar ici-fund-flows ici-flows leaders
13f-book 13f-tickers 13f-positions 13f-by-ticker 13f-flows-by-ticker 13f-aggregate 13f-desk institutional-positions
institutional-footprint smart-money-13f smart-money-clusters smart-money-holdings smart-money-tracker smart-money whales
13f-clone-alpha 13f-price-divergence sec-fund-holdings sec-money-funds holdings-research ark-holdings
insider-trades insider-trades-full insider-aggregate insider-clusters insider-radar insider-sell-cluster
insider-industry-cluster insider-buyback-confluence insider-buys-enriched edgar-insiders
activist-13d activist-filings activist-radar congress-direct congress-alpha
dark-pool finra-short short-interest short-pressure short-book squeeze-fuel equity-ftd
options-flow options-flow-scanner polygon-options-flow flow-confluence stealth-accumulation accumulation-radar""".split()

FMP_PROBES = [
    ("etf/holdings?symbol=SPY", None),
    ("etf/info?symbol=IVV", None),
    ("etf/sector-weightings?symbol=SPY", None),
    ("etf/country-weightings?symbol=EFA", None),
    ("etf/asset-exposure?symbol=AAPL", None),
    ("etf-list", 400000),
    ("funds/disclosure-holders-latest?symbol=AAPL", None),
    ("funds/disclosure-dates?symbol=VFIAX", None),
    ("funds/disclosure?symbol=VFIAX&year=2026&quarter=2", 600000),
    ("funds/disclosure-holders-search?name=Vanguard", None),
    ("institutional-ownership/latest?page=0&limit=50", None),
    ("institutional-ownership/dates?cik=0001067983", None),
    ("institutional-ownership/extract?cik=0001067983&year=2026&quarter=3", None),
    ("institutional-ownership/extract-analytics/holder?symbol=AAPL&year=2026&quarter=3&page=0&limit=10", None),
    ("institutional-ownership/holder-performance-summary?cik=0001067983&page=0", None),
    ("institutional-ownership/holder-industry-breakdown?cik=0001067983&year=2026&quarter=3", None),
    ("institutional-ownership/symbol-positions-summary?symbol=AAPL&year=2026&quarter=3", None),
    ("institutional-ownership/symbol-positions-summary?symbol=AAPL&year=2026&quarter=2", None),
    ("institutional-ownership/industry-summary?year=2026&quarter=3", None),
    ("insider-trading/latest?page=0&limit=50", None),
    ("insider-trading/statistics?symbol=AAPL", None),
    ("insider-trading/search?symbol=AAPL&page=0&limit=20", None),
    ("acquisition-of-beneficial-ownership?symbol=AAPL", None),
    ("senate-latest?page=0&limit=20", None),
    ("house-latest?page=0&limit=20", None),
    ("shares-float?symbol=IVV", None),
    ("shares-float-all?page=0&limit=200", None),
    ("quote?symbol=IVV", None),
    ("batch-quote?symbols=SPY,IVV,QQQ,TLT,GLD", None),
    ("historical-market-capitalization?symbol=IVV&limit=10", None),
    ("market-capitalization-batch?symbols=SPY,IVV,QQQ", None),
    ("etf-holder-bulk?part=1", 300000),
    ("profile?symbol=IVV", None),
    ("historical-price-eod/light?symbol=IVV&from=2026-11-10&to=2026-11-28", None),
    ("form-thirteen-f?cik=0001067983&date=2026-09-30", None),
    ("mutual-fund-holdings/portfolio-date?symbol=VFIAX", None),
]


def main():
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")
    ssm = boto3.client("ssm", "us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1900])

        def head(key):
            try:
                h = s3.head_object(Bucket=BUCKET, Key=key)
                return h["ContentLength"], h["LastModified"]
            except Exception:                   # noqa: BLE001
                return None, None

        def body(key, limit=None):
            o = s3.get_object(Bucket=BUCKET, Key=key, **({"Range": "bytes=0-%d" % (limit - 1)} if limit else {}))
            raw = o["Body"].read()
            if key.endswith(".gz") and not limit:
                raw = gzip.decompress(raw)
            return raw

        def listing(prefix, cap=200000):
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

        def folders(prefix):
            out, token = [], None
            while True:
                kw = {"Bucket": BUCKET, "Prefix": prefix, "Delimiter": "/", "MaxKeys": 1000}
                if token:
                    kw["ContinuationToken"] = token
                resp = s3.list_objects_v2(**kw)
                out += [p["Prefix"] for p in resp.get("CommonPrefixes", [])]
                token = resp.get("NextContinuationToken")
                if not token:
                    break
            return out

        # ------------------------------------------------------------------ A
        r.heading("A. Published documents")
        for stem in DOCS:
            key = "data/%s.json" % stem
            size, when = head(key)
            if size is None:
                say("-- %-34s absent" % stem)
                continue
            age = (now - when).total_seconds() / 3600
            line = "%-34s %9.1f KB  %7.1f h" % (stem, size / 1024, age)
            if size < 14e6:
                try:
                    doc = json.loads(body(key))
                    if isinstance(doc, dict):
                        gen = doc.get("generated_at") or doc.get("as_of") or doc.get("updated_at") or doc.get("generated") or doc.get("timestamp")
                        ver = doc.get("version") or doc.get("engine_version") or doc.get("schema")
                        keys = ", ".join("%s%s" % (k, shape(v)) for k, v in list(doc.items())[:22])
                        line += " | gen %s v %s | %s" % (str(gen)[:19], str(ver)[:14], keys)
                    else:
                        line += " | list[%d] %s" % (len(doc), shape(doc[0]) if doc else "")
                except Exception as exc:        # noqa: BLE001
                    line += " | unreadable %s" % type(exc).__name__
            say(line[:900])

        # ------------------------------------------------------------------ B
        r.heading("B. The warehouse")
        try:
            say("data/warm/ folders: " + ", ".join(p.split("/")[-2] for p in folders("data/warm/")))
        except Exception as exc:                # noqa: BLE001
            say("warm folders: %s" % exc)
        r.section("Polygon bank (Massive): ETF Global and the ownership / short datasets")
        try:
            pb = [p for p in folders("data/warm/polygon-bank/")]
            say("datasets: " + ", ".join(p.split("/")[-2] for p in pb))
            for p in pb:
                nm = p.split("/")[-2]
                if not re.search(r"etf|flow|short|float|hold|constit|profile|analytic|taxonom|indust", nm):
                    continue
                files = listing(p, cap=30000)
                if not files:
                    say("%s: empty" % nm)
                    continue
                files.sort(key=lambda x: x[2])
                tot = sum(f[1] for f in files)
                say("%s: %d files%s, %.1f MB, written %s .. %s; e.g. %s" % (nm, len(files), "+" if len(files) >= 30000 else "", tot / 1e6,
                    files[0][2].strftime("%Y-%m-%d"), files[-1][2].strftime("%Y-%m-%d %H:%M"), files[-1][0][len(p):]))
                small = [f for f in files if 200 < f[1] < 3e6]
                pick = (small or files)[-1]
                try:
                    doc = json.loads(body(pick[0]))
                    rows = doc if isinstance(doc, list) else (doc.get("results") or doc.get("rows") or doc.get("data") or doc)
                    if isinstance(rows, dict):
                        say("   %s -> dict keys %s" % (pick[0][len(p):], ", ".join("%s%s" % (k, shape(v)) for k, v in list(rows.items())[:26])))
                        inner = next((v for v in rows.values() if isinstance(v, list) and v and isinstance(v[0], dict)), None)
                        if inner:
                            say("   first row fields: " + ", ".join(inner[0].keys()))
                            say("   last row: " + json.dumps({k: v for k, v in inner[-1].items() if not re.search(r"cusip|isin|figi|sedol", k, re.I)})[:700])
                    elif rows and isinstance(rows[0], dict):
                        say("   %s -> %d rows; fields: %s" % (pick[0][len(p):], len(rows), ", ".join(rows[0].keys())))
                        say("   last row: " + json.dumps({k: v for k, v in rows[-1].items() if not re.search(r"cusip|isin|figi|sedol", k, re.I)})[:700])
                except Exception as exc:        # noqa: BLE001
                    say("   sample unreadable: %s %s" % (type(exc).__name__, str(exc)[:100]))
        except Exception as exc:                # noqa: BLE001
            say("polygon bank: %s" % exc)

        r.section("SEC data sets bank")
        newest13f, newest345 = None, None
        try:
            man = json.loads(body("data/warm/sec-datasets/manifest.json"))
            say("generated %s; totals %s" % (man.get("generated_at"), json.dumps(man.get("totals"))[:900]))
            for name, entry in (man.get("sets") or {}).items():
                files = {n: rec for n, rec in (entry.get("files") or {}).items() if "#" not in n}
                banked = sorted(n for n, rec in files.items() if rec.get("key"))
                read = [n for n, rec in files.items() if (rec.get("derived") or {}).get("summary")]
                say("%-9s listed %3d, banked %3d, read %3d; banked names: %s .. %s" % (name, len(files), len(banked), len(read),
                    ", ".join(banked[:2]), ", ".join(banked[-3:])))
                if name == "form13f":
                    dated = []
                    for n in banked:
                        m = re.search(r"-(\d{2})([a-z]{3})(\d{4})_form13f", n)
                        q = re.match(r"(\d{4})q(\d)_form13f", n)
                        if m:
                            dated.append((datetime.strptime(m.group(1) + m.group(2) + m.group(3), "%d%b%Y"), n))
                        elif q:
                            dated.append((datetime(int(q.group(1)), int(q.group(2)) * 3, 28), n))
                    dated.sort()
                    say("   13F files by end date: " + ", ".join("%s" % n for _, n in dated[-6:]))
                    listed = sorted(files)
                    say("   13F listed, not banked: " + ", ".join(n for n in listed if n not in banked)[:600])
                    if dated:
                        newest13f = (dated[-1][1], files[dated[-1][1]]["key"], files[dated[-1][1]].get("bytes") or files[dated[-1][1]].get("size"))
                        prev13f = (dated[-2][1], files[dated[-2][1]]["key"]) if len(dated) > 1 else None
                if name == "insiders" and banked:
                    qs = sorted((n for n in banked if re.match(r"\d{4}q\d", n)))
                    if qs:
                        newest345 = (qs[-1], files[qs[-1]]["key"])
            say("derived keys: " + ", ".join(k for k, _, _ in listing("data/warm/sec-datasets/derived/", cap=400))[:1500])
        except Exception as exc:                # noqa: BLE001
            say("sec bank: %s %s" % (type(exc).__name__, exc))

        r.section("FMP bank and walker folders")
        try:
            for root in ("data/warm/fmp-bank/", "data/warm/fmp/"):
                fs = [p.split("/")[-2] for p in folders(root)]
                say("%s %d folders: %s" % (root, len(fs), ", ".join(fs)[:1700]))
            for nm in ("etf-info", "etf-holdings", "etf-holder", "institutional-ownership", "insider-trading", "etf-sector-weightings", "etf-country-weightings", "shares-float", "profile"):
                fl = listing("data/warm/fmp/%s/" % nm, cap=20000)
                if fl:
                    fl.sort(key=lambda x: x[2])
                    say("fmp/%s: %d files, %.1f MB, newest %s (%s)" % (nm, len(fl), sum(f[1] for f in fl) / 1e6, fl[-1][2].strftime("%Y-%m-%d"), fl[-1][0].split("/")[-1]))
        except Exception as exc:                # noqa: BLE001
            say("fmp folders: %s" % exc)

        r.section("Issuer ledgers, creations feeds, holdings folders")
        for prefix in ("data/etf-creations/", "data/etf-research/ledgers/", "data/etf-issuer-holdings/", "data/etf-flow-hist/", "data/holdings-research/funds/",
                       "data/13f-book/periods/", "data/insider-research/", "audit-private/"):
            try:
                fl = listing(prefix, cap=12000)
                if not fl:
                    say("%s: empty" % prefix)
                    continue
                fl.sort(key=lambda x: x[2])
                say("%s: %d objects%s, %.1f MB, newest %s %s" % (prefix, len(fl), "+" if len(fl) >= 12000 else "", sum(f[1] for f in fl) / 1e6,
                    fl[-1][2].strftime("%Y-%m-%d %H:%M"), fl[-1][0][len(prefix):][:60]))
            except Exception as exc:            # noqa: BLE001
                say("%s: %s" % (prefix, exc))
        try:
            idx = json.loads(body("data/etf-creations/index.json"))
            funds = idx.get("funds") or idx.get("etfs") or idx
            say("creations index: keys %s" % ", ".join("%s%s" % (k, shape(v)) for k, v in list(idx.items())[:12]))
            if isinstance(funds, list) and funds:
                say("   first fund row: %s" % json.dumps(funds[0])[:400])
            ih = json.loads(body("data/etf-issuer-holdings.json"))
            say("issuer holdings doc: keys %s" % ", ".join("%s%s" % (k, shape(v)) for k, v in list(ih.items())[:16]))
            etfs = ih.get("etfs") or ih.get("funds") or {}
            if isinstance(etfs, dict):
                st = Counter((v.get("status") or ("ok" if v.get("n_holdings") or v.get("count") else "?")) for v in etfs.values() if isinstance(v, dict))
                say("   %d funds; status %s; e.g. %s" % (len(etfs), dict(st), json.dumps(next(iter(etfs.values())))[:500]))
            elif isinstance(etfs, list) and etfs:
                say("   %d funds; e.g. %s" % (len(etfs), json.dumps(etfs[0])[:500]))
        except Exception as exc:                # noqa: BLE001
            say("creations / issuer holdings: %s %s" % (type(exc).__name__, exc))

        # ------------------------------------------------------------------ C
        r.heading("C. The SEC's 13F data set, every filer")
        cusip_value = Counter()
        try:
            if not newest13f:
                raise RuntimeError("no banked 13F file found in the manifest")
            say("newest banked: %s (%s bytes)" % (newest13f[0], newest13f[2]))
            tmp = tempfile.mkdtemp()
            path = os.path.join(tmp, "f13.zip")
            s3.download_file(BUCKET, newest13f[1], path)
            zf = zipfile.ZipFile(path)
            for info in zf.infolist():
                with zf.open(info) as fh:
                    hdr = fh.readline().decode("utf-8", "replace").rstrip("\r\n").split("\t")
                say("%-22s %10.1f MB  columns: %s" % (info.filename, info.file_size / 1e6, ", ".join(hdr)[:520]))

            def table(stem):
                info = next(i for i in zf.infolist() if stem in i.filename.upper())
                fh = io.TextIOWrapper(zf.open(info), encoding="utf-8", errors="replace", newline="")
                return csv.DictReader(fh, delimiter="\t", quoting=csv.QUOTE_NONE)

            subs = {}
            for row in table("SUBMISSION"):
                subs[row["ACCESSION_NUMBER"]] = row
            say("submissions %d; types %s" % (len(subs), dict(Counter(s.get("SUBMISSIONTYPE") for s in subs.values()))))
            say("period of report: %s" % dict(Counter(s.get("PERIODOFREPORT") for s in subs.values()).most_common(8)))
            fd = sorted(s.get("FILING_DATE") or "" for s in subs.values())
            say("filing dates as written: first %s, last %s; distinct filers (CIK) %d" % (fd[0], fd[-1], len({s.get("CIK") for s in subs.values()})))
            cover = {}
            for row in table("COVERPAGE"):
                cover[row["ACCESSION_NUMBER"]] = row
            say("cover: report types %s; amendments %s; amendment types %s" % (dict(Counter(c.get("REPORTTYPE") for c in cover.values())),
                dict(Counter(c.get("ISAMENDMENT") for c in cover.values())), dict(Counter(c.get("AMENDMENTTYPE") for c in cover.values()))))
            summ = {}
            for row in table("SUMMARYPAGE"):
                summ[row["ACCESSION_NUMBER"]] = row
            vals = sorted((float(s.get("TABLEVALUETOTAL") or 0) for s in summ.values()), reverse=True)
            say("summary pages %d; table value total: sum %.3e, largest five %s" % (len(summ), sum(vals), ["%.3e" % v for v in vals[:5]]))
            n = 0
            putcall, kinds, figi, acc_rows = Counter(), Counter(), 0, Counter()
            t0 = time.time()
            for row in table("INFOTABLE"):
                n += 1
                acc_rows[row["ACCESSION_NUMBER"]] += 1
                putcall[row.get("PUTCALL") or ""] += 1
                kinds[row.get("SSHPRNAMTTYPE") or ""] += 1
                if row.get("FIGI"):
                    figi += 1
                if not row.get("PUTCALL"):
                    try:
                        cusip_value[row["CUSIP"].upper()] += float(row.get("VALUE") or 0)
                    except ValueError:
                        pass
            say("holdings rows %d (read in %.0f s); put/call %s; kind %s; FIGI filled %.1f%%; filings with rows %d; largest filing %d rows; distinct CUSIPs (no option rows) %d" % (
                n, time.time() - t0, dict(putcall), dict(kinds), 100.0 * figi / max(n, 1), len(acc_rows), max(acc_rows.values()), len(cusip_value)))
            per = Counter()
            for a, k in acc_rows.items():
                per[(subs.get(a) or {}).get("PERIODOFREPORT")] += k
            say("rows by period of report: %s" % dict(per.most_common(6)))
        except Exception as exc:                # noqa: BLE001
            say("13F data set: %s %s" % (type(exc).__name__, exc))

        r.section("Naming the 13F securities by ticker")
        try:
            import fmp_bank
            t0 = time.time()
            prof = fmp_bank.snapshot("profile")
            by_cusip = {}
            etf_rows = 0
            for p in prof or []:
                c = str(p.get("cusip") or "").upper()
                if p.get("isEtf") in (True, "true", "True"):
                    etf_rows += 1
                if c and len(c) == 9:
                    ex = str(p.get("exchange") or p.get("exchangeShortName") or "")
                    prev = by_cusip.get(c)
                    if prev is None or (ex in ("NASDAQ", "NYSE", "AMEX", "CBOE", "BATS", "ARCA") and prev[1] not in ("NASDAQ", "NYSE", "AMEX", "CBOE", "BATS", "ARCA")):
                        by_cusip[c] = (p.get("symbol"), ex)
            say("FMP profile file: %d rows in %.0f s, %d with a CUSIP, %d marked ETF; fields: %s" % (len(prof or []), time.time() - t0, len(by_cusip), etf_rows,
                ", ".join(list((prof or [{}])[0].keys()))[:900]))
            tot = sum(cusip_value.values()) or 1.0
            hit = sum(v for c, v in cusip_value.items() if c in by_cusip)
            say("13F value named by FMP's CUSIP: %.2f%% of dollars, %d of %d CUSIPs" % (100.0 * hit / tot, sum(1 for c in cusip_value if c in by_cusip), len(cusip_value)))
            try:
                master = json.loads(body("data/13f-security-master.json"))
                ids = master.get("identities") or master.get("securities") or master.get("rows") or master
                mk = set()
                if isinstance(ids, dict):
                    for k, v in ids.items():
                        if isinstance(v, dict) and (v.get("ticker") or v.get("symbol")):
                            mk.add(str(v.get("cusip") or k).upper()[:9])
                say("13F security master: keys %s; %d named identities" % (", ".join("%s%s" % (k, shape(v)) for k, v in list(master.items())[:10]), len(mk)))
                both = sum(v for c, v in cusip_value.items() if c in by_cusip or c in mk)
                say("named by FMP or the master: %.2f%% of dollars" % (100.0 * both / tot))
            except Exception as exc:            # noqa: BLE001
                say("master: %s %s" % (type(exc).__name__, exc))
            miss = sorted(((v, c) for c, v in cusip_value.items() if c not in by_cusip), reverse=True)[:1]
            say("unnamed CUSIPs: %d holding %.2f%% of dollars" % (sum(1 for c in cusip_value if c not in by_cusip), 100.0 * (tot - hit) / tot))
            # how FMP marks funds, and whether its fund market value could give shares outstanding
            etfs = [p for p in prof or [] if p.get("isEtf") in (True, "true", "True") and str(p.get("exchange") or "") in ("NASDAQ", "NYSE", "AMEX", "CBOE", "BATS", "ARCA", "NYSE ARCA", "NYSEARCA")]
            say("US-listed funds in FMP's profile file: %d; with a market value: %d; exchanges seen for funds: %s" % (len(etfs),
                sum(1 for p in etfs if (p.get("marketCap") or p.get("mktCap"))), dict(Counter(str(p.get("exchange")) for p in prof or [] if p.get("isEtf") in (True, "true", "True")).most_common(8))))
            for t in ("SPY", "IVV", "QQQ", "TLT", "GLD", "IBIT", "ARKK", "JEPI"):
                p = next((x for x in prof or [] if x.get("symbol") == t), None)
                if p:
                    say("   %s: %s" % (t, json.dumps({k: p.get(k) for k in ("price", "marketCap", "mktCap", "volume", "averageVolume", "isEtf", "isFund", "exchange", "lastDividend") if k in p})))
        except Exception as exc:                # noqa: BLE001
            say("naming: %s %s" % (type(exc).__name__, exc))

        if newest345:
            r.section("The SEC's insider transactions data set (banked, not read yet)")
            try:
                path = os.path.join(tempfile.mkdtemp(), "f345.zip")
                s3.download_file(BUCKET, newest345[1], path)
                zf = zipfile.ZipFile(path)
                say("newest banked: %s" % newest345[0])
                for info in zf.infolist():
                    with zf.open(info) as fh:
                        hdr = fh.readline().decode("utf-8", "replace").rstrip("\r\n").split("\t")
                        k = sum(1 for _ in fh)
                    say("%-26s %8d rows  columns: %s" % (info.filename, k, ", ".join(hdr)[:430]))
            except Exception as exc:            # noqa: BLE001
                say("insiders set: %s %s" % (type(exc).__name__, exc))

        # ------------------------------------------------------------------ D
        r.heading("D. What FMP answers")
        key = None
        try:
            key = ssm.get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
        except Exception as exc:                # noqa: BLE001
            say("no FMP key: %s" % type(exc).__name__)
        fmp_cache = {}
        if key:
            for path, limit in FMP_PROBES:
                url = "https://financialmodelingprep.com/stable/%s%sapikey=%s" % (path, "&" if "?" in path else "?", key)
                st, text, secs = get(url, limit=limit)
                line = "%-98s %3d %8.1f KB %4.1fs" % (path[:98], st, len(text) / 1024, secs)
                try:
                    doc = json.loads(text)
                    rows = doc if isinstance(doc, list) else [doc]
                    fmp_cache[path] = rows
                    if rows and isinstance(rows[0], dict):
                        line += " | %d rows | %s" % (len(rows), ", ".join(rows[0].keys())[:330])
                        line += " | e.g. " + json.dumps({k: v for k, v in rows[0].items() if not re.search(r"cusip|isin|figi", k, re.I)})[:420]
                    else:
                        line += " | %s" % str(doc)[:160]
                except Exception:               # noqa: BLE001
                    line += " | %s" % " ".join(text[:260].split())
                say(line[:1500])
                time.sleep(0.25)

        # ------------------------------------------------------------------ E
        r.heading("E. FMP's fund market value against the issuers' own shares outstanding")
        if key:
            for t in ("IVV", "SPY", "TLT", "GLD", "HACK"):
                try:
                    feed = json.loads(body("data/etf-creations/%s.json" % t))
                    d = feed.get("d") or []
                    sh = (feed.get("series") or {}).get("shares") or []
                    own = dict(zip(d, sh))
                    st, text, _ = get("https://financialmodelingprep.com/stable/historical-market-capitalization?symbol=%s&from=2026-10-20&to=2026-11-28&apikey=%s" % (t, key))
                    mc = {x.get("date"): x.get("marketCap") for x in json.loads(text)} if st == 200 else {}
                    st2, text2, _ = get("https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=%s&from=2026-10-20&to=2026-11-28&apikey=%s" % (t, key))
                    px = {x.get("date"): x.get("price") or x.get("close") for x in json.loads(text2)} if st2 == 200 else {}
                    days = sorted(set(mc) & set(px) & set(own))[-9:]
                    if not days:
                        say("%s: no common days (FMP market value %d days, price %d, issuer %d; newest issuer day %s)" % (t, len(mc), len(px), len(own), d[-1] if d else None))
                        continue
                    say("%s day | issuer shares | FMP value / close | ratio" % t)
                    prev = None
                    for day in days:
                        imp = mc[day] / px[day] if px[day] else None
                        o = own[day]
                        say("   %s | %s | %s | %s%s" % (day, "%.0f" % o if o else None, "%.0f" % imp if imp else None, "%.5f" % (imp / o) if imp and o else None,
                            "" if prev is None or not imp else "   moved: issuer %+.0f, FMP %+.0f" % ((o or 0) - (prev[0] or 0), imp - (prev[1] or 0))))
                        prev = (o, imp)
                    time.sleep(0.3)
                except Exception as exc:        # noqa: BLE001
                    say("%s: %s %s" % (t, type(exc).__name__, str(exc)[:160]))

        # ------------------------------------------------------------------ F
        r.heading("F. Free sources, no key")

        def probe(label, url, headers=None, limit=None, show=None, data=None, method=None, binary=False):
            st, text, secs = get(url, headers=headers, limit=limit, data=data, method=method, binary=binary)
            line = "%-34s %3d %9.1f KB %4.1fs" % (label, st, len(text) / 1024, secs)
            extra = ""
            if st == 200 and show:
                try:
                    extra = show(text)
                except Exception as exc:        # noqa: BLE001
                    extra = "parse: %s %s" % (type(exc).__name__, str(exc)[:120])
            elif st != 200:
                extra = " ".join((text if isinstance(text, str) else "")[:140].split())
            say((line + " | " + str(extra))[:1700])
            return st, text

        def jkeys(text):
            doc = json.loads(text)
            if isinstance(doc, dict):
                out = "dict " + ", ".join("%s%s" % (k, shape(v)) for k, v in list(doc.items())[:14])
                inner = next((v for v in doc.values() if isinstance(v, list) and v and isinstance(v[0], dict)), None)
                if inner is None:
                    for v in doc.values():
                        if isinstance(v, dict):
                            inner = next((w for w in v.values() if isinstance(w, list) and w and isinstance(w[0], dict)), None)
                            if inner:
                                break
                if inner:
                    out += " | %d rows; fields %s | e.g. %s" % (len(inner), ", ".join(list(inner[0].keys())[:40]), json.dumps(inner[0])[:500])
                return out
            if isinstance(doc, list) and doc:
                return "list[%d] %s" % (len(doc), json.dumps(doc[0])[:600])
            return str(doc)[:200]

        def lines(n=6, sep=" || "):
            return lambda text: "%d lines%s%s" % (text.count("\n"), sep, sep.join(x[:230] for x in text.split("\n")[:n]))

        def xlsx_sheets(raw):
            zf = zipfile.ZipFile(io.BytesIO(raw))
            names = [n for n in zf.namelist() if n.startswith("xl/worksheets/")]
            strings = []
            if "xl/sharedStrings.xml" in zf.namelist():
                strings = re.findall(r"<t[^>]*>([^<]*)</t>", zf.read("xl/sharedStrings.xml").decode("utf-8", "replace"))
            return "sheets %d, %d shared strings; first: %s" % (len(names), len(strings), " | ".join(strings[:40]))

        r.section("iShares")
        st, text = probe("screener (all funds)", "https://www.ishares.com/us/product-screener/product-screener-v3.1.jsn?dcrPath=/templatedata/config/product-screener-v3/data/en/us-ishares/ishares-product-screener-backend-config&siteEntryPassthrough=true",
                         show=lambda t: "%d products; one product's fields: %s" % (len(json.loads(t)), ", ".join(list(next(iter(json.loads(t).values())).keys()))[:1300]))
        ish = {}
        try:
            doc = json.loads(text)
            for pid, rec in doc.items():
                tk = rec.get("localExchangeTicker")
                if tk:
                    ish[tk] = (pid, rec)
            for t in ("IVV", "TLT", "IBIT"):
                if t in ish:
                    rec = ish[t][1]
                    say("   %s: %s" % (t, json.dumps({k: rec.get(k) for k in ("portfolioId", "productPageUrl", "navAmount", "navAmountAsOf", "totalNetAssets", "totalNetAssetsFund", "totalNetAssetsAsOf", "sharesOutstanding", "inceptionDate", "aladdinAssetClass", "fees") if k in rec})[:700]))
            say("   funds %d; with net assets %d; fields that look like shares: %s" % (len(ish), sum(1 for _, rec in ish.values() if rec.get("totalNetAssets") or rec.get("totalNetAssetsFund")),
                [k for k in next(iter(doc.values())).keys() if re.search(r"share|unit|outstand", k, re.I)]))
        except Exception as exc:                # noqa: BLE001
            say("   screener parse: %s %s" % (type(exc).__name__, exc))
        if "IVV" in ish:
            base = "https://www.ishares.com" + str(ish["IVV"][1].get("productPageUrl") or "")
            probe("IVV holdings csv", base + "/1467271812596.ajax?fileType=csv&fileName=IVV_holdings&dataType=fund", show=lines(12))
            probe("IVV holdings csv (dated)", base + "/1467271812596.ajax?fileType=csv&fileName=IVV_holdings&dataType=fund&asOfDate=20261120", show=lines(4))
        if "TLT" in ish:
            base = "https://www.ishares.com" + str(ish["TLT"][1].get("productPageUrl") or "")
            probe("TLT holdings csv", base + "/1467271812596.ajax?fileType=csv&fileName=TLT_holdings&dataType=fund", show=lambda t: lines(11)(noid(t)))

        r.section("State Street (SPDR)")
        probe("fund finder", "https://www.ssga.com/bin/v1/ssmp/fund/fundfinder?country=us&language=en&role=intermediary&product=etfs&ui=fund-finder", show=jkeys)
        probe("SPY holdings xlsx", "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/holdings-daily-us-en-spy.xlsx", binary=True, show=xlsx_sheets)
        probe("SPY nav history xlsx", "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/navhist-us-en-spy.xlsx", binary=True, show=xlsx_sheets)
        probe("XLK holdings xlsx", "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/holdings-daily-us-en-xlk.xlsx", binary=True, show=xlsx_sheets)

        r.section("Invesco")
        inv = {"Origin": "https://www.invesco.com", "Referer": "https://www.invesco.com/"}
        probe("QQQ prices", "https://dng-api.invesco.com/cache/v1/accounts/en_US/shareclasses/QQQ/prices?idType=ticker&variationType=priceListing&productType=ETF", headers=inv, show=jkeys)
        probe("QQQ holdings", "https://dng-api.invesco.com/cache/v1/accounts/en_US/shareclasses/QQQ/holdings/fund?idType=ticker&interval=monthly&productType=ETF", headers=inv, show=jkeys)
        probe("QQQ holdings daily", "https://dng-api.invesco.com/cache/v1/accounts/en_US/shareclasses/QQQ/holdings/fund?idType=ticker&productType=ETF", headers=inv, show=jkeys)
        probe("product list", "https://dng-api.invesco.com/cache/v1/accounts/en_US/products?productType=ETF", headers=inv, show=jkeys)
        probe("product list 2", "https://dng-api.invesco.com/cache/v1/accounts/en_US/shareclasses?productType=ETF", headers=inv, show=jkeys)

        r.section("Vanguard")
        probe("fund list", "https://investor.vanguard.com/investment-products/list/funddetail", show=jkeys, limit=3000000)
        probe("VOO holdings", "https://investor.vanguard.com/investment-products/etfs/profile/api/VOO/portfolio-holding/stock", show=jkeys)
        probe("VOO price", "https://investor.vanguard.com/investment-products/etfs/profile/api/VOO/price", show=jkeys)
        probe("VOO profile", "https://investor.vanguard.com/investment-products/etfs/profile/api/VOO/profile", show=jkeys)

        r.section("Other issuers")
        probe("ProShares TQQQ nav history", "https://accounts.profunds.com/etfdata/ByFund/TQQQ-historical_nav.csv", show=lines(4))
        probe("ProShares TQQQ holdings", "https://accounts.profunds.com/etfdata/ByFund/TQQQ-psdlyhld.csv", show=lambda t: lines(8)(noid(t)))
        probe("ProShares all funds nav", "https://accounts.profunds.com/etfdata/all_nav.csv", show=lines(4))
        probe("Direxion SOXL holdings", "https://www.direxion.com/holdings/SOXL.csv", show=lambda t: lines(9)(noid(t)))
        probe("Global X BOTZ holdings", "https://assets.globalxetfs.com/funds/holdings/botz_full-holdings_20261127.csv", show=lambda t: lines(6)(noid(t)))
        probe("ARK (arkfunds.io) ARKK", "https://arkfunds.io/api/v2/etf/holdings?symbol=ARKK", show=jkeys)
        probe("ARK own csv", "https://assets.ark-funds.com/fund-documents/funds-etf-csv/ARK_INNOVATION_ETF_ARKK_HOLDINGS.csv", show=lambda t: lines(5)(noid(t)))
        probe("First Trust CIBR holdings", "https://www.ftportfolios.com/Retail/Etf/EtfHoldings.aspx?Ticker=CIBR", show=lambda t: "html %d bytes; rows %d" % (len(t), t.count("<tr")))
        probe("First Trust list", "https://www.ftportfolios.com/Retail/etf/etflist.aspx", show=lambda t: "html %d bytes; fund links %d" % (len(t), len(set(re.findall(r"EtfSummary\.aspx\?Ticker=([A-Z]+)", t)))))
        probe("WisdomTree DGRW", "https://www.wisdomtree.com/investments/etfs/equity/dgrw", show=lambda t: "html %d bytes" % len(t), limit=200000)
        probe("VanEck SMH holdings", "https://www.vaneck.com/Main/HoldingsBlock/GetContent/?blockid=276857&pageid=250273&ticker=SMH", show=lambda t: "len %d" % len(t), limit=200000)
        probe("JPMorgan JEPI", "https://am.jpmorgan.com/us/en/asset-management/adv/products/jpmorgan-equity-premium-income-etf-etf-shares-46641q332", show=lambda t: "html %d bytes" % len(t), limit=200000)
        probe("Schwab SCHD", "https://www.schwabassetmanagement.com/products/schd", show=lambda t: "html %d bytes" % len(t), limit=200000)
        probe("Dimensional DFAC", "https://www.dimensional.com/us-en/funds/dfac/etf", show=lambda t: "html %d bytes" % len(t), limit=200000)
        probe("Avantis AVUV holdings", "https://www.avantisinvestors.com/avantis-investments/avantis-us-small-cap-value-etf/", show=lambda t: "html %d bytes; csv links %s" % (len(t), re.findall(r"[\w/\-.]+holdings[\w\-.]*\.csv", t)[:3]), limit=400000)

        r.section("Nasdaq (website API)")
        nh = {"Accept": "application/json, text/plain, */*", "Origin": "https://www.nasdaq.com", "Referer": "https://www.nasdaq.com/"}
        probe("ETF screener, all", "https://api.nasdaq.com/api/screener/etf?download=true", headers=nh, show=jkeys)
        probe("AAPL institutional holdings", "https://api.nasdaq.com/api/company/AAPL/institutional-holdings?limit=10&type=TOTAL&sortColumn=marketValue&sortOrder=DESC", headers=nh,
              show=lambda t: json.dumps(json.loads(t).get("data"))[:1500])
        probe("AAPL insider trades", "https://api.nasdaq.com/api/company/AAPL/insider-trades?limit=10&type=ALL&sortColumn=lastDate&sortOrder=DESC", headers=nh,
              show=lambda t: json.dumps(json.loads(t).get("data"))[:900])
        probe("SPY summary", "https://api.nasdaq.com/api/quote/SPY/summary?assetclass=etf", headers=nh, show=lambda t: json.dumps(json.loads(t).get("data"))[:900])

        r.section("FINRA")
        fh = {"Accept": "application/json", "Content-Type": "application/json"}
        q = json.dumps({"limit": 5, "compareFilters": [{"compareType": "EQUAL", "fieldName": "issueSymbolIdentifier", "fieldValue": "AAPL"}],
                        "sortFields": ["-weekStartDate"]}).encode()
        probe("ATS weekly summary (AAPL)", "https://api.finra.org/data/group/otcMarket/name/weeklySummary", headers=fh, data=q, method="POST", show=lambda t: t[:1300])
        q2 = json.dumps({"limit": 5, "sortFields": ["-weekStartDate"]}).encode()
        probe("ATS weekly summary (newest)", "https://api.finra.org/data/group/otcMarket/name/weeklySummary", headers=fh, data=q2, method="POST", show=lambda t: t[:900])
        probe("weekly download details", "https://api.finra.org/data/group/otcMarket/name/weeklyDownloadDetails", headers=fh, data=json.dumps({"limit": 6, "sortFields": ["-weekStartDate"]}).encode(), method="POST", show=lambda t: t[:900])
        probe("ATS block summary", "https://api.finra.org/data/group/otcMarket/name/blockSummary", headers=fh, data=json.dumps({"limit": 3}).encode(), method="POST", show=lambda t: t[:700])
        probe("short interest (consolidated)", "https://api.finra.org/data/group/otcMarket/name/consolidatedShortInterest", headers=fh,
              data=json.dumps({"limit": 3, "compareFilters": [{"compareType": "EQUAL", "fieldName": "symbolCode", "fieldValue": "AAPL"}], "sortFields": ["-settlementDate"]}).encode(), method="POST", show=lambda t: t[:1100])
        probe("short volume (reg SHO daily)", "https://api.finra.org/data/group/otcMarket/name/regShoDaily", headers=fh,
              data=json.dumps({"limit": 3, "compareFilters": [{"compareType": "EQUAL", "fieldName": "securitiesInformationProcessorSymbolIdentifier", "fieldValue": "AAPL"}], "sortFields": ["-tradeReportDate"]}).encode(), method="POST", show=lambda t: t[:900])
        for d in (16, 13, 14):
            st, _ = probe("short interest file 11-%d" % d, "https://cdn.finra.org/equity/otcmarket/biweekly/shrt202611%02d.csv" % d, show=lines(3), limit=400000)
            if st == 200:
                break
        probe("margin statistics", "https://www.finra.org/sites/default/files/2021-03/margin-statistics.xlsx", binary=True, show=lambda b: "%d bytes" % len(b))

        r.section("The SEC")
        try:
            import edgar
            sec = {"User-Agent": edgar.USER_AGENT, "Accept-Encoding": "gzip"}
            st, text, secs = get("https://www.sec.gov/data-research/sec-markets-data", headers=sec)
            links = sorted(set(re.findall(r'href="(/data-research/sec-markets-data/[a-z0-9\-]+)"', text)))
            say("data sets pages %d (%d): %s" % (st, len(links), ", ".join(x.split("/")[-1] for x in links)))
            time.sleep(0.3)
            st, raw, secs = get("https://www.sec.gov/Archives/edgar/full-index/2026/QTR4/form.gz", headers={"User-Agent": edgar.USER_AGENT}, binary=True, timeout=90)
            say("EDGAR form index 2026 Q4: %d, %.1f MB in %.1f s" % (st, len(raw) / 1e6, secs))
            if st == 200:
                try:
                    txt = gzip.decompress(raw).decode("latin-1")
                except Exception:               # noqa: BLE001
                    txt = raw.decode("latin-1")
                forms, last = Counter(), {}
                since = Counter()
                for ln in txt.split("\n"):
                    m = re.match(r"^(\S+(?: \S+)*?)\s{2,}.*?\s(\d{4}-\d{2}-\d{2})\s+(edgar/data/\S+)\s*$", ln)
                    if not m:
                        continue
                    f, d = m.group(1), m.group(2)
                    forms[f] += 1
                    if d > last.get(f, ""):
                        last[f] = d
                    if f in ("13F-HR", "13F-HR/A") and d >= "2026-10-01":
                        since[d[:7]] += 1
                want = [f for f in forms if re.match(r"^(13F|SC 13[DG]|SCHEDULE 13[DG]|4$|4/A|3$|5$|144|NPORT|N-PORT|N-CEN|N-MFP|N-PX|13H|SHO|D$|D/A)", f)]
                say("forms: " + ", ".join("%s %d (to %s)" % (f, forms[f], last[f]) for f in sorted(want)))
                say("13F-HR and amendments by month filed: %s; index lines %d" % (dict(since), sum(forms.values())))
        except Exception as exc:                # noqa: BLE001
            say("SEC: %s %s" % (type(exc).__name__, str(exc)[:200]))

        # ------------------------------------------------------------------ G
        r.heading("G. AWS Data Exchange")
        try:
            dx = boto3.client("dataexchange", "us-east-1")
            sets = dx.list_data_sets(Origin="ENTITLED").get("DataSets", [])
            say("entitled data sets: %d %s" % (len(sets), [s.get("Name") for s in sets][:12]))
        except Exception as exc:                # noqa: BLE001
            say("not readable with this role: %s %s" % (type(exc).__name__, str(exc)[:160]))
        r.kv(done=True)


if __name__ == "__main__":
    main()
