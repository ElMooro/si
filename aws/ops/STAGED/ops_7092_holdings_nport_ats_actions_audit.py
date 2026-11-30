"""ops 7092 - audit before building (read-only, re-runnable; nothing is written, no function is invoked).

Khalid, 2026-11-30: holdings from more issuers and every asset class with the dollar flow in and out; per-stock
mutual-fund ownership from N-PORT; FINRA's dark-pool file; a feed of 13D / 13G stakes and Form 4s; the short quarter
history of a stock that changed its identifier.

  1. which issuers' holdings files answer the runner, and what a file looks like (first line, masked)
  2. what the SEC N-PORT bank holds: files, the tables inside the newest, their columns
  3. FINRA: the OTC market data sets our stored access reaches, the weekly ATS summary's fields, three rows
  4. what the site already publishes for dark pools, insiders and 13D filers: age, size, top-level names
  5. EDGAR's form index: how many 13D / 13G / Form 3-4-5 filings a day
  6. Exxon Mobil in the institutions documents: the quarters it has

No secret value, address or security identifier is printed: every line passes a filter.
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import gzip
import io
import json
import re
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-13f-harvest" / "source"))
NAME = "ops_7092_holdings_nport_ats_actions_audit"
LIVE = "justhodl-dashboard-live"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
SECRETS = []
MASKS = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I), r"\1***"), (re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"), "[address]"),
         (re.compile(r"\b[0-9a-fA-F]{20,}\b"), "[hex]"), (re.compile(r"\b(?=[A-Z0-9]*\d)(?=[A-Z0-9]*[A-Z])[A-Z0-9]{9}\b"), "[id9]"), (re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}\d\b"), "[id12]")]

# (issuer, what, url, extra headers). Dates in a name are tried as given; a refusal is a finding, not a failure.
PROBES = [
    ("State Street", "SPY daily holdings workbook", "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/holdings-daily-us-en-spy.xlsx", {}),
    ("State Street", "BIL (Treasury bills) workbook", "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/holdings-daily-us-en-bil.xlsx", {}),
    ("State Street", "JNK (high yield) workbook", "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/holdings-daily-us-en-jnk.xlsx", {}),
    ("First Trust", "FXN holdings page", "https://www.ftportfolios.com/Retail/Etf/EtfHoldings.aspx?Ticker=FXN", {}),
    ("First Trust", "FIXD (bonds) holdings page", "https://www.ftportfolios.com/Retail/Etf/EtfHoldings.aspx?Ticker=FIXD", {}),
    ("Global X", "BOTZ full holdings 27 Nov", "https://assets.globalxetfs.com/funds/holdings/botz_full-holdings_20261127.csv", {}),
    ("Global X", "BOTZ full holdings 30 Nov", "https://assets.globalxetfs.com/funds/holdings/botz_full-holdings_20261130.csv", {}),
    ("Global X", "BOTZ fund page", "https://www.globalxetfs.com/funds/botz/", {}),
    ("ARK", "ARKK holdings file", "https://assets.ark-funds.com/fund-documents/funds-etf-csv/ARK_INNOVATION_ETF_ARKK_HOLDINGS.csv", {}),
    ("Vanguard", "VOO stock holdings (investor api)", "https://investor.vanguard.com/investment-products/etfs/profile/api/VOO/portfolio-holding/stock", {}),
    ("Vanguard", "BND bond holdings (investor api)", "https://investor.vanguard.com/investment-products/etfs/profile/api/BND/portfolio-holding/bond", {}),
    ("Vanguard", "VOO stock holdings (advisors api)", "https://advisors.vanguard.com/web/ecs/fpp-fas-product-details/api/product-details/fas/us/funds/0968/holdings/stock", {}),
    ("Vanguard", "VOO profile page", "https://investor.vanguard.com/investment-products/etfs/profile/voo", {}),
    ("Schwab", "SCHD all-holdings page", "https://www.schwabassetmanagement.com/allholdings/SCHD", {}),
    ("Schwab", "SCHD product page", "https://www.schwabassetmanagement.com/products/schd", {}),
    ("WisdomTree", "DGRW fund page", "https://www.wisdomtree.com/investments/etfs/equity/dgrw", {}),
    ("WisdomTree", "all-holdings endpoint (no id)", "https://www.wisdomtree.com/global/etf-details/modals/all-holdings", {}),
    ("VanEck", "SMH holdings page", "https://www.vaneck.com/us/en/investments/semiconductor-etf-smh/holdings/", {}),
    ("VanEck", "SMH fund page", "https://www.vaneck.com/us/en/investments/semiconductor-etf-smh/", {}),
    ("Invesco", "QQQ holdings download (old address)", "https://www.invesco.com/us/financial-products/etfs/holdings/main/holdings/0?audienceType=Investor&action=download&ticker=QQQ", {}),
    ("Invesco", "QQQ holdings (dng api)", "https://dng-api.invesco.com/cache/v1/accounts/en_US/shareclasses/QQQ/holdings/fund?idType=ticker&interval=monthly&productType=ETF", {"Origin": "https://www.invesco.com", "Referer": "https://www.invesco.com/"}),
    ("JPMorgan", "ETF list page", "https://am.jpmorgan.com/us/en/asset-management/adv/products/etfs/", {}),
    ("Fidelity", "FBCG holdings page", "https://www.fidelity.com/etfs/fidelity-blue-chip-growth-etf", {}),
    ("Dimensional", "DFAC fund page", "https://www.dimensional.com/us-en/funds/dfac/us-core-equity-2-etf", {}),
    ("Avantis", "AVUV holdings file", "https://www.avantisinvestors.com/content/dam/ac/csv/avantis/avuv-holdings.csv", {}),
    ("Avantis", "AVUV fund page", "https://www.avantisinvestors.com/avantis-investments/avantis-u-s-small-cap-value-etf/", {}),
    ("Pacer", "COWZ holdings file", "https://www.paceretfs.com/usbank/live/fsb0.pacer.x330.ATR.NDX_HOLDINGS_COWZ.CSV", {}),
    ("KraneShares", "KWEB holdings file 27 Nov", "https://kraneshares.com/csv/11_27_2026_kweb_holdings.csv", {}),
    ("Xtrackers", "DBEF fund page", "https://etf.dws.com/en-us/DBEF-msci-eafe-hedged-equity-etf/", {}),
    ("Roundhill", "MAGS holdings", "https://www.roundhillinvestments.com/etf/mags/", {}),
    ("YieldMax", "TSLY fund page", "https://www.yieldmaxetfs.com/our-etfs/tsly/", {}),
    ("Simplify", "SVOL holdings file", "https://www.simplify.us/sites/default/files/excel_holdings/SVOL_holdings.csv", {}),
    ("Amplify", "DIVO fund page", "https://amplifyetfs.com/divo/", {}),
    ("Goldman Sachs", "ETF list page", "https://am.gs.com/en-us/advisors/funds/etfs", {}),
    ("PIMCO", "MINT fund page", "https://www.pimco.com/us/en/investments/etf/enhanced-short-maturity-active-exchange-traded-fund/usetf-usd", {}),
    ("Franklin", "FLOT-like fund page", "https://www.franklintempleton.com/investments/options/exchange-traded-funds/products/26356/SINGLCLASS/franklin-ftse-japan-etf/FLJP", {}),
    ("BNY", "BKLC fund page", "https://www.bny.com/investments/us/en/intermediary/products/etf/fund.bny-us-large-cap-core-equity-etf.html", {}),
    ("Capital Group", "CGDV fund page", "https://www.capitalgroup.com/advisor/investments/exchange-traded-funds/details/cgdv", {}),
    ("Janus Henderson", "JAAA fund page", "https://www.janushenderson.com/en-us/advisor/product/jaaa-aaa-clo-etf/", {}),
    ("Innovator", "BUFF fund page", "https://www.innovatoretfs.com/etf/default.aspx?ticker=buff", {}),
    ("Defiance", "QQQY fund page", "https://www.defianceetfs.com/qqqy/", {}),
    ("GraniteShares", "NVDL fund page", "https://graniteshares.com/institutional/us/en-us/etfs/nvdl/", {}),
    ("ProShares", "TQQQ daily holdings file", "https://accounts.profunds.com/etfdata/ByFund/TQQQ-psdlyhld.csv", {}),
    ("Nuveen", "NULV fund page", "https://www.nuveen.com/en-us/exchange-traded-funds/nulv-nuveen-esg-large-cap-value-etf", {}),
    ("American Century", "QGRO holdings file", "https://www.americancentury.com/content/dam/ac/csv/holdings/qgro.csv", {}),
    ("T. Rowe Price", "TCHP fund page", "https://www.troweprice.com/personal-investing/tools/fund-research/TCHP", {}),
    ("VictoryShares", "CDC fund page", "https://www.vcm.com/etfs/victoryshares-us-eq-income-enhanced-volatility-wtd-etf", {}),
    ("Alpha Architect", "QVAL fund page", "https://funds.alphaarchitect.com/qval/", {}),
    ("Tidal / US Bank", "a US Bank fund-holdings file (JEPQ-like path)", "https://www.tidalfg.com/", {}),
]
EXISTING = ["data/dark-pool.json", "data/finra-short.json", "data/warm/finra-full/manifest.json", "data/insider-trades.json", "data/insider-trades-full.json", "data/insider-radar.json",
            "data/insider-clusters.json", "data/insider-aggregate.json", "data/activist-13d.json", "data/activist-filings.json", "data/activist-radar.json",
            "data/etf-issuer-holdings.json", "data/ark-holdings.json", "data/sec-fund-holdings.json", "data/whats-changed.json"]
FORMS = ("4", "4/A", "3", "5", "SC 13D", "SC 13D/A", "SC 13G", "SC 13G/A", "SCHEDULE 13D", "SCHEDULE 13D/A", "SCHEDULE 13G", "SCHEDULE 13G/A", "144", "13F-HR", "N-PORT", "NPORT-P")


def clean(text):
    text = str(text)
    for s in SECRETS:
        if s and len(s) >= 6:
            text = text.replace(s, "***")
    for rx, to in MASKS:
        text = rx.sub(to, text)
    return text


def fetch(url, headers=None, timeout=25, limit=600000):
    h = {"User-Agent": UA, "Accept": "*/*", "Accept-Encoding": "gzip", "Accept-Language": "en-US,en;q=0.9"}
    h.update(headers or {})
    t0 = time.time()
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout) as resp:
            raw = resp.read(limit)
            if resp.headers.get("Content-Encoding") == "gzip":
                try:
                    raw = gzip.decompress(raw)
                except Exception:               # noqa: BLE001 - a cut body
                    pass
            return resp.status, resp.headers.get("Content-Type", ""), raw, time.time() - t0
    except urllib.error.HTTPError as exc:
        return exc.code, exc.headers.get("Content-Type", "") if exc.headers else "", b"", time.time() - t0
    except Exception as exc:                    # noqa: BLE001
        return 0, type(exc).__name__, b"", time.time() - t0


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        def get(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)

        r.heading("7092 - audit before building: issuers' holdings, N-PORT, FINRA ATS, 13D / 13G / Form 4, Exxon's history")

        # ------------------------------------------------------------------ 1
        r.section("1. Issuers' holdings files from the runner")
        answers = Counter()
        for issuer, what, url, hdr in PROBES:
            st, ctype, raw, secs = fetch(url, hdr)
            kind = "workbook" if raw[:2] == b"PK" else ("json" if raw[:1] in (b"{", b"[") else ("page" if b"<html" in raw[:2000].lower() or b"<!doctype" in raw[:200].lower() else ("text" if raw else "-")))
            head = ""
            if kind in ("text", "json") and raw:
                head = raw[:300].decode("utf-8", "replace").replace("\r", " ").replace("\n", " | ")
            elif kind == "page":
                text = raw.decode("utf-8", "replace")
                title = re.search(r"<title[^>]*>(.*?)</title>", text, re.S | re.I)
                links = sorted(set(re.findall(r"""["']([^"']{8,200}\.(?:csv|xlsx|xls)(?:\?[^"']{0,80})?)["']""", text, re.I)))[:6]
                apis = sorted(set(re.findall(r"""["'](/[^"' ]{0,120}(?:holding|Holding)[^"' ]{0,80})["']""", text)))[:6]
                head = "title %r; %d KB; file links %s; holding paths %s; blocked words %s" % (
                    (title.group(1).strip()[:70] if title else None), len(raw) // 1024, links, apis, [w for w in ("captcha", "Access Denied", "Incapsula", "Just a moment", "akamai", "Request unsuccessful") if w.lower() in text.lower()])
            elif kind == "workbook":
                try:
                    names = zipfile.ZipFile(io.BytesIO(raw)).namelist()[:8]
                except Exception as exc:        # noqa: BLE001 - the body was cut at the limit
                    names = ["(cut at %d bytes: %s)" % (len(raw), type(exc).__name__)]
                head = "members %s" % names
            answers[(issuer, st == 200 and kind in ("workbook", "json", "text"))] += 1
            say("%-16s %-38s -> %s %s %s, %d bytes, %.1f s  %s" % (issuer, what[:38], st, kind, ctype[:30], len(raw), secs, head), 1200)
        say("issuers with a file that answers: %s" % sorted({i for (i, ok), n in answers.items() if ok}))
        say("issuers with no file found from these addresses: %s" % sorted({i for (i, ok), n in answers.items() if not ok} - {i for (i, ok), n in answers.items() if ok}))

        # ------------------------------------------------------------------ 2
        r.section("2. The SEC N-PORT bank")
        try:
            man = get("data/warm/sec-datasets/manifest.json")
            say("manifest keys: %s" % sorted(man)[:30])
            sets = man.get("sets") or man.get("files") or {}
            np_files = []
            for k, v in (sets.items() if isinstance(sets, dict) else []):
                if "nport" in str(k).lower():
                    say("nport entry %s: %s" % (k, json.dumps(v)[:900]))
            keys = [(o["Key"], o["Size"]) for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix="sec-datasets/raw/nport/") for o in page.get("Contents", [])]
            np_files = sorted(keys)
            say("raw N-PORT files in the warehouse: %d, %.1f GB; newest %s" % (len(np_files), sum(s for _k, s in np_files) / 1e9, [(k.rsplit("/", 1)[1], round(s / 1e6)) for k, s in np_files[-4:]]))
            der = sorted({o["Key"].split("/derived/nport/")[1].split("/")[0] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix="data/warm/sec-datasets/derived/nport/") for o in page.get("Contents", [])})
            say("quarters read into tables: %d %s" % (len(der), der[-8:]))
            if np_files:
                key, size = np_files[-1]
                # the zip's directory is at its end: read the last megabyte, list the members, then the first bytes of each table
                tail = s3.get_object(Bucket=LIVE, Key=key, Range="bytes=%d-" % max(0, size - 2_000_000))["Body"].read()

                class Ranged(io.RawIOBase):
                    def __init__(self):
                        self.pos = 0

                    def seekable(self):
                        return True

                    def readable(self):
                        return True

                    def seek(self, off, whence=0):
                        self.pos = off if whence == 0 else (self.pos + off if whence == 1 else size + off)
                        return self.pos

                    def tell(self):
                        return self.pos

                    def read(self, n=-1):
                        end = size if n is None or n < 0 else min(size, self.pos + n)
                        if end <= self.pos:
                            return b""
                        start_tail = size - len(tail)
                        if self.pos >= start_tail:
                            data = tail[self.pos - start_tail:end - start_tail]
                        else:
                            data = s3.get_object(Bucket=LIVE, Key=key, Range="bytes=%d-%d" % (self.pos, end - 1))["Body"].read()
                        self.pos += len(data)
                        return data

                zf = zipfile.ZipFile(Ranged())
                say("%s (%.0f MB) holds: %s" % (key.rsplit("/", 1)[1], size / 1e6, [(i.filename, round(i.file_size / 1e6)) for i in zf.infolist()]))
                for i in zf.infolist():
                    if i.filename.lower().endswith(".tsv"):
                        with zf.open(i) as fh:
                            first = fh.read(6000).decode("utf-8", "replace").split("\n")
                        say("  %s columns: %s" % (i.filename, first[0].strip().split("\t")), 2400)
        except Exception as exc:                # noqa: BLE001
            say("N-PORT bank: %s %s" % (type(exc).__name__, str(exc)[:300]))

        # ------------------------------------------------------------------ 3
        r.section("3. FINRA: the OTC market data sets our access reaches")
        try:
            import finra_si as F
            try:
                cid, sec = F._get_credentials()
                SECRETS.extend([str(cid), str(sec)])
            except Exception:                   # noqa: BLE001
                pass
            tok = F.get_access_token()
            SECRETS.append(str(tok))

            def api(path, payload=None):
                url = "https://api.finra.org/" + path
                req = urllib.request.Request(url, data=(json.dumps(payload).encode() if payload is not None else None), method="POST" if payload is not None else "GET",
                                             headers={"Authorization": "Bearer %s" % tok, "Accept": "application/json", "Content-Type": "application/json"})
                try:
                    with urllib.request.urlopen(req, timeout=40) as resp:
                        return resp.status, resp.read(), dict(resp.headers)
                except urllib.error.HTTPError as exc:
                    return exc.code, exc.read()[:400], {}
            st, raw, _h = api("datasets")
            sets_ = json.loads(raw).get("datasets") if st == 200 else []
            otc = sorted(d.get("name") for d in sets_ if str(d.get("group", "")).lower() == "otcmarket" and not str(d.get("name", "")).lower().endswith("mock"))
            say("datasets listed: status %s, %d in all; OTC market (without the mock twins): %s" % (st, len(sets_), otc))
            for name in ("weeklySummary", "weeklySummaryHistoric", "regShoDaily", "otcBlocksSummary", "monthlySummary", "weeklyDownloadDetails", "thresholdListMock"):
                st, raw, _h = api("metadata/group/otcMarket/name/%s" % name)
                if st != 200:
                    say("  %s: metadata status %s %s" % (name, st, raw[:160]))
                    continue
                meta = json.loads(raw)
                say("  %s: %s; fields %s" % (name, str(meta.get("description"))[:160], [(f.get("name"), f.get("type")) for f in meta.get("fields", [])][:40]), 2200)
            for label, payload in (("AAPL, newest weeks", {"limit": 6, "compareFilters": [{"compareType": "EQUAL", "fieldName": "issueSymbolIdentifier", "fieldValue": "AAPL"}],
                                                          "sortFields": ["-weekStartDate"]}),
                                   ("newest week, any symbol", {"limit": 4, "sortFields": ["-weekStartDate"]})):
                st, raw, hdrs = api("data/group/otcMarket/name/weeklySummary", payload)
                say("  weeklySummary %s: status %s, %d bytes, record headers %s" % (label, st, len(raw), {k: v for k, v in hdrs.items() if k.lower().startswith("record")}))
                if st == 200:
                    for row in json.loads(raw)[:6]:
                        say("    %s" % json.dumps(row)[:520])
                else:
                    say("    %s" % raw[:300])
            st, raw, hdrs = api("data/group/otcMarket/name/weeklySummary", {"limit": 3, "compareFilters": [{"compareType": "EQUAL", "fieldName": "tierIdentifier", "fieldValue": "T1"},
                                                                                                         {"compareType": "EQUAL", "fieldName": "summaryTypeCode", "fieldValue": "ATS_W_SMBL"}], "sortFields": ["-weekStartDate"]})
            say("  weeklySummary ATS by symbol, tier 1: status %s, record headers %s; %s" % (st, {k: v for k, v in hdrs.items() if k.lower().startswith("record")}, raw[:600]))
        except Exception as exc:                # noqa: BLE001
            say("FINRA: %s %s" % (type(exc).__name__, str(exc)[:300]))

        # ------------------------------------------------------------------ 4
        r.section("4. What the site already publishes on these subjects")
        for key in EXISTING:
            try:
                h = s3.head_object(Bucket=LIVE, Key=key)
                age = (now - h["LastModified"]).total_seconds() / 3600.0
                line = "%-38s %7.1f KB, written %s (%.0f h ago)" % (key, h["ContentLength"] / 1024, h["LastModified"].strftime("%Y-%m-%d %H:%M"), age)
                if h["ContentLength"] < 30e6:
                    d = get(key)
                    if isinstance(d, dict):
                        line += "; names %s" % [(k, (len(v) if isinstance(v, (list, dict)) else str(v)[:40])) for k, v in list(d.items())[:14]]
                        for k, v in d.items():
                            if isinstance(v, list) and v and isinstance(v[0], dict):
                                line += "; first of %s has %s" % (k, sorted(v[0])[:24])
                                break
                say(line, 1500)
            except Exception as exc:            # noqa: BLE001
                say("%-38s %s" % (key, type(exc).__name__))
        try:
            ei = [o for o in s3.list_objects_v2(Bucket=LIVE, Prefix="edgar-insiders/", MaxKeys=1000).get("Contents", [])]
            say("edgar-insiders/: %d objects in the first page; newest written %s" % (len(ei), max((o["LastModified"] for o in ei), default=None)))
            for pre in ("sec-datasets/raw/insiders/", "sec-datasets/raw/ncen/"):
                ks = sorted((o["Key"], o["Size"]) for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix=pre) for o in page.get("Contents", []))
                say("%s %d files, %.2f GB; newest %s" % (pre, len(ks), sum(s for _k, s in ks) / 1e9, [k.rsplit("/", 1)[1] for k, _s in ks[-3:]]))
        except Exception as exc:                # noqa: BLE001
            say("prefixes: %s" % type(exc).__name__)

        # ------------------------------------------------------------------ 5
        r.section("5. EDGAR's form index: filings a day by form")
        try:
            import lambda_function as H
            q = (now.month - 1) // 3 + 1
            st, raw = H.http(H.INDEX % (now.year, q), timeout=120)
            text = gzip.decompress(raw).decode("latin-1") if raw[:2] == b"\x1f\x8b" else raw.decode("latin-1")
            by_form, by_day = Counter(), {}
            for line in text.splitlines():
                m = re.match(r"^(\S+(?: \S+)*?)\s{2,}.*?\s+(\d{1,10})\s+(\d{4}-\d{2}-\d{2})\s+(edgar/data/\S+)\s*$", line)
                if not m:
                    continue
                form, day = m.group(1), m.group(3)
                by_form[form] += 1
                if form in FORMS:
                    by_day.setdefault(day, Counter())[form] += 1
            say("index status %s, %.1f MB, %d filings this quarter so far; forms of interest %s" % (st, len(raw) / 1e6, sum(by_form.values()), {f: by_form.get(f, 0) for f in FORMS}))
            say("other forms that begin SC or SCHEDULE: %s" % {f: n for f, n in by_form.items() if f.upper().startswith(("SC ", "SCHEDULE")) and f not in FORMS})
            for day in sorted(by_day)[-8:]:
                say("  %s %s" % (day, dict(by_day[day])))
        except Exception as exc:                # noqa: BLE001
            say("form index: %s %s" % (type(exc).__name__, str(exc)[:200]))

        # ------------------------------------------------------------------ 6
        r.section("6. Exxon Mobil in the institutions documents")
        try:
            head = get("data/institutions.json")
            say("quarters on file: %s" % [q_[0] if isinstance(q_, list) else q_.get("period") for q_ in head.get("quarters", [])])
            for t in ("XOM", "AAPL", "CVX"):
                d = get("data/institutions/t/%s.json" % t)
                say("%s: %s quarters %s" % (t, len(d.get("quarters") or []), [(q_[0], q_[1]) for q_ in d.get("quarters") or []]))
            short = Counter()
            stocks = get("data/institutions/stocks.json")
            cols = stocks["columns"]
            big = [dict(zip(cols, row)) for row in stocks["rows"][:400]]
            for s_ in big[:150]:
                try:
                    n = len(get("data/institutions/t/%s.json" % s_["t"]).get("quarters") or [])
                except Exception:               # noqa: BLE001
                    n = -1
                short[n] += 1
                if 0 <= n < 8:
                    say("  short history: %s %s, %d quarters, held $%.0fbn" % (s_["t"], str(s_["n"])[:30], n, (s_["val"] or 0) / 1e9))
            say("the 150 largest holdings by number of quarters on file: %s" % dict(sorted(short.items())))
        except Exception as exc:                # noqa: BLE001
            say("institutions: %s %s" % (type(exc).__name__, str(exc)[:200]))
        r.ok("audit read; nothing was written and no function was invoked")


if __name__ == "__main__":
    main()
