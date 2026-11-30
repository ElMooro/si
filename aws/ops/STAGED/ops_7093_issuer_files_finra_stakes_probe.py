"""ops 7093 - second look before the parsers are written (read-only, re-runnable; nothing written, nothing invoked).

  1. the shape of each issuer's holdings file that answered in ops 7092: header and two lines (identifier columns
     dropped before anything is printed), for an equity fund and a bond fund where the issuer has both
  2. Vanguard and VanEck once more, by other addresses
  3. FINRA: the weeks on offer, and the weekly summary asked the way the service wants (week and tier as equals)
  4. what the FINRA bank (justhodl-finra-full) already keeps in the warehouse
  5. a Schedule 13D and a Schedule 13G as filed since 2025: the tags of the document, and the stake's own fields
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import gzip
import http.cookiejar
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
NAME = "ops_7093_issuer_files_finra_stakes_probe"
LIVE = "justhodl-dashboard-live"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
SECRETS = []
MASKS = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I), r"\1***"), (re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"), "[address]"),
         (re.compile(r"\b[0-9a-fA-F]{20,}\b"), "[hex]"), (re.compile(r"\b(?=[A-Z0-9]*\d)(?=[A-Z0-9]*[A-Z])[A-Z0-9]{9}\b"), "[id9]"), (re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}\d\b"), "[id12]"),
         (re.compile(r"\b(?=[A-Z0-9]*\d)(?=[A-Z0-9]*[B-DF-HJ-NP-TV-Z])[B-DF-HJ-NP-TV-Z0-9]{7}\b"), "[id7]")]
ID_COL = re.compile(r"cusip|isin|sedol|figi|identifier|\blei\b", re.I)
JAR = http.cookiejar.CookieJar()
OPENER = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(JAR))


def clean(text):
    text = str(text)
    for s in SECRETS:
        if s and len(s) >= 6:
            text = text.replace(s, "***")
    for rx, to in MASKS:
        text = rx.sub(to, text)
    return text


def fetch(url, headers=None, timeout=30, limit=8_000_000, cookies=False):
    h = {"User-Agent": UA, "Accept": "*/*", "Accept-Encoding": "gzip", "Accept-Language": "en-US,en;q=0.9"}
    h.update(headers or {})
    try:
        opener = OPENER.open if cookies else urllib.request.urlopen
        with opener(urllib.request.Request(url, headers=h), timeout=timeout) as resp:
            raw = resp.read(limit)
            if resp.headers.get("Content-Encoding") == "gzip":
                try:
                    raw = gzip.decompress(raw)
                except Exception:               # noqa: BLE001
                    pass
            return resp.status, resp.headers.get("Content-Type", ""), raw
    except urllib.error.HTTPError as exc:
        return exc.code, "", b""
    except Exception as exc:                    # noqa: BLE001
        return 0, type(exc).__name__, b""


def xlsx_rows(raw, limit=40):
    """The first sheet of a workbook as rows of text (shared strings resolved), without any library."""
    zf = zipfile.ZipFile(io.BytesIO(raw))
    shared = []
    if "xl/sharedStrings.xml" in zf.namelist():
        for si in re.findall(r"<si>(.*?)</si>", zf.read("xl/sharedStrings.xml").decode("utf-8", "replace"), re.S):
            shared.append("".join(re.findall(r"<t[^>]*>(.*?)</t>", si, re.S)))
    sheet = sorted(n for n in zf.namelist() if n.startswith("xl/worksheets/sheet"))[0]
    rows = []
    for row in re.findall(r"<row[^>]*>(.*?)</row>", zf.read(sheet).decode("utf-8", "replace"), re.S):
        cells = []
        for attrs, body in re.findall(r"<c([^>]*?)(?:/>|>(.*?)</c>)", row, re.S):
            v = re.search(r"<v>(.*?)</v>", body or "", re.S)
            inline = re.search(r"<t[^>]*>(.*?)</t>", body or "", re.S)
            val = v.group(1) if v else (inline.group(1) if inline else "")
            if 't="s"' in attrs and v:
                val = shared[int(val)] if int(val) < len(shared) else ""
            cells.append(val)
        rows.append(cells)
        if len(rows) >= limit:
            break
    return rows, zf.namelist()


def no_id_cols(header, row):
    return [c for h, c in zip(header, row) if not ID_COL.search(str(h))]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text, limit=1500):
            r.log(clean(text)[:limit])

        r.heading("7093 - the shape of the files, FINRA asked properly, a 13D and a 13G as filed")

        # ------------------------------------------------------------------ 1
        r.section("1. Issuers' files: header and two lines, identifier columns dropped")
        for label, url in (("State Street SPY", "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/holdings-daily-us-en-spy.xlsx"),
                           ("State Street JNK (bonds)", "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/holdings-daily-us-en-jnk.xlsx"),
                           ("State Street BIL (bills)", "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/holdings-daily-us-en-bil.xlsx"),
                           ("State Street GLD (gold)", "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/holdings-daily-us-en-gld.xlsx"),
                           ("State Street SPDW (international)", "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/holdings-daily-us-en-spdw.xlsx")):
            st, _ct, raw = fetch(url)
            if st != 200 or raw[:2] != b"PK":
                say("%s: status %s, %d bytes" % (label, st, len(raw)))
                continue
            rows, members = xlsx_rows(raw, 14)
            at = next((i for i, c in enumerate(rows) if len(c) >= 4 and any(x in ("Name", "Ticker", "Weight") for x in c)), None)
            say("%s: %d KB, sheets %s" % (label, len(raw) // 1024, [m for m in members if "worksheets" in m]))
            for i, c in enumerate(rows[:(at or 5) + 3]):
                say("    %s" % (no_id_cols(rows[at], c) if at is not None and i > at else [x for x in c if x][:8]), 500)
            if at is not None:
                say("    columns: %s" % rows[at])
        for label, url in (("Global X BOTZ", "https://assets.globalxetfs.com/funds/holdings/botz_full-holdings_20261127.csv"), ("Global X CLIP (bills)", "https://assets.globalxetfs.com/funds/holdings/clip_full-holdings_20261127.csv"),
                           ("ARK ARKK", "https://assets.ark-funds.com/fund-documents/funds-etf-csv/ARK_INNOVATION_ETF_ARKK_HOLDINGS.csv"),
                           ("KraneShares KWEB", "https://kraneshares.com/csv/11_27_2026_kweb_holdings.csv"),
                           ("ProShares TQQQ", "https://accounts.profunds.com/etfdata/ByFund/TQQQ-psdlyhld.csv"), ("ProShares TBT (bonds)", "https://accounts.profunds.com/etfdata/ByFund/TBT-psdlyhld.csv"),
                           ("YieldMax TSLY (Tidal)", "https://yieldmaxetfs.com/wp-content/uploads/funds/TSLY/TidalFG_Holdings_TSLY.csv"),
                           ("Innovator (all funds)", "https://www.innovatoretfs.com/etf/xt_holdings.csv")):
            st, ct, raw = fetch(url)
            lines = raw.decode("utf-8-sig", "replace").replace("\r", "").split("\n")
            say("%s: status %s %s, %d KB, %d lines" % (label, st, ct[:24], len(raw) // 1024, len(lines)))
            head_at = next((i for i, ln in enumerate(lines[:12]) if ln.count(",") >= 4 and re.search(r"ticker|name|weight|shares", ln, re.I)), 0)
            import csv as _csv
            parsed = list(_csv.reader(lines[:head_at + 4]))
            for i, c in enumerate(parsed):
                say("    %s" % (no_id_cols(parsed[head_at], c) if i > head_at else c[:12]), 500)
        st, ct, raw = fetch("https://dng-api.invesco.com/cache/v1/accounts/en_US/shareclasses/QQQ/holdings/fund?idType=ticker&interval=monthly&productType=ETF",
                            {"Origin": "https://www.invesco.com", "Referer": "https://www.invesco.com/"})
        try:
            doc = json.loads(raw)
            say("Invesco QQQ: status %s; top names %s; a holding's names %s" % (st, {k: (v if not isinstance(v, (list, dict)) else len(v)) for k, v in doc.items() if not ID_COL.search(k)},
                                                                               sorted(k for k in doc["holdings"][0] if not ID_COL.search(k))))
            say("    first holding: %s" % {k: v for k, v in doc["holdings"][0].items() if not ID_COL.search(k)}, 700)
            for t in ("BKLN", "PGX", "DBC"):
                st2, _c, raw2 = fetch("https://dng-api.invesco.com/cache/v1/accounts/en_US/shareclasses/%s/holdings/fund?idType=ticker&interval=monthly&productType=ETF" % t,
                                      {"Origin": "https://www.invesco.com", "Referer": "https://www.invesco.com/"})
                d2 = json.loads(raw2) if st2 == 200 and raw2[:1] == b"{" else {}
                say("Invesco %s: status %s, %s holdings, as of %s; types %s; first %s" % (t, st2, len(d2.get("holdings") or []), d2.get("effectiveBusinessDate"),
                                                                                       dict(Counter(h.get("securityTypeName") for h in d2.get("holdings") or []).most_common(6)),
                                                                                       {k: v for k, v in ((d2.get("holdings") or [{}])[0]).items() if not ID_COL.search(k)}), 900)
        except Exception as exc:                # noqa: BLE001
            say("Invesco: %s %s" % (type(exc).__name__, str(exc)[:160]))
        for t in ("FXN", "FIXD"):
            st, _ct, raw = fetch("https://www.ftportfolios.com/Retail/Etf/EtfHoldings.aspx?Ticker=%s" % t)
            text = raw.decode("utf-8", "replace")
            asof = re.search(r"Holdings of the Fund as of\s*([0-9/]+)", text)
            grid = re.search(r'<table[^>]*id="[^"]*(?:Holdings|Grid)[^"]*"[^>]*>(.*?)</table>', text, re.S | re.I)
            rows = re.findall(r"<tr[^>]*>(.*?)</tr>", grid.group(1) if grid else "", re.S)
            cells = [[re.sub(r"<[^>]+>|&nbsp;", " ", c).strip() for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", row, re.S)] for row in rows[:4]]
            say("First Trust %s: status %s, %d KB, as of %s, table found %s, %d rows" % (t, st, len(raw) // 1024, asof and asof.group(1), bool(grid), len(rows)))
            for i, c in enumerate(cells):
                say("    %s" % (no_id_cols(cells[0], c) if i else c), 500)
            if not grid:
                say("    tables on the page: %s" % re.findall(r'<table[^>]*id="([^"]+)"', text)[:12])

        # ------------------------------------------------------------------ 2
        r.section("2. Vanguard and VanEck by other addresses")
        for label, url, hdr, ck in (
                ("Vanguard old public api (fund 0968 stock)", "https://api.vanguard.com/rs/ire/01/ind/fund/0968/portfolio-holding/stock.json?start=1&count=5", {"Referer": "https://investor.vanguard.com/"}, False),
                ("Vanguard investor api with paging", "https://investor.vanguard.com/investment-products/etfs/profile/api/VOO/portfolio-holding/stock?start=1&count=5", {"Referer": "https://investor.vanguard.com/investment-products/etfs/profile/voo"}, True),
                ("Vanguard vmf api", "https://investor.vanguard.com/vmf/api/VOO/portfolio-holding/stock", {"Referer": "https://investor.vanguard.com/"}, True),
                ("Vanguard institutional product api", "https://institutional.vanguard.com/investments/detailsApi/portfolio-holding/0968/stock", {}, True),
                ("Vanguard advisors holdings page", "https://advisors.vanguard.com/investments/products/voo/vanguard-sp-500-etf", {}, True),
                ("Vanguard price/overview api", "https://investor.vanguard.com/investment-products/etfs/profile/api/VOO/overview", {}, True),
                ("VanEck SMH holdings (cookies kept)", "https://www.vaneck.com/us/en/investments/semiconductor-etf-smh/holdings/", {}, True),
                ("VanEck holdings download", "https://www.vaneck.com/us/en/investments/semiconductor-etf-smh/downloads/holdings/", {}, True),
                ("Schwab holdings csv guess", "https://www.schwabassetmanagement.com/sites/g/files/eyrktu361/files/product_files/SCHD/SCHD_FundHoldings_2026-11-27.CSV", {}, True),
                ("WisdomTree fund page (cookies kept)", "https://www.wisdomtree.com/investments/etfs/equity/dgrw", {}, True)):
            st, ct, raw = fetch(url, hdr, cookies=ck)
            say("%-44s -> %s %s, %d bytes; %s" % (label, st, ct[:28], len(raw), raw[:220].decode("utf-8", "replace").replace("\n", " ")), 700)

        # ------------------------------------------------------------------ 3
        r.section("3. FINRA's weekly summary, asked with week and tier as equals")
        try:
            import finra_si as F
            try:
                SECRETS.extend(str(x) for x in F._get_credentials())
            except Exception:                   # noqa: BLE001
                pass
            tok = F.get_access_token()
            SECRETS.append(str(tok))

            def api(path, payload=None):
                req = urllib.request.Request("https://api.finra.org/" + path, data=(json.dumps(payload).encode() if payload is not None else None), method="POST" if payload is not None else "GET",
                                             headers={"Authorization": "Bearer %s" % tok, "Accept": "application/json", "Content-Type": "application/json"})
                try:
                    with urllib.request.urlopen(req, timeout=60) as resp:
                        return resp.status, resp.read(), dict(resp.headers)
                except urllib.error.HTTPError as exc:
                    return exc.code, exc.read()[:500], {}
            st, raw, hdrs = api("data/group/otcMarket/name/weeklyDownloadDetails", {"limit": 2000})
            weeks = json.loads(raw) if st == 200 else []
            say("weeks on offer: status %s, %d rows; types %s" % (st, len(weeks), dict(Counter((w.get("tierIdentifier"), w.get("summaryTypeCode")) for w in weeks).most_common(20))))
            newest = {}
            for w in weeks:
                k = (w.get("tierIdentifier"), w.get("summaryTypeCode"))
                if w.get("weekStartDate", "") > newest.get(k, ("",))[0]:
                    newest[k] = (w.get("weekStartDate"), w.get("lastUpdateDate"))
            say("newest week of each: %s" % {"%s %s" % k: v for k, v in sorted(newest.items(), key=str)}, 2200)
            say("oldest week on offer: %s" % min((w.get("weekStartDate") for w in weeks), default=None))
            for tier, kind in (("T1", "ATS_W_SMBL"), ("T1", "OTC_W_SMBL"), ("T2", "ATS_W_SMBL"), ("OTC", "ATS_W_SMBL"), ("T1", "ATS_W_SMBL_FIRM")):
                wk = (newest.get((tier, kind)) or (None,))[0]
                if not wk:
                    say("  %s %s: no week listed" % (tier, kind))
                    continue
                t0 = time.time()
                st, raw, hdrs = api("data/group/otcMarket/name/weeklySummary", {"limit": 5000, "compareFilters": [
                    {"compareType": "EQUAL", "fieldName": "weekStartDate", "fieldValue": wk}, {"compareType": "EQUAL", "fieldName": "tierIdentifier", "fieldValue": tier},
                    {"compareType": "EQUAL", "fieldName": "summaryTypeCode", "fieldValue": kind}]})
                rows = json.loads(raw) if st == 200 else []
                say("  %s %s week %s: status %s, %d rows in %.1f s, %d KB, record headers %s" % (tier, kind, wk, st, len(rows), time.time() - t0, len(raw) // 1024, {k: v for k, v in hdrs.items() if k.lower().startswith("record")}))
                for row in sorted(rows, key=lambda x: -(x.get("totalWeeklyShareQuantity") or 0))[:3]:
                    say("      %s" % json.dumps({k: row.get(k) for k in ("issueSymbolIdentifier", "issueName", "marketParticipantName", "MPID", "totalWeeklyTradeCount", "totalWeeklyShareQuantity", "totalNotionalSum", "productTypeCode", "lastUpdateDate")}))
                if st != 200:
                    say("      %s" % raw[:300])
            st, raw, hdrs = api("data/group/otcMarket/name/weeklySummaryHistoric", {"limit": 3, "compareFilters": [
                {"compareType": "EQUAL", "fieldName": "weekStartDate", "fieldValue": "2025-06-02"}, {"compareType": "EQUAL", "fieldName": "tierIdentifier", "fieldValue": "T1"},
                {"compareType": "EQUAL", "fieldName": "summaryTypeCode", "fieldValue": "ATS_W_SMBL"}]})
            say("  historic, week of 2025-06-02: status %s, %s; %s" % (st, {k: v for k, v in hdrs.items() if k.lower().startswith("record")}, raw[:260]))
        except Exception as exc:                # noqa: BLE001
            say("FINRA: %s %s" % (type(exc).__name__, str(exc)[:300]))

        # ------------------------------------------------------------------ 4
        r.section("4. What the FINRA bank keeps")
        try:
            sizes, newest_key = Counter(), {}
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix="data/warm/finra-full/"):
                for o in page.get("Contents", []):
                    parts = o["Key"].split("/")
                    top = "/".join(parts[3:5])
                    sizes[top] += o["Size"]
                    if o["Key"] > newest_key.get(top, ""):
                        newest_key[top] = o["Key"]
            for top, size in sizes.most_common(40):
                say("  %-52s %8.1f MB; e.g. %s" % (top, size / 1e6, newest_key[top].split("finra-full/")[1]))
            man = json.loads(s3.get_object(Bucket=LIVE, Key="data/warm/finra-full/manifest.json")["Body"].read())
            say("manifest: %s" % json.dumps(man)[:900])
        except Exception as exc:                # noqa: BLE001
            say("FINRA bank: %s %s" % (type(exc).__name__, str(exc)[:200]))

        # ------------------------------------------------------------------ 5
        r.section("5. A Schedule 13D and a Schedule 13G as filed")
        try:
            import lambda_function as H
            q = (now.month - 1) // 3 + 1
            st, raw = H.http(H.INDEX % (now.year, q), timeout=120)
            text = gzip.decompress(raw).decode("latin-1") if raw[:2] == b"\x1f\x8b" else raw.decode("latin-1")
            picks = {}
            for line in text.splitlines():
                m = re.match(r"^(SCHEDULE 13[DG](?:/A)?)\s{2,}(.*?)\s{2,}(\d{1,10})\s+(\d{4}-\d{2}-\d{2})\s+(edgar/data/\S+)\s*$", line)
                if m and m.group(4) >= "2026-11-20":
                    picks.setdefault(m.group(1), []).append((m.group(4), m.group(2).strip(), m.group(5)))
            for form in ("SCHEDULE 13D", "SCHEDULE 13D/A", "SCHEDULE 13G", "SCHEDULE 13G/A"):
                for filed, company, path in sorted(picks.get(form, []), reverse=True)[:2]:
                    st, body = H.http(H.ARCHIVE + path, timeout=60)
                    doc = body.decode("utf-8", "replace")
                    hdr = {k: (re.search(r"^%s:\s*(.+)$" % re.escape(k), doc, re.M) or [None, None])[1] for k in ("CONFORMED SUBMISSION TYPE", "FILED AS OF DATE", "DATE AS OF CHANGE")}
                    subj = re.search(r"SUBJECT COMPANY:.*?COMPANY CONFORMED NAME:\s*(.+?)\n.*?CENTRAL INDEX KEY:\s*(\d+)", doc, re.S)
                    filer = re.findall(r"FILED BY:.*?COMPANY CONFORMED NAME:\s*(.+?)\n", doc, re.S)
                    docs = re.findall(r"<TYPE>([^\n]+)\n<SEQUENCE>\d+\n<FILENAME>([^\n]+)", doc)
                    say("%s filed %s (index name %s): status %s, %d KB; header %s; subject %s; filed by %s; documents %s" % (
                        form, filed, company[:40], st, len(body) // 1024, hdr, subj and (subj.group(1).strip(), "cik " + subj.group(2)), [f.strip() for f in filer][:3], docs[:5]), 900)
                    xml = re.search(r"<XML>(.*?)</XML>", doc, re.S)
                    if xml:
                        x = xml.group(1)
                        tags = Counter(re.findall(r"<([A-Za-z0-9:]+)[ >]", x))
                        say("    tags: %s" % [t for t, _n in tags.most_common(90)], 2400)
                        for tag in ("issuerName", "issuerCIK", "securitiesClassTitle", "dateOfEvent", "eventDateRequiresFilingThisStatement", "reportingPersonName", "aggregateAmountOwned", "percentOfClass", "classPercent",
                                    "reportingPersonBeneficiallyOwnedAggregateNumberOfShares", "typeOfReportingPerson", "soleVotingPower", "sharedVotingPower", "amendmentNo", "fundType", "sourceOfFunds",
                                    "transactionPurpose", "purposeOfTransaction", "previouslyFiledFlag", "memberOfGroup", "citizenshipOrOrganization"):
                            vals = re.findall(r"<(?:\w+:)?%s>(.*?)</(?:\w+:)?%s>" % (tag, tag), x, re.S)
                            if vals:
                                say("    %s: %s" % (tag, [v.strip()[:110] for v in vals[:4]]), 600)
                    else:
                        say("    no XML block; first text: %s" % re.sub(r"\s+", " ", doc[doc.find("<TEXT>"):][:300]))
        except Exception as exc:                # noqa: BLE001
            say("13D / 13G: %s %s" % (type(exc).__name__, str(exc)[:200]))
        r.ok("probe read; nothing was written and no function was invoked")


if __name__ == "__main__":
    main()
