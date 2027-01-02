#!/usr/bin/env python3
"""ops 7113 - issuers' own histories of shares outstanding: what answers, and in what shape (READ-ONLY probe).

ops 7112 found 72% of ETF assets still taking their flows from ETF Global through Massive, and FMP no substitute.
A fund moves to its issuer's own figures once the ledger reaches back 21 days. This op asks the issuers whether they
publish the history itself, so a fund need not wait three weeks:

  1. State Street: the NAV history workbook of a fund (dates, NAV, shares outstanding, net assets?)
  2. Invesco: its price service asked for a span of days, several ways
  3. First Trust: net assets and shares outstanding on the holdings page already read each day; a NAV history page
  4. VanEck, Global X: the fund page read the way a browser does (cookies, a pause)
  5. Vanguard: the advisers' page of a fund; Nasdaq's summary of an ETF (every label it carries)
It prints the SHAPE of each answer (field names, row counts, a first and last row of dated figures) and writes nothing.
"""
from pathlib import Path
import gzip
import html as htmllib
import http.cookiejar
import json
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-etf-issuers" / "source"))
NAME = "ops_7113_issuer_share_history_probe"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"), (re.compile(r"\b[0-9a-fA-F]{24,}\b"), "[hex]"),
         (re.compile(r"\b(?=[A-Z0-9]*\d)(?=[A-Z0-9]*[A-Z])[A-Z0-9]{9}\b|\b[A-Z]{2}[A-Z0-9]{10}\b"), "[id]")]
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
SSGA_NAV = "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/navhist-us-en-%s.xlsx"
INVESCO = "https://dng-api.invesco.com/cache/v1/accounts/en_US/shareclasses/%s/"
INVESCO_HEADERS = {"Origin": "https://www.invesco.com", "Referer": "https://www.invesco.com/"}


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def fetch(url, timeout=40, headers=None, opener=None):
    h = {"User-Agent": UA, "Accept": "*/*", "Accept-Language": "en-US,en;q=0.9"}
    h.update(headers or {})
    try:
        with (opener.open if opener else urllib.request.urlopen)(urllib.request.Request(url, headers=h), timeout=timeout) as resp:
            raw = resp.read()
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            return resp.status, raw
    except urllib.error.HTTPError as exc:
        return exc.code, b""
    except Exception as exc:                 # noqa: BLE001
        return 0, type(exc).__name__.encode()


def flat_text(body):
    flat = re.sub(r"<(script|style)\b.*?</\1>", " ", body, flags=re.S | re.I)
    return re.sub(r"\s+", " ", htmllib.unescape(re.sub(r"<[^>]+>", " ", flat)))


def phrases(body):
    flat = flat_text(body)
    seen = []
    for phrase in ("Shares Outstanding", "Outstanding Shares", "Total Net Assets", "Net Assets", "Fund Net Assets"):
        m = re.search(re.escape(phrase) + r"(.{0,60})", flat, re.I)
        if m:
            seen.append("%s ->%s" % (phrase, m.group(1)[:60]))
    return seen


def main():
    from ops_report import report
    import ei_parse as E
    with report(NAME) as r:
        def say(text, limit=1800):
            r.log(clean(text)[:limit])
        r.heading("7113 - issuers' own histories of shares outstanding: what answers (read-only)")

        r.section("1. State Street: the NAV history workbook")
        for t in ("spy", "bil", "xlk", "gld"):
            st, raw = fetch(SSGA_NAV % t, timeout=60)
            if st != 200:
                say("  %-4s HTTP %s (%d bytes)" % (t.upper(), st, len(raw)))
                continue
            try:
                rows = E.xlsx_rows(raw)
            except Exception as exc:             # noqa: BLE001
                say("  %-4s HTTP 200, %d bytes, not read as a workbook: %s" % (t.upper(), len(raw), type(exc).__name__))
                continue
            head_at = next((i for i, row in enumerate(rows[:12]) if any(re.search(r"date", str(c), re.I) for c in row) and any(re.search(r"nav|shares|assets", str(c), re.I) for c in row)), None)
            body = [row for row in rows[(head_at or 0) + 1:] if any(str(c).strip() for c in row)]
            dated = [row for row in body if row and re.search(r"\d", str(row[0]))]
            say("  %-4s HTTP 200, %d bytes; %d rows; the lines above the table %s" % (t.upper(), len(raw), len(rows), [[str(c)[:40] for c in row if str(c).strip()][:4] for row in rows[:(head_at or 0)]][:5]))
            say("       columns %s" % ([str(c)[:28] for c in rows[head_at]] if head_at is not None else "no header found"))
            say("       dated rows %d; newest %s; oldest %s" % (len(dated), [str(c)[:22] for c in dated[0]][:6] if dated else None, [str(c)[:22] for c in dated[-1]][:6] if dated else None))

        r.section("2. Invesco: its price service asked for a span")
        tries = ["prices?idType=ticker&variationType=priceListing&productType=ETF",
                 "prices?idType=ticker&variationType=priceListing&productType=ETF&startDate=2026-10-01&endDate=2026-11-28",
                 "prices?idType=ticker&variationType=priceListing&productType=ETF&fromDate=2026-10-01&toDate=2026-11-28",
                 "prices?idType=ticker&variationType=historical&productType=ETF",
                 "prices?idType=ticker&variationType=navHistory&productType=ETF",
                 "prices/historical?idType=ticker&productType=ETF",
                 "historicalPrices?idType=ticker&productType=ETF",
                 "historical-prices?idType=ticker&productType=ETF",
                 "priceHistory?idType=ticker&productType=ETF",
                 "navs?idType=ticker&productType=ETF",
                 "prices?idType=ticker&variationType=priceListing&productType=ETF&period=3M",
                 "sharesOutstanding?idType=ticker&productType=ETF",
                 "?idType=ticker&productType=ETF"]
        for path in tries:
            st, raw = fetch(INVESCO % "QQQ" + path, headers=INVESCO_HEADERS)
            try:
                doc = json.loads(raw)
                if isinstance(doc, dict):
                    lists = {k: len(v) for k, v in doc.items() if isinstance(v, list)}
                    shape = "fields %s; lists %s" % (sorted(k for k in doc if not re.search(r"cusip|isin|sedol", k, re.I))[:26], lists)
                    for k, v in doc.items():
                        if isinstance(v, list) and v and isinstance(v[0], dict):
                            shape += "; %s[0] fields %s" % (k, sorted(x for x in v[0] if not re.search(r"cusip|isin|sedol", x, re.I))[:16])
                else:
                    shape = "%s of %d; first %s" % (type(doc).__name__, len(doc), sorted(doc[0])[:14] if doc and isinstance(doc[0], dict) else None)
            except Exception:                    # noqa: BLE001
                shape = "not a document"
            say("  HTTP %s %6d bytes  %-78s %s" % (st, len(raw), path[:78], shape if st == 200 else ""))
            time.sleep(0.4)

        r.section("3. First Trust")
        st, raw = fetch("https://www.ftportfolios.com/Retail/Etf/EtfHoldings.aspx?Ticker=FDN")
        say("  the holdings page read each day: HTTP %s, %d bytes; %s" % (st, len(raw), phrases(raw.decode("utf-8", "replace")) or "neither net assets nor shares outstanding on it"))
        for page in ("EtfNavHistory.aspx", "EtfNAVHistory.aspx", "NavHistory.aspx", "EtfHistoricalNav.aspx", "EtfPremiumDiscount.aspx", "EtfSummary.aspx"):
            st, raw = fetch("https://www.ftportfolios.com/Retail/Etf/%s?Ticker=FDN" % page)
            body = raw.decode("utf-8", "replace")
            links = sorted(set(re.findall(r'href="([^"]*(?:[Nn]av|[Hh]istor|[Dd]ownload|\.csv|\.xls)[^"]*)"', body)))[:10]
            say("  %-26s HTTP %s, %d bytes; %s; links about history or downloads %s" % (page, st, len(raw), phrases(body)[:3] if st == 200 else "", links if st == 200 else ""))

        r.section("4. VanEck and Global X, read the way a browser does")
        jar = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        for label, urls in (("VanEck SMH", ["https://www.vaneck.com/us/en/investments/semiconductor-etf-smh/overview/", "https://www.vaneck.com/us/en/investments/semiconductor-etf-smh/"]),
                            ("Global X BOTZ", ["https://www.globalxetfs.com/funds/botz/"])):
            for u in urls:
                time.sleep(2.0)
                st, raw = fetch(u, opener=jar, headers={"Accept": "text/html,application/xhtml+xml"})
                body = raw.decode("utf-8", "replace")
                in_script = sorted({m for m in re.findall(r"[A-Za-z_]*(?:[Ss]hares[_ ]?[Oo]utstanding|[Nn]et[_ ]?[Aa]ssets|[Tt]otal[_ ]?[Nn]et[_ ]?[Aa]ssets)[A-Za-z_]*", body)})[:10]
                say("  %-14s HTTP %s, %d bytes: %s; names in the page %s" % (label, st, len(raw), phrases(body)[:4] if st == 200 else "", in_script if st == 200 else ""))

        r.section("5. Vanguard's advisers' page; Nasdaq's summary of an ETF")
        st, raw = fetch("https://advisors.vanguard.com/investments/products/voo/vanguard-sp-500-etf", headers={"Accept": "text/html"})
        body = raw.decode("utf-8", "replace")
        say("  Vanguard advisers' page VOO: HTTP %s, %d bytes; %s; names in the page %s" % (
            st, len(raw), phrases(body)[:4] if st == 200 else "", sorted({m for m in re.findall(r"[A-Za-z_]*(?:[Ss]hares[_ ]?[Oo]utstanding|[Ss]hareClass[A-Za-z]*Assets)[A-Za-z_]*", body)})[:10] if st == 200 else ""))
        for path in ("https://advisors.vanguard.com/web/ecs/fpp-fas-product-details/price/daily-nav-history/0968",
                     "https://investor.vanguard.com/vmf/api/VOO/price/history",
                     "https://investor.vanguard.com/vmf/api/VOO/fund-data",
                     "https://investor.vanguard.com/vmf/api/VOO/portfolio",
                     "https://investor.vanguard.com/vmf/api/VOO/shares-outstanding",
                     "https://investor.vanguard.com/vmf/api/VOO/characteristic"):
            st, raw = fetch(path, headers={"Referer": "https://investor.vanguard.com/"})
            found = []
            try:
                doc = json.loads(raw)

                def walk(node, p=""):
                    if isinstance(node, dict):
                        for k, v in node.items():
                            q = p + "." + k if p else k
                            if re.search(r"share|outstanding|netasset|totalnet|aum", k, re.I) and not isinstance(v, (dict, list)):
                                found.append("%s=%s" % (q, str(v)[:26]))
                            walk(v, q)
                    elif isinstance(node, list) and node:
                        walk(node[0], p + "[0]")
                walk(doc)
            except Exception:                    # noqa: BLE001
                pass
            say("  %-88s HTTP %s, %d bytes %s" % (path.replace("https://", "")[:88], st, len(raw), found[:10]))
        for sym in ("VOO", "SCHD"):
            st, raw = fetch("https://api.nasdaq.com/api/quote/%s/summary?assetclass=etf" % sym, headers={"Origin": "https://www.nasdaq.com", "Referer": "https://www.nasdaq.com/"})
            try:
                data = (json.loads(raw).get("data") or {}).get("summaryData") or {}
                say("  Nasdaq summary %-5s HTTP %s: %s" % (sym, st, {k: (v.get("value") if isinstance(v, dict) else v) for k, v in data.items()}))
            except Exception:                    # noqa: BLE001
                say("  Nasdaq summary %-5s HTTP %s, %d bytes, not a document" % (sym, st, len(raw)))
        r.kv(read_only=True)


if __name__ == "__main__":
    main()
