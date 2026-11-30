#!/usr/bin/env python3
"""ops 7114 - issuers' own histories of shares outstanding, second look (READ-ONLY probe).

ops 7113 found State Street's NAV history workbook whole (date, NAV, shares outstanding, net assets, back to inception) and,
at Invesco, a list of 3,688 days for a fund whose fields were cut off in the print. This op reads:

  1. Invesco's list: every field of a day, a newest and an oldest day, its order, and whether a span can be asked for
  2. First Trust's summary page asked for compressed: its size, and how net assets and shares sit in the page
  3. Vanguard's advisers' page: the addresses its scripts ask for (prices, shares, net assets)
  4. VanEck's page: the addresses its scripts ask for
  5. FMP's own description of three funds (net assets and its date), read against the issuer's
It prints shapes, field names and a few dated figures, and writes nothing.
"""
from pathlib import Path
import gzip
import html as htmllib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7114_issuer_share_history_probe_2"
REGION = os.environ.get("AWS_REGION", "us-east-1")
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"), (re.compile(r"\b[0-9a-fA-F]{24,}\b"), "[hex]"),
         (re.compile(r"\b(?=[A-Z0-9]*\d)(?=[A-Z0-9]*[A-Z])[A-Z0-9]{9}\b|\b[A-Z]{2}[A-Z0-9]{10}\b"), "[id]")]
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
INVESCO = "https://dng-api.invesco.com/cache/v1/accounts/en_US/shareclasses/%s/"
INVESCO_HEADERS = {"Origin": "https://www.invesco.com", "Referer": "https://www.invesco.com/"}
SECRET_FIELD = re.compile(r"cusip|isin|sedol|figi|lei", re.I)


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def fetch(url, timeout=45, headers=None, zipped=False):
    h = {"User-Agent": UA, "Accept": "*/*", "Accept-Language": "en-US,en;q=0.9"}
    if zipped:
        h["Accept-Encoding"] = "gzip"
    h.update(headers or {})
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout) as resp:
            raw = resp.read()
            wire = len(raw)
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            return resp.status, raw, wire
    except urllib.error.HTTPError as exc:
        return exc.code, b"", 0
    except Exception as exc:                 # noqa: BLE001
        return 0, type(exc).__name__.encode(), 0


def addresses(body, words):
    """Path-shaped strings in a page or a script that speak of the words given (no host's secrets: paths only)."""
    found = set()
    for m in re.findall(r"[\"'`](/?(?:https?://)?[A-Za-z0-9_./${}:-]{6,140})[\"'`]", body):
        if "/" in m and re.search(words, m, re.I) and not re.search(r"\.(?:png|svg|jpg|gif|css|woff2?|ico)$", m):
            found.add(m[:140])
    return sorted(found)


def main():
    from ops_report import report
    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])
        r.heading("7114 - issuers' own histories of shares outstanding, second look (read-only)")

        r.section("1. Invesco: the list of days of a fund")
        for t in ("QQQ", "RSP", "BKLN"):
            st, raw, wire = fetch(INVESCO % t + "navs?idType=ticker&productType=ETF", headers=INVESCO_HEADERS, zipped=True)
            try:
                rows = json.loads(raw)
            except Exception:                    # noqa: BLE001
                say("  %-5s HTTP %s, %d bytes, not a document" % (t, st, len(raw)))
                continue
            if not isinstance(rows, list) or not rows:
                say("  %-5s HTTP %s: %s" % (t, st, type(rows).__name__))
                continue
            fields = sorted(k for k in rows[0] if not SECRET_FIELD.search(k))
            days = [str(x.get("effectiveDate"))[:10] for x in rows]
            order = "newest first" if days[0] > days[-1] else "oldest first"
            say("  %-5s HTTP %s, %d bytes (%d on the wire); %d days, %s, from %s to %s" % (t, st, len(raw), wire, len(rows), order, min(days), max(days)))
            say("        every field of a day: %s" % fields)
            newest, oldest = (rows[0], rows[-1]) if order == "newest first" else (rows[-1], rows[0])
            keep = [k for k in fields if re.search(r"date|netAssetValue$|marketValue|shares|outstanding|assets|nav$|closingPrice", k, re.I)]
            say("        newest %s" % {k: newest.get(k) for k in keep})
            say("        oldest %s" % {k: oldest.get(k) for k in keep})
            with_shares = [k for k in fields if re.search(r"shares|outstanding", k, re.I)]
            filled = {k: sum(1 for x in rows if x.get(k) not in (None, "", 0)) for k in with_shares + [k for k in fields if re.search(r"marketValue", k)]}
            say("        days that carry each: %s" % filled)
        for extra in ("&startDate=2026-10-01", "&fromDate=2026-10-01&toDate=2026-11-28", "&effectiveDate=2026-11-20", "&period=1M", "&limit=30", "&count=30", "&pageSize=30", "&range=1M", "&dateRange=1M", "&years=1"):
            st, raw, wire = fetch(INVESCO % "QQQ" + "navs?idType=ticker&productType=ETF" + extra, headers=INVESCO_HEADERS, zipped=True)
            try:
                n = len(json.loads(raw))
            except Exception:                    # noqa: BLE001
                n = None
            say("  asked with %-40s HTTP %s, %d bytes, %s days" % (extra, st, len(raw), n))
            time.sleep(0.3)

        r.section("2. First Trust: the summary page asked for compressed")
        for t in ("FDN", "FV"):
            st, raw, wire = fetch("https://www.ftportfolios.com/Retail/Etf/EtfSummary.aspx?Ticker=%s" % t, zipped=True)
            body = raw.decode("utf-8", "replace")
            say("  %-4s HTTP %s, %d bytes, %d on the wire" % (t, st, len(raw), wire))
            for phrase in ("Total Net Assets", "Outstanding Shares", "Net Asset Value", "as of "):
                at = body.find(phrase)
                if at >= 0:
                    say("       around '%s': %s" % (phrase, re.sub(r"\s+", " ", body[max(0, at - 160):at + 260])))
            big = sorted(((len(m), m[:60]) for m in re.findall(r"<(?:script|input|style)\b[^>]*>.{20000,}?</(?:script|style)>|<input[^>]{20000,}>", body, re.S)), reverse=True)[:4]
            say("       what makes the page heavy: %s" % [(n, re.sub(r"\s+", " ", head)) for n, head in big])
        st, raw, wire = fetch("https://www.ftportfolios.com/Retail/etf/etflist.aspx", zipped=True)
        body = raw.decode("utf-8", "replace")
        heads = [re.sub(r"\s+", " ", htmllib.unescape(re.sub(r"<[^>]+>", " ", h))).strip()[:30] for h in re.findall(r"<th\b[^>]*>(.*?)</th>", body, re.S)][:24]
        say("  the list of every fund: HTTP %s, %d bytes; column heads %s; links to a fund %d" % (st, len(raw), heads, len(set(re.findall(r"EtfSummary\.aspx\?Ticker=([A-Z]+)", body)))))

        r.section("3. Vanguard's advisers' page: what its scripts ask for")
        st, raw, wire = fetch("https://advisors.vanguard.com/investments/products/voo/vanguard-sp-500-etf", headers={"Accept": "text/html"}, zipped=True)
        body = raw.decode("utf-8", "replace")
        scripts = [s for s in re.findall(r'<script[^>]+src="([^"]+)"', body)]
        say("  the page: HTTP %s, %d bytes; %d scripts: %s" % (st, len(raw), len(scripts), [s.split("/")[-1][:40] for s in scripts][:14]))
        say("  addresses in the page itself: %s" % addresses(body, r"price|nav|share|asset|fund|product|api|ecs")[:40])
        seen = set()
        for s in scripts[:14]:
            u = s if s.startswith("http") else "https://advisors.vanguard.com" + (s if s.startswith("/") else "/" + s)
            st, raw, wire = fetch(u, timeout=60, zipped=True)
            js = raw.decode("utf-8", "replace")
            hits = [a for a in addresses(js, r"price|nav|shares?-?out|outstanding|net-?asset|aum|characteristic|product-detail|fund-detail|/ecs/|/api/") if a not in seen]
            seen.update(hits)
            words = sorted(set(re.findall(r"[A-Za-z]*[Ss]hares?[Oo]utstanding[A-Za-z]*|[A-Za-z]*etfShares[A-Za-z]*|[A-Za-z]*[Ss]hareClass[A-Za-z]*Assets[A-Za-z]*", js)))[:14]
            say("  script %-44s HTTP %s, %d bytes; names %s" % (s.split("/")[-1][:44], st, len(raw), words))
            for i in range(0, min(len(hits), 60), 6):
                say("       " + "  ".join(hits[i:i + 6]))

        r.section("4. VanEck's page: what its scripts ask for")
        st, raw, wire = fetch("https://www.vaneck.com/us/en/investments/semiconductor-etf-smh/overview/", headers={"Accept": "text/html"}, zipped=True)
        body = raw.decode("utf-8", "replace")
        say("  the page: HTTP %s, %d bytes" % (st, len(raw)))
        got = addresses(body, r"api|handler|service|block|download|nav|price|fundamental|getfund|fund-data")
        for i in range(0, min(len(got), 60), 6):
            say("       " + "  ".join(got[i:i + 6]))
        for phrase in ("Shares Outstanding", "Total Net Assets", "Number of Holdings"):
            for m in list(re.finditer(phrase, body))[:2]:
                say("       around '%s': %s" % (phrase, re.sub(r"\s+", " ", body[max(0, m.start() - 120):m.start() + 240])))

        r.section("5. FMP's own description of a fund against the issuer's")
        try:
            import boto3
            key = boto3.client("ssm", region_name=REGION).get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
        except Exception as exc:                 # noqa: BLE001
            key = None
            say("  the key was not read: %s" % type(exc).__name__)
        for t in ("VOO", "VTI", "SPY", "SCHD", "JEPI") if key else ():
            st, raw, wire = fetch("https://financialmodelingprep.com/stable/etf/info?symbol=%s&apikey=%s" % (t, key))
            try:
                doc = json.loads(raw)
                d = doc[0] if isinstance(doc, list) and doc else {}
                say("  %-5s HTTP %s: %s" % (t, st, {k: (str(v)[:40] if not isinstance(v, (int, float)) else v) for k, v in d.items() if re.search(r"asset|aum|nav|share|updated|date|holdingsCount|company", k, re.I) and not SECRET_FIELD.search(k)}))
            except Exception:                    # noqa: BLE001
                say("  %-5s HTTP %s, not a document" % (t, st))
        r.kv(read_only=True)


if __name__ == "__main__":
    main()
