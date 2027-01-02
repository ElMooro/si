"""ops 7100 - probe, read-only: the shapes still unknown before the issuers' holdings bank is written.
  1. Vanguard's holdings service: an entry's names for a stock fund, a bond fund, an international fund; its paging
  2. VanEck: the fund pages' slugs from its fund list, and the holdings workbook's rows (a stock fund, a bond fund)
  3. First Trust: the tables of a holdings page, the one that holds the holdings
  4. what the ARK engine already publishes (so ARK is read from the warehouse, not asked twice)
  5. the N-CEN archive's fund table: is there a column that says a fund is an ETF
Nothing is written; identifier columns are dropped and identifier-shaped words masked before a line is printed.
"""
from collections import Counter
from pathlib import Path
import gzip
import http.cookiejar
import io
import json
import re
import sys
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7100_issuer_shapes_probe"
LIVE = "justhodl-dashboard-live"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
ID_COL = re.compile(r"cusip|isin|sedol|figi|identifier|\blei\b", re.I)
MASKS = [(re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"), "[address]"), (re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}[0-9]\b"), "[id12]"),
         (re.compile(r"\b(?=[A-Z0-9]*[0-9][A-Z0-9]*[0-9][A-Z0-9]*[0-9])(?=[A-Z0-9]*[A-Z])[A-Z0-9]{9}\b"), "[id9]"), (re.compile(r"\b(?=[A-Z0-9]*[0-9])(?=[A-Z0-9]*[A-Z])[B-DF-HJ-NP-TV-Z0-9]{7}\b"), "[id7]"),
         (re.compile(r"\b[0-9a-fA-F]{20,}\b"), "[hex]")]
JAR = http.cookiejar.CookieJar()
OPENER = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(JAR))


def clean(text):
    text = str(text)
    for rx, to in MASKS:
        text = rx.sub(to, text)
    return text


def fetch(url, headers=None, timeout=40, limit=12_000_000, cookies=False):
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


def xlsx_rows(raw, limit=60):
    zf = zipfile.ZipFile(io.BytesIO(raw))
    shared = []
    if "xl/sharedStrings.xml" in zf.namelist():
        for si in re.findall(r"<si>(.*?)</si>", zf.read("xl/sharedStrings.xml").decode("utf-8", "replace"), re.S):
            shared.append("".join(re.findall(r"<t[^>]*>(.*?)</t>", si, re.S)))
    sheets = sorted(n for n in zf.namelist() if n.startswith("xl/worksheets/sheet"))
    rows = []
    for row in re.findall(r"<row[^>]*>(.*?)</row>", zf.read(sheets[0]).decode("utf-8", "replace"), re.S):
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
    return rows, sheets


def keep(d):
    return {k: (v if not isinstance(v, (dict, list)) else type(v).__name__) for k, v in d.items() if not ID_COL.search(k)}


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        r.heading("7100 - the shapes still unknown: Vanguard, VanEck, First Trust, ARK, N-CEN")
        r.section("1. Vanguard's holdings service")
        for t, kind in (("VOO", "stock"), ("BND", "bond"), ("BND", "stock"), ("VXUS", "stock"), ("VGSH", "bond"), ("VOO", "short-term-reserve"), ("VTEB", "bond")):
            st, ct, raw = fetch("https://investor.vanguard.com/vmf/api/%s/portfolio-holding/%s" % (t, kind), {"Referer": "https://investor.vanguard.com/"}, cookies=True)
            try:
                d = json.loads(raw) if st == 200 else {}
            except ValueError:
                d = {}
            fund = d.get("fund") or {}
            ent = fund.get("entity") or []
            say("%s %s: status %s, %d KB; names %s; size %s, as of %s; next %s; fund names %s; entries %d" % (
                t, kind, st, len(raw) // 1024, sorted(d)[:12], d.get("size"), d.get("asOfDate"), json.dumps(d.get("next"))[:160] if d.get("next") else None, sorted(fund)[:10], len(ent)), 900)
            for e in ent[:2]:
                say("    entry: %s" % json.dumps(keep(e))[:900], 1000)
            if ent:
                say("    an entry's names: %s; types %s" % (sorted(ent[0]), dict(Counter(str(e.get("type") or e.get("secMainType") or e.get("securityType")) for e in ent).most_common(6))), 900)
        st, ct, raw = fetch("https://investor.vanguard.com/vmf/api/VOO/portfolio-holding/stock?start=501&count=500", {"Referer": "https://investor.vanguard.com/"}, cookies=True)
        try:
            d = json.loads(raw) if st == 200 else {}
        except ValueError:
            d = {}
        say("paging, start=501: status %s, entries %d, size %s" % (st, len((d.get("fund") or {}).get("entity") or []), d.get("size")))

        r.section("2. VanEck: slugs and the workbook")
        slugs = {}
        for url in ("https://www.vaneck.com/us/en/investments/", "https://www.vaneck.com/us/en/etf-mutual-fund-finder/etfs/", "https://www.vaneck.com/us/en/etf-mutual-fund-finder/"):
            st, ct, raw = fetch(url, cookies=True)
            text = raw.decode("utf-8", "replace")
            found = set(re.findall(r'/us/en/investments/([a-z0-9\-]+-etf-([a-z0-9]{2,6}))/', text))
            say("%s -> %s, %d KB, %d fund slugs" % (url, st, len(raw) // 1024, len(found)))
            for slug, tick in found:
                slugs[tick.upper()] = slug
            apis = set(re.findall(r'["\'](/[a-zA-Z0-9/_\-\.]*(?:api|Main|GetData|fundlist|finder)[a-zA-Z0-9/_\-\.\?=&]*)["\']', text))
            say("    addresses that look like a data service: %s" % sorted(apis)[:14], 900)
        say("slugs found: %d %s" % (len(slugs), sorted(slugs.items())[:40]), 2400)
        for slug in ([slugs.get("SMH") or "semiconductor-etf-smh"] + [s for t, s in sorted(slugs.items()) if t in ("ANGL", "GDX", "MOAT", "HYD", "EMLC")][:3]):
            fetch("https://www.vaneck.com/us/en/investments/%s/holdings/" % slug, cookies=True)
            st, ct, raw = fetch("https://www.vaneck.com/us/en/investments/%s/downloads/holdings/" % slug, cookies=True)
            say("%s workbook: status %s %s, %d bytes" % (slug, st, ct[:40], len(raw)))
            if raw[:2] == b"PK":
                rows, sheets = xlsx_rows(raw)
                say("    sheets %s, rows read %d" % (sheets, len(rows)))
                head = None
                for row in rows[:12]:
                    if head is None and len(row) >= 5 and any("weight" in str(c).lower() or "% of" in str(c).lower() for c in row):
                        head = row
                        say("    header: %s" % row)
                        continue
                    say("    %s" % ([c for h, c in zip(head, row) if not ID_COL.search(str(h))] if head else row), 600)

        r.section("3. First Trust: the tables of a holdings page")
        for t in ("FXN", "FIXD", "FTSM"):
            st, ct, raw = fetch("https://www.ftportfolios.com/Retail/Etf/EtfHoldings.aspx?Ticker=%s" % t)
            text = raw.decode("utf-8", "replace")
            asof = re.search(r"Holdings of the Fund as of\s*([0-9/]+)", text)
            tables = re.findall(r"<table([^>]*)>(.*?)</table>", text, re.S | re.I)
            say("%s: status %s, %d KB, as of %s, %d tables" % (t, st, len(raw) // 1024, asof and asof.group(1), len(tables)))
            for attrs, body in tables:
                rows = re.findall(r"<tr[^>]*>(.*?)</tr>", body, re.S)
                cells = [[re.sub(r"\s+", " ", re.sub(r"<[^>]+>|&nbsp;", " ", c)).strip() for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", row, re.S)] for row in rows[:5]]
                flat = " ".join(" ".join(c) for c in cells[:2]).lower()
                if len(rows) >= 5 and ("weighting" in flat or "security name" in flat or "market value" in flat) and "<table" not in body:
                    say("    table %s: %d rows" % (re.sub(r"\s+", " ", attrs)[:90], len(rows)))
                    for i, c in enumerate(cells):
                        say("      %s" % ([x for h, x in zip(cells[0], c) if not ID_COL.search(str(h))] if i else c), 600)

        r.section("4. What the ARK engine publishes")
        for prefix in ("data/ark", "data/warm/ark"):
            keys = []
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix=prefix, PaginationConfig={"MaxItems": 400}):
                keys += [(o["Key"], o["Size"], o["LastModified"]) for o in page.get("Contents", [])]
            say("%s*: %d objects; %s" % (prefix, len(keys), [(k, round(sz / 1024), m.strftime("%m-%d %H:%M")) for k, sz, m in sorted(keys, key=lambda x: x[2])[-10:]]), 1500)
        try:
            d = json.loads(s3.get_object(Bucket=LIVE, Key="data/ark-holdings.json")["Body"].read())
            say("data/ark-holdings.json names: %s" % [(k, len(v) if isinstance(v, (list, dict)) else str(v)[:40]) for k, v in list(d.items())[:20]], 1200)
            funds = d.get("funds") or d.get("etfs") or {}
            if isinstance(funds, dict) and funds:
                k0 = sorted(funds)[0]
                f0 = funds[k0]
                say("    fund %s names: %s" % (k0, [(k, len(v) if isinstance(v, (list, dict)) else str(v)[:40]) for k, v in (f0.items() if isinstance(f0, dict) else [])][:16]), 900)
                rows = (f0.get("holdings") or f0.get("rows") or []) if isinstance(f0, dict) else []
                if rows:
                    say("    a holding: %s" % json.dumps(keep(rows[0]) if isinstance(rows[0], dict) else rows[0])[:400])
        except Exception as exc:                # noqa: BLE001
            say("data/ark-holdings.json: %s" % type(exc).__name__)

        r.section("5. The insider document's sides; N-CEN's fund table")
        try:
            d = json.loads(s3.get_object(Bucket=LIVE, Key="data/insider-trades-full.json")["Body"].read())
            tx = d.get("transactions") or []
            say("insider trades: %d; sides %s; codes %s; filed from %s to %s; with a ticker %d" % (
                len(tx), dict(Counter(str(x.get("side")) for x in tx)), dict(Counter(str(x.get("code")) for x in tx)), min(str(x.get("filed_at"))[:10] for x in tx),
                max(str(x.get("filed_at"))[:10] for x in tx), sum(1 for x in tx if x.get("ticker"))))
        except Exception as exc:                # noqa: BLE001
            say("insider document: %s" % type(exc).__name__)
        try:
            man = json.loads(s3.get_object(Bucket=LIVE, Key="data/warm/sec-datasets/manifest.json")["Body"].read())
            files = {n: v for n, v in (((man.get("sets") or {}).get("ncen") or {}).get("files") or {}).items() if "#" not in n and v.get("key")}
            say("N-CEN archives in the bank: %d %s" % (len(files), sorted(files)[-6:]))
            if files:
                name = sorted(files)[-1]
                path = "/tmp/ncen.zip"
                s3.download_file(LIVE, files[name]["key"], path)
                zf = zipfile.ZipFile(path)
                say("%s members: %s" % (name, [(i.filename, round(i.file_size / 1e6, 1)) for i in zf.infolist()][:40]), 1600)
                for info in zf.infolist():
                    if "FUND_REPORTED_INFO" in info.filename.upper() or "ETF" in info.filename.upper():
                        with zf.open(info) as fh:
                            head = fh.readline().decode("utf-8", "replace").strip().split("\t")
                            first = fh.readline().decode("utf-8", "replace").strip().split("\t")
                        say("    %s columns (%d): %s" % (info.filename, len(head), [h for h in head if not ID_COL.search(h)]), 2400)
                        say("    first row: %s" % dict((h, v) for h, v in zip(head, first) if not ID_COL.search(h) and v not in ("", "N/A")), 1200)
        except Exception as exc:                # noqa: BLE001
            say("N-CEN: %s %s" % (type(exc).__name__, str(exc)[:160]))
        r.kv(done=1)


if __name__ == "__main__":
    main()
