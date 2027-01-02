#!/usr/bin/env python3
"""ops 7307 - read only, re-runnable: which free door gives China's money and credit, monthly and current.

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - item 3, China money and credit (the China
liquidity engine's money growth and credit impulse are empty: FRED's China M1 / M2 series ended in 2018-2019).

  A  the People's Bank's own bilingual tables (Money Supply; Aggregate Financing to the Real Economy), asked with an
     honest client on its main host and two of its own mirrors: does it answer, and where is the 2026 table
  B  DBnomics' copy of the National Bureau of Statistics' monthly tables (money supply; financing), and how fresh it is
  C  DBnomics' copy of the IMF's monthly broad money for China

Nothing is written; no function is run; no key is read. About 40 requests to public hosts, one second apart.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7307_china_money_and_credit_sources_probe"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
HOSTS = ("www.pbc.gov.cn", "camlmac.pbc.gov.cn", "nanjing.pbc.gov.cn")
STARTS = ("/diaochatongjisi/116219/116319/index.html", "/en/3688247/3688975/index.html", "/en/3688247/3688978/index.html")
KNOWN = "/diaochatongjisi/attachDir/2025/12/2025121515580788811.htm"          # the 2025 Money Supply table (a public search result)
WANT = ("2026", "货币供应量", "Money Supply", "社会融资规模", "Aggregate Financing", "货币统计概览", "Money and Banking")
DBN = "https://api.db.nomics.world/v22/"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    return re.sub(r"\s+", " ", text)


def ask(url, timeout=30, cap=1_500_000):
    time.sleep(1.0)
    try:
        req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "text/html,application/json;q=0.9,*/*;q=0.5"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read(cap), r.headers.get("Content-Type", "")
    except urllib.error.HTTPError as e:
        return "HTTP %s" % e.code, (e.read(4000) if hasattr(e, "read") else b""), ""
    except Exception as e:  # noqa: BLE001
        return "%s: %s" % (type(e).__name__, str(getattr(e, "reason", e))[:90]), b"", ""


def text_of(body):
    for enc in ("utf-8", "gb18030"):
        try:
            return body.decode(enc)
        except UnicodeDecodeError:
            continue
    return body.decode("utf-8", "ignore")


def anchors(html, base):
    out = []
    for m in re.finditer(r'<a[^>]+href="([^"#]+)"[^>]*>(.*?)</a>', html, re.I | re.S):
        label = re.sub(r"<[^>]+>|\s+", " ", m.group(2)).strip()
        out.append((urllib.parse.urljoin(base, m.group(1)), label))
    return out


def table_rows(html):
    rows = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", html, re.I | re.S):
        cells = [re.sub(r"<[^>]+>|&nbsp;|\s+", " ", c).strip() for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.I | re.S)]
        if any(cells):
            rows.append(cells)
    return rows


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7307 - China money and credit: which free door answers, %s UTC" % datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"))
        r.section("A. the People's Bank's own tables, honest client")
        asked = 0
        for host in HOSTS:
            st, body, ctype = ask("https://%s%s" % (host, KNOWN))
            asked += 1
            html = text_of(body)
            rows = table_rows(html)
            m2 = next((x for x in rows if x and "M2" in x[0]), None)
            r.log("%s | the 2025 Money Supply table -> %s | %s bytes | %s | %d table rows | M2 row: %s" % (
                host, st, format(len(body), ","), clean(ctype)[:40], len(rows), (m2 or [None])[:1] + [c for c in (m2 or [])[1:] if c][-3:]))
            if not rows:
                r.log("      what came instead: %s" % clean(re.sub(r"<[^>]+>", " ", html))[:260])
        for host in HOSTS[:2]:
            seen, queue, found = set(), [("https://%s%s" % (host, s), "start", 0) for s in STARTS], []
            while queue and asked < 34:
                url, label, depth = queue.pop(0)
                if url in seen:
                    continue
                seen.add(url)
                st, body, ctype = ask(url)
                asked += 1
                html = text_of(body)
                links = anchors(html, url)
                keep = [(u, t) for u, t in links if any(w in t for w in WANT) and urllib.parse.urlparse(u).netloc.endswith("pbc.gov.cn")]
                r.log("%s%s [%s] -> %s | %s bytes | %d links, %d of interest | title: %s" % (
                    "   " * depth, urllib.parse.urlparse(url).path[-70:], clean(label)[:40], st, format(len(body), ","), len(links), len(keep),
                    clean((re.search(r"<title[^>]*>(.*?)</title>", html, re.I | re.S) or [None, ""])[1])[:60]))
                if not links and body:
                    r.log("%s      no links; the page reads: %s" % ("   " * depth, clean(re.sub(r"<script.*?</script>|<[^>]+>", " ", html, flags=re.S))[:200]))
                for u, t in keep:
                    if ("货币供应量" in t or "Money Supply" in t or "社会融资规模" in t or "Aggregate Financing" in t) and (u.endswith(".htm") or "attachDir" in u):
                        found.append((u, t))
                    elif depth < 3 and u not in seen and ("2026" in t or "货币统计概览" in t or "Money and Banking" in t or "社会融资规模" in t or "Aggregate Financing" in t):
                        queue.append((u, t, depth + 1))
            for u, t in found[:6]:
                st, body, _ = ask(u)
                asked += 1
                rows = table_rows(text_of(body))
                head = next((x for x in rows if any(re.match(r"20\d\d\.\d\d", c) for c in x)), [])
                r.log("   TABLE %s [%s] -> %s | %d rows | months %s .. %s" % (urllib.parse.urlparse(u).path[-60:], clean(t)[:50], st, len(rows),
                                                                                [c for c in head if re.match(r"20\d\d", c)][:1], [c for c in head if re.match(r"20\d\d", c)][-1:]))
                for x in rows[:40]:
                    if x and any(k in x[0] for k in ("M2", "M1", "M0", "社会融资规模", "人民币贷款", "政府债券", "Aggregate")):
                        r.log("        %s | %s" % (clean(x[0])[:60], [c for c in x[1:] if c][-4:]))
            r.log("%s: %d pages asked in all so far; %d tables found" % (host, asked, len(found)))

        r.section("B. DBnomics' copy of the National Bureau of Statistics' monthly tables")
        for what, path in (("money supply, monthly", "series/NBS/M_A0D01?observations=1&limit=20"),
                           ("search: aggregate financing", "search?q=aggregate%20financing%20real%20economy%20China&limit=12"),
                           ("search: NBS financing monthly", "search?q=NBS%20financing%20monthly&limit=12"),
                           ("the provider's datasets named for money, loans or financing", "datasets/NBS?limit=500")):
            st, body, _ = ask(DBN + path, cap=6_000_000)
            try:
                doc = json.loads(body)
            except Exception:  # noqa: BLE001
                r.log("%s -> %s | %s bytes | not read" % (what, st, format(len(body), ",")))
                continue
            docs = ((doc.get("series") or {}).get("docs")) or ((doc.get("results") or {}).get("docs")) or ((doc.get("datasets") or {}).get("docs")) or []
            r.log("%s -> %s | %d entries" % (what, st, len(docs)))
            for d in docs:
                name = str(d.get("series_name") or d.get("name") or "")
                code = d.get("series_code") or d.get("code")
                if "datasets/NBS" in path and not re.search(r"money|loan|financ|credit|deposit", name, re.I):
                    continue
                period, value = d.get("period") or [], d.get("value") or []
                pv = [(p, v) for p, v in zip(period, value) if isinstance(v, (int, float))]
                r.log("      %s/%s %s | %s | indexed %s%s" % (d.get("provider_code") or "NBS", d.get("dataset_code") or "", code, clean(name)[:90], str(d.get("indexed_at"))[:10],
                                                           (" | %d points %s .. %s = %s" % (len(pv), pv[0][0], pv[-1][0], pv[-1][1])) if pv else (" | series %s" % d.get("nb_series") if d.get("nb_series") else "")))

        r.section("C. DBnomics' copy of the IMF's monthly money for China")
        for what, path in (("IFS broad money, China, monthly", "series/IMF/IFS/M.CN.FMB_XDC?observations=1"), ("IFS M2-type aggregates, China", "series/IMF/IFS?dimensions=%7B%22REF_AREA%22%3A%5B%22CN%22%5D%2C%22FREQ%22%3A%5B%22M%22%5D%7D&q=money&limit=15&observations=1")):
            st, body, _ = ask(DBN + path, cap=4_000_000)
            try:
                docs = ((json.loads(body).get("series") or {}).get("docs")) or []
            except Exception:  # noqa: BLE001
                docs = []
            r.log("%s -> %s | %d series" % (what, st, len(docs)))
            for d in docs[:15]:
                pv = [(p, v) for p, v in zip(d.get("period") or [], d.get("value") or []) if isinstance(v, (int, float))]
                r.log("      %s | %s | indexed %s%s" % (d.get("series_code"), clean(d.get("series_name"))[:90], str(d.get("indexed_at"))[:10], (" | %d points .. %s = %s" % (len(pv), pv[-1][0], pv[-1][1])) if pv else ""))
        r.ok("probe done: nothing written, no function run")
    return 0


if __name__ == "__main__":
    sys.exit(main())
