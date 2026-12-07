#!/usr/bin/env python3
"""ops 7308 - read only, re-runnable: how the People's Bank's statistics pages name and link their monthly tables
(ops 7307: its tables answer an honest client; the crawl found the section pages but not the table links).

Nothing is written; no function is run; no key is read. About 14 requests to the bank's public site, one second apart;
one read of the China liquidity document for what its own requests met.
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
NAME = "ops_7308_peoples_bank_table_pages_structure"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
HOST = "https://www.pbc.gov.cn"
CN_ROOT = "/diaochatongjisi/116219/116319/index.html"
EN_PAGES = (("English, newest year listed: Money and Banking Statistics", "/en/3688247/3688975/5571042/5571074/index.html"),
            ("English, newest year listed: Aggregate Financing to the Real Economy", "/en/3688247/3688975/5571042/5571067/index.html"),
            ("English, Data root", "/en/3688247/3688975/index.html"))


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"\b1[3-9]\d{9}\b|\b\d{3,4}-\d{7,8}\b", "<phone>", text)
    return re.sub(r"\s+", " ", text)


def ask(url, cap=1_500_000):
    time.sleep(1.0)
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "text/html,*/*;q=0.5"}), timeout=30) as r:
            body = r.read(cap)
            for enc in ("utf-8", "gb18030"):
                try:
                    return r.status, body.decode(enc)
                except UnicodeDecodeError:
                    continue
            return r.status, body.decode("utf-8", "ignore")
    except urllib.error.HTTPError as e:
        return "HTTP %s" % e.code, ""
    except Exception as e:  # noqa: BLE001
        return "%s: %s" % (type(e).__name__, str(getattr(e, "reason", e))[:90]), ""


def anchors(html, base):
    out = []
    for m in re.finditer(r"<a\b([^>]*)>(.*?)</a>", html, re.I | re.S):
        href = re.search(r'href\s*=\s*["\']([^"\'#]+)', m.group(1), re.I)
        title = re.search(r'title\s*=\s*["\']([^"\']+)', m.group(1), re.I)
        if href:
            out.append((urllib.parse.urljoin(base, href.group(1)), re.sub(r"<[^>]+>|\s+", " ", m.group(2)).strip() or (title.group(1) if title else "")))
    return out


def main():
    import boto3
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7308 - the People's Bank's table pages, %s UTC" % datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"))
        r.section("1. the Chinese statistics root and the newest year under it")
        st, html = ask(HOST + CN_ROOT)
        links = anchors(html, HOST + CN_ROOT)
        years = [(u, t) for u, t in links if re.search(r"20\d\d", t) or re.search(r"/116319/\d+/index", u)]
        r.log("root -> %s | %s chars | %d links | year-like links: %s" % (st, format(len(html), ","), len(links), [(urllib.parse.urlparse(u).path[-40:], clean(t)[:24]) for u, t in years[:8]]))
        r.log("frames and scripts with an address: %s" % [clean(x)[:80] for x in re.findall(r'<(?:iframe|script)[^>]+src\s*=\s*["\']([^"\']+)', html, re.I)][:10])
        r.log("where the text names 2026: %s" % [clean(html[max(0, m.start() - 110):m.start() + 60])[:170] for m in re.finditer(r"2026年", html)][:3])
        r.log("all links (path tail | text): %s" % [(urllib.parse.urlparse(u).path[-34:], clean(t)[:18]) for u, t in links[:52]])
        newest = next((u for u, t in years if "2026" in t), None) or (years[0][0] if years else None)
        tables = {}
        if newest:
            st, page = ask(newest)
            sub = anchors(page, newest)
            r.log("newest year page %s -> %s | %d links | sections: %s" % (urllib.parse.urlparse(newest).path[-50:], st, len(sub),
                                                                             [(urllib.parse.urlparse(u).path[-30:], clean(t)[:20]) for u, t in sub if re.search(r"货币|社会融资|信贷|金融机构", t)][:14]))
            for want in ("货币统计概览", "社会融资规模"):
                sec = next((u for u, t in sub if want in t), None)
                if not sec:
                    r.log("no section named %s on the year page" % want)
                    continue
                st, sp = ask(sec)
                sl = anchors(sp, sec)
                files = [(u, t) for u, t in sl if re.search(r"\.(htm|html|xls|xlsx|pdf)$", u) and "attachDir" in u or "fileDir" in u]
                r.log("section %s %s -> %s | %d links | %d table files" % (want, urllib.parse.urlparse(sec).path[-50:], st, len(sl), len(files)))
                for m in list(re.finditer(r"货币供应量|社会融资规模增量统计表|社会融资规模存量统计表", sp))[:3]:
                    r.log("      around '%s': %s" % (m.group(0), clean(re.sub(r"<(?!a\b|/a)[^>]+>", " ", sp[m.start() - 60:m.start() + 520]))[:560]))
                for u, t in files[:10]:
                    r.log("      file %s | %s" % (urllib.parse.urlparse(u).path[-56:], clean(t)[:30]))
                tables[want] = files
        r.section("2. the English pages")
        for what, path in EN_PAGES:
            st, page = ask(HOST + path)
            al = anchors(page, HOST + path)
            files = [(u, t) for u, t in al if "attachDir" in u or "fileDir" in u]
            ylinks = [(urllib.parse.urlparse(u).path[-44:], clean(t)[:10]) for u, t in al if re.fullmatch(r"20\d\d", t.strip()) and "/3688975/" in u]
            r.log("%s -> %s | %d links | %d table files | Data years: %s" % (what, st, len(al), len(files), ylinks[:6]))
            for m in list(re.finditer(r"Money Supply|Aggregate Financing to the Real Economy\s*\(", page))[:2]:
                r.log("      around '%s': %s" % (m.group(0)[:30], clean(re.sub(r"<(?!a\b|/a)[^>]+>", " ", page[m.start() - 40:m.start() + 460]))[:500]))
            for u, t in files[:8]:
                r.log("      file %s | %s" % (urllib.parse.urlparse(u).path[-56:], clean(t)[:30]))
        r.section("3. what the China liquidity engine's own requests to the bank met at its last run (from Lambda)")
        try:
            d = json.loads(boto3.client("s3", region_name="us-east-1").get_object(Bucket="justhodl-dashboard-live", Key="data/china-liquidity.json")["Body"].read())
            tsf = d.get("tsf") or {}
            for k in ("pboc_monthly", "pboc_cn"):
                b = tsf.get(k) or {}
                r.log("%s: error %s | via %s | latest %s | title %s | period %s | candidates %s" % (k, clean(b.get("error"))[:90], b.get("via"), clean(b.get("latest_report"))[:80], clean(b.get("title"))[:60], b.get("period"),
                                                                                             clean(json.dumps(b.get("candidates"), ensure_ascii=False))[:360]))
            r.log("document: generated %s, regime %s, money %s" % (str(d.get("generated_at"))[:16], d.get("regime"), clean(json.dumps(d.get("money")))[:160]))
        except Exception as e:  # noqa: BLE001
            r.log("the China document could not be read: %s" % type(e).__name__)
        r.ok("probe done: nothing written, no function run")
    return 0


if __name__ == "__main__":
    sys.exit(main())
