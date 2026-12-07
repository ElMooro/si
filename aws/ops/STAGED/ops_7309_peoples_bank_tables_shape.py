#!/usr/bin/env python3
"""ops 7309 - read only, re-runnable: the shape of the People's Bank's three monthly tables (Money Supply; Aggregate
Financing to the Real Economy, flow and stock), this year's and older years', and what the site says about reuse.

The report carries each table and index page REDUCED to what a reader needs (rows and cells; link addresses and their
labels) so tests can be written against the real shapes. Nothing is written to the bucket; no function is run; no key
is read. About 22 requests to the bank's public site, one second apart.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7309_peoples_bank_tables_shape"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
START = "https://www.pbc.gov.cn/diaochatongjisi/116219/116319/index.html"
TABLES = (("money", "货币统计概览", "货币供应量"), ("afre_flow", "社会融资规模", "社会融资规模增量统计表"), ("afre_stock", "社会融资规模", "社会融资规模存量统计表"))
OLDER = (2025, 2019, 2016)


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"\b1[3-9]\d{9}\b|\b\d{3,4}-\d{7,8}\b", "<phone>", text)
    return re.sub(r"\s+", " ", text)


def ask(url, cap=2_000_000):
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
        if href:
            out.append((urllib.parse.urljoin(base, href.group(1)), re.sub(r"<[^>]+>|&nbsp;|\s+", " ", m.group(2)).strip()))
    return out


def stream(html):
    """Text and links only: every tag but <a> dropped, white space folded."""
    html = re.sub(r"<script.*?</script>|<style.*?</style>|<!--.*?-->", " ", html, flags=re.S | re.I)
    html = re.sub(r"<a\b[^>]*?href\s*=\s*[\"']([^\"']+)[\"'][^>]*>", lambda m: '<a href="%s">' % m.group(1), html, flags=re.I)
    html = re.sub(r"<(?!a href=|/a>)[^>]*>", " ", html)
    return re.sub(r"(&nbsp;|\s)+", " ", html)


def table_links(html, base):
    out = []
    for m in re.finditer(r'([^<>]{2,160}?)\s*<a href="([^"]+?\.html?)">\s*htm\s*</a>', stream(html)):
        out.append((re.sub(r"\s+", " ", m.group(1)).strip(), urllib.parse.urljoin(base, m.group(2))))
    return out


def reduced_table(html):
    rows = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", html, re.I | re.S):
        cells = [re.sub(r"<[^>]+>|&nbsp;|\s+", " ", c).strip() for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.I | re.S)]
        if any(cells):
            rows.append(cells)
    return rows


def main():
    from ops_report import report
    files = {}
    with report(NAME) as r:
        r.heading("ops 7309 - the People's Bank's three monthly tables, %s UTC" % datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"))
        st, root = ask(START)
        files["root.links"] = "\n".join("%s\t%s" % (u, t) for u, t in anchors(root, START) if re.search(r"20\d\d年统计数据|19\d\d年统计数据|声明|版权", t))
        years = {}
        for u, t in anchors(root, START):
            m = re.match(r"((?:19|20)\d\d)年统计数据", t)
            if m:
                years.setdefault(int(m.group(1)), u)
        r.log("root -> %s | years listed: %s .. %s (%d)" % (st, min(years or [0]), max(years or [0]), len(years)))
        r.log("year page addresses: %s" % {y: urllib.parse.urlparse(u).path.split("/116319/")[-1] for y, u in sorted(years.items(), reverse=True)})
        notice = [(u, t) for u, t in anchors(root, START) if re.search(r"声明|版权|关于本站|联系我们", t)]
        r.log("links about the site itself: %s" % [(urllib.parse.urlparse(u).path[-40:], t) for u, t in notice[:6]])
        foot = clean(re.sub(r"<[^>]+>", " ", root[-3500:]))
        r.log("the page's foot reads: %s" % foot[-600:])
        for u, t in notice[:2]:
            st, page = ask(u)
            text = clean(re.sub(r"<script.*?</script>|<style.*?</style>|<[^>]+>", " ", page, flags=re.S))
            at = max(text.find("声明"), 0)
            r.log("'%s' -> %s | %s" % (t, st, text[at:at + 900]))

        for year in [max(years)] + [y for y in OLDER if y in years]:
            r.section("%d" % year)
            st, ypage = ask(years[year])
            ylinks = anchors(ypage, years[year])
            files["%d.year.links" % year] = "\n".join("%s\t%s" % (u, t) for u, t in ylinks if re.search(r"货币统计概览|社会融资规模|信贷收支", t))
            direct = table_links(ypage, years[year])
            r.log("year page -> %s | %d links | sections: %s | tables linked straight from it: %d" % (
                st, len(ylinks), sorted({t[:14] for u, t in ylinks if re.search(r"货币统计概览|社会融资规模|信贷收支", t)}), len(direct)))
            done = {}
            for key, section, label in TABLES:
                sec = next((u for u, t in ylinks if section in t), None)
                if sec and sec not in done:
                    sst, spage = ask(sec)
                    done[sec] = (sst, spage)
                sst, spage = done.get(sec, ("no section link", ""))
                links = table_links(spage, sec) if spage else direct
                if year == max(years) or key == "money":
                    files["%d.%s.section.stream" % (year, key)] = "\n".join("%s\t%s" % (t, u) for t, u in links)
                hit = [(t, u) for t, u in links if label in t and "地区" not in t]
                r.log("%s: section %s | %d tables on it | match for '%s': %s" % (key, sst, len(links), label, [(clean(t)[-70:], urllib.parse.urlparse(u).path[-44:]) for t, u in hit[:2]]))
                if not hit:
                    r.log("      table labels on the page: %s" % [clean(t)[-40:] for t, u in links[:24]])
                    continue
                tst, thtml = ask(hit[0][1])
                rows = reduced_table(thtml)
                files["%d.%s.table" % (year, key)] = "\n".join("\t".join(c for c in row) for row in rows)
                r.log("      table -> %s | %s chars | %d rows; widths %s" % (tst, format(len(thtml), ","), len(rows), sorted({len(x) for x in rows})))
                for row in rows[:7] + rows[-3:]:
                    r.log("        %s" % clean(" | ".join(c[:26] for c in row[:9]))[:330])
        r.section("Reduced copies for tests")
        for name, text in files.items():
            raw = gzip.compress(text.encode("utf-8"))
            b64 = base64.b64encode(raw).decode()
            r.lines.append("<!-- FILE %s %d bytes" % (name, len(text.encode("utf-8"))))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("FILE-END -->")
            r.log("reduced copy %s: %s bytes of text" % (name, format(len(text.encode("utf-8")), ",")))
        r.ok("probe done: nothing written to the bucket, no function run")
    return 0


if __name__ == "__main__":
    sys.exit(main())
