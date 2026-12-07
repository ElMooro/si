#!/usr/bin/env python3
"""ops 7325 - read only: the trade ministry's monthly "exports and imports" releases, as real pages to build a reader on.

Khalid, 2026-12-07 08:57 CT: "Korea chip pair: on the same boom-stage table, this pair has no sales reading and no
stage. I have not looked into why. Do this"

Korea's Ministry of Trade, Industry and Resources publishes each month's exports by product on the 1st of the next
month on its press board (the page states the licence: 공공누리 1유형, free use with the source named). This walks the
board's search for the release title, lists the monthly releases, opens a spread of them (the newest fourteen and a
few older ones), and hands back each page reduced to its text as a FILE block, with the tags around the body named,
so a reader and its tests are built on what the ministry really serves.

About 25 honest requests, one a second. Not a routine check: run it again only to rebuild the fixtures.
Nothing is written to the bucket; no function is run; no key is read.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import html
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7325_korea_trade_release_pages"
CLIENT = "JustHodl-research/1.0 (+https://justhodl.ai)"
BOARD = "https://www.motir.go.kr/kor/article/ATCL3f49a5a8c"
TITLE = re.compile(r"^(\d{4})년\s*(\d{1,2})월\s*수출입\s*동향$")
OLDER = ("2025-06", "2025-01", "2024-06", "2023-06")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"\(?\b0\d{1,2}\)?[- ]\d{3,4}[- ]\d{4}\b", "<phone>", text)
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def ask(url, most=1_500_000):
    req = urllib.request.Request(url, headers={"User-Agent": CLIENT, "Accept": "*/*"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, resp.read(most)
    except urllib.error.HTTPError as exc:
        return exc.code, b""
    except Exception as exc:
        return None, type(exc).__name__.encode()


PEOPLE = re.compile(r"(과\s?장|사무관|주무관|서기관|팀\s?장|국\s?장|연구관|연구원|실\s?장|차\s?관|장\s?관|정책관|대변인)\s+[가-힣]{2,4}(?=\s|\(|$)")


def text_of(page):
    """A page's text with the press office's people and telephone numbers taken out (the report is a public file)."""
    page = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", page)
    text = re.sub(r"\s+", " ", html.unescape(re.sub(r"(?s)<[^>]+>", " ", page))).strip()
    text = PEOPLE.sub(lambda m: m.group(1) + " <name>", text)
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", text)
    return re.sub(r"\(?\b0\d{1,2}\)?\s?[-–]\s?\d{3,4}\s?[-–]\s?\d{4}\b", "<phone>", text)


def rows_of(page):
    out = []
    for href, number, inner in re.findall(r"<a[^>]+href=[\"']([^\"']*?/kor/article/ATCL3f49a5a8c/(\d+)/view[^\"']*)[\"'][^>]*>(.*?)</a>", page, re.S):
        title = re.sub(r"\s+", " ", html.unescape(re.sub(r"(?s)<[^>]+>", " ", inner))).strip()
        if title:
            out.append((number, title, html.unescape(href)))
    return out


def main():
    from ops_report import report
    now = datetime.now(timezone.utc)
    asked = 0
    with report(NAME) as r:
        r.heading("ops 7325 - the trade ministry's monthly export releases as real pages (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        r.section("1. the board's search, page by page")
        monthly, seen, dates = {}, set(), {}
        for index in range(1, 9):
            url = BOARD + "?" + urllib.parse.urlencode({"pageIndex": index, "searchKeyword": "수출입 동향", "searchCondition": "1"})
            status, raw = ask(url)
            asked += 1
            page = raw.decode("utf-8", "replace")
            rows = rows_of(page)
            new = [x for x in rows if x[0] not in seen]
            seen.update(x[0] for x in rows)
            hits = 0
            for number, title, href in new:
                m = TITLE.match(title)
                if m:
                    month = "%s-%02d" % (m.group(1), int(m.group(2)))
                    monthly.setdefault(month, (number, title, href))
                    hits += 1
            if index == 1:
                tr = re.search(r"(?s)<tr[^>]*>(?:(?!</tr>).)*?/%s/view.*?</tr>" % re.escape(rows[0][0]), page) if rows else None
                r.log("the first row's cells: %s" % clean(text_of(tr.group(0)))[:260] if tr else "no row markup found")
                r.log("paging words on the page: %s" % sorted(set(re.findall(r"pageIndex=\d+", page)))[:12])
            r.log("page %d: status %s, %d bytes, %d rows (%d new), %d monthly releases; titles %s" % (
                index, status, len(raw), len(rows), len(new), hits, clean(json.dumps([t for _, t, _ in new][:10], ensure_ascii=False))[:420]))
            time.sleep(1.0)
            if not new:
                break
        r.log("monthly releases found: %d, %s .. %s" % (len(monthly), min(monthly) if monthly else None, max(monthly) if monthly else None))
        r.log("    %s" % json.dumps({k: monthly[k][0] for k in sorted(monthly)}))

        r.section("2. the pages")
        want = sorted(monthly, reverse=True)[:14] + [m for m in OLDER if m in monthly]
        files = {}
        for month in dict.fromkeys(want):
            number, title, href = monthly[month]
            status, raw = ask(urllib.parse.urljoin(BOARD, href))
            asked += 1
            page = raw.decode("utf-8", "replace")
            body = text_of(page)
            at = body.find("주요품목별")
            where = None
            spot = page.find("주요품목별")
            if spot > 0:
                opened = re.findall(r"<(div|article|section|td|pre|p)\b([^>]*)>", page[:spot])
                where = [(t, re.sub(r"\s+", " ", a.strip())[:60]) for t, a in opened[-4:]]
            registered = re.search(r"등록일\s*:?\s*(\d{4}-\d{2}-\d{2})", body)
            r.log("%s (%s): status %s, %d bytes, %d characters of text; items table %s; registered %s; chips sentences %d; tags before the table %s" % (
                month, number, status, len(raw), len(body), "at %d" % at if at >= 0 else "NOT in the page text", registered.group(1) if registered else None,
                len(re.findall(r"반도체[^.]{0,60}%", body)), where))
            files[month] = {"article": number, "title": title, "status": status, "bytes": len(raw), "registered": registered.group(1) if registered else None, "text": body}
            time.sleep(1.0)
        r.log("requests made to the ministry: %d" % asked)

        r.section("3. the newest page's figures lines (the ministry's own text)")
        newest = files.get(max(files)) if files else None
        if newest:
            body = newest["text"]
            for mark in ("주요품목별", "주요지역별", "고정가격", "수출은", "무역수지"):
                for m in list(re.finditer(mark, body))[:2]:
                    r.log("    ...%s..." % clean(body[max(0, m.start() - 90): m.start() + 330]))

        blob = base64.b64encode(gzip.compress(json.dumps(files, ensure_ascii=False).encode("utf-8"), 9)).decode()
        r.lines.append("<!-- FILE korea-trade-releases.json.gz %d characters" % len(blob))
        for i in range(0, len(blob), 3000):
            r.lines.append(blob[i:i + 3000])
        r.lines.append("FILE-END -->")
        r.section("Verdict")
        r.ok("%d pages handed back as text (%d characters of base64)" % (len(files), len(blob)))


if __name__ == "__main__":
    main()
