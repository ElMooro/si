#!/usr/bin/env python3
"""ops 7327 - read only: how five of the trade ministry's releases word their semiconductor and totals lines.

Khalid, 2026-12-07 08:57 CT: "Korea chip pair: on the same boom-stage table, this pair has no sales reading and no
stage. I have not looked into why. Do this"

The dry run of the Korea trade bank (ops 7326) read sixteen months; two came out with a wrong semiconductor figure
and several older ones were refused. This opens five of those releases (page, then the Hangul attachment), and prints
the lines that name semiconductors or the month's totals near the top of each, with the press office's people and
telephone numbers taken out, so the reader is mended on the ministry's real wording. About nine honest requests.
Nothing is written.
"""
from pathlib import Path
import re
import sys
import time
import urllib.parse

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-korea-trade" / "source"))
NAME = "ops_7327_korea_release_lines_look"
MONTHS = ("2026-06", "2026-05", "2025-12")
PEOPLE = re.compile(r"(과\s?장|사무관|주무관|서기관|팀\s?장|국\s?장|연구관|연구원|실\s?장|차\s?관|장\s?관|정책관|대변인|책임자|담당자)\s+[가-힣]{2,4}(?=\s|\(|$)")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"\(?\b0\d{1,2}\)?\s?[-–]\s?\d{3,4}\s?[-–]\s?\d{4}\b", "<phone>", text)
    return PEOPLE.sub(lambda m: m.group(1) + " <name>", text).replace("\n", " ")


def main():
    from ops_report import report
    import hangul_docs
    import korea_release
    import lambda_function as engine
    with report(NAME) as r:
        r.heading("ops 7327 - five releases' own wording (read only)")
        listing = {}
        for index in range(1, 4):
            for number, title, href in engine.rows_of(engine.ask(engine.board_url(index))):
                month = korea_release.month_of(title)
                if month and month not in listing:
                    listing[month] = (number, title, href)
            time.sleep(2.0)
        for month in MONTHS:
            r.section(month)
            if month not in listing:
                r.log("not listed on the first five pages")
                continue
            number, title, href = listing[month]
            try:
                page = engine.ask(urllib.parse.urljoin(engine.BOARD, href))
                time.sleep(2.0)
                lines, what = hangul_docs.page_lines(page), "page"
                files = engine.order(hangul_docs.attachments(page))
                if not any("반도체" in x and "억" in x for x in lines) and files:
                    blob = engine.ask(urllib.parse.urljoin(engine.BOARD, files[0][1]), engine.MOST_FILE)
                    time.sleep(2.0)
                    what = hangul_docs.kind(blob)
                    lines = hangul_docs.lines(blob) or []
            except Exception as exc:  # noqa: BLE001
                r.log("not opened: %s" % type(exc).__name__)
                continue
            r.log("%s | %s | read from %s | %d lines" % (number, clean(title), what, len(lines)))
            shown = 0
            cut = next((i for i, x in enumerate(lines) if i > 12 and re.search(r"담당\s*부서", x)), 330)     # only the body before the press office's block
            for i, line in enumerate(lines[:min(cut, 330)]):
                if ("반도체" in line and re.search(r"\d", line)) or ("수출은" in line and "억" in line) or "주요품목별" in line or "증가품목" in line or "주력" in line and "품목" in line:
                    r.log("    %3d: %s" % (i, clean(line)[:520]))
                    shown += 1
                    if shown >= 16:
                        break
            try:
                got = korea_release.read(lines, month)
                r.log("    the reader today: exports %s (%s%%), chips %s, items %d" % (got.get("exports_usd_bn"), got.get("exports_yoy_pct"), got.get("chips"), len(got.get("items") or [])))
            except Exception as exc:  # noqa: BLE001
                r.log("    the reader today: %s: %s" % (type(exc).__name__, clean(exc)[:200]))
        r.section("Verdict")
        r.ok("read only")


if __name__ == "__main__":
    main()
