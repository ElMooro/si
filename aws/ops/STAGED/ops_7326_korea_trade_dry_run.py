#!/usr/bin/env python3
"""ops 7326 - read only: the Korea trade bank run from the repository against the ministry's real board, nothing written.

Khalid, 2026-12-07 08:57 CT: "Korea chip pair: on the same boom-stage table, this pair has no sales reading and no
stage. I have not looked into why. Do this"

justhodl-korea-trade's own run() in dry mode, with no bucket: it walks the press board's search (eight pages), reads
every monthly release it lists - from the page when the page carries the body, else from the Hangul attachment - and
builds the reading. Shown: what each month was read from and its figures, every month that could not be read and
why, and the reading's headline. Then the attachment readers are held against the page: for three months whose page
carries the body, the attachment is read too and the two must give the same figures.

Handed back as FILE blocks: the reading (for the page's fixture) and the lines of a few releases with the press
office's people and telephone numbers taken out (for the readers' tests).

About 90 honest requests to the ministry, one a second. Not a routine check.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import re
import sys
import time
import urllib.parse

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-korea-trade" / "source"))
NAME = "ops_7326_korea_trade_dry_run"
PEOPLE = re.compile(r"(과\s?장|사무관|주무관|서기관|팀\s?장|국\s?장|연구관|연구원|실\s?장|차\s?관|장\s?관|정책관|대변인|책임자|담당자)\s+[가-힣]{2,4}(?=\s|\(|$)")
BESIDE = ("2026-11", "2026-10", "2026-09")
KEEP = {"2026-11": ("page", "doc"), "2026-09": ("doc",), "2025-11": ("page",), "2025-08": ("page",)}


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"\(?\b0\d{1,2}\)?\s?[-–]\s?\d{3,4}\s?[-–]\s?\d{4}\b", "<phone>", text)
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def no_people(lines):
    out = []
    for line in lines:
        line = PEOPLE.sub(lambda m: m.group(1) + " <name>", clean(line))
        out.append(line)
    return out


def figures(rel):
    chips = rel.get("chips") or {}
    return (rel.get("exports_usd_bn"), rel.get("exports_yoy_pct"), rel.get("imports_usd_bn"), rel.get("balance_usd_bn"), chips.get("usd_bn"), chips.get("yoy_pct"),
            len(rel.get("items") or []), len(rel.get("regions") or []), sorted((rel.get("memory") or {})))


def block(r, name, obj):
    blob = base64.b64encode(gzip.compress(json.dumps(obj, ensure_ascii=False).encode("utf-8"), 9)).decode()
    r.lines.append("<!-- FILE %s %d characters" % (name, len(blob)))
    for i in range(0, len(blob), 3000):
        r.lines.append(blob[i:i + 3000])
    r.lines.append("FILE-END -->")
    r.log("handed back %s: %s characters" % (name, format(len(blob), ",")))


def main():
    from ops_report import report
    import hangul_docs
    import korea_release
    import lambda_function as engine
    now = datetime.now(timezone.utc)
    kept, sizes = {}, {}

    def fetch(url, most):
        raw = engine.ask(url, most)
        kept[url] = raw
        sizes[url] = len(raw)
        return raw

    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7326 - the Korea trade bank, dry, on the ministry's real board (nothing written), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        r.section("1. the engine's own run, dry")
        t0 = time.time()
        out, doc, releases = engine.run(None, fetch, now, dry=True, log=lambda *_: None, pages=engine.PAGES_FIRST)
        r.log("run: %s" % clean(json.dumps(out, ensure_ascii=False)))
        r.log("%d requests in %.0f s; %.1f MB fetched; largest answer %.2f MB" % (out["requests"], time.time() - t0, sum(sizes.values()) / 1e6, max(sizes.values()) / 1e6 if sizes else 0))
        for month in sorted(releases, reverse=True):
            rel = releases[month]
            r.log("    %s | %-32s | exports %s (%s%%) | imports %s | balance %s | chips %s (%s%%) share %s%% %s | items %d%s | regions %d | memory %s | year lines %d / %d | registered %s" % (
                month, rel.get("read_from"), rel.get("exports_usd_bn"), rel.get("exports_yoy_pct"), rel.get("imports_usd_bn"), rel.get("balance_usd_bn"),
                rel["chips"]["usd_bn"], rel["chips"]["yoy_pct"], rel["chips"]["share_pct"], "(whole numbers)" if rel["chips"].get("rounded") else "",
                len(rel.get("items") or []), " (listed only)" if rel.get("items_listed_only") else "", len(rel.get("regions") or []), sorted(rel.get("memory") or {}),
                len((rel.get("year_lines") or {}).get("exports") or {}), len((rel.get("year_lines") or {}).get("chips") or {}), rel.get("registered")))
        for p in doc.get("problems") or []:
            r.warn("problem: " + clean(p)[:420])
        check(doc.get("ok") and doc.get("month") and len(releases) >= 6, "the reading: %s" % doc.get("headline"))
        r.log("month %s, %s month(s) behind, stale %s; chips %s; exports %s" % (doc.get("month"), doc.get("months_behind"), doc.get("stale"),
                                                                              clean(json.dumps(doc.get("chips"), ensure_ascii=False)), clean(json.dumps(doc.get("exports")))))
        hist = doc.get("history") or []
        r.log("record: %d months %s .. %s; exact %d; missing between: %s" % (
            len(hist), hist[0]["m"] if hist else None, hist[-1]["m"] if hist else None, sum(1 for h in hist if h.get("exact")),
            [m for m in (korea_month(hist[0]["m"], i) for i in range(1, span(hist))) if m not in {h["m"] for h in hist}] if hist else None))
        r.log("    chips by month: %s" % clean(json.dumps([(h["m"], h.get("chips"), h.get("chips_yoy"), 1 if h.get("exact") else 0) for h in hist]))[:1900])
        r.log("months the board lists that were not read: %s" % doc.get("months_listed_not_read"))
        r.log("the newest month's items: %s" % clean(json.dumps([(i["key"], i["usd_bn"], i["yoy_pct"]) for i in doc.get("items") or []], ensure_ascii=False))[:1200])
        r.log("regions: %s | memory: %s" % (clean(json.dumps([(i["key"], i["usd_bn"], i["yoy_pct"]) for i in doc.get("regions") or []])), clean(json.dumps(doc.get("memory"), ensure_ascii=False))[:500]))

        r.section("2. the attachment readers held against the page")
        lines_kept = {}
        for month in sorted(set(BESIDE) | set(KEEP), reverse=True):
            rel = releases.get(month)
            listed = next((u for u in kept if "/%s/view" % (rel or {}).get("article") in u), None) if rel else None
            if not listed:
                r.log("%s: not read by the run, nothing to compare" % month)
                continue
            page = kept[listed]
            page_lines = hangul_docs.page_lines(page)
            files = hangul_docs.attachments(page)
            r.log("%s: page %d lines; attachments %s" % (month, len(page_lines), clean(json.dumps([n[-44:] for n, _ in files], ensure_ascii=False))))
            if "page" in KEEP.get(month, ()):
                lines_kept[month + " page"] = no_people(page_lines)
            if month not in BESIDE and "doc" not in KEEP.get(month, ()):
                continue
            for name, link in engine.order(files):
                url = urllib.parse.urljoin(engine.BOARD, link)
                try:
                    blob = kept.get(url) or engine.ask(url, engine.MOST_FILE)
                    time.sleep(1.0)
                    what = hangul_docs.kind(blob)
                    doc_lines = hangul_docs.lines(blob)
                    if doc_lines is None:
                        r.log("    %s: an attachment of kind %s (%d bytes), not opened" % (month, what, len(blob)))
                        continue
                    got = korea_release.read(doc_lines, month)
                    same = figures(got) == figures(rel) if rel.get("read_from") == "the release's page" else None
                    text = "    %s: .%s attachment, %d bytes, %d lines -> %s" % (month, what, len(blob), len(doc_lines), figures(got))
                    if same is None:
                        r.log(text)
                    else:
                        check(same, text + (" = the page" if same else " | the page gave %s" % (figures(rel),)))
                    if "doc" in KEEP.get(month, ()):
                        lines_kept["%s %s" % (month, what)] = no_people(doc_lines)
                    break
                except Exception as exc:  # noqa: BLE001
                    check(False, "    %s: the attachment was not read: %s: %s" % (month, type(exc).__name__, clean(exc)[:200]))
        r.section("3. handed back")
        block(r, "korea-trade.json.gz", doc)
        block(r, "korea-release-lines.json.gz", lines_kept)
        r.section("Verdict")
        if fails:
            r.fail("%d check(s) failed" % len(fails))
            sys.exit(1)
        r.ok("the bank reads the ministry's releases; nothing was written")


def korea_month(month, n):
    total = int(month[:4]) * 12 + int(month[5:7]) - 1 + n
    return "%04d-%02d" % (total // 12, total % 12 + 1)


def span(hist):
    a, b = hist[0]["m"], hist[-1]["m"]
    return (int(b[:4]) - int(a[:4])) * 12 + int(b[5:7]) - int(a[5:7])


if __name__ == "__main__":
    main()
