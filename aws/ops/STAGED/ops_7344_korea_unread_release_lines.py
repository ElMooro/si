#!/usr/bin/env python3
"""ops 7344 - read only: the lines of every release the Korea trade bank could not read, so its reader is mended.

Khalid, 2026-12-10: "Finish what claude was working on justhodl.ai keep working on the last task claude was working on"

The bank (justhodl-korea-trade 1.0.0) reads 16 months; it refuses 2025-12 (the annual release) and every release from
2025-05 back ("no exports total or no semiconductor figure in the release"), and each refused month is tried on four
runs, then left until its page changes. Unread months' pages are not kept, so the reader can only be mended on the
ministry's own wording fetched again. This takes the bank's kept list (no board pages), opens each unread release once
(the page, and the Hangul attachment when the page has no body), and prints the lines as one gzip+base64 block, with
the press office's people, telephone numbers and addresses taken out. About two requests a month, one every three
seconds, stopping after three refusals in a row. The releases are free to use with the source named (공공누리 1유형).
Nothing is written to S3.
"""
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
NAME = "ops_7344_korea_unread_release_lines"
BUCKET = "justhodl-dashboard-live"
PACE = 3.0
MOST_LINES = 1200
PEOPLE = re.compile(r"(과\s?장|사무관|주무관|서기관|팀\s?장|국\s?장|연구관|연구원|실\s?장|차\s?관|장\s?관|정책관|대변인|책임자|담당자)\s*[:：]?\s*[가-힣]{2,4}(?=\s|\(|,|$)")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"\(?\b0\d{1,2}\)?\s?[-–.)]\s?\d{3,4}\s?[-–.]\s?\d{4}\b", "<phone>", text)
    text = re.sub(r"\b\d{3,4}\s?[-–]\s?\d{4}\b", "<phone>", text)
    return PEOPLE.sub(lambda m: m.group(1) + " <name>", text)


def main():
    import boto3
    from ops_report import report
    import hangul_docs
    import korea_release
    import lambda_function as engine
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7344 - the lines of the releases the Korea trade bank could not read (read only)")
        r.section("the bank's state")
        held = engine.get_json(s3, engine.RELEASES) or {}
        state = engine.get_json(s3, engine.STATE) or {}
        releases, listing, tried = held.get("releases") or {}, held.get("listing") or {}, state.get("tried") or {}
        r.log("state: %s" % json.dumps({k: state.get(k) for k in ("at", "version", "requests", "read", "months", "newest")}, ensure_ascii=False))
        r.log("tries: %s" % json.dumps({m: t.get("n") for m, t in sorted(tried.items())}, ensure_ascii=False))
        unread = sorted((m for m in listing if m not in releases), reverse=True)
        r.log("listed %d, read %d, not read %d: %s" % (len(listing), len(releases), len(unread), unread))
        r.section("the releases")
        out, refusals = {}, 0
        for month in unread:
            entry = listing[month]
            href = "/kor/article/ATCL3f49a5a8c/%s/view" % entry["article"]
            try:
                time.sleep(PACE)
                page = engine.ask(urllib.parse.urljoin(engine.BOARD, href))
                refusals = 0
                got = {"title": clean(entry["title"]), "article": entry["article"], "page": [clean(x) for x in hangul_docs.page_lines(page)][:MOST_LINES]}
                files = hangul_docs.attachments(page)
                got["files"] = [clean(n) for n, _ in files]
                best = engine.order(files)
                if best:
                    time.sleep(PACE)
                    blob = engine.ask(urllib.parse.urljoin(engine.BOARD, best[0][1]), engine.MOST_FILE)
                    got["kind"] = hangul_docs.kind(blob)
                    if got["kind"] in ("hwp", "hwpx"):
                        got["doc"] = [clean(x) for x in hangul_docs.lines(blob)][:MOST_LINES]
            except engine.Refused as exc:
                refusals += 1
                r.warn("%s: not answered (%s)" % (month, exc))
                if refusals >= 3:
                    r.warn("stopped after three refusals in a row")
                    break
                continue
            except Exception as exc:  # noqa: BLE001
                r.warn("%s: %s: %s" % (month, type(exc).__name__, clean(exc)[:200]))
                continue
            verdict = []
            for what in ("page", "doc"):
                if got.get(what):
                    try:
                        read = korea_release.read(got[what], month)
                        verdict.append("%s read: exports %s chips %s" % (what, read.get("exports_usd_bn"), read["chips"]))
                    except Exception as exc:  # noqa: BLE001
                        verdict.append("%s: %s" % (what, exc))
            r.log("%s | %s | page %d lines | %s %d lines | %s" % (month, got["title"], len(got["page"]), got.get("kind"), len(got.get("doc") or []), " ; ".join(verdict)[:400]))
            out[month] = got
        blob = base64.b64encode(gzip.compress(json.dumps(out, ensure_ascii=False).encode("utf-8"), 9)).decode("ascii")
        r.section("lines (gzip + base64 of {month: {title, article, files, kind, page, doc}})")
        r.log("months %d, %d characters" % (len(out), len(blob)))
        for i in range(0, len(blob), 4000):
            r.log("B64 %s" % blob[i:i + 4000])
        r.section("Verdict")
        r.ok("read only: %d of %d unread releases fetched" % (len(out), len(unread)))


if __name__ == "__main__":
    main()
