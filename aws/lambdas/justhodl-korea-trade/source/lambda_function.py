"""justhodl-korea-trade - Korea's monthly exports as its trade ministry releases them, semiconductors first.

Khalid, 2026-12-07: "Korea chip pair: on the same boom-stage table, this pair has no sales reading and no stage. I
have not looked into why. Do this". The pair's only source was a search of news headlines that found nothing. The
figure itself is published, free to use with the source named (공공누리 1유형), by Korea's Ministry of Trade, Industry
and Resources on the 1st of each month: exports by product, semiconductors among them, with the change on the year.

A BANK: this is the one function that asks the ministry. Once a day it reads the first page of the press board's
search for the release title (one request); a month it has not read costs one more request for the release's page
and, when the page does not carry the body, one or two for the Hangul attachment. A request every two seconds; it
stops after four refusals in a row. The first run walks eight pages of the board to learn which releases there are
and reads the newest ten; later runs work back through the rest, ten a day, from the list it kept.

Kept: each release as the ministry served it, OUTSIDE the published folder (korea-trade-bank/original/, closed - a
release's header names the press office's people); the figures read from each month (data/warm/korea-trade/); the
reading engines and the page use (data/korea-trade.json). aws/shared/korea_trade_read.py is its reader.
"""
from datetime import datetime, timezone
import gzip
import hashlib
import html
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request

import hangul_docs
import korea_release
import korea_trade

VERSION = korea_trade.VERSION
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
BOARD = "https://www.motir.go.kr/kor/article/ATCL3f49a5a8c"
SEARCH = "수출입 동향"
CLIENT = "JustHodl-research/1.0 (+https://justhodl.ai)"
ROOT = "data/warm/korea-trade/"
RELEASES = ROOT + "releases.json.gz"
STATE = ROOT + "_state.json"
ORIGINAL = "korea-trade-bank/original/"
DOCUMENT = "data/korea-trade.json"
PACE = 2.0
REFUSALS = 4
PAGES_FIRST, PAGES_DAILY = 8, 1
MOST_NEW = 10             # releases read in one run: the first run takes the newest ten, later runs work back through the rest
MOST_PAGE, MOST_FILE = 3_000_000, 40_000_000
DROPPED = ("RemoteDisconnected", "ConnectionReset", "IncompleteRead", "TimeoutError", "timeout")
AGAIN = 6.0
TRIES = 4                 # a listed month that could not be read is tried on this many runs, then left until its page or the reader changes


class Refused(RuntimeError):
    """The ministry's site did not answer a request."""


def ask(url, most=MOST_PAGE):
    req = urllib.request.Request(url, headers={"User-Agent": CLIENT, "Accept": "*/*"})
    try:
        with urllib.request.urlopen(req, timeout=40) as resp:
            if resp.status != 200:
                raise Refused("status %s" % resp.status)
            return resp.read(most + 1)[:most]
    except urllib.error.HTTPError as exc:
        raise Refused("status %s" % exc.code) from None
    except Refused:
        raise
    except Exception as exc:  # noqa: BLE001 - any failure to answer is a refusal to this bank
        raise Refused(type(exc).__name__) from None


def board_url(index):
    return BOARD + "?" + urllib.parse.urlencode({"pageIndex": index, "searchKeyword": SEARCH, "searchCondition": "1"})


def rows_of(raw):
    """(article number, title, address) of each release listed on a board page."""
    page = raw.decode("utf-8", "replace")
    out, seen = [], set()
    for href, number, inner in re.findall(r"<a[^>]+href=[\"']([^\"']*?/kor/article/ATCL3f49a5a8c/(\d+)/view[^\"']*)[\"'][^>]*>(.*?)</a>", page, re.S):
        title = hangul_docs.tidy(html.unescape(re.sub(r"(?s)<[^>]+>", " ", inner)))
        if title and number not in seen:
            seen.add(number)
            out.append((number, title, html.unescape(href)))
    return out


def registered(lines):
    for i, line in enumerate(lines[:400]):
        if "등록일" in line:
            m = re.search(r"(\d{4}-\d{2}-\d{2})", " ".join(lines[i:i + 3]))
            if m:
                return m.group(1)
    return None


def order(files):
    """Attachments in the order worth opening: a .hwpx, then a .hwp, then one whose kind the name does not say; never a PDF or a sheet."""
    rank = []
    for name, href in files:
        low = name.lower()
        if re.search(r"\.(pdf|xlsx|xls|zip|png|jpg)\b", low):
            continue
        rank.append((0 if ".hwpx" in low else 1 if ".hwp" in low else 2, len(rank), name, href))
    return [(name, href) for _, _, name, href in sorted(rank)][:3]


def read_release(month, article, href, fetch, pause):
    """({figures}, original bytes, what it was read from) for one release; raises Shape or Refused."""
    raw = fetch(urllib.parse.urljoin(BOARD, href), MOST_PAGE)
    lines = hangul_docs.page_lines(raw)
    when = registered(lines)
    why = None
    try:
        out = korea_release.read(lines, month)
        out.update(read_from="the release's page", registered=when)
        return out, raw, "page"
    except korea_release.Shape as exc:
        why = "page: %s" % exc
    files = hangul_docs.attachments(raw)
    if files and not order(files):
        why += "; attached only as %s, which this bank does not open" % ", ".join(sorted({(re.search(r"\.(pdf|xlsx|xls|zip|png|jpg)\b", n.lower()) or [0, "a file"])[1] for n, _ in files}))
    for name, link in order(files):
        pause()
        blob = fetch(urllib.parse.urljoin(BOARD, link), MOST_FILE)
        what = hangul_docs.kind(blob)
        if what not in ("hwpx", "hwp"):
            why += "; an attachment that is %s" % (what or "of no kind this bank opens")
            continue
        try:
            out = korea_release.read(hangul_docs.lines(blob), month)
            out.update(read_from="the release's .%s attachment" % what, registered=when)
            return out, blob, what
        except (korea_release.Shape, hangul_docs.Unreadable) as exc:
            why += "; .%s: %s" % (what, exc)
    raise korea_release.Shape(why or "nothing readable")


def same_try(note, entry):
    """Whether a month's earlier tries were of this same release by this same reader: a mended reader, or a release the
    ministry replaced, starts the count again (a note kept before the reader had an edition is of edition 1)."""
    return isinstance(note, dict) and note.get("article") == entry["article"] and str(note.get("reader", "1")) == korea_release.READER


def read_again(s3, releases, log=print):
    """A month an older reader read is read again from the bank's OWN kept original (no request to the ministry) once
    the reader changes, so a mended reader fills what an older one left out (2023-07 .. 09: Japan and India stated
    beside a six-region table). The new reading is taken only when it gives the same exports and no fewer products or
    regions; either way the month is marked with this edition, so it is looked at once. Returns the months changed."""
    changed = []
    for month in sorted(releases):
        rel = releases[month]
        if not isinstance(rel, dict) or str(rel.get("reader", "1")) == korea_release.READER:
            continue
        what = "page" if "page" in str(rel.get("read_from")) else "hwpx" if ".hwpx" in str(rel.get("read_from")) else "hwp" if ".hwp" in str(rel.get("read_from")) else None
        new = None
        if what and s3 is not None:
            try:
                raw = gzip.decompress(s3.get_object(Bucket=BUCKET, Key="%s%s.%s.gz" % (ORIGINAL, month, what))["Body"].read())
                lines = hangul_docs.page_lines(raw) if what == "page" else hangul_docs.lines(raw)
                new = korea_release.read(lines, month)
            except Exception as exc:  # noqa: BLE001 - a missing or unreadable original leaves the month as it was read
                log("[korea-trade] %s not read again from its kept original: %s" % (month, str(exc)[:160]))
        if (new and new.get("exports_usd_bn") == rel.get("exports_usd_bn") and len(new.get("items") or []) >= len(rel.get("items") or [])
                and len(new.get("regions") or []) >= len(rel.get("regions") or [])
                and (len(new.get("regions") or []), len(new.get("items") or [])) != (len(rel.get("regions") or []), len(rel.get("items") or []))):
            keep = {k: rel[k] for k in ("article", "title", "read_at", "read_from", "registered") if k in rel}
            releases[month] = dict(new, **keep)
            changed.append(month)
            log("[korea-trade] %s read again from its kept original: regions %d -> %d, products %d -> %d" % (
                month, len(rel.get("regions") or []), len(new.get("regions") or []), len(rel.get("items") or []), len(new.get("items") or [])))
        releases[month] = dict(releases[month], reader=korea_release.READER)      # a copy: the held reading stays as it was
    return changed


def get_json(s3, key):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception as exc:  # noqa: BLE001
        code = str(getattr(exc, "response", {}).get("Error", {}).get("Code"))
        if code in ("NoSuchKey", "404"):
            return None
        raise
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def run(s3, fetch, now, dry=False, log=print, sleep=time.sleep, pages=None, most=MOST_NEW):
    stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    held = (get_json(s3, RELEASES) if s3 is not None else None) or {}
    releases = dict(held.get("releases") or {})
    state = (get_json(s3, STATE) if s3 is not None else None) or {}
    tried = dict(state.get("tried") or {})
    problems, asked, refusals, originals = [], 0, 0, {}

    def pause():
        sleep(PACE)

    def get(url, most_bytes):
        nonlocal asked, refusals
        asked += 1
        try:
            raw = fetch(url, most_bytes)
        except Refused as first:
            if not any(word in str(first) for word in DROPPED):
                refusals += 1
                raise
            sleep(AGAIN)                               # a dropped connection is asked once more, after a pause
            asked += 1
            try:
                raw = fetch(url, most_bytes)
            except Refused:
                refusals += 1
                raise
        refusals = 0
        return raw

    known = dict(held.get("listing") or {})
    listing = {}
    for index in range(1, (pages or (PAGES_DAILY if known else PAGES_FIRST)) + 1):
        try:
            rows = rows_of(get(board_url(index), MOST_PAGE))
        except Refused as exc:
            problems.append("the board's page %d did not answer: %s" % (index, exc))
            break
        for number, title, href in rows:
            month = korea_release.month_of(title)
            if month and month not in listing:
                listing[month] = {"article": number, "title": title}
        if not rows:
            break
        pause()
    if not listing and not problems:
        problems.append("the board lists no monthly release under its usual title")
    known.update(listing)

    again = read_again(s3, releases, log)
    read_now = []
    for month in sorted(known, reverse=True):
        entry = known[month]
        if month in releases and releases[month].get("article") == entry["article"]:
            continue
        if same_try(tried.get(month), entry) and tried[month].get("n", 0) >= TRIES:
            continue
        if len(read_now) >= most or refusals >= REFUSALS:
            break
        pause()
        try:
            out, original, what = read_release(month, entry["article"], "/kor/article/ATCL3f49a5a8c/%s/view" % entry["article"], get, pause)
        except Refused as exc:
            problems.append("%s: the release did not answer: %s" % (month, exc))
            if refusals >= REFUSALS:
                problems.append("stopped after %d refusals in a row" % refusals)
                break
            continue
        except korea_release.Shape as exc:
            n = tried[month].get("n", 0) + 1 if same_try(tried.get(month), entry) else 1
            tried[month] = {"article": entry["article"], "reader": korea_release.READER, "n": n, "why": str(exc)[:300], "at": stamp}
            problems.append("%s: not read (%s)" % (month, str(exc)[:200]))
            continue
        out.update(article=entry["article"], title=entry["title"], read_at=stamp, reader=korea_release.READER)
        releases[month] = out
        tried.pop(month, None)
        originals[month] = (original, what)
        read_now.append(month)
        log("[korea-trade] %s read from %s: exports %s, chips %s (%s%%)" % (month, what, out.get("exports_usd_bn"), out["chips"]["usd_bn"], out["chips"]["yoy_pct"]))

    for month, note in tried.items():
        if month not in releases and not any(p.startswith(month + ":") for p in problems):
            problems.append("%s: not read on %d run(s) (%s)" % (month, note.get("n", 0), str(note.get("why"))[:160]))
    doc = korea_trade.build(releases, now.date(), stamp, sorted(set(problems)), known)
    doc["asked"] = {"requests_this_run": asked, "months_read_this_run": read_now, "months_read_again": again}
    body = json.dumps(doc, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    written = []
    if not dry and s3 is not None:
        for month, (original, what) in originals.items():
            key = "%s%s.%s.gz" % (ORIGINAL, month, {"page": "page", "hwpx": "hwpx", "hwp": "hwp"}[what])
            s3.put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(original, 6), ContentType="application/gzip")
            written.append(key)
        if read_now or again or not held or known != (held.get("listing") or {}) or any(str(r.get("reader", "1")) != str((held.get("releases") or {}).get(m, {}).get("reader", "1")) for m, r in releases.items() if isinstance(r, dict)):
            s3.put_object(Bucket=BUCKET, Key=RELEASES, Body=gzip.compress(json.dumps({"releases": releases, "listing": known, "written": stamp}, ensure_ascii=False).encode("utf-8"), 6),
                          ContentType="application/json", ContentEncoding="gzip")
            written.append(RELEASES)
        if doc.get("ok") or get_json(s3, DOCUMENT) is None:
            s3.put_object(Bucket=BUCKET, Key=DOCUMENT, Body=body, ContentType="application/json", CacheControl="public, max-age=300")
            written.append(DOCUMENT)
        s3.put_object(Bucket=BUCKET, Key=STATE, Body=json.dumps({"at": stamp, "version": VERSION, "requests": asked, "read": read_now, "tried": tried,
                                                              "months": len(releases), "newest": max(releases) if releases else None,
                                                              "sha256": hashlib.sha256(body).hexdigest()}, ensure_ascii=False).encode("utf-8"),
                      ContentType="application/json")
        written.append(STATE)
    out = {"ok": bool(doc.get("ok")), "engine": "justhodl-korea-trade", "version": VERSION, "dry_run": bool(dry), "at": stamp, "month": doc.get("month"),
           "months": len(releases), "read_this_run": read_now, "requests": asked, "problems": len(doc.get("problems") or []), "written": len(written), "headline": doc.get("headline")}
    log("[korea-trade] " + json.dumps(out, ensure_ascii=False))
    return out, doc, releases


def lambda_handler(event=None, context=None):
    import boto3
    event = event if isinstance(event, dict) else {}
    s3 = boto3.client("s3", region_name="us-east-1")
    out, _, _ = run(s3, ask, datetime.now(timezone.utc), dry=bool(event.get("dry_run")))
    return out
