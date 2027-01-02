"""justhodl-china-money - China's money supply and aggregate financing, banked from the People's Bank's own tables.

Khalid, 2026-12-06: "Continue with these: What I'd add, in order" - 3. China money and credit (a repair): the China
liquidity engine's money growth and credit impulse have been empty since FRED's China series ended in 2018-2019.

The source is the bank's Survey and Statistics Department: one page a year, three tables read from it (Money Supply;
Aggregate Financing to the Real Economy, flow and stock). The bank discloses these monthly and free on its website.
Each run asks the statistics root, this year's pages and tables (last year's too until April, while they are still
revised), and any earlier year the bank does not hold yet (all of them on the first run: from 2016). It asks as
itself, one request a second, and stops after four refusals in a row.

Kept: the tables as published OUTSIDE the published folder (china-money-bank/original/, closed); the panel of every
month and the reading under data/ (figures with their source named): data/china-money.json.
"""
from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import json
import os
import time
import urllib.error
import urllib.request

import china_money as M
import pboc_tables as P

ENGINE = "justhodl-china-money"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "data/warm/china-money/"
PANEL = ROOT + "panel.json.gz"
STATE = ROOT + "_state.json.gz"
DOCUMENT = "data/china-money.json"
ORIGINAL = "china-money-bank/original/%d/%s/%s.htm.gz"        # year, table, first 16 of the sha256: outside data/, not published
CLIENT = "JustHodl-research/1.0 (+https://justhodl.ai)"
MAX_BYTES = 4 * 1024 * 1024
PAUSE = 1.0
BUDGET = 420.0                  # seconds of asking; the function's limit is 600
MOST = 110                      # requests in one run (a first fill of eleven years is 67)
TURNED_AWAY = 4
REVISED_UNTIL_MONTH = 4         # last year's tables are asked again in January to April


def ask(url, timeout=40):
    if not P.on_host(url):
        raise ValueError("not the bank's own host")
    req = urllib.request.Request(url, headers={"User-Agent": CLIENT, "Accept": "text/html,*/*;q=0.5"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError("the page is larger than expected")
    return raw


def get_json(s3, key):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception as e:  # noqa: BLE001
        code = getattr(e, "response", {}).get("Error", {}).get("Code") if hasattr(e, "response") else None
        if code in ("NoSuchKey", "404") or type(e).__name__ == "NoSuchKey":
            return None
        raise
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def pack(doc):
    return json.dumps(doc, separators=(",", ":"), ensure_ascii=False, sort_keys=True, allow_nan=False).encode("utf-8")


def put_gz(s3, key, body):
    s3.put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(body, 6, mtime=0), ContentType="application/gzip")


def years_to_ask(now, state, listed, refill=False):
    """This year first, last year while it is still revised, then the years not held yet, newest first."""
    held = state.get("years") or {}
    this = now.year
    want = [this]
    if now.month <= REVISED_UNTIL_MONTH or not (held.get(str(this - 1)) or {}).get("complete"):
        want.append(this - 1)
    for y in range(this - 2, M.FIRST_YEAR - 1, -1):
        if refill or not (held.get(str(y)) or {}).get("complete"):
            want.append(y)
    return [y for y in dict.fromkeys(want) if y in listed and y >= M.FIRST_YEAR]


def run(s3, fetch, now=None, dry=False, refill=False, budget=BUDGET, pause=PAUSE, most=MOST, log=print, clock=time.time, sleep=time.sleep):
    now = now or datetime.now(timezone.utc)
    stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    today = (now + timedelta(hours=8)).date()                               # the day in Beijing
    started = clock()
    state = get_json(s3, STATE) or {}
    panel = get_json(s3, PANEL) or M.new_panel()
    held = state.setdefault("years", {})
    first_seen = state.setdefault("first_seen", {})
    counters = {"asked": 0, "refused": 0, "in_a_row": 0}
    problems, changed, written, stopped, addresses = [], {}, 0, None, {}

    def page(url, what):
        """A page's text, or None (recorded). Stops the run's asking when the publisher has had enough."""
        nonlocal stopped
        if stopped:
            return None
        if counters["asked"] >= most:
            stopped = "the run's %d requests are used" % most
        elif clock() - started > budget:
            stopped = "out of time"
        elif counters["in_a_row"] >= TURNED_AWAY:
            stopped = "the publisher turned %d requests away in a row" % TURNED_AWAY
        if stopped:
            return None
        if counters["asked"] and pause:
            sleep(pause)
        counters["asked"] += 1
        try:
            raw = fetch(url)
        except Exception as e:  # noqa: BLE001 - one page must not cost the others
            counters["refused"] += 1
            counters["in_a_row"] += 1
            problems.append("%s: %s%s" % (what, type(e).__name__, (" %s" % e.code) if isinstance(e, urllib.error.HTTPError) else ""))
            return None
        counters["in_a_row"] = 0
        return raw

    listed = {}
    raw = page(P.ROOT_PAGE, "the statistics root")
    if raw is not None:
        try:
            listed = P.year_pages(P.text(raw))
        except P.Shape as e:
            problems.append("the statistics root: %s" % e)
    for year in years_to_ask(now, state, listed, refill):
        if stopped:
            break
        raw = page(listed[year], "%d: the year's page" % year)
        if raw is None:
            continue
        sections = P.section_pages(P.text(raw), listed[year])
        files, got = {}, {}
        for section in ("money", "afre"):
            if section not in sections:
                problems.append("%d: the year's page names no %s section" % (year, P.SECTIONS[section]))
                continue
            raw = page(sections[section], "%d: the %s section" % (year, section))
            if raw is not None:
                files[section] = P.table_files(P.text(raw), sections[section])
        for key, (section, label) in P.TABLES.items():
            if section not in files:
                continue
            url = P.pick(files[section], key)
            if url is None:
                problems.append("%d: no table named %s in its section (%d tables listed)" % (year, label, len(files[section])))
                continue
            raw = page(url, "%d: the %s table" % (year, key))
            if raw is None:
                continue
            sha = hashlib.sha256(raw).hexdigest()
            was = ((held.get(str(year)) or {}).get("tables") or {}).get(key) or {}
            try:
                parsed = P.PARSERS[key](P.text(raw))
                months = sorted(parsed["series"]["m2"] if key == "money" else parsed["rows"] if key == "afre_flow" else parsed["rows"]["total"])
                if not months or {m[:4] for m in months} != {"%04d" % year}:
                    raise P.Shape("its months are %s..%s, not of %d" % (months[:1], months[-1:], year))
                if was.get("months") and len(months) < was["months"]:
                    raise P.Shape("%d months where %d are held" % (len(months), was["months"]))
            except P.Shape as e:
                problems.append("%d: the %s table: %s" % (year, key, e))
                continue
            got[key] = len(months)
            addresses.setdefault(str(year), {})[key] = url
            n = M.merge_year(panel, year, key, parsed)
            entry = {"months": len(months), "newest": months[-1], "sha256": sha, "address": url, "asked_at": stamp, "changed_at": was.get("changed_at")}
            if sha != was.get("sha256"):
                entry["changed_at"] = stamp
                if not dry:
                    put_gz(s3, ORIGINAL % (year, key, sha[:16]), raw)
                    written += 1
            if n:
                changed["%d %s" % (year, key)] = n
            held.setdefault(str(year), {}).setdefault("tables", {})[key] = entry
        if len(got) == len(P.TABLES):
            box = held.setdefault(str(year), {})
            full = all(n == 12 for n in got.values())
            box["complete"] = full and (year < now.year - 1 or (year == now.year - 1 and now.month > REVISED_UNTIL_MONTH))
            box["asked_at"] = stamp
    for m in panel["money"].get("m2", {}):
        first_seen.setdefault(m, today.isoformat() if (state.get("filled") and m not in (state.get("known") or [])) else None)
    known = sorted(panel["money"].get("m2", {}))
    newest_tables = {k: {"address": v.get("address"), "newest": v.get("newest"), "changed_at": v.get("changed_at")}
                     for y in sorted(held, reverse=True)[:1] for k, v in ((held[y].get("tables")) or {}).items()}
    if stopped:
        problems.append("stopped: %s" % stopped)
    document = M.build(panel, today, stamp, first_seen={m: d for m, d in first_seen.items() if d}, tables=newest_tables, problems=problems, names=P.ENGLISH)
    doc_sig = hashlib.sha256(pack({k: v for k, v in document.items() if k not in ("generated_at", "problems")})).hexdigest()[:24]
    doc_changed = bool(document.get("ok")) and doc_sig != state.get("document_signature")
    if not dry:
        if changed:
            put_gz(s3, PANEL, pack(panel))
            written += 1
        if document.get("ok"):                                      # once a day, changed or not: the reading says when it was last checked
            s3.put_object(Bucket=BUCKET, Key=DOCUMENT, Body=pack(document), ContentType="application/json", CacheControl="public, max-age=300")
            written += 1
        state.update(engine=ENGINE, version=M.VERSION, updated_at=stamp, known=known, filled=bool(state.get("filled") or known),
                     document_signature=doc_sig if document.get("ok") else state.get("document_signature"))
        put_gz(s3, STATE, pack(state))
        written += 1
    left = [y for y in range(M.FIRST_YEAR, now.year - 1) if not (held.get(str(y)) or {}).get("complete")]
    out = {"ok": bool(document.get("ok")) and not problems, "engine": ENGINE, "version": M.VERSION, "dry_run": bool(dry), "at": stamp, "beijing_day": today.isoformat(),
           "requests": counters["asked"], "refused": counters["refused"], "stopped": stopped, "problems": problems[:12], "figures_changed": changed,
           "month": document.get("month"), "months_behind": document.get("months_behind"), "stale": document.get("stale"), "headline": document.get("headline"),
           "held": document.get("held"), "years_still_to_fetch": left, "document_changed": doc_changed, "objects_written": written}
    log("[china-money] " + json.dumps({k: v for k, v in out.items() if k != "headline"}, separators=(",", ":"), ensure_ascii=False))
    if dry:
        out["document"] = document
    return out


def lambda_handler(event=None, context=None):
    import boto3
    event = event if isinstance(event, dict) else {}
    s3 = boto3.client("s3", region_name="us-east-1")
    return run(s3, ask, dry=event.get("dry_run") is True, refill=event.get("refill") is True)
