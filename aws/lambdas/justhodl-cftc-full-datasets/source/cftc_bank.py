"""The warehouse's CFTC bank: every Commitments of Traders report, whole, kept by year.

justhodl-cftc-full-datasets 2.1.0 (2026-11-28; 2.0.0 the same day held the three futures-only reports). The first bank kept the newest 5,000 rows of two reports - 13 to 17
weeks - so no engine could rank a market against its own past from the warehouse, and the COT desk asked the CFTC
itself. This module holds all of it:

  data/warm/cftc/history/<report>/<year>.csv.gz   the CFTC's own rows for one calendar year, every column, as its
                                                  public reporting API gives them (ordered by report date, then row id)
  data/warm/cftc/history/manifest.json            what is held: per report and year - rows, markets, reports, first
                                                  and last report date, sizes, a content hash, the CFTC's own count
                                                  for that year, when pulled and when last checked

  data/warm/cftc/history/markets.json             every market each report has ever carried: its newest name, its
                                                  first and its last report date - so a reader finds a market that
                                                  stopped reporting years ago without opening every year

Six reports. Futures only: traders in financial futures (from 2006), disaggregated (from 2006), legacy (from 1986).
Futures and options combined (2.1.0): the same three (`tff_combined`, `disagg_combined` from 2006, `legacy_combined`
from 1995) - the last engines that asked the CFTC themselves needed them. The futures-only reports come first in
every step, so the readers that existed before are served first.

A run pulls, in this order and as far as its time allows:
  1. this year's file of each report - the weekly report lands in it;
  2. last year's, during January (the year's last reports can be corrected after the turn of the year);
  3. one held year per report, the one checked longest ago, so a correction the CFTC makes to an old report reaches
     the warehouse within a season;
  4. every year not yet held, newest first.
A file is written only when its content changed, so a quiet day writes the manifest and nothing else. A year that
did not answer is asked once more before the run ends; one that still fails is "not yet held" to the next run.

A year is kept only when it passes: the columns every reader needs are there, every row is as wide as the header,
every report date falls inside the year, the answer was not cut at the row limit, and the number of rows equals the
CFTC's own count for that year. Anything else is recorded as failed and the file already held stays.

The CFTC is asked over TLS at its two public hosts only, redirects are refused, an answer over the size cap is
dropped, and no error text is ever logged or stored (only the kind of error).
"""
import csv
import gzip
import hashlib
import io
import json
import ssl
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone

VERSION = "2.1.0"
ENGINE = "justhodl-cftc-full-datasets"
SCHEMA = "cftc-history.v1"
ROOT = "data/warm/cftc/history/"
MANIFEST_KEY = ROOT + "manifest.json"
MARKETS_KEY = ROOT + "markets.json"
MARKETS_SCHEMA = "cftc-markets.v1"
HOSTS = ("publicreporting.cftc.gov", "publicreportinghub.cftc.gov")
AGENT = "JustHodl-CFTC-Bank/2.1 (+https://justhodl.ai)"
REPORTS = {
    "tff": {"dataset": "gpe5-46if", "first_year": 2006, "name": "Traders in Financial Futures, futures only",
            "needs": ("dealer_positions_long_all", "asset_mgr_positions_long", "lev_money_positions_long", "nonrept_positions_long_all")},
    "disagg": {"dataset": "72hh-3qpy", "first_year": 2006, "name": "Disaggregated, futures only",
               "needs": ("prod_merc_positions_long", "swap_positions_long_all", "m_money_positions_long_all", "nonrept_positions_long_all")},
    "legacy": {"dataset": "6dca-aqww", "first_year": 1986, "name": "Legacy, futures only",
               "needs": ("noncomm_positions_long_all", "comm_positions_long_all", "nonrept_positions_long_all")},
    "tff_combined": {"dataset": "yw9f-hn96", "first_year": 2006, "name": "Traders in Financial Futures, futures and options combined",
                     "needs": ("dealer_positions_long_all", "asset_mgr_positions_long", "lev_money_positions_long", "nonrept_positions_long_all")},
    "disagg_combined": {"dataset": "kh3c-gbw2", "first_year": 2006, "name": "Disaggregated, futures and options combined",
                        "needs": ("prod_merc_positions_long", "swap_positions_long_all", "m_money_positions_long_all", "nonrept_positions_long_all")},
    "legacy_combined": {"dataset": "jun7-fc8e", "first_year": 1995, "name": "Legacy, futures and options combined",
                        "needs": ("noncomm_positions_long_all", "comm_positions_long_all", "nonrept_positions_long_all")},
}
ALWAYS = ("id", "report_date_as_yyyy_mm_dd", "cftc_contract_market_code", "market_and_exchange_names", "open_interest_all")
ROW_LIMIT = 50000                      # the most rows one year has held is about 17,300 (legacy, 2025)
MAX_BYTES = 80_000_000                 # the largest year is about 17 MB of CSV
THREADS = 4
CTX = ssl.create_default_context()


class Refused(Exception):
    """A request or an answer this bank will not use. The message is a short code, never provider text."""


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def year_where(year):
    return "report_date_as_yyyy_mm_dd between '%d-01-01T00:00:00.000' and '%d-12-31T23:59:59.999'" % (year, year)


def year_url(host, report, year, kind="csv"):
    """The address of one year of one report: the rows (csv) or the CFTC's own count of them (json)."""
    base = "https://%s/resource/%s.%s?" % (host, REPORTS[report]["dataset"], kind)
    if kind == "json":
        return base + urllib.parse.urlencode({"$select": "count(*) as n", "$where": year_where(year)})
    return base + urllib.parse.urlencode({"$where": year_where(year), "$order": "report_date_as_yyyy_mm_dd, id", "$limit": ROW_LIMIT})


def allowed(url):
    parsed = urllib.parse.urlsplit(url)
    paths = {"/resource/%s.%s" % (spec["dataset"], kind) for spec in REPORTS.values() for kind in ("csv", "json")}
    return (parsed.scheme == "https" and parsed.hostname in HOSTS and not parsed.username and not parsed.password
            and parsed.port in (None, 443) and parsed.path in paths)


def fetch(url, cap=MAX_BYTES, timeout=120):
    """The bytes at an allowed CFTC address. Raises Refused with a short code; provider text never leaves here."""
    if not allowed(url):
        raise Refused("URL_NOT_ALLOWED")
    try:
        request = urllib.request.Request(url, headers={"User-Agent": AGENT, "Accept-Encoding": "identity"})
        opener = urllib.request.build_opener(NoRedirect(), urllib.request.HTTPSHandler(context=CTX))
        with opener.open(request, timeout=timeout) as response:
            raw = response.read(cap + 1)
    except Exception as exc:                      # noqa: BLE001 - the text can hold an address; keep the kind only
        raise Refused("NO_ANSWER_" + type(exc).__name__) from None
    if len(raw) > cap:
        raise Refused("TOO_LARGE")
    return raw


def check_year(raw, report, year):
    """What one year's CSV holds, or Refused. Pure."""
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise Refused("NOT_TEXT") from None
    reader = csv.reader(io.StringIO(text, newline=""))
    try:
        header = next(reader)
    except (StopIteration, csv.Error):
        raise Refused("EMPTY_ANSWER") from None
    if any(col not in header for col in ALWAYS + REPORTS[report]["needs"]) or len(set(header)) != len(header):
        raise Refused("COLUMNS_NOT_AS_EXPECTED")
    i_date, i_code, i_id = header.index("report_date_as_yyyy_mm_dd"), header.index("cftc_contract_market_code"), header.index("id")
    i_name = header.index("market_and_exchange_names")
    rows, dates, codes, ids, extent = 0, set(), set(), set(), {}
    try:
        for row in reader:
            if not row:
                continue
            if len(row) != len(header):
                raise Refused("ROW_WIDTH")
            stamp = row[i_date][:10]
            try:
                day = date.fromisoformat(stamp)
            except ValueError:
                raise Refused("REPORT_DATE_NOT_A_DATE") from None
            if day.year != year:
                raise Refused("REPORT_DATE_OUTSIDE_YEAR")
            rows += 1
            dates.add(stamp)
            codes.add(row[i_code])
            ids.add(row[i_id])
            code = row[i_code].strip()
            seen = extent.get(code)
            if seen is None:
                extent[code] = [row[i_name].strip(), stamp, stamp]
            else:
                if stamp >= seen[2]:
                    seen[0], seen[2] = row[i_name].strip(), stamp
                if stamp < seen[1]:
                    seen[1] = stamp
    except csv.Error:
        raise Refused("NOT_CSV") from None
    if rows >= ROW_LIMIT:
        raise Refused("CUT_AT_ROW_LIMIT")
    if len(ids) != rows:
        raise Refused("ROW_ID_REPEATED")
    return {"rows": rows, "markets": len(codes), "reports": len(dates), "first": min(dates) if dates else None,
            "last": max(dates) if dates else None, "columns": len(header), "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(),
            "extent": extent}


def read_markets(s3, bucket):
    """The index of markets, or an empty one."""
    try:
        doc = json.loads(s3.get_object(Bucket=bucket, Key=MARKETS_KEY)["Body"].read())
    except Exception:                               # noqa: BLE001 - the first run has none
        doc = {}
    if not isinstance(doc, dict) or doc.get("schema") != MARKETS_SCHEMA or not isinstance(doc.get("reports"), dict) or not isinstance(doc.get("indexed"), dict):
        doc = {"schema": MARKETS_SCHEMA, "reports": {}, "indexed": {}}
    for report in REPORTS:
        doc["reports"].setdefault(report, {})
        doc["indexed"].setdefault(report, {})
    return doc


def merge_extent(index, report, year, sha, extent):
    """Fold one year's markets into the index. True when the index changed. Pure, in place.

    A market's span only widens: a correction that removes a market's oldest or newest week leaves the span as it was."""
    if index["indexed"][report].get(str(year)) == sha[:16]:
        return False
    held = index["reports"][report]
    for code, (name, first, last) in extent.items():
        seen = held.get(code)
        if seen is None:
            held[code] = [name, first, last]
        else:
            if last >= seen[2]:
                seen[0], seen[2] = name, last
            if first < seen[1]:
                seen[1] = first
    index["indexed"][report][str(year)] = sha[:16]
    return True


def source_count(raw):
    """The CFTC's own count from its answer to count(*). Pure."""
    try:
        answer = json.loads(raw)
        n = int(answer[0]["n"])
    except (ValueError, KeyError, IndexError, TypeError):
        raise Refused("COUNT_NOT_READ") from None
    if n < 0:
        raise Refused("COUNT_NOT_READ")
    return n


def year_key(report, year):
    return "%s%s/%d.csv.gz" % (ROOT, report, year)


def plan(manifest, today, reports=None, years=None):
    """[(report, year, why)] in the order a run pulls them. Pure.

    `reports` / `years` narrow a run to the files named (a hand run, a test); the order stays the same."""
    held = {r: (manifest.get("reports", {}).get(r, {}).get("years") or {}) for r in REPORTS}
    out, seen = [], set()

    def add(report, year, why):
        if (report, year) in seen or year < REPORTS[report]["first_year"] or year > today.year:
            return
        if (reports and report not in reports) or (years and year not in years):
            return
        seen.add((report, year))
        out.append((report, year, why))
    for report in REPORTS:
        add(report, today.year, "this year")
    if today.month == 1:
        for report in REPORTS:
            add(report, today.year - 1, "last year, in January")
    for report in REPORTS:
        old = sorted(((entry.get("checked_at") or "", int(y)) for y, entry in held[report].items() if int(y) < today.year - (1 if today.month == 1 else 0)))
        if old:
            add(report, old[0][1], "checked longest ago")
    for year in range(today.year - 1, min(spec["first_year"] for spec in REPORTS.values()) - 1, -1):
        for report in REPORTS:
            if str(year) not in held[report]:
                add(report, year, "not yet held")
    if years:
        for year in sorted(years, reverse=True):
            for report in REPORTS:
                add(report, year, "asked for")
    return out


def pull_year(report, year, get=None):
    """(gzipped CSV, what it holds) for one year, checked against the CFTC's own count. Raises Refused."""
    get = get or fetch
    last = None
    for host in HOSTS:
        try:
            raw = get(year_url(host, report, year))
            facts = check_year(raw, report, year)
            facts["source_count"] = source_count(get(year_url(host, report, year, "json"), 65536, 60))
            if facts["source_count"] != facts["rows"]:
                raise Refused("ROWS_DIFFER_FROM_THE_CFTC_COUNT")
            facts["host"] = host
            return gzip.compress(raw, 6, mtime=0), facts
        except Refused as exc:
            last = exc
    raise last


def read_manifest(s3, bucket):
    try:
        doc = json.loads(s3.get_object(Bucket=bucket, Key=MANIFEST_KEY)["Body"].read())
    except Exception:                               # noqa: BLE001 - the first run has none
        doc = {}
    if not isinstance(doc, dict) or doc.get("schema") != SCHEMA or not isinstance(doc.get("reports"), dict):
        doc = {"schema": SCHEMA, "reports": {}}
    for report in REPORTS:
        entry = doc["reports"].setdefault(report, {})
        if not isinstance(entry.get("years"), dict):
            entry["years"] = {}
    return doc


def summarise(manifest, today):
    """The manifest's own totals: per report the years held and missing, newest report; the phase. Pure, in place."""
    missing_all = 0
    for report, spec in REPORTS.items():
        entry = manifest["reports"][report]
        years = entry["years"]
        want = [y for y in range(spec["first_year"], today.year + 1)]
        missing = [y for y in want if str(y) not in years and not (y == today.year and entry.get("this_year_empty") == today.year)]
        lasts = [e["last"] for e in years.values() if e.get("last")]
        firsts = [e["first"] for e in years.values() if e.get("first")]
        entry.update(dataset=spec["dataset"], name=spec["name"], first_year=spec["first_year"], years_held=len(years),
                     years_missing=missing, rows=sum(e.get("rows") or 0 for e in years.values()),
                     gz_bytes=sum(e.get("gz_bytes") or 0 for e in years.values()),
                     first_report=min(firsts) if firsts else None, newest_report=max(lasts) if lasts else None)
        missing_all += len(missing)
    manifest["phase"] = "STEADY" if not missing_all else "BACKFILL"
    manifest["years_missing"] = missing_all
    newest = [manifest["reports"][r].get("newest_report") for r in REPORTS]
    manifest["newest_report"] = max(n for n in newest if n) if any(newest) else None
    manifest["reports_agree_on_newest"] = len({n for n in newest}) == 1 and all(newest)
    return manifest


def run(s3, bucket, now=None, event=None, context=None, get=None, log=print, budget=None):
    """One run of the bank. Returns the run's summary (also kept in the manifest under `run`)."""
    now = now or datetime.now(timezone.utc)
    event = event if isinstance(event, dict) else {}
    dry = bool(event.get("dry_run"))
    reports = [r for r in event.get("reports") or [] if r in REPORTS] or None
    years = [int(y) for y in event.get("years") or [] if isinstance(y, int) or str(y).isdigit()] or None
    started = time.monotonic()
    if budget is None:
        remaining = context.get_remaining_time_in_millis() / 1000 if context is not None else 840
        budget = max(20, remaining - 75)
    manifest = read_manifest(s3, bucket)
    index = read_markets(s3, bucket)
    index_changed = False
    todo = plan(manifest, now.date(), reports, years)
    stamp = now.isoformat(timespec="seconds")
    done = {"pulled": [], "unchanged": [], "empty": [], "failed": [], "not_reached": []}
    retried = 0

    def one(item):
        report, year, why = item
        if time.monotonic() - started > budget:
            return item, None, None, "NOT_REACHED"
        try:
            body, facts = pull_year(report, year, get)
            return item, body, facts, None
        except Refused as exc:
            return item, None, None, str(exc)
        except Exception as exc:                    # noqa: BLE001
            return item, None, None, "FAILED_" + type(exc).__name__
    with ThreadPoolExecutor(max_workers=THREADS) as pool:
        results = list(pool.map(one, todo))
    # a year that did not answer (a stalled connection, a busy hour) is asked once more, one at a time, if time allows
    for n, (item, body, facts, err) in enumerate(results):
        if err and err.startswith(("NO_ANSWER_", "FAILED_")):
            again = one(item)
            if again[3] != "NOT_REACHED":
                results[n] = again
                retried += 1
    for (report, year, why), body, facts, err in results:
        label = "%s %d" % (report, year)
        entry = manifest["reports"][report]
        if err == "NOT_REACHED":
            done["not_reached"].append(label)
            continue
        if err:
            done["failed"].append({"file": label, "why": err})
            log("[cftc-bank] %s (%s): not kept - %s" % (label, why, err))
            continue
        extent = facts.pop("extent", {})
        if not facts["rows"]:
            done["empty"].append(label)
            if year == now.year:
                entry["this_year_empty"] = year
            continue
        held = entry["years"].get(str(year)) or {}
        record = dict(facts, key=year_key(report, year), gz_bytes=len(body), checked_at=stamp,
                      pulled_at=held.get("pulled_at") if held.get("sha256") == facts["sha256"] else stamp)
        if held.get("sha256") == facts["sha256"]:
            done["unchanged"].append(label)
        else:
            if not dry:
                s3.put_object(Bucket=bucket, Key=record["key"], Body=body, ContentType="application/gzip", CacheControl="no-cache")
            done["pulled"].append(label)
            log("[cftc-bank] %s (%s): %d rows, %d markets, %s to %s, %.1f MB -> %.1f MB" % (
                label, why, facts["rows"], facts["markets"], facts["first"], facts["last"], facts["bytes"] / 1e6, len(body) / 1e6))
        entry["years"][str(year)] = record
        index_changed = merge_extent(index, report, year, facts["sha256"], extent) or index_changed
        if year == now.year:
            entry.pop("this_year_empty", None)
    # years held from before the index existed (or changed since they were indexed) are read from the bank itself
    pending = [(report, int(y), e) for report in REPORTS for y, e in manifest["reports"][report]["years"].items()
               if index["indexed"][report].get(y) != str(e.get("sha256") or "")[:16]]
    pending.sort(key=lambda item: -item[1])
    indexed_now = 0
    for report, year, held in pending:
        if time.monotonic() - started > budget or dry:
            break
        try:
            raw = gzip.decompress(s3.get_object(Bucket=bucket, Key=held.get("key") or year_key(report, year))["Body"].read())
            facts = check_year(raw, report, year)
            if facts["sha256"] != held.get("sha256"):
                continue                            # not the file the manifest describes: the next pull settles it
            index_changed = merge_extent(index, report, year, facts["sha256"], facts["extent"]) or index_changed
            indexed_now += 1
        except Exception:                           # noqa: BLE001 - one unreadable year does not stop the others
            continue
    still = sum(1 for report in REPORTS for y, e in manifest["reports"][report]["years"].items()
                if index["indexed"][report].get(y) != str(e.get("sha256") or "")[:16])
    manifest["markets_index"] = {"key": MARKETS_KEY, "schema": MARKETS_SCHEMA, "markets": {r: len(index["reports"][r]) for r in REPORTS},
                                 "years_indexed": sum(len(v) for v in index["indexed"].values()), "years_pending": still}
    if index_changed and not dry:
        index["generated_at"] = stamp
        index["engine"], index["version"] = ENGINE, VERSION
        s3.put_object(Bucket=bucket, Key=MARKETS_KEY, Body=json.dumps(index, separators=(",", ":"), sort_keys=True).encode(),
                      ContentType="application/json", CacheControl="no-cache")
    summarise(manifest, now.date())
    seconds = round(time.monotonic() - started, 1)
    manifest.update(engine=ENGINE, version=VERSION, generated_at=stamp,
                    run={"at": stamp, "seconds": seconds, "dry_run": dry, "planned": len(todo), "pulled": done["pulled"], "unchanged": len(done["unchanged"]),
                         "empty": done["empty"], "failed": done["failed"], "retried": retried, "not_reached": len(done["not_reached"])})
    if not dry:
        s3.put_object(Bucket=bucket, Key=MANIFEST_KEY, Body=json.dumps(manifest, separators=(",", ":"), sort_keys=True).encode(),
                      ContentType="application/json", CacheControl="no-cache")
    out = {"version": VERSION, "phase": manifest["phase"], "newest_report": manifest["newest_report"], "years_missing": manifest["years_missing"],
           "planned": len(todo), "pulled": len(done["pulled"]), "unchanged": len(done["unchanged"]), "empty": len(done["empty"]),
           "failed": done["failed"], "retried": retried, "not_reached": len(done["not_reached"]), "seconds": seconds, "dry_run": dry,
           "markets_index": dict(manifest["markets_index"], indexed_this_run=indexed_now),
           "held": {r: {"years": manifest["reports"][r]["years_held"], "rows": manifest["reports"][r]["rows"],
                        "first_report": manifest["reports"][r]["first_report"], "newest_report": manifest["reports"][r]["newest_report"]} for r in REPORTS}}
    log("[cftc-bank] " + json.dumps(out, separators=(",", ":")))
    return out
