"""Read the warehouse's CFTC bank the way an engine used to ask the CFTC itself.

The bank (justhodl-cftc-full-datasets, data/warm/cftc/history/) holds every Commitments of Traders report whole, by
year, as the CFTC's own CSV: futures only (`tff`, `disagg`, `legacy`) and futures-and-options combined
(`tff_combined`, `disagg_combined`, `legacy_combined`), with a manifest of what is held and an index of every market
each report has ever carried (first and last report date).

An engine that asked the CFTC's public API for "the last 8 weeks of these markets" or "the newest row of this market"
asks here instead and gets the same rows in the same shape: a dict per row, the CFTC's own column names, values as
text, a blank column left out (the API leaves a blank out too), newest first.

    bank = Bank(s3, bucket)
    bank.recent("tff", ["133741"], limit=160)            -> {"133741": [row, row, ...]}
    bank.recent("legacy", codes, since="2026-05-11")     -> rows dated on or after that day
    bank.recent("disagg", codes, after="2026-10-03", limit=8)
    bank.latest("legacy_combined", codes)                -> {"code": newest row ever reported, however old}

Nothing here reaches outside the bucket. A bank that cannot be read raises BankUnavailable with a short code.
"""
import csv
import gzip
import io
import json

ROOT = "data/warm/cftc/history/"
MANIFEST_KEY = ROOT + "manifest.json"
MARKETS_KEY = ROOT + "markets.json"
SCHEMA = "cftc-history.v1"
MARKETS_SCHEMA = "cftc-markets.v1"
DATE, CODE = "report_date_as_yyyy_mm_dd", "cftc_contract_market_code"
DATASET_REPORT = {"gpe5-46if": "tff", "72hh-3qpy": "disagg", "6dca-aqww": "legacy",
                  "yw9f-hn96": "tff_combined", "kh3c-gbw2": "disagg_combined", "jun7-fc8e": "legacy_combined"}


class BankUnavailable(Exception):
    """The bank, or the part of it asked for, cannot be read. The text is a short code, never provider text."""


def parse_year(stream, codes):
    """{code: [row, ...]} for the wanted codes from one year's CSV text stream, in file order (oldest first). Pure."""
    reader = csv.reader(stream)
    try:
        header = next(reader)
    except StopIteration:
        return {}
    if header and header[0].startswith("﻿"):
        header[0] = header[0][1:]
    try:
        i_code = header.index(CODE)
    except ValueError:
        raise BankUnavailable("YEAR_FILE_HAS_NO_MARKET_CODE") from None
    wanted = set(codes)
    out = {}
    for row in reader:
        if len(row) != len(header):
            continue
        code = row[i_code].strip()
        if code in wanted:
            out.setdefault(code, []).append({name: value for name, value in zip(header, row) if value != ""})
    return out


class Bank:
    def __init__(self, s3, bucket):
        self.s3, self.bucket = s3, bucket
        self._manifest = None
        self._markets = None

    # ---- what is held
    def manifest(self):
        if self._manifest is None:
            try:
                doc = json.loads(self.s3.get_object(Bucket=self.bucket, Key=MANIFEST_KEY)["Body"].read())
            except Exception as exc:                                # noqa: BLE001
                raise BankUnavailable("MANIFEST_NOT_READ_" + type(exc).__name__) from None
            if not isinstance(doc, dict) or doc.get("schema") != SCHEMA or not isinstance(doc.get("reports"), dict):
                raise BankUnavailable("MANIFEST_NOT_AS_EXPECTED")
            self._manifest = doc
        return self._manifest

    def years(self, report):
        """The years held for one report, newest first."""
        entry = self.manifest()["reports"].get(report)
        if not isinstance(entry, dict) or not isinstance(entry.get("years"), dict) or not entry["years"]:
            raise BankUnavailable("REPORT_NOT_HELD_" + str(report))
        return sorted((int(y) for y in entry["years"]), reverse=True)

    def newest_report(self, report):
        return (self.manifest()["reports"].get(report) or {}).get("newest_report")

    def markets(self):
        """The index of every market each report has carried: {report: {code: [name, first, last]}}; {} when not built yet."""
        if self._markets is None:
            try:
                doc = json.loads(self.s3.get_object(Bucket=self.bucket, Key=MARKETS_KEY)["Body"].read())
                self._markets = doc.get("reports") if isinstance(doc, dict) and doc.get("schema") == MARKETS_SCHEMA and isinstance(doc.get("reports"), dict) else {}
            except Exception:                                       # noqa: BLE001
                self._markets = {}
        return self._markets

    # ---- rows
    def year_rows(self, report, year, codes):
        key = "%s%s/%d.csv.gz" % (ROOT, report, int(year))
        try:
            body = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"]
            with gzip.GzipFile(fileobj=body) as raw:
                return parse_year(io.TextIOWrapper(raw, encoding="utf-8", newline=""), codes)
        except BankUnavailable:
            raise
        except Exception as exc:                                    # noqa: BLE001
            raise BankUnavailable("YEAR_NOT_READ_%s_%s_%s" % (report, year, type(exc).__name__)) from None

    def recent(self, report, codes, since=None, after=None, limit=None):
        """{code: rows, newest first} - the rows dated on or after `since`, or after `after`, at most `limit` a market.

        With a date it reads the years from the newest back to that date's year; with only a limit it reads back
        until every market has that many rows or the report's first year is passed."""
        codes = [str(c).strip() for c in codes if str(c).strip()]
        floor = (since or after or "")[:10]
        out = {c: [] for c in codes}
        for year in self.years(report):
            if floor and year < int(floor[:4]):
                break
            if not floor and limit and all(len(out[c]) >= limit for c in codes):
                break
            if not floor and not limit and year < self.years(report)[0]:
                break                                               # neither a date nor a limit: the newest year only
            found = self.year_rows(report, year, codes)
            for code, rows in found.items():
                out[code].extend(rows)
        result = {}
        for code, rows in out.items():
            if since:
                rows = [r for r in rows if r.get(DATE, "")[:10] >= floor]
            elif after:
                rows = [r for r in rows if r.get(DATE, "")[:10] > floor]
            rows.sort(key=lambda r: r.get(DATE, ""), reverse=True)
            if rows:
                result[code] = rows[:limit] if limit else rows
        return result

    def latest(self, report, codes):
        """{code: the newest row the report has ever carried for that market}, however long ago it stopped reporting.

        The bank's index of markets says in which year a market was last seen. An index that is missing or still
        being built could hide a market that stopped reporting, so it is refused rather than guessed around."""
        codes = [str(c).strip() for c in codes if str(c).strip()]
        years = self.years(report)
        index = self.markets().get(report)
        state = self.manifest().get("markets_index") or {}
        if not isinstance(index, dict) or not index:
            raise BankUnavailable("MARKETS_INDEX_NOT_BUILT_" + str(report))
        if state.get("years_pending"):
            raise BankUnavailable("MARKETS_INDEX_INCOMPLETE")
        by_year = {}
        for code in codes:
            entry = index.get(code)                      # a market the index does not list was never in this report
            if isinstance(entry, list) and len(entry) >= 3 and str(entry[2])[:4].isdigit():
                by_year.setdefault(int(str(entry[2])[:4]), []).append(code)
        out = {}
        for year in sorted(by_year, reverse=True):
            if year not in years:
                raise BankUnavailable("YEAR_NOT_HELD_%s_%d" % (report, year))
            for code, rows in self.year_rows(report, year, by_year[year]).items():
                if rows:
                    out[code] = max(rows, key=lambda r: r.get(DATE, ""))
        return out
