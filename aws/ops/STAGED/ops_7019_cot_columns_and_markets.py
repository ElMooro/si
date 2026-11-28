"""ops 7019 - read-only: the CFTC reports' exact columns, the markets in the newest report, and a rehearsal of the
bank's own requests (cftc_bank.py) for a few years.  Nothing is written, nothing is invoked.

For the COT extremes rebuild (Khalid, 2026-11-28).  ops 7018 printed the column lists cut short; the reader must be
written from the real names (the disaggregated report's names differ from the legacy one's - ops 4450).
  1. Every column of each report, from the CSV header the bank will store.
  2. The newest report's markets: code, name, the CFTC's group and subgroup, open interest, contract units - carried in
     a FIXTURE block so the market table can be drawn up offline.
  3. The bank's own code asked for three years of each report: rows, the CFTC's count, seconds.
  4. Coins' banked bars (for the crypto futures' prices).
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import csv
import gzip
import io
import json
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-cftc-full-datasets" / "source"))
NAME = "ops_7019_cot_columns_and_markets"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
KEEP = ("cftc_contract_market_code", "market_and_exchange_names", "contract_market_name", "commodity_name", "commodity_group_name",
        "commodity_subgroup_name", "cftc_subgroup_code", "open_interest_all", "contract_units", "cftc_market_code", "traders_tot_all")


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    import cftc_bank as B
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text):
            r.log(clean(text))
        r.heading("7019 - the CFTC reports' columns, the newest report's markets, the bank's requests rehearsed, %s" % now.isoformat(timespec="minutes"))

        r.section("1 and 3. Columns, and the bank's own requests")
        universe, headers = {}, {}
        for report_name in B.REPORTS:
            for year in (now.year, 2015, B.REPORTS[report_name]["first_year"]):
                t0 = time.time()
                try:
                    body, facts = B.pull_year(report_name, year)
                    say("%s %d: %d rows = the CFTC's count %d, %d markets, %d reports, %s to %s, %d columns, %.1f MB -> %.2f MB gzipped, %.1f s (%s)" % (
                        report_name, year, facts["rows"], facts["source_count"], facts["markets"], facts["reports"], facts["first"], facts["last"],
                        facts["columns"], facts["bytes"] / 1e6, len(body) / 1e6, time.time() - t0, facts["host"]))
                except B.Refused as exc:
                    say("%s %d: refused - %s (%.1f s)" % (report_name, year, exc, time.time() - t0))
                    continue
                rows = list(csv.reader(io.StringIO(gzip.decompress(body).decode("utf-8-sig"), newline="")))
                header = rows[0]
                if year == now.year:
                    headers[report_name] = header
                    say("%s columns (%d): %s" % (report_name, len(header), " ".join(header)))
                    idx = {c: header.index(c) for c in KEEP if c in header}
                    newest = max(x[header.index("report_date_as_yyyy_mm_dd")][:10] for x in rows[1:])
                    cur = [x for x in rows[1:] if x[header.index("report_date_as_yyyy_mm_dd")][:10] == newest]
                    universe[report_name] = {"newest": newest, "columns": header, "markets": [{c: x[i] for c, i in idx.items()} for x in cur]}
                    say("%s newest report %s: %d markets; missing of the columns asked: %s" % (report_name, newest, len(cur), [c for c in KEEP if c not in header]))
                    for code in ("13874A", "067651", "133741", "099741"):
                        hit = [x for x in cur if x[header.index("cftc_contract_market_code")] == code]
                        if hit:
                            say("  %s whole row: %s" % (code, json.dumps(dict(zip(header, hit[0])), separators=(",", ":"))[:6000]))
                            break
                    blanks = {c: sum(1 for x in cur if x[i] == "") for i, c in enumerate(header)}
                    say("  columns blank in some of the newest report's rows: %s" % {c: n for c, n in blanks.items() if n})
                else:
                    was = headers.get(report_name)
                    say("  %d columns the same as this year's: %s%s" % (year, header == was, "" if header == was else " | differ: %s" % sorted(set(header) ^ set(was or []))))
                    i_date, i_oi = header.index("report_date_as_yyyy_mm_dd"), header.index("open_interest_all")
                    say("  a row of %d: %s" % (year, json.dumps(dict(zip(header, rows[1])), separators=(",", ":"))[:1500]))
        blob = base64.b64encode(gzip.compress(json.dumps(universe, separators=(",", ":")).encode(), 9)).decode()
        r.lines.append("<!-- FIXTURE universe %d bytes" % len(blob))
        for i in range(0, len(blob), 3000):
            r.lines.append(blob[i:i + 3000])
        r.lines.append("FIXTURE-END -->")

        r.section("2. Does the address the bank refuses stay refused")
        for url in ("http://publicreporting.cftc.gov/resource/6dca-aqww.csv", "https://publicreporting.cftc.gov.example.invalid/resource/6dca-aqww.csv",
                    "https://publicreporting.cftc.gov/resource/other.csv"):
            try:
                B.fetch(url)
                say("NOT refused: %s" % url)
            except B.Refused as exc:
                say("refused (%s): %s" % (exc, url))

        r.section("4. Coins' banked bars")
        for sym in ("BTC", "ETH", "SOL", "XRP", "DOGE", "LINK", "AVAX", "LTC", "BCH", "ADA", "DOT", "XLM", "HBAR", "SUI"):
            key = "data/warm/katlin/crypto-bars/%s.json.gz" % sym
            try:
                raw = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
                doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
                rows = doc.get("rows") or []
                say("%-5s %d bars, %s to %s, keys %s, a row %s" % (sym, len(rows), str(rows[0][0])[:10] if rows else None, str(rows[-1][0])[:10] if rows else None,
                                                             sorted(k for k in doc if k != "rows")[:8], rows[-1] if rows else None))
            except Exception as e:            # noqa: BLE001
                say("%-5s not read (%s)" % (sym, type(e).__name__))
        r.ok("read-only: nothing written, nothing invoked")


if __name__ == "__main__":
    main()
