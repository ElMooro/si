#!/usr/bin/env python3
"""ops 7241 - dry run, re-runnable: the dealer fails history (July 1990 - now) put together, nothing written.

  1. the New York Fed's withdrawn fails file, from the Internet Archive's copy of 2012-10-19 (as it was served);
  2. the New York Fed's dealer statistics service: the eight older series (January 1998 - March 2013);
  3. the file proven against the service over every week both carry;
  4. the present report (April 2013 on) out of the settlement-fails research document we already keep;
  5. the joined history: reach and peaks of every column, the joins at January 1998 and April 2013;
  6. the daily FICC series the repo board keeps.

The arithmetic is the engine's own module (aws/lambdas/justhodl-fails-to-deliver/source/dealer_fails.py), loaded from
this checkout. The joined columns are kept in the report as a DATA block (public figures) so the desk's tests stand
on real numbers. Nothing is written to the bucket; no engine is invoked.
"""
from pathlib import Path
import base64
import gzip
import hashlib
import importlib.util
import json
import re
import subprocess
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7241_dealer_fails_history_dry_run"
BUCKET = "justhodl-dashboard-live"
AGENT = "JustHodl-ops/7241 (research; +https://justhodl.ai)"
FILE_URL = "https://www.newyorkfed.org/banking/reportingforms/primarystats/pridealers_failsdata.xls"
FILE_COPY = "20121019031018"
SERVICE = "https://markets.newyorkfed.org/api/pd/get/%s.json"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b\d{12}\b"), "<account>")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


def ask(url, timeout=120):
    req = urllib.request.Request(url, headers={"User-Agent": AGENT, "Accept": "*/*", "Accept-Encoding": "gzip"})
    with urllib.request.urlopen(req, timeout=timeout) as res:
        raw = res.read()
        return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw


def module():
    path = ROOT / "aws" / "lambdas" / "justhodl-fails-to-deliver" / "source" / "dealer_fails.py"
    spec = importlib.util.spec_from_file_location("dealer_fails", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def sheet_rows(raw):
    try:
        import xlrd
    except ImportError:
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "xlrd==2.0.1"], check=True)
        import xlrd
    book = xlrd.open_workbook(file_contents=raw)
    sh = book.sheet_by_name("Raw Data")
    return [sh.row_values(i) for i in range(sh.nrows)], [s.name for s in book.sheets()], book.datemode


def gather(log):
    """Everything the history is made of, read once. Returns (D, sheet, service, sources, present, generated)."""
    import boto3
    D = module()
    s3 = boto3.client("s3", region_name="us-east-1")
    raw = ask("https://web.archive.org/web/%sid_/%s" % (FILE_COPY, FILE_URL))
    rows, names, mode = sheet_rows(raw)
    log("the fails file (archived copy of %s): %s B, sha256 %s..., sheets %s, date system %s, %d rows" % (
        FILE_COPY, format(len(raw), ","), hashlib.sha256(raw).hexdigest()[:16], names, mode, len(rows)))
    if mode != 0:
        raise ValueError("the file is not in the 1900 date system")
    sheet = D.sheet_weeks(rows)
    url = SERVICE % "_".join(sorted(D.OLDER))
    body = ask(url)
    service = D.service_weeks((json.loads(body).get("pd") or {}).get("timeseries") or [])
    log("the service's older series: %s B, sha256 %s..., %d weeks %s .. %s" % (
        format(len(body), ","), hashlib.sha256(body).hexdigest()[:16], len(service), min(service), max(service)))
    sources = {"file": {"publisher": "Federal Reserve Bank of New York", "title": "Settlement Fails Data, July 4, 1990 to the previous week",
                        "address": FILE_URL, "withdrawn_from_publisher_site": True, "read_from": "Internet Archive", "archive_copy": FILE_COPY,
                        "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(), "sheet": "Raw Data"},
               "service": {"publisher": "Federal Reserve Bank of New York", "title": "Primary Dealer Statistics (FR 2004), older series",
                           "address": url, "series": sorted(D.OLDER), "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()}}
    doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/settlement-fails.json")["Body"].read())
    present = D.present_weeks(doc.get("classes"))
    return D, sheet, service, sources, present, doc.get("generated_at"), raw, body, s3


def span(weeks, col):
    rows = [(d, v) for d, v in zip(weeks, col) if v is not None]
    if not rows:
        return "no values"
    top = max(rows, key=lambda x: x[1])
    return "%s .. %s, %d weeks, newest %s, peak %s on %s" % (rows[0][0], rows[-1][0], len(rows), format(rows[-1][1], ","), format(top[1], ","), top[0])


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7241 - the dealer fails history, July 1990 to now, put together (dry run: nothing written)")
        D, sheet, service, sources, present, kept_at, raw, body, s3 = gather(r.log)

        r.section("1-3. the file against the service")
        days = sorted(sheet)
        r.log("the file: %d weeks %s .. %s; corporate from %s" % (len(days), days[0], days[-1], min(d for d in days if "corporate.deliver" in sheet[d])))
        check = D.compare(sheet, service)
        r.log("common weeks %d (%s .. %s): %d cells, %d equal, %d differ" % (check["weeks"], check["first"], check["last"], check["cells"], check["equal"], check["differ"]))
        for d, f, x, y in check["differences"][:20]:
            r.log("    %s %s: file %s, service %s" % (d, f, format(x, ","), format(y, ",")))
        (r.ok if check["differ"] <= 0.01 * check["cells"] else r.fail)("the archived file is the New York Fed's own figures: %d of %d cells equal the service's" % (check["equal"], check["cells"]))

        r.section("4-5. the joined history")
        frozen = D.frozen_history(sheet, service, sources)
        r.log("frozen stretch: %d weeks %s .. %s; segments %s" % (len(frozen["weeks"]), frozen["weeks"][0], frozen["weeks"][-1], json.dumps(frozen["segments"])))
        r.log("frozen document: %s B" % format(len(json.dumps(frozen, separators=(",", ":"))), ","))
        back = D.read_history(json.loads(json.dumps(frozen)))
        r.log("present report (kept %s): %d weeks %s .. %s" % (str(kept_at)[:19], len(present), min(present), max(present)))
        weeks, cols = D.join(back, present)
        r.log("joined: %d weeks %s .. %s, %d columns" % (len(weeks), weeks[0], weeks[-1], len(cols)))
        for f in sorted(cols):
            r.log("  %-26s %s" % (f, span(weeks, cols[f])))
        for at in (D.SERVICE_FROM, D.CORPORATE_FROM, D.PRESENT_FROM):
            i = weeks.index(at)
            for f in ("treasury.deliver", "treasury.receive", "mbs.deliver", "corporate.deliver"):
                r.log("  around %s %-18s %s" % (at, f, [(weeks[j][5:], cols[f][j]) for j in range(i - 3, i + 3)]))
        r.ok("the history joins week by week from %s to %s" % (weeks[0], weeks[-1]))

        r.section("6. the daily FICC series the repo board keeps")
        daily = None
        try:
            h = json.loads(s3.get_object(Bucket=BUCKET, Key="data/repo-history/DTCC-TREASURY-FAILS.json")["Body"].read())
            daily = {"dates": h.get("dates"), "values": h.get("values"), "label": h.get("label")}
            r.log("%s: %d days %s .. %s; newest %s" % (clean(h.get("label"))[:120], len(daily["dates"]), daily["dates"][0], daily["dates"][-1], daily["values"][-1]))
        except Exception as e:  # noqa: BLE001
            r.log("not read: %s" % type(e).__name__)

        blob = gzip.compress(json.dumps({"weeks": weeks, "cols": cols, "frozen_check": check, "segments": frozen["segments"], "daily": daily,
                                         "kept_at": kept_at}, separators=(",", ":")).encode(), 9)
        text = base64.b64encode(blob).decode()
        r.lines.append("<!-- DATA dealer-fails %d bytes" % len(blob))
        r.lines.extend(text[i:i + 160] for i in range(0, len(text), 160))
        r.lines.append("DATA-END -->")
        r.kv(weeks=len(weeks), first=weeks[0], last=weeks[-1], cells_checked=check["cells"], cells_differ=check["differ"], data_bytes=len(blob))


if __name__ == "__main__":
    main()
