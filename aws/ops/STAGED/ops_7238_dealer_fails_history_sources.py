#!/usr/bin/env python3
"""ops 7238 - read only, re-runnable: where the dealer fails before April 2013 can be read.

ops 7237 found: the OFR bank's fails series start 2015-01-07, the New York Fed's present catalog starts 2013-04-03, and
the historical fails page (July 1990 - March 2004) answers a page with no table and no file link in its markup.

Asked here, once each:
  1. the historical page again: every address in it that names fails / a data file / a script, and the text around
     the first year it prints;
  2. the dealer statistics page: every link to a data file;
  3. the service's dated answers (everything it publishes for one week) for four weeks inside the older breaks, to
     learn the older series names; then each older fails series on its own, first and last date;
  4. the repo board's own history files for the fails series (how far back they go and where they come from).
Nothing is written; nothing is invoked.
"""
from pathlib import Path
import gzip
import html
import json
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7238_dealer_fails_history_sources"
BUCKET = "justhodl-dashboard-live"
PD = "https://markets.newyorkfed.org/api/pd/"
OLD_PAGE = "https://www.newyorkfed.org/markets/pridealers_failsdata.html"
STATS_PAGE = "https://www.newyorkfed.org/markets/counterparties/primary-dealers-statistics"
AGENT = "JustHodl-ops/7238 (research study; +https://justhodl.ai)"
WEEKS = ("1999-01-06", "2001-09-19", "2008-10-22", "2012-06-06")
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b\d{12}\b"), "<account>")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


def ask(url, timeout=90):
    req = urllib.request.Request(url, headers={"User-Agent": AGENT, "Accept": "*/*", "Accept-Encoding": "gzip"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as res:
            raw = res.read()
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            return res.status, res.headers.get("Content-Type", ""), raw
    except urllib.error.HTTPError as e:
        return e.code, "", b""
    except Exception as e:  # noqa: BLE001
        return 0, type(e).__name__, b""


def number(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def span(rows):
    rows = sorted((str(d)[:10], v) for d, v in rows if v is not None)
    if not rows:
        return "no values"
    top = max(rows, key=lambda r: r[1])
    return "%s .. %s, %d rows, newest %s, peak %s on %s" % (rows[0][0], rows[-1][0], len(rows), format(rows[-1][1], ","), format(top[1], ","), top[0])


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    with report(NAME) as r:
        r.heading("ops 7238 - dealer fails before April 2013: where they can be read (read only)")

        r.section("1. the historical fails page")
        code, kind, raw = ask(OLD_PAGE)
        text = raw.decode("utf-8", "replace")
        r.log("HTTP %s, %s, %s B" % (code, kind, format(len(raw), ",")))
        refs = sorted(set(re.findall(r'(?:href|src|data-[a-z-]+)="([^"]+)"', text, re.I)))
        keep = [x for x in refs if re.search(r"fail|pridealer|prideal|medialibrary/media/markets|\.xls|\.csv|\.json|\.txt|/api/", x, re.I)]
        r.log("%d addresses in the markup; %d name fails / dealers / a data file:" % (len(refs), len(keep)))
        for x in keep[:60]:
            r.log("  %s" % clean(x)[:200])
        plain = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", text, flags=re.S | re.I)
        plain = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", plain)))
        for needle in ("Fails Data", "1990", "Fails to Receive", "Fails To Receive"):
            at = plain.find(needle)
            r.log("  text at %r (%d): %s" % (needle, at, clean(plain[max(0, at - 200):at + 900]) if at >= 0 else "not in the page"))
        pre = re.findall(r"<pre[^>]*>(.*?)</pre>", text, re.S | re.I)
        r.log("  <pre> blocks: %d%s" % (len(pre), "; first starts: " + clean(html.unescape(re.sub(r"<[^>]+>", " ", pre[0])))[:700] if pre else ""))
        scripts = re.findall(r"<script[^>]*>(.*?)</script>", text, re.S | re.I)
        hits = [s for s in scripts if re.search(r"fail|1990", s, re.I)]
        r.log("  inline scripts: %d, naming fails or 1990: %d" % (len(scripts), len(hits)))
        for s in hits[:3]:
            at = re.search(r"fail|1990", s, re.I).start()
            r.log("    ... %s" % clean(re.sub(r"\s+", " ", s[max(0, at - 300):at + 700]))[:1000])

        r.section("2. the dealer statistics page: links to data files")
        code, kind, raw = ask(STATS_PAGE)
        text2 = raw.decode("utf-8", "replace")
        refs2 = sorted(set(re.findall(r'href="([^"]+)"', text2, re.I)))
        keep2 = [x for x in refs2 if re.search(r"\.xls|\.csv|\.zip|\.json|\.xml|/api/|fail|histor|timeseries|prideal", x, re.I)]
        r.log("HTTP %s, %s B, %d links, %d of interest:" % (code, format(len(raw), ","), len(refs2), len(keep2)))
        for x in keep2[:60]:
            r.log("  %s" % clean(x)[:200])

        r.section("3. the service's dated answers inside the older breaks")
        code, _, raw = ask(PD + "list/asof.json")
        try:
            asof = sorted(str(x.get("asofdate") if isinstance(x, dict) else x)[:10] for x in ((json.loads(raw).get("pd") or {}).get("asofdates") or []))
        except Exception:  # noqa: BLE001
            asof = []
        r.log("dated answers offered: HTTP %s, %d dates, %s .. %s" % (code, len(asof), asof[0] if asof else None, asof[-1] if asof else None))
        old = {}
        for week in WEEKS:
            code, _, raw = ask(PD + "get/asof/%s.json" % week)
            try:
                rows = (json.loads(raw).get("pd") or {}).get("timeseries") or []
            except Exception:  # noqa: BLE001
                rows = []
            ids = sorted({str(x.get("keyid")) for x in rows})
            r.log("week %s: HTTP %s, %d rows, %d series; fields %s" % (week, code, len(rows), len(ids), sorted(rows[0]) if rows else []))
            big = sorted(((number(x.get("value")) or 0, str(x.get("keyid"))) for x in rows), reverse=True)[:6]
            r.log("  largest values: %s" % ", ".join("%s %s" % (k, format(v, ",")) for v, k in big))
            named = [k for k in ids if re.search(r"FT|FAIL|FL", k)]
            r.log("  series whose name carries FT / FAIL / FL (%d): %s" % (len(named), ", ".join(named[:80])))
            if len(ids) <= 400:
                r.log("  every series of the week: %s" % ", ".join(ids))
            for x in rows:
                k = str(x.get("keyid"))
                if k in named:
                    old.setdefault(k, {})[week] = x.get("value")
        for k in sorted(old):
            r.log("  %-22s %s" % (k, clean(json.dumps(old[k]))[:200]))
        for sb in ("SBP2001", "SBP2013"):
            code, _, raw = ask(PD + "list/timeseries/%s.json" % sb)
            r.log("catalog asked by break %s: HTTP %s, %s B, starts %s" % (sb, code, format(len(raw), ","), clean(raw[:200].decode("utf-8", "replace"))))
        for k in sorted(old)[:40]:
            code, _, raw = ask(PD + "get/%s.json" % k)
            try:
                rows = (json.loads(raw).get("pd") or {}).get("timeseries") or []
            except Exception:  # noqa: BLE001
                rows = []
            r.log("    %-22s HTTP %s: %s" % (k, code, span([(x.get("asofdate"), number(x.get("value"))) for x in rows])))

        r.section("4. the repo board's history files")
        for sid in ("NYPD-PD_AFtD_T-A", "NYPD-PD_AFtR_T-A", "NYPD-PD_AFtD_TOT-A", "NYPD-PD_AFtD_AG_MBS-A", "DTCC-TREASURY-FAILS"):
            try:
                h = json.loads(s3.get_object(Bucket=BUCKET, Key="data/repo-history/%s.json" % sid)["Body"].read())
                pairs = list(zip(h.get("dates") or [], h.get("values") or []))
                r.log("  %-24s %s | label %s" % (sid, span(pairs), clean(h.get("label"))[:80]))
            except Exception as e:  # noqa: BLE001
                r.log("  %s not read: %s" % (sid, type(e).__name__))
        try:
            board = json.loads(s3.get_object(Bucket=BUCKET, Key="data/repo.json")["Body"].read())
            rows = board.get("series") or board.get("rows") or []
            hit = [x for x in rows if isinstance(x, dict) and re.search(r"fail", json.dumps(x), re.I)]
            r.log("  repo board rows naming fails: %d of %d" % (len(hit), len(rows)))
            for x in hit[:40]:
                r.log("    %s" % clean(json.dumps({k: x.get(k) for k in ("id", "name", "group", "family", "source", "first", "last", "n", "start", "date") if k in x}))[:260])
        except Exception as e:  # noqa: BLE001
            r.log("  repo board not read: %s" % type(e).__name__)
        r.kv(old_series_named=len(old), dated_answers=len(asof))


if __name__ == "__main__":
    main()
