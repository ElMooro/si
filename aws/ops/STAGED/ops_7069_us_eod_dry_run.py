#!/usr/bin/env python3
"""ops 7069 - DRY RUN of justhodl-us-eod against the live warehouse and FMP (nothing is written to the bucket).

Khalid, 2026-11-29: "substitute the data i get from massive with free data source ( as much as you can) bcs they are
about to cancel my account".  The engine builds the whole US market's end-of-day session from FMP's whole-market file
in the envelope Massive's daily files have.  This op runs the engine's own code on the runner through a bucket wrapper
that keeps every write in memory:
  1. as things are (Massive's files there): four sessions and a holiday - what is built, how it compares with
     Massive's own file of the same day, and that nothing is written in Massive's folder;
  2. the day Massive is gone (its newest file hidden from the engine): the session is written at Massive's key, and
     the per-ticker fold's own code reads it as it reads Massive's.
Nothing is deployed, invoked or written.  Re-runnable.  It asks FMP for five whole-market files (about 20 MB).
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import io
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7069_us_eod_dry_run"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
SRC = ROOT / "aws" / "lambdas" / "justhodl-us-eod" / "source"
DATES = ["2026-11-27", "2026-11-26", "2026-11-25", "2026-11-24", "2026-07-15"]        # a half day, a holiday, two full days, a summer day
HOLIDAY, GONE = "2026-11-26", "2026-11-27"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


class Kept:
    """The live bucket for reading; every write is kept in memory and read back from there; nothing reaches the bucket."""

    def __init__(self, client):
        self.client, self.mem, self.hidden = client, {}, set()

    def get_object(self, **kw):
        k = kw["Key"]
        if k in self.mem:
            return {"Body": io.BytesIO(self.mem[k])}
        if k in self.hidden:
            raise KeyError("NoSuchKey (hidden for this run)")
        return self.client.get_object(**kw)

    def head_object(self, **kw):
        k = kw["Key"]
        if k in self.mem:
            return {}
        if k in self.hidden:
            raise KeyError("NoSuchKey (hidden for this run)")
        return self.client.head_object(**kw)

    def put_object(self, **kw):
        self.mem[kw["Key"]] = kw["Body"]
        return {}


def main():
    import boto3
    from ops_report import report
    now = datetime.now(timezone.utc)
    fails = []
    sys.path.insert(0, str(SRC))
    sys.path.insert(0, str(ROOT / "aws" / "shared"))
    import ue_build as B
    import lambda_function as L
    raw = boto3.client("s3", region_name=REGION)
    kept = Kept(raw)
    L.s3 = kept
    L.MAX_BULK, L.BUDGET_S = 6, 900
    with report(NAME) as r:
        def say(text, limit=2300):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1800])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7069 - dry run of the US end-of-day stand-in, %s" % now.isoformat(timespec="minutes"))

        r.section("1. As things are: Massive's files are there")
        t0 = time.time()
        out = L.lambda_handler({"dates": DATES}, None)
        say("the run: %.0f s, %s; universe %s" % (time.time() - t0, out["fmp"], out["universe"]))
        check(out["universe"]["names"] >= 11000 and "read this run" in out["universe"]["source"], "the tickers listed in the United States came from Nasdaq Trader's directory this run: %d names" % out["universe"]["names"])
        for ds in DATES:
            rec = out["sessions"].get(ds) or {}
            if ds == HOLIDAY:
                check("names" not in rec or rec.get("refused") or rec.get("no_session"), "%s (Thanksgiving): no session is built - %s" % (ds, rec.get("no_session") or rec.get("refused") or rec))
                continue
            c = rec.get("compared") or {}
            say("%s: %s names (FMP's file: %s; asked by name %s, answered %s: %s); against Massive's %s: %s" % (ds, rec.get("names"), rec.get("file"), rec.get("asked_by_name"), rec.get("answered_by_name"), rec.get("by_name"), c.get("theirs"), c))
            if ds < "2026-11-01":            # a session months back: tickers that have left the market since are not in today's directory, and splits since then separate the two files
                check(bool(c) and c.get("same_stamp") is True and c.get("names_pct", 0) >= 90.0 and c.get("dollars_pct", 0) >= 98.5 and not rec.get("refused"),
                      "%s, a summer day asked for its stamp: the same stamp as Massive's (16:00 New York in summer time); %.2f%% of the names and %.3f%% of the dollars (today's directory no longer lists what has left the market since: %s)" % (
                          ds, c.get("names_pct", 0), c.get("dollars_pct", 0), (c.get("missing_most_traded") or [])[:8]))
                continue
            check(bool(c) and c.get("names_pct", 0) >= 97.0 and c.get("dollars_pct", 0) >= 99.5 and c.get("close_within_0_1_pct", 0) >= 97.5 and c.get("ohlc_within_0_2_pct", 0) >= 96.0
                  and c.get("same_stamp") is True and abs((c.get("volume_ratio_median") or 0) - 1) < 0.02 and not rec.get("refused"),
                  "%s: %s of Massive's %s tickers (%.2f%% of the names, %.3f%% of the dollars traded); close within 0.1%% on %.2f%%, open / high / low / close within 0.2%% on %.2f%%; volume ratio %s; the same stamp; most traded of the %d it lacks: %s" % (
                      ds, c.get("both"), c.get("theirs"), c.get("names_pct", 0), c.get("dollars_pct", 0), c.get("close_within_0_1_pct", 0), c.get("ohlc_within_0_2_pct", 0), c.get("volume_ratio_median"), c.get("missing", 0), (c.get("missing_most_traded") or [])[:10]))
        wrote = sorted(kept.mem)
        say("kept in memory, as the engine would have written: %s" % [k.replace("data/warm/us-eod/", "") for k in wrote])
        check(not [k for k in wrote if k.startswith("data/warm/polygon-full/")] and out["stands_in_for"] == [], "nothing would be written in Massive's folder while its files are there")
        def in_bucket(k):
            try:
                raw.head_object(Bucket=LIVE, Key=k)
                return True
            except Exception:                   # noqa: BLE001
                return False

        check(all(L.OWN % (d[:4], d) in kept.mem and (L.KEEP % (d[:4], d) in kept.mem or in_bucket(L.KEEP % (d[:4], d))) for d in DATES if d != HOLIDAY) and L.MANIFEST in kept.mem and L.STATE in kept.mem,
              "each session's own document would be kept, and FMP's file as it came is kept (in this run, or already in the bucket since the engine went live), with the manifest and the state")
        man = json.loads(gzip.decompress(kept.mem[L.MANIFEST]))
        say("the manifest: newest session %s, stands in for %s, no session %s, %d sessions listed, %.1f KB" % (man.get("newest_session"), man.get("stands_in_for"), man.get("no_session"), len(man.get("sessions") or {}), len(json.dumps(man)) / 1e3))
        size = {d: round(len(kept.mem[L.OWN % (d[:4], d)]) / 1e6, 2) for d in DATES if L.OWN % (d[:4], d) in kept.mem}
        say("a session's document: %s MB compressed; FMP's file kept: %s MB" % (size, {d: round(len(kept.mem[L.KEEP % (d[:4], d)]) / 1e6, 2) for d in DATES if L.KEEP % (d[:4], d) in kept.mem}))

        r.section("2. The day Massive is gone: its newest file hidden from the engine")
        key = L.MASSIVE % (GONE[:4], GONE)
        real = json.loads(gzip.decompress(raw.get_object(Bucket=LIVE, Key=key)["Body"].read()))
        kept.hidden.add(key)
        asked = []
        http = L.http
        L.http = lambda url, timeout=90: (asked.append("bulk" if "eod-bulk" in url else "name" if "historical-price" in url else "directory"), http(url, timeout))[1]
        out2 = L.lambda_handler({"dates": [GONE]}, None)
        L.http = http
        rec = out2["sessions"].get(GONE) or {}
        doc = json.loads(gzip.decompress(kept.mem[key])) if key in kept.mem else {}
        check(bool(rec.get("stands_in")) and out2["stands_in_for"] == [GONE] and doc.get("stand_in", {}).get("session") == GONE and asked.count("bulk") == 0,
              "with Massive's file of %s missing, the session is written at Massive's key (%d names), marked as a stand-in; FMP's file was not asked a second time (asked: %s)" % (
                  GONE, doc.get("resultsCount") or 0, {a: asked.count(a) for a in set(asked)}))
        c = B.compare(doc, real) if doc else {}
        check(c.get("names_pct", 0) >= 97.0 and c.get("close_within_0_1_pct", 0) >= 97.5 and c.get("same_stamp") is True,
              "that stand-in against the file Massive really wrote for %s: %s of %s tickers, close within 0.1%% on %.2f%%, the same stamp" % (GONE, c.get("both"), c.get("theirs"), c.get("close_within_0_1_pct", 0)))
        # the per-ticker fold's own code on the stand-in
        sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-polygon-eod" / "source"))
        sys.modules.pop("lambda_function", None)
        try:
            import importlib.util
            spec = importlib.util.spec_from_file_location("polygon_eod_fold", str(ROOT / "aws" / "lambdas" / "justhodl-polygon-eod" / "source" / "lambda_function.py"))
            E = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(E)
            E._j = lambda k: doc if k == key else None
            by_ticker, counts = {}, {"rows": 0, "unreadable": 0}
            ok = E.fold_session(GONE, by_ticker, counts)
            spy = (by_ticker.get("SPY") or [[None]])[0]
            real_spy = next((x for x in real.get("results") or [] if x.get("T") == "SPY"), {})
            check(ok and counts["rows"] == doc.get("resultsCount") and len(by_ticker) == doc.get("resultsCount") and spy[0] == B.close_stamp(GONE) and spy[6] is None and spy[7] is None,
                  "the per-ticker fold's own code reads the stand-in: %d tickers folded; SPY's row %s against Massive's %s" % (len(by_ticker), spy, [real_spy.get(k) for k in ("t", "o", "h", "l", "c", "v", "vw", "n")]))
        except Exception as exc:                # noqa: BLE001
            check(False, "the fold's code did not read the stand-in: %s %s" % (type(exc).__name__, str(exc)[:200]))
        shown = [x for x in doc.get("results") or [] if x["T"] in ("SPY", "AAPL", "BRK.B", "ET", "IWM")]
        say("rows of the stand-in: %s" % shown)
        say("its own account of itself: %s" % {k: v for k, v in (doc.get("stand_in") or {}).items() if k != "note"})

        r.section("3. The heavily traded names FMP's file lacks, asked one by one")
        fk = L.fmp_key()
        lack = [B.norm(t) for t in (c.get("missing_most_traded") or [])[:8]]
        for k in lack:
            st, body, _w = L.http(L.FMP + "historical-price-eod/full?symbol=%s&from=%s&to=%s&apikey=%s" % (k, "2026-11-20", GONE, fk), timeout=30)
            st2, body2, _w = L.http(L.FMP + "batch-quote?symbols=%s&apikey=%s" % (k, fk), timeout=30)
            st3, body3, _w = L.http(L.FMP + "search-symbol?query=%s&apikey=%s" % (k, fk), timeout=30)
            try:
                found = [(x.get("symbol"), x.get("exchange")) for x in json.loads(body3) if isinstance(x, dict)][:5]
            except Exception:                   # noqa: BLE001
                found = None
            say("%-8s history HTTP %s %s | quote HTTP %s %s | search HTTP %s %s" % (k, st, body[:150].decode("utf-8", "replace").replace("\n", " "), st2, body2[:110].decode("utf-8", "replace").replace("\n", " "), st3, found))
        NH = {"Accept": "application/json, text/plain, */*", "Origin": "https://www.nasdaq.com", "Referer": "https://www.nasdaq.com/", "User-Agent": L.UA}
        import urllib.request
        for k in lack[:4]:
            try:
                req = urllib.request.Request("https://api.nasdaq.com/api/quote/%s/historical?assetclass=stocks&fromdate=2026-11-20&todate=%s&limit=10" % (k, GONE), headers=NH)
                with urllib.request.urlopen(req, timeout=30) as resp:
                    rows = ((json.loads(resp.read()).get("data") or {}).get("tradesTable") or {}).get("rows") or []
                real_row = next((x for x in real.get("results") or [] if B.norm(x.get("T")) == k), {})
                say("%-8s Nasdaq's own page of its history: %d rows, newest %s | Massive's row %s" % (k, len(rows), rows[:1], [real_row.get(f) for f in ("o", "h", "l", "c", "v")]))
            except Exception as exc:            # noqa: BLE001
                say("%-8s Nasdaq's history not read: %s" % (k, type(exc).__name__))

        cut = {"stand_in": doc.get("stand_in"), "results": (doc.get("results") or [])[:120], "compared": c, "sessions": {d: (out["sessions"].get(d) or {}) for d in DATES}}
        blob = base64.b64encode(gzip.compress(json.dumps(cut, separators=(",", ":")).encode())).decode()
        r.lines.append("<!-- FIXTURE us-eod-dry-run %d bytes" % len(blob))
        for i in range(0, len(blob), 3000):
            r.lines.append(blob[i:i + 3000])
        r.lines.append("FIXTURE-END -->")
        r.kv(failed_checks=len(fails), sessions=len(DATES), fmp_files=out["fmp"]["whole_market_files_asked"], fmp_mb=out["fmp"]["mb_on_the_wire"], written_to_bucket=0)
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("DRY RUN: the stand-in holds; nothing was written to the bucket")


if __name__ == "__main__":
    main()
