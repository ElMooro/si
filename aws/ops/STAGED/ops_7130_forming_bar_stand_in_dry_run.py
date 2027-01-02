#!/usr/bin/env python3
"""ops 7130 - justhodl-polygon-today 1.1.0 (today's forming bar without Massive): a rehearsal on the runner, in the session.
READ-ONLY: the engine's own code runs here with every write kept in memory; no function is invoked, nothing is written.
It asks Massive's snapshot once (as the engine does every five minutes) and FMP's three whole-exchange quote files once.

  1. the engine as it is: Massive's snapshot -> today's forming bars
  2. the engine with Massive refusing: FMP's whole-exchange quotes -> the same file, a stand_in block
  3. the two side by side: names, dollars, how close the last price / open / range / volume are, how old the stamps are
  4. two more exchange codes FMP may answer, asked once each: what they would add (CBOE was found here and is now read)
"""
from pathlib import Path
import gzip
import io
import json
import re
import statistics
import sys
import time
import types

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-polygon-today" / "source"))
NAME = "ops_7130_forming_bar_stand_in_dry_run"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


class Keep:
    def __init__(self, real):
        self.real, self.puts = real, {}

    def get_object(self, Bucket, Key, **kw):
        return self.real.get_object(Bucket=Bucket, Key=Key, **kw)

    def put_object(self, Bucket, Key, Body, **kw):
        self.puts[Key] = Body
        return {}

    def doc(self, key):
        raw = self.puts[key]
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def main():
    import boto3
    from ops_report import report
    sys.modules["chain_guard"] = types.SimpleNamespace(begin=lambda event, context=None: 0)      # the rehearsal is not an engine start
    import lambda_function as L
    real = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text, limit=1800):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7130 - today's forming bar from FMP's whole-exchange quotes: rehearsal of justhodl-polygon-today %s (read-only)" % L.VERSION)
        r.section("1. the engine as it is (Massive's snapshot)")
        L.S3 = Keep(real)
        t0 = time.time()
        try:
            out_m = L.lambda_handler({}, None)
        except Exception as e:                           # noqa: BLE001
            out_m = {"wrote": False, "why": type(e).__name__}
        say("it said: %s" % json.dumps({k: v for k, v in out_m.items() if k != "sample_spy"}))
        M = L.S3.doc(L.OUT_KEY) if out_m.get("wrote") else None
        if M and M.get("stand_in"):
            say("Massive did not answer here: the engine already wrote from the stand-in (%s)" % M["stand_in"].get("why"))
        check(bool(out_m.get("wrote")), "the engine wrote today's forming bars (%s names, session %s, as of %s, %.1f s)" % (out_m.get("n"), out_m.get("session"), out_m.get("as_of"), time.time() - t0))

        r.section("2. the engine with Massive refusing (FMP's whole-exchange quotes)")
        real_snapshot = L.snapshot

        def refuses(key):
            raise RuntimeError("refused in the rehearsal")
        raw_quotes = {}
        real_quotes = L.fmp_quotes

        def keep_quotes(key):
            q, answered = real_quotes(key)
            raw_quotes["q"], raw_quotes["answered"] = q, answered
            return q, answered
        L.snapshot, L.fmp_quotes = refuses, keep_quotes
        L.S3 = Keep(real)
        t0 = time.time()
        out_f = L.lambda_handler({}, None)
        L.snapshot, L.fmp_quotes = real_snapshot, real_quotes
        took = time.time() - t0
        say("it said: %s" % json.dumps({k: v for k, v in out_f.items() if k != "sample_spy"}))
        F = L.S3.doc(L.OUT_KEY) if out_f.get("wrote") else None
        quotes = raw_quotes.get("q") or []
        say("FMP answered %s with %d quotes, about %.1f MB as text, in %.1f s; the universe (Nasdaq Trader's directory kept by justhodl-us-eod) has %d names" % (
            raw_quotes.get("answered"), len(quotes), len(json.dumps(quotes)) / 1e6, took, len(L.universe())))
        check(bool(F) and bool(F.get("stand_in")) and F.get("n", 0) >= 6000 and took < 45, "the stand-in wrote %s names inside the function's minute (%.1f s) and says what it is: %s" % (
            (F or {}).get("n"), took, json.dumps((F or {}).get("stand_in"))))
        check(bool(F) and "apikey" not in json.dumps(out_f).lower() and F.get("fields") == (M or F).get("fields") and F.get("t") == (M or F).get("t") and F.get("session") == (M or F).get("session"),
              "same key, same fields, same session and bar stamp as Massive's file; no address or key in what it says")
        if M and F and not M.get("stand_in"):
            r.section("3. side by side")
            mr, fr = M["rows"], F["rows"]
            both = [t for t in mr if t in fr]
            dollars = lambda rows, names: sum((rows[t][3] or 0) * (rows[t][4] or 0) for t in names)
            say("names: Massive %d, the stand-in %d, in both %d (%.1f%% of Massive's names, %.2f%% of the dollars traded so far); only in the stand-in %d" % (
                len(mr), len(fr), len(both), 100.0 * len(both) / max(1, len(mr)), 100.0 * dollars(mr, both) / max(1.0, dollars(mr, mr)), len([t for t in fr if t not in mr])))
            miss = sorted((t for t in mr if t not in fr), key=lambda t: -(mr[t][3] or 0) * (mr[t][4] or 0))
            say("largest names the stand-in lacks, by dollars traded: %s" % [(t, "$%.0fm" % ((mr[t][3] or 0) * (mr[t][4] or 0) / 1e6)) for t in miss[:16]])

            def within(i, tol):
                return sum(1 for t in both if mr[t][i] and fr[t][i] and abs(fr[t][i] / mr[t][i] - 1) <= tol)
            n = len(both)
            say("last price within 0.1%%: %.1f%%, within 0.5%%: %.1f%%, within 2%%: %.1f%% of %d names" % (100.0 * within(3, 0.001) / n, 100.0 * within(3, 0.005) / n, 100.0 * within(3, 0.02) / n, n))
            say("open within 0.1%%: %.1f%%; high within 0.5%%: %.1f%%; low within 0.5%%: %.1f%%" % (100.0 * within(0, 0.001) / n, 100.0 * within(1, 0.005) / n, 100.0 * within(2, 0.005) / n))
            ratios = sorted(fr[t][4] / mr[t][4] for t in both if mr[t][4] and fr[t][4])
            say("volume, the stand-in against Massive: median %.3f, a tenth of names below %.3f, a tenth above %.3f" % (statistics.median(ratios), ratios[len(ratios) // 10], ratios[-len(ratios) // 10]))
            now_ms = time.time() * 1000
            age = lambda rows: sorted((now_ms - rows[t][6]) / 60000.0 for t in rows if rows[t][6])
            am, af = age(mr), age(fr)
            say("age of the stamps, minutes (newest, median, nine in ten under): Massive %.1f / %.1f / %.1f; the stand-in %.1f / %.1f / %.1f" % (am[0], am[len(am) // 2], am[int(len(am) * 0.9)], af[0], af[len(af) // 2], af[int(len(af) * 0.9)]))
            for t in ("SPY", "QQQ", "NVDA", "AAPL", "TSLA", "BRK.B", "IWM", "TLT"):
                if t in mr or t in fr:
                    say("   %-6s Massive %s | stand-in %s" % (t, mr.get(t), fr.get(t)))
            say("open within 0.5%%: %.1f%%; last price within 0.5%% among the 500 most traded: %.1f%%" % (
                100.0 * within(0, 0.005) / n, 100.0 * sum(1 for t in sorted(both, key=lambda t: -(mr[t][3] or 0) * (mr[t][4] or 0))[:500] if abs(fr[t][3] / mr[t][3] - 1) <= 0.005) / 500.0))
            check(len(both) >= 0.9 * len(mr) and dollars(mr, both) >= 0.99 * dollars(mr, mr), "with the Cboe file the stand-in carries nine names in ten and 99% of the dollars traded")
            # measured 2026-12-01 11:50 ET: open within 0.5% on 89.8% (two tapes name a thin stock's first print differently), last price within 2% on 94.1%
            check(within(0, 0.005) >= 0.85 * n and within(3, 0.02) >= 0.9 * n,
                  "the same session: the open is within half a percent on 17 names in 20 and the last price within 2% on nine in ten (the stand-in is real time, Massive's tape 15 minutes behind)")
            check(F.get("delay_minutes") is not None and af[0] < 30, "its newest stamp is %.1f minutes old; the file says delay_minutes %s" % (af[0], F.get("delay_minutes")))
        r.section("4. other exchange codes at FMP, asked once each")
        try:
            from managed_secret import managed_secret
            key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        except Exception as e:                           # noqa: BLE001
            key = None
            say("the FMP key was not read here: %s" % type(e).__name__)
        uni = L.universe()
        have = set((F or {}).get("rows") or {})
        import urllib.request
        for ex in ():                                    # CBOE answered and is read by the engine now; OTC answers 14,552 quotes with no US-listed name; BATS / ARCA / PNK answer nothing
            if not key:
                break
            try:
                req = urllib.request.Request(L.FMP_QUOTES % (ex, key), headers={"User-Agent": "justhodl-ops/7130", "Accept-Encoding": "gzip"})
                with urllib.request.urlopen(req, timeout=30) as resp:
                    raw = resp.read()
                    raw = gzip.decompress(raw) if resp.headers.get("Content-Encoding") == "gzip" else raw
                doc = json.loads(raw)
            except Exception as e:                       # noqa: BLE001
                say("   %-9s not answered: %s %s" % (ex, type(e).__name__, getattr(e, "code", "")))
                continue
            rows = doc if isinstance(doc, list) else []
            listed = [uni[L.norm(q.get("symbol"))] for q in rows if isinstance(q, dict) and L.norm(q.get("symbol")) in uni]
            new = [t for t in listed if t not in have]
            say("   %-9s %d quotes, %.2f MB; US-listed %d; not already in the stand-in %d %s" % (ex, len(rows), len(raw) / 1e6, len(listed), len(new), new[:10]))
            time.sleep(1.5)
        r.kv(failed_checks=len(fails), read_only=True, massive=(M or {}).get("n"), stand_in=(F or {}).get("n"))
        if fails:
            raise SystemExit(1)
        r.ok("the forming bar can be written from FMP's quotes; nothing was written or started")


if __name__ == "__main__":
    main()
