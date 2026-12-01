#!/usr/bin/env python3
"""ops 7129 - justhodl-tv-bars v1.4 (the chart's daily candles without Massive): a rehearsal on the runner.
READ-ONLY: the engine's own code runs here against the real warehouse through a wrapper that keeps every write in
memory. No function is invoked, no object is written, Massive is not asked (the rehearsal's Massive always refuses).

The chart's daily candles for the 650 most-viewed US names live in data/warm/tv-bars/universe/. Each evening (22:52 UTC,
Mon-Fri) the engine appends the sessions a name is missing - until now by asking Massive for the whole-market file of
each missing session. v1.4 reads a session the warehouse already holds (Massive's own file from 02:29 UTC, or the stand-in
built from FMP's at 02:44 UTC, same key) and asks Massive only for a session that is not there.

  A. Massive refuses, the warehouse holds Massive's own files: every US name's last two sessions are taken off (in
     memory) and the append must put them back from the warehouse - and they must be the bars the bank holds.
  B. the same with the stand-in in place of Massive's file for the newest session (what a day without Massive looks
     like): how many names get the bar, how close it is to the bar the bank holds, what label it carries.
  C. the newest session is in the warehouse under neither name: the append must stop before it and write nothing past it.
"""
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import gzip
import io
import json
import re
import sys
import time
import types

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-tv-bars" / "source"))
NAME = "ops_7129_tv_bars_warehouse_first_dry_run"
LIVE = "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


class Keep:
    """The real warehouse for reads; every write stays here. `serve` overrides what a key reads as (bytes, or None = no such key)."""

    def __init__(self, real):
        self.real, self.serve, self.puts, self.reads = real, {}, {}, 0

    def get_object(self, Bucket, Key, **kw):
        if Key in self.puts:
            return {"Body": io.BytesIO(self.puts[Key])}
        if Key in self.serve:
            if self.serve[Key] is None:
                class Missing(Exception):
                    response = {"Error": {"Code": "NoSuchKey"}}
                raise Missing(Key)
            return {"Body": io.BytesIO(self.serve[Key])}
        self.reads += 1
        return self.real.get_object(Bucket=Bucket, Key=Key, **kw)

    def put_object(self, Bucket, Key, Body, **kw):
        self.puts[Key] = Body if isinstance(Body, (bytes, bytearray)) else str(Body).encode()
        return {}

    def __getattr__(self, name):
        if name.startswith(("delete", "copy", "upload", "create")):
            raise RuntimeError("the rehearsal changes nothing: %s" % name)
        return getattr(self.real, name)


def main():
    import boto3
    from ops_report import report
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

        r.heading("7129 - the chart's daily candles from the warehouse: rehearsal of justhodl-tv-bars v1.4 (read-only)")
        import lambda_function as L
        keep = Keep(real)
        L.s3 = keep
        L.time = types.SimpleNamespace(sleep=lambda *_: None, monotonic=time.monotonic, time=time.time)
        asked = []

        def refuses(day, key):
            asked.append(day.isoformat())
            raise L.ProviderDenied("Polygon access/rate-limit denied; no fallback attempted")
        L.polygon_grouped = refuses
        sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda *a, **kw: "not-a-key")

        def gz(key):
            raw = real.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        idx = json.loads(real.get_object(Bucket=LIVE, Key=L.UNIV_IDX_KEY)["Body"].read())
        syms = idx.get("symbols") or {}
        us = {s: m for s, m in syms.items() if L.poly_ticker(s) and isinstance(m, dict) and m.get("key")}
        say("the bank's index: %d names, %d of them US listings the append serves; its last append: %s" % (
            len(syms), len(us), json.dumps({k: v for k, v in (idx.get("polygon_append") or {}).items() if k != "sample"})[:500]))
        lasts = sorted({(m.get("last") or "")[:10] for m in us.values()})
        newest = lasts[-1]
        say("last bar of the US names: %s" % {d: sum(1 for m in us.values() if (m.get("last") or "")[:10] == d) for d in lasts[-4:]})
        current = {s: m for s, m in us.items() if (m.get("last") or "")[:10] == newest}
        # the two newest sessions the warehouse holds a whole-market file for
        d, sessions = date.fromisoformat(newest), []
        while len(sessions) < 2 and (date.fromisoformat(newest) - d).days < 12:
            rows, src = L.warehouse_grouped(d)
            if rows:
                sessions.append((d, len(rows), src))
            d -= timedelta(days=1)
        sessions.sort()
        say("the two newest sessions and what the warehouse holds for them: %s" % [(x[0].isoformat(), x[1], x[2]) for x in sessions])
        if not check(len(sessions) == 2 and sessions[-1][0].isoformat() == newest and all(x[2] == L.POLY_SRC for x in sessions),
                     "the warehouse holds Massive's own whole-market file for the bank's newest session and the one before"):
            r.kv(failed_checks=len(fails))
            raise SystemExit(1)
        d1, d2 = sessions[0][0], sessions[1][0]
        t1, t2 = L.session_open_ts(d1), L.session_open_ts(d2)
        docs, cut = {}, {}
        t0 = time.time()
        for s, m in current.items():
            try:
                doc = gz(m["key"])
            except Exception as e:                       # noqa: BLE001
                say("   %s not read: %s" % (s, type(e).__name__))
                continue
            bars = doc.get("bars") or []
            if len(bars) < 30 or bars[-1][0] != t2 or bars[-2][0] != t1:
                continue
            docs[s] = doc
            short = dict(doc, bars=bars[:-2], n=len(bars) - 2)
            if isinstance(doc.get("bar_sources"), list) and len(doc["bar_sources"]) == len(bars):
                short["bar_sources"] = doc["bar_sources"][:-2]
            short["last_date"] = datetime.fromtimestamp(bars[-3][0], tz=timezone.utc).strftime("%Y-%m-%d")
            cut[s] = short
        say("names whose bank ends with those two sessions: %d of %d current (read in %.0f s)" % (len(docs), len(current), time.time() - t0))
        check(len(docs) >= 0.8 * len(current) and len(docs) >= 100, "the rehearsal has %d names to take two sessions off (the bank serves %d US names)" % (len(docs), len(us)))
        labels = {}
        for doc in docs.values():
            for lab in (doc.get("bar_sources") or [])[-2:]:
                labels[lab] = labels.get(lab, 0) + 1
        say("who wrote those bars in the bank: %s" % labels)

        def stage(extra=None):
            keep.puts.clear()
            keep.serve.clear()
            asked.clear()
            short_idx = dict(idx, symbols=dict(syms))
            for s, short in cut.items():
                keep.serve[syms[s]["key"]] = gzip.compress(json.dumps(short).encode())
                short_idx["symbols"][s] = dict(syms[s], last=short["last_date"], n=short["n"])
            keep.serve[L.UNIV_IDX_KEY] = json.dumps(short_idx).encode()
            keep.serve.update(extra or {})

        def same(a, b, tol):
            return all(abs(x - y) <= tol * max(abs(y), 1e-9) for x, y in zip(a[1:5], b[1:5]))

        def read_back(label):
            got, exact, near, vol, missing, by_src = 0, 0, 0, 0, [], {}
            for s, doc in docs.items():
                raw = keep.puts.get(syms[s]["key"])
                if not raw:
                    missing.append(s)
                    continue
                new = json.loads(gzip.decompress(raw))
                tail, want = new["bars"][-2:], doc["bars"][-2:]
                if [b[0] for b in tail] != [t1, t2]:
                    missing.append(s)
                    continue
                got += 1
                exact += tail == want
                near += all(same(a, b, 0.001) for a, b in zip(tail, want))
                vol += all((b[5] or 0) == 0 or abs((a[5] or 0) / b[5] - 1) <= 0.02 for a, b in zip(tail, want) if len(a) > 5 and len(b) > 5)
                for lab in new["bar_sources"][-2:]:
                    by_src[lab] = by_src.get(lab, 0) + 1
                if new["bars"][:-2] != doc["bars"][:-2]:
                    fails.append("%s: older bars changed" % s)
            say("%s: %d of %d names got both sessions back; identical to the bank's bars %d, prices within 0.1%% on %d, volume within 2%% on %d; labels %s; without them %s" % (
                label, got, len(docs), exact, near, vol, by_src, missing[:12]))
            return got, exact, near, vol, missing, by_src

        r.section("A. Massive refuses; the warehouse holds Massive's own files")
        stage()
        out = L.polygon_append({"through": newest}, None)
        say("the run said: %s" % json.dumps({k: v for k, v in out.items() if k != "sample"}))
        got, exact, near, vol, missing, by_src = read_back("A")
        check(out.get("calls") == 0 and not asked and out.get("massive_refused") is None, "Massive was not asked at all: both sessions were in the warehouse")
        check(got >= 0.99 * len(docs) and near >= 0.985 * got, "the sessions put back from the warehouse are the bars the bank holds (%d of %d within 0.1%%, %d identical)" % (near, got, exact))
        check(set(by_src) == {L.POLY_SRC}, "each bar carries Massive's label, as before: %s" % by_src)
        check(out.get("from_warehouse") == [d1.isoformat(), d2.isoformat()] and not out.get("from_stand_in"), "the run says where each session came from")

        r.section("B. a day without Massive: the stand-in's file is what the warehouse holds for the newest session")
        try:
            own = real.get_object(Bucket=LIVE, Key="data/warm/us-eod/grouped/%s/%s.json.gz" % (d2.year, d2.isoformat()))["Body"].read()
        except Exception as e:                           # noqa: BLE001
            own = None
            say("the stand-in's own copy of %s could not be read: %s" % (d2, type(e).__name__))
        if check(bool(own), "the stand-in keeps its own build of %s" % d2):
            stage({L.GROUPED_KEY % (d2.year, d2.isoformat()): own})
            out = L.polygon_append({"through": newest}, None)
            say("the run said: %s" % json.dumps({k: v for k, v in out.items() if k != "sample"}))
            got, exact, near, vol, missing, by_src = read_back("B")
            n2 = sum(1 for s in docs if keep.puts.get(syms[s]["key"]) and json.loads(gzip.decompress(keep.puts[syms[s]["key"]]))["bars"][-1][0] == t2)
            check(out.get("calls") == 0 and out.get("from_stand_in") == [d2.isoformat()], "Massive was not asked; the newest session came from the stand-in")
            check(n2 >= 0.97 * len(docs), "%d of %d names get the newest session from the stand-in (FMP's file lacks a few names a day)" % (n2, len(docs)))
            check(near >= 0.97 * max(1, got), "the stand-in's bar is within 0.1%% of the bar the bank holds on %d of %d names (volume within 2%% on %d)" % (near, got, vol))
            check(by_src.get(L.STAND_IN_SRC, 0) == got and by_src.get(L.POLY_SRC, 0) == got, "the stand-in's bars say so: %s" % by_src)
            say("names the stand-in could not give the newest session: %s" % missing[:30])

        r.section("C. the newest session is not in the warehouse and Massive refuses")
        stage({L.GROUPED_KEY % (d2.year, d2.isoformat()): None})
        out = L.polygon_append({"through": newest}, None)
        say("the run said: %s" % json.dumps({k: v for k, v in out.items() if k != "sample"}))
        tails = [json.loads(gzip.decompress(keep.puts[syms[s]["key"]]))["bars"][-1][0] for s in docs if keep.puts.get(syms[s]["key"])]
        check(asked == [d2.isoformat()] and out.get("massive_refused") == "ProviderDenied" and out.get("waiting_for_the_warehouse") == [d2.isoformat()],
              "Massive was asked once for the session that is not there, refused, and the run says it waits for the warehouse")
        check(len(tails) >= 0.99 * len(docs) and set(tails) == {t1}, "the session before it was appended (%d names) and nothing was written past it" % len(tails))
        check(L.UNIV_IDX_KEY in keep.puts and "not-a-key" not in json.dumps(out), "the index is written as before and says nothing of the key")
        say("objects read from the warehouse: %d; written: 0 (kept in memory: %d)" % (keep.reads, len(keep.puts)))
        r.kv(failed_checks=len(fails), names=len(docs), read_only=True)
        if fails:
            raise SystemExit(1)
        r.ok("the append works from the warehouse; nothing was written, invoked or asked of Massive")


if __name__ == "__main__":
    main()
