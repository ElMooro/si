#!/usr/bin/env python3
"""ops 7288 - read only, re-runnable: the two new banks run from the checkout against their real sources.

1. justhodl-borrow-bank: one login to the public file of shortable stocks, every country file taken, the United States
   table cut - on a bucket that exists only in this run's memory. What it would write is listed, and searched for any
   identifier of a security.
2. justhodl-taiwan-revenue: every month from 2013 for both markets (about 334 small files, half a second apart), the
   panel, and the reading it would publish - the same way. The hardware chain's name check is printed in full: a code
   whose filed name is not the one in the list is a wrong code.
Nothing is written to the real bucket; no function is run; no key is read.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import importlib.util
import io
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7288_borrow_and_taiwan_dry_run"
SRC_B = ROOT / "aws" / "lambdas" / "justhodl-borrow-bank" / "source"
SRC_T = ROOT / "aws" / "lambdas" / "justhodl-taiwan-revenue" / "source"
sys.path.insert(0, str(SRC_B))
sys.path.insert(0, str(SRC_T))
_MASK = [(re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}\d\b"), "<isin>"), (re.compile(r"\bBBG[A-Z0-9]{9}\b"), "<figi>"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
ISIN, FIGI = re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}\d\b"), re.compile(r"\bBBG[A-Z0-9]{9}\b")


def clean(text):
    text = str(text)
    for rx, to in _MASK:
        text = rx.sub(to, text)
    return text.replace("\n", " ")


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, str(path))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class NoSuchKey(Exception):
    pass


class Memory:
    """A bucket that lives in this run's memory: nothing reaches the real one."""

    def __init__(self):
        self.objects, self.kinds = {}, {}

    def get_object(self, Bucket, Key):  # noqa: N803
        if Key not in self.objects:
            raise NoSuchKey(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kw):  # noqa: N803
        self.objects[Key], self.kinds[Key] = Body, kw

    def doc(self, key):
        raw = self.objects[key]
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def bn(v):
    return "%.1f" % (v / 1e6) if v is not None else "-"


def main():
    from ops_report import report
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1700])      # noqa: E731
        bad = []

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:900])
            if not ok:
                bad.append(text)

        r.heading("ops 7288 - the two new banks, dry run from the checkout, %s UTC" % datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"))

        r.section("1. the borrow bank")
        LB = load("borrow_lambda", SRC_B / "lambda_function.py")
        s3 = Memory()
        try:
            out = LB.run(s3, LB.fetch, log=lambda *_: None)
            say("the run: %s" % json.dumps({k: v for k, v in out.items() if k != "us"}))
            say("the United States table: %s" % json.dumps(out["us"]))
            keys = sorted(s3.objects)
            say("it would write %d objects: %s" % (len(keys), [k for k in keys if "/original/" not in k] + ["... %d originals" % sum(1 for k in keys if "/original/" in k)]))
            check(all(k.startswith("borrow-bank/") and not k.endswith((".json", ".html")) for k in keys), "every key is under borrow-bank/ and none ends .json or .html (nothing a stranger can read by name)")
            leaks = {}
            for k in keys:
                if "/original/" in k:
                    continue
                text = gzip.decompress(s3.objects[k]).decode("utf-8", "replace")
                n = len(ISIN.findall(text)) + len(FIGI.findall(text))
                if n:
                    leaks[k] = n
            check(not leaks, "no ISIN or FIGI in any table (%d tables searched)%s" % (sum(1 for k in keys if "/original/" not in k), "" if not leaks else " - FOUND in %s" % leaks))
            latest = s3.doc("borrow-bank/us/latest.json.gz")
            rows = latest["rows"]
            check(len(rows) >= 15000, "%d tickers in the United States table (the file had %d rows; left out: %s)" % (len(rows), out["us"]["rows_in_file"], out["us"]["left_out"]))
            check(out["us"]["stale"] is False, "the file is fresh: stamped %s New York, %.2f hours before the run" % (out["us"]["file_time_new_york"], out["us"]["file_age_hours"] or -1))
            top = sorted(((v[0], t, v[2]) for t, v in rows.items() if v[0] is not None), reverse=True)[:15]
            say("the fifteen dearest to borrow (%% a year, shares on offer): %s" % ["%s %.0f%% %s" % (t, f, a) for f, t, a in top])
            say("large names: %s" % {t: rows[t][:4] for t in ("AAPL", "NVDA", "TSLA", "GME", "AMC", "SPY", "BRK.B") if t in rows})
            sizes = {k.split("/")[-1] if "/original/" not in k else "original": len(s3.objects[k]) for k in keys if "/original/" not in k}
            say("packed sizes: %s; originals together %d bytes" % (sizes, sum(len(s3.objects[k]) for k in keys if "/original/" in k)))
        except Exception as e:  # noqa: BLE001
            check(False, "the borrow bank's dry run failed: %s: %s" % (type(e).__name__, str(e)[:300]))

        r.section("2. the Taiwan revenue bank (every month from 2013)")
        LT = load("taiwan_lambda", SRC_T / "lambda_function.py")
        s3 = Memory()
        try:
            out = LT.run(s3, LT.ask, backfill=400, log=lambda *_: None)
            doc = out.pop("_document")
            say("the run: %s" % json.dumps(out, ensure_ascii=False))
            check(not out["errors"] and out["months_still_to_fetch"] == 0, "every month answered: %d requests, %d months held, %d left, errors %s" % (out["requests"], out["months_held"], out["months_still_to_fetch"], out["errors"][:4]))
            keys = sorted(s3.objects)
            say("it would write %d objects, %d bytes packed; the panel %d bytes, the reading %d bytes" % (
                len(keys), sum(len(v) for v in s3.objects.values()), len(s3.objects.get("data/warm/taiwan-revenue/panel.json.gz", b"")), len(s3.objects.get("data/taiwan-revenue.json", b""))))
            check(doc.get("ok") is True, "the reading is whole: month %s, history from %s, %d companies" % (doc.get("month"), doc.get("history_from"), doc.get("companies_held") or 0))
            checks = doc.get("checks") or {}
            check(not checks.get("name_differs"), "every code in the hardware-chain list is filed under the name written beside it%s" % ("" if not checks.get("name_differs") else " - DIFFERS: %s" % json.dumps(checks["name_differs"], ensure_ascii=False)))
            check(not checks.get("not_in_the_files"), "every code in the list is in the files%s" % ("" if not checks.get("not_in_the_files") else " - ABSENT: %s" % checks["not_in_the_files"]))
            m = doc.get("market") or {}
            say("the whole market, %s: %s; the last six months' change on the year: %s" % (doc.get("month"), json.dumps(m.get("now")), list(zip((m.get("months") or [])[-6:], (m.get("yoy") or [])[-6:]))))
            say("month being filed: %s" % json.dumps({k: v for k, v in (doc.get("in_progress") or {}).items() if k != "chain"}, ensure_ascii=False))
            say("early filers in the chain: %s" % [(c["code"], c["name"], bn(c["revenue"]), c["yoy"], c["first_seen"]) for c in (doc.get("in_progress") or {}).get("chain") or []][:20])
            ch = doc.get("chain") or {}
            say("the chain together: %s; pulse %s" % (json.dumps(ch.get("all")), json.dumps(ch.get("pulse"))))
            for g in ch.get("groups") or []:
                say("   %-28s %2d companies, NT$%sbn, on the year %s%%, three months %s%%, quickening %s, growing %s%%" % (g["role"], g["companies"], bn(g["revenue"]), g["yoy"], g["yoy_3m"], g["quickening"], g["growing_pct"]))
            r.section("2b. each company of the chain (newest month filed, NT$ bn, change on the year, three months, record month)")
            for c in ch.get("companies") or []:
                say("   %s %-34s %s %-7s NT$%8sbn  %8s%%  3m %8s%%  mom %7s%%  %s  %d months" % (c["code"], c["name"], c["name_zh"], c["month"], bn(c["revenue"]), c["yoy"], c["yoy_3m"], c["mom"], "RECORD" if c["record"] else "", len(c["series"])))
            r.section("2c. industries and movers")
            for g in (doc.get("industries") or [])[:12]:
                say("   %-34s %4d companies, NT$%9sbn, on the year %7s%%, three months %7s%%, growing %s%%" % (g["industry"], g["companies"], bn(g["revenue"]), g["yoy"], g["yoy_3m"], g["growing_pct"]))
            unknown = sorted({g["industry_zh"] for g in doc.get("industries") or [] if g["industry"] == g["industry_zh"]})
            check(not unknown, "every industry has its English name%s" % ("" if not unknown else " - none for %s" % unknown))
            mv = doc.get("movers") or {}
            say("movers above NT$1bn a month (%d companies): up %s; down %s" % (mv.get("companies") or 0, [(x["code"], x["name_zh"], x["yoy"]) for x in (mv.get("up") or [])[:6]], [(x["code"], x["name_zh"], x["yoy"]) for x in (mv.get("down") or [])[:6]]))
            panel = s3.doc("data/warm/taiwan-revenue/panel.json.gz")
            tsmc = panel["revenue"].get("2330") or []
            say("TSMC's own line: %d months from %s; first %s, a year ago %s, newest %s (thousand NT$)" % (sum(1 for v in tsmc if v is not None), panel["months"][0], tsmc[:1], tsmc[-13:-12], tsmc[-2:]))
            per = {mth: sum(1 for row in panel["revenue"].values() if row[i] is not None) for i, mth in enumerate(panel["months"])}
            say("companies a month: first %s, lowest %s, newest three %s" % (list(per.items())[:1], min(per.items(), key=lambda kv: kv[1]), list(per.items())[-3:]))
        except Exception as e:  # noqa: BLE001
            import traceback
            check(False, "the Taiwan bank's dry run failed: %s: %s | %s" % (type(e).__name__, str(e)[:300], traceback.format_exc()[-500:]))
        r.kv(failed=len(bad))
        if bad:
            raise SystemExit(1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
