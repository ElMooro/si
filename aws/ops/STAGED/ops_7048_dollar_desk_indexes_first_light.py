#!/usr/bin/env python3
"""ops 7048 - FIRST LIGHT of justhodl-dollar-desk 1.1.0 (APPLY: one run of the engine, once).

1.1.0 adds to the desk's document every card of the Dollar desk with the card's own figures, the index baskets, the
dollar-shortage measures, the Federal Reserve's swap lines by central bank and Treasuries by country (dw_dollar).
After deploy-lambdas has put 1.1.0 on the function this op
  1. checks the function holds the repo's seven modules, byte for byte;
  2. runs it ONCE, so the page that reads the new blocks has them the same day (the engine's own run is 23:52 UTC);
  3. reads what it wrote and checks it against a reading of its own, on the runner, with nothing written.
It runs the engine at most once: when the document in the bucket is already 1.1.0 with its new blocks, it only verifies.
NEVER use this op as a follow-up check of the engine's own runs: that is ops 7043 (read-only).
"""
from datetime import datetime, timezone
from pathlib import Path
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
SRC = ROOT / "aws" / "lambdas" / "justhodl-dollar-desk" / "source"
NAME = "ops_7048_dollar_desk_indexes_first_light"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
FN = "justhodl-dollar-desk"
DESK_KEY, FRED_STATE = "data/dollar-desk.json", "data/dollar-desk/fred-state.json"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MODULES = ("lambda_function.py", "dw_catalog.py", "dw_desk.py", "dw_dollar.py", "dw_universe.py", "dw_warehouse.py", "gm_math.py")
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


class ReadOnly:
    """The live bucket with every write refused: the second reading cannot change it even by mistake."""

    def __init__(self, s3):
        self._s3 = s3

    def get_object(self, **kw):
        return self._s3.get_object(**kw)

    def put_object(self, **kw):
        raise RuntimeError("the second reading does not write")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    lam = boto3.client("lambda", region_name=REGION)
    lam_once = boto3.client("lambda", region_name=REGION, config=Config(retries={"max_attempts": 0}, read_timeout=330, connect_timeout=20))
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1800])
            if not ok:
                fails.append(text)
            return ok

        def stop(text):
            r.fail(clean(text)[:900])
            r.kv(failed_checks=len(fails) + 1, ran=False)
            raise SystemExit(1)

        def lit(doc):
            return str(doc.get("version")) >= "1.1.0" and (doc.get("fred") or {}).get("cards") == 103 and bool(doc.get("baskets")) and bool((doc.get("shortage") or {}).get("gauges"))

        r.heading("7048 - the Dollar desk's engine 1.1.0: first light of the indexes and the shortage, %s" % now.isoformat(timespec="minutes"))

        r.section("1. The function and the code it holds")
        cfg = json.loads((ROOT / "aws/lambdas/justhodl-dollar-desk/config.json").read_text(encoding="utf-8"))
        cf = lam.get_function_configuration(FunctionName=FN)
        say("%s: %s, %s MB, %s s, state %s, last update %s, code changed %s" % (FN, cf.get("Runtime"), cf.get("MemorySize"), cf.get("Timeout"), cf.get("State"), cf.get("LastUpdateStatus"), str(cf.get("LastModified"))[:19]))
        if cf.get("State") != "Active" or cf.get("LastUpdateStatus") not in (None, "Successful") or cf.get("MemorySize") != cfg["memory"] or cf.get("Timeout") != cfg["timeout"]:
            stop("the live function is not Active or differs from config.json: nothing is run")
        with urllib.request.urlopen(lam.get_function(FunctionName=FN)["Code"]["Location"], timeout=60) as resp:
            zf = zipfile.ZipFile(io.BytesIO(resp.read()))
        names = set(zf.namelist())
        same = [m for m in MODULES if m in names and zf.read(m).decode("utf-8") == (SRC / m).read_text(encoding="utf-8")]
        if not check(len(same) == len(MODULES), "the function holds the repo's seven modules, byte for byte: %s" % same):
            stop("the deployed code is not the repo's 1.1.0 yet: wait for deploy-lambdas, then run this op again. Nothing is run")
        try:
            attempts = lam.get_function_event_invoke_config(FunctionName=FN).get("MaximumRetryAttempts")
        except Exception:                        # noqa: BLE001
            attempts = None
        check(attempts == 0, "a failed run does not retry itself (retries: %s)" % attempts)

        before = json.loads(s3.get_object(Bucket=LIVE, Key=DESK_KEY)["Body"].read())
        say("the document in the bucket before: version %s, generated %s, blocks %s" % (before.get("version"), before.get("generated_at"), [k for k in ("fred", "baskets", "shortage") if before.get(k)]))
        ran_at, result = None, None
        if lit(before):
            r.section("2. Already lit")
            r.ok("the document is already 1.1.0 with its new blocks (generated %s): the engine is NOT run again by this op" % before.get("generated_at"))
        else:
            r.section("2. First light of 1.1.0: one run")
            ran_at = datetime.now(timezone.utc)
            resp = lam_once.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
            result = json.loads(resp["Payload"].read() or b"{}")
            if resp.get("FunctionError"):
                stop("the run failed: %s" % json.dumps(result)[:900])
            d = result.get("dollar") or {}
            check(result.get("version") == "1.1.0" and result.get("currencies", 0) >= 110 and d.get("cards") == 103 and d.get("cards_missing", 99) <= 2 and not d.get("failed"),
                  "ONE run by hand at %s UTC, %.1f s: %s currencies; the new part asked the resolver for %s series in %s s, %s of 103 cards without a reading, %s central banks, %s holders" % (
                      ran_at.strftime("%H:%M:%S"), result.get("elapsed_seconds") or -1, result.get("currencies"), d.get("asked"), d.get("seconds"), d.get("cards_missing"), d.get("swap_banks"), d.get("holders")))
            say("the run's own summary: %s" % json.dumps(result)[:1200])

        r.section("3. What the bucket holds")
        desk = json.loads(s3.get_object(Bucket=LIVE, Key=DESK_KEY)["Body"].read())
        head = s3.head_object(Bucket=LIVE, Key=DESK_KEY)
        c, f, sh = desk["counts"], desk.get("fred") or {}, desk.get("shortage") or {}
        check(lit(desk) and c["currencies"] >= 110 and c["countries"] == 184, "the desk: version %s, generated %s, %.0f KB; %d currencies for %d of %d countries; %s cards in %d families" % (
            desk["version"], desk["generated_at"], head["ContentLength"] / 1024, c["currencies"], c["countries_with_a_quote"], c["countries"], f.get("cards"), len(f.get("families") or [])))
        check(not f.get("missing") and not f.get("errors"), "every card has a reading; refused by the resolver: %s; without a reading: %s" % (f.get("errors"), f.get("missing")))
        g, sw, ho = sh.get("gauges") or {}, sh.get("swaps") or {}, sh.get("holders") or {}
        check(len(g.get("measures") or {}) == 15 and g.get("ecb") == ["AUX_EURUSD", "AUX_FX_EA", "AUX_FX_NONEA"] and len(sw.get("banks") or []) >= 10 and not sw.get("unknown") and len(ho.get("rows") or []) >= 20 and not ho.get("unknown"),
              "the shortage: 15 measures of %s, %d central banks with $%.1f m drawn now (operations to %s), %d holders for %s" % (str(g.get("generated_at"))[:16], len(sw.get("banks") or []), (sw.get("now") or 0) / 1e6, sw.get("as_of"), len(ho.get("rows") or []), ho.get("as_of")))
        try:
            st = json.loads(s3.get_object(Bucket=LIVE, Key=FRED_STATE)["Body"].read())
            sth = s3.head_object(Bucket=LIVE, Key=FRED_STATE)
            check(st.get("schema") == "dollar-desk-fred-state.v1" and len(st.get("fred") or {}) == 94, "the series it read are kept for tomorrow: %d of 94, %.0f KB, written %s" % (len(st.get("fred") or {}), sth["ContentLength"] / 1024, sth["LastModified"].strftime("%H:%M:%S")))
        except Exception as exc:                 # noqa: BLE001
            check(False, "the kept series are not there: %s" % type(exc).__name__)
        notes = [n for n in desk.get("notes") or [] if "could not" in n or "FRED " in n]
        check(not notes, "no block was left out this run: %s" % notes)
        text = json.dumps(desk)
        check(not re.search(r'"(isin|cusip|figi|sedol)', text, re.I) and "\x40" not in text and "api_key" not in text.lower(), "nothing in it that should not be published")
        try:
            req = urllib.request.Request(BASE + "/data/dollar-desk.json?t=%d" % (time.time() * 1000), headers={"User-Agent": UA, "Cache-Control": "no-cache"})
            with urllib.request.urlopen(req, timeout=40) as resp:
                served = json.loads(resp.read())
            check(served.get("generated_at") == desk["generated_at"] and served.get("version") == desk["version"], "the site hands out the same document (%s, %s)" % (served.get("version"), served.get("generated_at")))
        except Exception as exc:                 # noqa: BLE001
            check(False, "the site does not hand out the document yet: %s" % str(exc)[:160])

        r.section("4. A second reading, on the runner, nothing written")
        sys.path.insert(0, str(SRC))
        import dw_desk as D
        import dw_dollar as X
        import dw_warehouse as W
        store = W.Store(ReadOnly(s3), LIVE)
        again = D.build(store, now, log=lambda *_: None)["desk"]
        X.extend(again, store, now, asking=False, log=lambda *_: None)          # what the engine kept, read again: no series is asked for
        a, b = again.get("fred", {}).get("series") or {}, f.get("series") or {}
        differ = [k for k in b if (a.get(k) or {}).get("last") != b[k].get("last") or (a.get(k) or {}).get("chg") != b[k].get("chg") or (a.get(k) or {}).get("date") != b[k].get("date")]
        check(len(a) == len(b) == 103 and not differ, "the 103 cards read a second time from what the engine kept: the same last value, day and changes on every one (different: %s)" % differ[:5])
        sw2 = (again.get("shortage") or {}).get("swaps") or {}
        ho2 = (again.get("shortage") or {}).get("holders") or {}
        check(sw2.get("now") == sw.get("now") and [(x["bank"], x["now"], x["peak"]) for x in sw2.get("banks") or []] == [(x["bank"], x["now"], x["peak"]) for x in sw.get("banks") or []] and ho2.get("rows") == ho.get("rows") and again.get("baskets") == desk.get("baskets"),
              "the swap lines, the holders and the baskets come out the same")
        for sid in ("calc:dxy", "DTWEXBGS", "DTWEXAFEGS", "DTWEXEMEGS", "flows:ecb-dollar/FED_SWAPS"):
            x = b.get(sid) or {}
            say("  %s: %s on %s, W %s M %s Q %s Y %s" % (sid, x.get("last"), x.get("date"), (x.get("chg") or {}).get("W"), (x.get("chg") or {}).get("M"), (x.get("chg") or {}).get("Q"), (x.get("chg") or {}).get("Y")))
        r.kv(failed_checks=len(fails), ran=bool(ran_at), ran_at=ran_at.isoformat(timespec="seconds") if ran_at else "", version=desk["version"], cards=f.get("cards"), asked=(result or {}).get("dollar", {}).get("asked"))
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("the Dollar desk's document is 1.1.0: the indexes and the shortage are in it" + (" (one run by hand, disclosed)" if ran_at else " (no run by this op)"))


if __name__ == "__main__":
    main()
