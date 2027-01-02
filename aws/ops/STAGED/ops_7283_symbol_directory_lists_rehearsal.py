#!/usr/bin/env python3
"""ops 7283 - READ ONLY, re-runnable: the symbol directory's five lists read from the REAL warehouse with Massive off,
the way the engine reads them.

The directory (justhodl-symdir) gets the stand-in through its own entry module, source/lists_door.py, with two
settings of its own (the OTC list; no age limit on a list of names). This op applies the same two settings in this
process, switches Massive off for this process only (the environment's override; the fleet's switch is not touched),
puts the stand-in in place and runs:
  - the engine's OWN _http / _http_json (taken from its source as they are)
  - the paging loop of its st_instruments, as written there
for stocks, otc, indices, crypto and fx - and puts the counts beside what the directory's last own build counted.
A counter under the stand-in proves nothing reached Massive.
Nothing is written. No function is invoked. No provider is asked.
"""
from datetime import datetime, timezone
from pathlib import Path
import ast
import json
import os
import re
import sys
import time
import types
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7283_symbol_directory_lists_rehearsal"
BUCKET = "justhodl-dashboard-live"
MARKETS = ("stocks", "otc", "indices", "crypto", "fx")
SECRET = ("cik", "composite_figi", "share_class_figi", "figi", "isin", "cusip", "lei", "sedol")


def main():
    import boto3
    from ops_report import report
    import massive_standin as MS
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("ops 7283 - the symbol directory's lists from the warehouse, Massive off for this process (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        door = (ROOT / "aws" / "lambdas" / "justhodl-symdir" / "source" / "lists_door.py").read_text(encoding="utf-8")
        check('massive_standin.LISTS.setdefault("otc", "tickers-otc")' in door and "LISTS_KEPT_DAYS = 3650" in door, "the entry module of the checkout carries the two settings")
        last = {}
        try:
            got = s3.get_object(Bucket=BUCKET, Key="data/symdir/manifest.json")
            man = json.loads(got["Body"].read())
            last = (((man.get("sources") or {}).get("instruments") or {}).get("counts")) or {}
            r.log("the directory's last own build (%s UTC, version %s) counted: %s" % (got["LastModified"].strftime("%m-%d %H:%M"), man.get("version"), json.dumps(last)))
        except Exception as e:  # noqa: BLE001
            r.log("the directory's manifest could not be read (%s)" % type(e).__name__)

        # the engine's own two functions, as they are
        tree = ast.parse((ROOT / "aws" / "lambdas" / "justhodl-symdir" / "source" / "lambda_function.py").read_text(encoding="utf-8", errors="replace"))
        wanted = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in ("_http", "_http_json")]
        ns = {"urllib": urllib, "json": json, "time": time, "UA": "JustHodl-ops/1.0"}
        exec(compile(ast.Module(body=wanted, type_ignores=[]), "symdir", "exec"), ns)      # noqa: S102
        http_json = ns["_http_json"]

        reached = []
        real_open = urllib.request.OpenerDirector.open

        def counted(self, fullurl, data=None, timeout=None):
            url = fullurl.full_url if isinstance(fullurl, urllib.request.Request) else str(fullurl)
            if "api.polygon.io" in url or "api.massive.com" in url:
                reached.append(url.split("?")[0])
            return real_open(self, fullurl, data, timeout) if timeout is not None else real_open(self, fullurl, data)
        urllib.request.OpenerDirector.open = counted
        kept_lists, kept_days = dict(MS.LISTS), MS.REFERENCE_STALE_DAYS
        os.environ["MASSIVE_STANDIN_MODE"] = "off"
        os.environ["AWS_LAMBDA_FUNCTION_NAME"] = "justhodl-symdir"
        try:
            MS.uninstall()
            MS.LISTS.setdefault("otc", "tickers-otc")
            MS.REFERENCE_STALE_DAYS = max(MS.REFERENCE_STALE_DAYS, 3650)
            MS.install()
            check(MS.mode() == "off", "this process runs with Massive off (%s)" % MS.mode())
            r.section("the five lists, read as the engine reads them")
            total = 0
            for mkt in MARKETS:
                url = "https://api.polygon.io/v3/reference/tickers?market=%s&active=true&limit=1000&apiKey=%s" % (mkt, "none")
                pages, rows, err, label, t0 = 0, [], None, None, time.time()
                while url and pages < 80:
                    try:
                        d = http_json(url, timeout=30)
                    except Exception as e:  # noqa: BLE001
                        err = re.sub(r"apiKey=[^&\s]*", "apiKey=***", str(e))[:120]
                        break
                    pages += 1
                    rows += d.get("results") or []
                    label = d.get("stand_in") or label
                    nxt = d.get("next_url")
                    url = (nxt + "&apiKey=" + "none") if nxt else None
                names = [x.get("ticker") for x in rows]
                types_ = {}
                for x in rows:
                    types_[str(x.get("type"))] = types_.get(str(x.get("type")), 0) + 1
                ids = sum(1 for x in rows[:2000] if any(k in x for k in SECRET))
                total += len(rows)
                r.log("%-8s %d rows in %d pages (%.1f s)%s; from %s; unique %d; without a name %d; types %s; rows carrying an identifier field (of the first 2,000): %d | the last build counted %s" % (
                    mkt, len(rows), pages, time.time() - t0, ("; ERROR " + err) if err else "", json.dumps(label), len(set(names)), sum(1 for x in rows if not x.get("name")),
                    dict(sorted(types_.items(), key=lambda kv: -kv[1])[:5]), ids, last.get(mkt)))
                want = last.get(mkt)
                check(err is None and len(rows) > 0 and len(set(names)) == len(rows), "%s: the whole list is read, every name once" % mkt)
                if isinstance(want, int) and want > 0:
                    check(abs(len(rows) - want) <= max(60, 0.02 * want), "%s: %d names, the last build counted %d" % (mkt, len(rows), want))
            check(not reached, "nothing reached Massive: %s" % (sorted(set(reached))[:3] or "no request"))
            r.log("%d names in all; the engine's own build then adds finviz's names and the TradingView dictionary as it does today" % total)
            r.section("what the directory does NOT get from the warehouse")
            r.log("the warehouse's stock list carries no identifier (by rule): the lane that compares Massive's identifier with its own spine will read "
                  "'issuer_identity_unverified' for stocks from the day Massive refuses. Names, types and exchanges are unchanged.")
        finally:
            MS.uninstall()
            urllib.request.OpenerDirector.open = real_open
            MS.LISTS.clear()
            MS.LISTS.update(kept_lists)
            MS.REFERENCE_STALE_DAYS = kept_days
            os.environ.pop("MASSIVE_STANDIN_MODE", None)
            os.environ.pop("AWS_LAMBDA_FUNCTION_NAME", None)
        r.kv(failed_checks=len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
