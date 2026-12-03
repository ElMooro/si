#!/usr/bin/env python3
"""ops 7194 - REHEARSAL (read-only) of the buy desk's second sources, on the runner, over the real network.

    1. The splits list.  justhodl-actions-index 1.1.0's own functions build the whole market's recent splits from what
       the bucket holds (nothing is written here); the buy desk's door reads that list (handed to it in memory) and the
       rows are laid beside Massive's own answer to the request the engine makes
       (/v3/reference/splits?execution_date.gte=<the engine's boundary>).
    2. The 4-hour lane.  The door's own fmp_4h for names of the desk's current shortlist, beside Massive's 4-hour bars
       of the same names: how many bars, the newest stamp, the last close.

The door is loaded over a small stand-in for the engine (its own file is not imported: it is the door's code that is
rehearsed).  Nothing is written to the bucket; no function is invoked.  FMP: one question a name (8).  Massive: the
splits pages (a few) and one question a name (8).  Keys are never printed; no address is logged.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import importlib.util
import io
import json
import sys
import time
import types
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7194_buy_desk_new_sources_rehearsal"
BUCKET = "justhodl-dashboard-live"
SINCE = "2026-08-29"                                  # the engine's SPLIT_REPAIR_SINCE


def load(name, path, extra=None):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    ssm = boto3.client("ssm", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("7194 - the buy desk's second sources: rehearsal (read-only), %s" % now.isoformat(timespec="minutes"))
        fmp_key = ssm.get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
        mas_key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]

        def get_json(url, headers=None, timeout=40):
            with urllib.request.urlopen(urllib.request.Request(url, headers=dict({"User-Agent": "JustHodl-ops/1.0"}, **(headers or {}))), timeout=timeout) as resp:
                return json.loads(resp.read())

        r.section("1. the splits list")
        src = ROOT / "aws" / "lambdas" / "justhodl-actions-index" / "source"
        sys.path.insert(0, str(src))
        import ai_build as B
        L = load("actions_index_handler", str(src / "lambda_function.py"))
        check(B.VERSION == "1.1.0", "the index's functions are %s" % B.VERSION)
        wanted, list_key = L._listed()
        docs, account = L.build("splits", wanted, now.date())
        recent = B.recent_splits(docs, now.date())
        r.log("listings %d (%s); months read %s; the bank frozen: %s; rows from FMP's calendar: %s; the recent list: %d rows since %s" % (
            len(wanted), str(list_key).rsplit("/", 2)[-2], account.get("months_read"), account.get("frozen"), account.get("rows_from_fmp"), recent["count"], recent["since"]))
        check(recent["since"] <= SINCE and recent["count"] > 50, "the list reaches back before the engine's boundary (%s) and holds %d rows" % (SINCE, recent["count"]))

        theirs, url = [], "https://api.polygon.io/v3/reference/splits?" + urllib.parse.urlencode({"execution_date.gte": SINCE, "limit": 1000, "order": "asc", "sort": "execution_date"})
        for _ in range(12):
            j = get_json(url, {"Authorization": "Bearer " + mas_key})
            theirs += [x for x in j.get("results") or [] if isinstance(x, dict)]
            url = j.get("next_url")
            time.sleep(1.2)
            if not url:
                break
        r.log("Massive's own answer to the engine's request: %d rows" % len(theirs))

        mem = {}
        engine = types.ModuleType("lambda_function")

        class Shelf:
            def get_object(self, Bucket, Key):
                return {"Body": io.BytesIO(gzip.compress(B.encode(recent)))}
        engine.s3, engine.BUCKET, engine.SPLIT_REPAIR_SINCE = Shelf(), BUCKET, SINCE
        engine.SPLITS_KEY, engine.INTRADAY_ROOT, engine.FMP_KEY = "memory/splits.json", "memory/4h/", fmp_key
        engine.now_iso = lambda: datetime.now(timezone.utc).isoformat()
        engine.s3_json_quiet = lambda key: None
        engine.s3_put_json = lambda key, obj, gz=False: mem.__setitem__(key, obj)
        engine.poly_get = lambda url, timeout=40: get_json(url, None, timeout)
        engine.load_splits = lambda today: (_ for _ in ()).throw(RuntimeError("HTTP Error 403: Forbidden"))
        engine.bank_intraday = lambda sym, asset_class, today: (None, "err:HTTP Error 403: Forbidden")
        engine.lambda_handler = lambda event, context: None
        sys.modules["lambda_function"] = engine
        import massive_standin as MS
        door = load("new_sources_door_rehearsed", str(ROOT / "aws" / "lambdas" / "justhodl-katlin" / "source" / "new_sources_door.py"))
        MS.uninstall()                                 # the door put it in place; this runner asks Massive itself
        ours = door.load_splits(now.date().isoformat())  # Massive "refused" (the stand-in engine above): the warehouse's list
        key = lambda x: (str(x.get("ticker")).upper(), str(x.get("execution_date"))[:10])       # noqa: E731
        a = {key(x): float(x["split_from"]) / float(x["split_to"]) for x in ours}
        b = {key(x): float(x["split_from"]) / float(x["split_to"]) for x in theirs if x.get("split_from") and x.get("split_to")}
        listed = {k: v for k, v in b.items() if k[0] in wanted}
        same = sum(1 for k, v in listed.items() if k in a and abs(a[k] / v - 1) < 1e-9)
        only_theirs = sorted(k for k in listed if k not in a)
        only_ours = sorted(k for k in a if k not in b)
        r.log("the door's list: %d rows; Massive's: %d rows, %d of listed tickers; the same split in both: %d; only Massive's: %s; only the warehouse's: %s" % (
            len(a), len(b), len(listed), same, only_theirs[:12], only_ours[:12]))
        check(len(listed) > 20 and same >= len(listed) - 3 and len(only_ours) <= 3, "the warehouse's list gives the engine Massive's splits: %d of %d listed, %d the warehouse alone has" % (same, len(listed), len(only_ours)))
        check(mem.get("memory/splits.json", {}).get("source", "").startswith("warehouse: "), "kept for the day under the warehouse's name")

        r.section("2. the 4-hour lane")
        desk = json.loads(s3.get_object(Bucket=BUCKET, Key="data/katlin.json")["Body"].read())
        names = [(x["ticker"], x.get("asset_class")) for x in desk.get("picks") or [] if isinstance(x.get("sniper"), dict) and x["sniper"].get("state")]
        stocks = [n for n in names if n[1] != "crypto"][:7] + [n for n in names if n[1] == "crypto"][:1]
        today = now.date().isoformat()
        frm = (now - timedelta(days=70)).date().isoformat()
        good = 0
        for sym, cls in stocks:
            doc, status = door.bank_intraday(sym, cls, today)        # Massive "refused": FMP
            time.sleep(0.4)
            tick = ("X:%sUSD" % sym) if cls == "crypto" else sym
            try:
                j = get_json("https://api.polygon.io/v2/aggs/ticker/%s/range/4/hour/%s/%s?adjusted=true&sort=desc&limit=50000" % (urllib.parse.quote(tick), frm, today), {"Authorization": "Bearer " + mas_key})
                bars = j.get("results") or []
            except Exception as e:                  # noqa: BLE001
                bars = []
                r.log("   %s: Massive did not answer (%s)" % (sym, type(e).__name__))
            time.sleep(1.2)
            if not doc:
                r.log("   %-6s %-6s FMP gave nothing (%s); Massive %d bars" % (sym, cls, status, len(bars)))
                continue
            rows = doc["rows"]
            session = [x for x in bars if cls == "crypto" or 13 <= datetime.fromtimestamp(x["t"] / 1000.0, tz=timezone.utc).hour <= 20]
            last_theirs = session[0]["c"] if session else None
            near = last_theirs is not None and abs(rows[-1][4] / last_theirs - 1) <= 0.01
            good += 1 if (len(rows) >= 40 and near) else 0
            r.log("   %-6s %-6s FMP %3d bars %s .. %s, last close %s | Massive %3d bars, last close in the session %s | %s" % (
                sym, cls, len(rows), rows[0][0], rows[-1][0], rows[-1][4], len(bars), last_theirs, doc["source"]))
        check(len(stocks) >= 5 and good >= len(stocks) - 2, "FMP gives the lane 40 bars or more and the session's last close within 1%% of Massive's on %d of %d names" % (good, len(stocks)))
        r.kv(splits_same=same, splits_listed=len(listed), names=len(stocks), names_good=good)
        (r.ok if not fails else r.fail)("clean" if not fails else "%d checks failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
