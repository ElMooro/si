#!/usr/bin/env python3
"""ops 7177 - REHEARSAL of the portfolio snapshot's second origin for the previous close
(aws/lambdas/justhodl-portfolio-snapshot/source/previous_close_door.py), on the runner, over the live bucket, beside
Massive's own previous close while Massive still answers.

READ-ONLY.  The engine is not imported whole and no function is invoked: the door runs over the engine's own
parse_previous_close, lifted out of its source.  Massive is asked for sixteen previous closes (key from SSM, sent as a
header).  Nothing is written; no private book is read - the symbols are a fixed list of large names.

  1. the warehouse's close (this ticker's row of the newest whole-market day file) beside Massive's: the same bar?
  2. forty symbols one after another: how long the warehouse takes (the engine accepts closes for 45 seconds)
  3. the three ways the door answers: Massive's own, the warehouse's after a refusal, Massive's refusal when the
     warehouse has nothing
"""
from datetime import datetime, timezone
from pathlib import Path
import ast
import base64
import hashlib
import importlib.util
import json
import math
import re
import sys
import time
import types
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7177_previous_close_door_rehearsal"
ENGINE = ROOT / "aws" / "lambdas" / "justhodl-portfolio-snapshot"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
BESIDE = ["AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "TSLA", "BRK.B", "JPM", "XOM", "KO", "SPY", "QQQ", "IWM", "PLTR", "GLD"]
MORE = ["AVGO", "LLY", "V", "MA", "UNH", "COST", "HD", "PG", "JNJ", "ABBV", "WMT", "NFLX", "BAC", "CRM", "ORCL", "CVX", "AMD", "PEP", "TMO", "ADBE", "MCD", "CSCO", "ACN", "LIN"]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    import massive_standin as MS
    ssm = boto3.client("ssm", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1600])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("7177 - the previous close's second origin: rehearsal (read-only), %s" % now.isoformat(timespec="minutes"))
        tree = ast.parse((ENGINE / "source" / "lambda_function.py").read_text(encoding="utf-8"))
        wanted = [n for n in tree.body
                  if (isinstance(n, (ast.FunctionDef, ast.ClassDef)) and n.name in ("parse_previous_close", "accounting_symbol", "PreviousCloseUnavailable"))
                  or (isinstance(n, ast.Assign) and any(getattr(t, "id", None) == "PREVIOUS_CLOSE_MAX_BYTES" for t in n.targets))]
        engine = types.ModuleType("lambda_function")
        engine.__dict__.update(json=json, math=math, re=re)
        exec(compile(ast.Module(body=wanted, type_ignores=[]), "lambda_function.py", "exec"), engine.__dict__)
        mode = {"provider": "refuse"}
        key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
        asked = {"n": 0}

        def massive_prev(symbol):
            time.sleep(1.3)
            asked["n"] += 1
            req = urllib.request.Request("https://api.polygon.io/v2/aggs/ticker/%s/prev?adjusted=true" % symbol,
                                         headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"})
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    return resp.read(), None
            except urllib.error.HTTPError as e:
                return None, e.code

        def provider(symbol, collection_deadline=None):
            """The engine's fetch, as it files things: Massive's own bytes, or an HTTP failure."""
            trace = {"schema_version": "previous-close-source.v1", "requested_symbol": symbol, "requested_adjusted": True, "endpoint_origin": "https://api.polygon.io",
                     "endpoint_path": "/v2/aggs/ticker/" + symbol + "/prev", "body_complete": False, "status": "UNAVAILABLE", "reason_code": None, "request_attempted": True}
            out = {"price": None, "open": None, "high": None, "low": None, "volume": None, "as_of_unix_ms": None, "source_evidence": trace}
            if mode["provider"] == "refuse":
                trace.update(reason_code="HTTP_ERROR", http_status=403)
                return out
            raw, code = massive_prev(symbol)
            if raw is None:
                trace.update(reason_code="HTTP_ERROR", http_status=code)
                return out
            try:
                out.update(engine.parse_previous_close(raw, symbol))
            except Exception as exc:  # noqa: BLE001
                trace.update(reason_code=getattr(exc, "code", type(exc).__name__))
                return out
            trace.update(status="MEASURED_PREVIOUS_CLOSE", body_complete=True, body_bytes=len(raw), body_sha256=hashlib.sha256(raw).hexdigest(), http_status=200)
            return out

        engine.fetch_polygon_latest = provider
        engine.lambda_handler = lambda event, context: "the engine's own handler"
        kept = sys.modules.get("lambda_function")
        sys.modules["lambda_function"] = engine
        try:
            spec = importlib.util.spec_from_file_location("previous_close_door_rehearsal", str(ENGINE / "source" / "previous_close_door.py"))
            door = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(door)
        finally:
            if kept is None:
                sys.modules.pop("lambda_function", None)
            else:
                sys.modules["lambda_function"] = kept
        check(engine.fetch_polygon_latest is door.fetch_previous_close and door.lambda_handler({}, None) == "the engine's own handler",
              "the door takes the engine's price fetch and hands the event to the engine's handler")

        r.section("1. the warehouse's close beside Massive's own")
        same = compared = 0
        for symbol in BESIDE:
            mode["provider"] = "refuse"
            ours = door.fetch_previous_close(symbol)
            mode["provider"] = "massive"
            theirs = door.fetch_previous_close(symbol)
            t, o = theirs["source_evidence"], ours["source_evidence"]
            if t.get("status") != "MEASURED_PREVIOUS_CLOSE":
                say("   %-6s Massive: %s %s | warehouse: %s" % (symbol, t.get("reason_code"), t.get("http_status"), ours.get("price")))
                continue
            compared += 1
            near = lambda a, b, tol: a is not None and b is not None and abs(a - b) <= tol * max(abs(a), abs(b), 1e-9)      # noqa: E731
            ok = (o.get("status") == "MEASURED_PREVIOUS_CLOSE" and near(ours["price"], theirs["price"], 0.001) and near(ours["open"], theirs["open"], 0.002)
                  and near(ours["high"], theirs["high"], 0.002) and near(ours["low"], theirs["low"], 0.002) and near(ours["volume"], theirs["volume"], 0.08)      # Massive revises a day's volume after the night the file is written (IWM +4%)
                  and ours["as_of_unix_ms"] == theirs["as_of_unix_ms"])
            same += ok
            say("   %-6s close %s / %s | volume %s / %s | stamp %s | origin %s%s%s" % (
                symbol, ours.get("price"), theirs.get("price"), ours.get("volume"), theirs.get("volume"),
                "same" if ours.get("as_of_unix_ms") == theirs.get("as_of_unix_ms") else "%s / %s" % (ours.get("as_of_unix_ms"), theirs.get("as_of_unix_ms")),
                o.get("endpoint_origin"), o.get("endpoint_path") or "", "" if ok else "   <-- DIFFERENT"))
            if o.get("status") == "MEASURED_PREVIOUS_CLOSE":
                raw = base64.b64decode(o["body"])
                if not (o["endpoint_origin"].startswith("s3://") and "polygon" not in o["endpoint_origin"] and o["body_sha256"] == hashlib.sha256(raw).hexdigest()
                        and o["body_bytes"] == len(raw) and len(o["body"]) == 4 * ((len(raw) + 2) // 3) and o["origin_kind"] == "WAREHOUSE_AFTER_PROVIDER_REFUSAL"
                        and o["provider_http_status"] == 403 and t["endpoint_origin"] == "https://api.polygon.io"):
                    check(False, "%s: the evidence does not name the warehouse the way it should" % symbol)
        check(compared >= 12 and same == compared, "the warehouse's previous close is Massive's own bar on %d of %d symbols (close 0.1%%, range 0.2%%, volume 8%%, the same stamp)" % (same, compared))

        r.section("2. forty symbols, one after another")
        mode["provider"] = "refuse"
        for cache in (MS._doc_cache, MS._object_cache):
            cache.clear()
        t0 = time.time()
        got = [door.fetch_previous_close(s)["source_evidence"].get("status") == "MEASURED_PREVIOUS_CLOSE" for s in BESIDE + MORE]
        took = time.time() - t0
        say("   %d of %d answered by the warehouse in %.1f s (%.0f ms a symbol)" % (sum(got), len(got), took, 1000 * took / len(got)))
        check(sum(got) >= len(got) - 2 and took < 30, "forty closes (one whole-market file, read once, and each ticker's split history) fit well inside the engine's 45 seconds")

        r.section("3. when the warehouse has nothing")
        q = door.fetch_previous_close("ZZZZQ")
        check(q["price"] is None and q["source_evidence"]["reason_code"] == "HTTP_ERROR" and q["source_evidence"]["http_status"] == 403
              and q["source_evidence"]["endpoint_origin"] == "https://api.polygon.io", "a symbol the warehouse does not keep stays Massive's refusal: no price, no guess")
        say("Massive was asked %d previous closes; no function was invoked; nothing was written" % asked["n"])
        (r.ok if not fails else r.fail)("clean" if not fails else "%d checks failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
