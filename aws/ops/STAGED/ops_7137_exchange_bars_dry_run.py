#!/usr/bin/env python3
"""ops 7137 - justhodl-exchange-bars 1.0.0 (coins and currency crosses the FMP price bank does not keep): dry run.
READ-ONLY: the engine's own code runs here in its dry mode (it writes nothing); no function is invoked.  It asks FMP
what the first daily run will ask (about forty light requests) and Massive one request a symbol to measure against.

  1. the engine's dry run: what it would keep for each symbol
  2. FMP's finished days against Massive's own daily bars, symbol by symbol
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import statistics
import sys
import time
import types
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-exchange-bars" / "source"))
NAME = "ops_7137_exchange_bars_dry_run"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    sys.modules.setdefault("chain_guard", types.SimpleNamespace(begin=lambda event, context=None: 0))
    import lambda_function as L
    import xb_build as B
    ssm = boto3.client("ssm", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text, limit=1800):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("7137 - coins and currency crosses from FMP: dry run of justhodl-exchange-bars %s (read-only), %s" % (B.VERSION, now.isoformat(timespec="minutes")))
        r.section("1. the engine's dry run")
        out = L.lambda_handler({"dry_run": True}, None)
        for sym, rec in out["symbols"].items():
            say("%-8s %s" % (sym, json.dumps(rec)))
        kept = [s for s, v in out["symbols"].items() if v.get("days") and not v.get("refused")]
        left = [s for s, v in out["symbols"].items() if v.get("left_to_the_price_bank")]
        bad = {s: v.get("not_read") or v.get("refused") for s, v in out["symbols"].items() if v.get("not_read") or v.get("refused")}
        say("it asked FMP %d times in %.0f s" % (out["fmp_requests"], out["seconds"]))
        check(len(kept) + len(left) == len(out["symbols"]) and not bad, "every symbol is kept here (%d) or left to the price bank (%d): %s; not read or refused: %s" % (len(kept), len(left), left, bad))
        check(all(out["symbols"][s]["newest"] >= (now - timedelta(days=3)).date().isoformat() for s in kept), "what it would keep reaches the last finished days")

        r.section("2. FMP's finished days against Massive's own daily bars")
        fmp_key = L.managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        m_key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
        a, b = (now - timedelta(days=75)).date().isoformat(), now.date().isoformat()
        days = "Mon Tue Wed Thu Fri Sat Sun".split()
        shares = []
        for sym in B.SYMBOLS:
            pre = "X:" if sym in B.COINS else "C:"
            payload, why = L.ask(sym, a, b, fmp_key)
            f = B.rows_of(payload, sym) if payload is not None else {}
            m = None
            for attempt in range(2):
                req = urllib.request.Request("https://api.polygon.io/v2/aggs/ticker/%s%s/range/1/day/%s/%s?adjusted=true&sort=asc&limit=5000" % (pre, sym, a, b),
                                             headers={"Authorization": "Bearer " + m_key, "User-Agent": "JustHodl-ops/1.0"})
                try:
                    with urllib.request.urlopen(req, timeout=25) as resp:
                        m = {datetime.fromtimestamp(x["t"] / 1000, timezone.utc).date().isoformat(): x for x in json.loads(resp.read()).get("results") or []}
                    mwhy = None
                    break
                except urllib.error.HTTPError as e:
                    mwhy = "HTTP %s" % e.code
                    time.sleep(15 if e.code == 429 else 1)
                except Exception as e:                       # noqa: BLE001
                    mwhy = type(e).__name__
                    break
            time.sleep(1.2)
            if not f:
                say("%s%s: FMP %s" % (pre, sym, why or "gave no rows"))
                continue
            wd = {days[k]: sum(1 for d in f if datetime.strptime(d, "%Y-%m-%d").weekday() == k) for k in range(7)}
            if not m:
                say("%s%s: FMP %d days (%s); Massive %s" % (pre, sym, len(f), {k: v for k, v in wd.items() if v}, mwhy))
                continue
            both = sorted(set(f) & set(m))
            c = [abs(f[d]["close"] / m[d]["c"] - 1) for d in both if m[d].get("c")]
            ohl = sum(1 for d in both if all(f[d].get(k) and m[d].get(j) and abs(f[d][k] / m[d][j] - 1) <= 0.01 for k, j in (("open", "o"), ("high", "h"), ("low", "l"))))
            share = sum(1 for x in c if x <= 0.005) / max(1, len(c))
            shares.append(share)
            say("%s%s: FMP %d days, Massive %d, in both %d; close within 0.5%% on %.1f%% (median apart %.3f%%); open/high/low within 1%% on %d; only FMP %s; only Massive %s"
                % (pre, sym, len(f), len(m), len(both), 100.0 * share, 100.0 * statistics.median(c) if c else float("nan"), ohl,
                   sorted(set(f) - set(m))[-4:], sorted(set(m) - set(f))[-4:]))
        if shares:
            check(statistics.median(shares) >= 0.9, "the closes agree within 0.5%% on a median %.1f%% of days over %d symbols" % (100.0 * statistics.median(shares), len(shares)))
        r.kv(failed_checks=len(fails), kept=len(kept), left=len(left))
        if fails:
            raise SystemExit(1)
        r.ok("the dry run is clean")


if __name__ == "__main__":
    main()
