"""ops 7091 - justhodl-etf-universe 1.0.4: one corrected run, started by hand and disclosed. APPLY, once.

Why: the look-through counted a fund's line for a US stock whenever the ticker matched. IEFA's Airbus (AIR in Paris)
stood as AAR Corp (AIR in New York, "96% owned by funds"), Terna as Trinity, Roche as Roper, a bond fund's par amounts
as the issuer's shares, a currency forward as CNH Industrial, and a money fund led the board of what funds must sell.
Version 1.0.4 counts a line only when it is that stock. Its own run is at 12:12 UTC tomorrow; this op publishes the
corrected documents today.

  1. the function is the repo's 1.0.4 (byte for byte), its schedule is live
  2. what is published now (before)
  3. ONE run, watched by the headline it writes last - unless 1.0.4 has already published, then nothing is run
  4. what it wrote: funds, assets and flows as before; the boards of the look-through; AAR Corp's holders
  5. the documents read back through the site; the run's own account

It runs the function for version 1.0.4 only, and only once. Never use it as a follow-up check (ops 7082 is the
read-only one).
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-etf-universe" / "source"))
NAME = "ops_7091_etf_universe_corrected_run_1_0_4"
TARGET = "1.0.4"
FN = "justhodl-etf-universe"
MODULES = ("lambda_function.py", "eu_build.py")
LIVE = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
LEFT = "lines_not_the_us_security"


def clean(text):
    return ADDR.sub("[address]", MASK.sub(r"\1***", str(text)))


def site(path):
    try:
        req = urllib.request.Request(BASE + path, headers={"User-Agent": UA, "Accept-Encoding": "gzip", "Cache-Control": "no-cache"})
        with urllib.request.urlopen(req, timeout=40) as resp:
            raw = resp.read()
            if resp.headers.get("Content-Encoding") == "gzip":
                raw = gzip.decompress(raw)
            return resp.status, raw
    except Exception as exc:                    # noqa: BLE001
        return getattr(exc, "code", 0), b""


def main():
    import boto3
    from ops_report import report
    import first_light as FL
    import lambda_function as L
    import eu_build as B
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text, limit=1800):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1800])
            if not ok:
                fails.append(text)
            return ok

        def stop(text):
            r.fail(clean(text)[:900])
            r.kv(failed_checks=len(fails) + 1)
            raise SystemExit(1)

        def doc_of(key):
            raw = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def table(key):
            doc = doc_of(key)
            return [dict(zip(doc["columns"], row)) for row in doc["rows"]]

        r.heading("7091 - the ETF universe: the corrected run of %s, %s" % (TARGET, datetime.now(timezone.utc).isoformat(timespec="minutes")))
        if B.VERSION != TARGET:
            stop("this op belongs to version %s; the repo holds %s: nothing is run" % (TARGET, B.VERSION))
        FL.prepare(r, say, check, stop, FN, MODULES)

        r.section("What is published now")
        before = doc_of(L.HEAD_KEY)
        b_tot, b_rows = before["totals"], table(L.FUNDS_KEY)
        say("version %s, generated %s, as of %s: %d funds, $%.2ftn of assets; flows 1d %.0f, 5d %.0f, 20d %.0f ($m)" % (
            before.get("version"), before.get("generated_at"), before.get("as_of"), b_tot["funds"], b_tot["aum"] / 1e12, b_tot["w1"] / 1e6, b_tot["w5"] / 1e6, b_tot["w20"] / 1e6))
        b_lt = before["lookthrough"]
        say("most owned by funds: %s" % [(x["t"], x["out"], x["funds"]) for x in b_lt["most_owned"][:10]])
        say("what funds must sell: %s" % [(x["t"], round((x["lt5"] or 0) / 1e6)) for x in b_lt["sold"][:8]])

        ran = None
        if before.get("version") == TARGET and LEFT in (before.get("sources") or {}):
            r.section("Already corrected")
            r.ok("version %s has published (generated %s): the function is NOT run again by this op" % (TARGET, before.get("generated_at")))
        else:
            r.section("One run")
            ran, _head = FL.start_once(say, stop, FN, L.HEAD_KEY, 600)
            time.sleep(8)

        r.section("What it wrote")
        head = doc_of(L.HEAD_KEY)
        tot, src = head["totals"], head["sources"]
        rows = table(L.FUNDS_KEY)
        say("version %s, generated %s, as of %s, run %s s" % (head.get("version"), head.get("generated_at"), head.get("as_of"), head.get("run_seconds")))
        say("totals: %s" % json.dumps(tot))
        say("sources: %s" % json.dumps(src), 2400)
        check(head.get("version") == TARGET and head.get("schema") == B.SCHEMA and len(rows) == tot["funds"], "version %s published: %d funds in the headline and in the whole table" % (head.get("version"), len(rows)))
        left = src.get(LEFT) or {}
        say("lines that carry a US ticker and are not that security: %s" % left)
        check(sum(left.values()) >= 10000 and src.get("not_trading_left_out", 0) >= 1000 and src.get("mutual_fund_share_classes_left_out", 0) >= 40,
              "%d lines of funds' holdings are told apart from the US stock whose ticker they carry; %s tickers that no longer trade and %s share classes stay out" % (
                  sum(left.values()), src.get("not_trading_left_out"), src.get("mutual_fund_share_classes_left_out")))
        lt = head["lookthrough"]
        say("most owned by funds: %s" % [(x["t"], x["out"], x["funds"]) for x in lt["most_owned"][:12]])
        say("what funds must buy: %s" % [(x["t"], round((x["lt5"] or 0) / 1e6), x["funds"]) for x in lt["bought"][:10]])
        say("what funds must sell: %s" % [(x["t"], round((x["lt5"] or 0) / 1e6), x["funds"]) for x in lt["sold"][:10]])
        check(lt["most_owned"] and lt["most_owned"][0]["out"] <= 65 and len(lt["bought"]) >= 20 and len(lt["sold"]) >= 20, "the stock most owned by funds is owned %s%% (it read 96%%)" % lt["most_owned"][0]["out"])
        check(not [x for name in lt for x in lt[name] if B.share_class(x.get("t"))], "no board of the look-through carries a money fund's or a mutual fund's share class")
        air = doc_of(L.OUT + "/s/AIR.json")
        top = sorted(air.get("funds") or [], key=lambda row: -(row[3] or 0))[:6]
        say("AIR (%s): %s funds hold %s%% of its shares; largest holders %s" % (air.get("name"), air.get("n_funds"), air.get("pct_of_shares_out"), [(row[0], round(row[3] or 0)) for row in top]))
        check((air.get("pct_of_shares_out") or 0) < 60 and "IEFA" not in [row[0] for row in air.get("funds") or []], "AAR Corp's holders no longer count IEFA's Airbus")
        iefa = doc_of(L.OUT + "/f/IEFA.json")
        shown = [row for row in iefa["holdings"]["rows"] if row[1] and "AIRBUS" in str(row[1]).upper()]
        say("IEFA's line for Airbus as published: %s" % shown[:1])
        check(shown and shown[0][0] is None, "in IEFA's holdings Airbus is listed by name, its home ticker after it, and opens no US stock")
        if ran:
            for k in ("funds", "current"):
                check(tot[k] == b_tot[k], "%s: %d before, %d now" % (k, b_tot[k], tot[k]))
            for k in ("aum", "w1", "w5", "w20"):
                check(abs(tot[k] - b_tot[k]) <= max(1e6, 1e-6 * abs(b_tot[k])), "%s: %.0f $m before, %.0f $m now (funds and flows are untouched by this rule)" % (k, b_tot[k] / 1e6, tot[k] / 1e6))
        check(tot["funds"] >= 5000 and tot["current"] >= 0.9 * tot["funds"] and 1.2e13 < tot["aum"] < 2e13, "as of %s: %d funds, %d with a current reading, $%.2ftn of assets" % (head["as_of"], tot["funds"], tot["current"], tot["aum"] / 1e12))
        for k in ("aum", "w1", "w5", "w20"):
            s = sum(g[k] or 0 for g in head["by"]["asset_class"])
            check(abs(s - tot[k]) <= max(100.0, 1e-9 * abs(tot[k])) + len(head["by"]["asset_class"]), "%s by asset class sums to the whole: %.0f against %.0f" % (k, s, tot[k]))
        say("largest: %s" % [(x["t"], round((x.get("aum") or 0) / 1e9)) for x in (head["boards"].get("largest") or [])[:14]])
        say("issuers: %s" % [(g["name"], g["n"], round(g["aum"] / 1e9)) for g in head["by"]["issuer"][:8]])
        for name in ("in1", "out1", "in5", "out5"):
            say("%-5s %s" % (name, [(x["t"], round((x.get("w1" if name.endswith("1") else "w5") or 0) / 1e6)) for x in (head["boards"].get(name) or [])[:8]]))
        big = sorted(rows, key=lambda f: -(f["aum"] or 0))[:40]
        say("the largest funds: %s" % [(f["t"], round((f["aum"] or 0) / 1e9), f["src"]) for f in big], 2600)
        check(not [f for f in big if f["src"] == "fmp"] and len({f["t"] for f in big}) == 40, "none of the forty largest funds is an estimate from FMP's file, and none stands twice")

        r.section("Through the site")
        for path, need in (("/data/etf-universe.json", LEFT.encode()), ("/data/etf-universe/funds.json", b'"etf-universe-funds.v1"'), ("/data/etf-universe/f/IVV.json", b'"etf-universe-fund.v1"'), ("/data/etf-universe/s/AIR.json", b'"etf-universe-stock.v1"')):
            st, raw = site(path + "?fl=%d" % int(time.time()))
            check(st == 200 and need in raw, "%s answers %d, %.0f KB, the corrected document" % (path, st, len(raw) / 1024))

        r.section("The run's own account")
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, filterPattern="REPORT", startTime=int((time.time() - 6 * 3600) * 1000), limit=20).get("events", [])
            for e in ev[-3:]:
                say("%s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%H:%M:%S"), e["message"].strip()[:300]))
            errs = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, filterPattern='?"Traceback" ?"Task timed out" ?"Runtime exited"', startTime=int((time.time() - 3600) * 1000), limit=5).get("events", [])
            check(not errs, "no error, timeout or memory failure in its log in the last hour: %s" % [e["message"][:160] for e in errs])
        except Exception as exc:                 # noqa: BLE001
            say("log: %s" % type(exc).__name__)
        r.kv(failed_checks=len(fails), ran=ran.isoformat(timespec="seconds") if ran else "", as_of=head["as_of"], funds=tot["funds"], aum_tn=round(tot["aum"] / 1e12, 2), lines_told_apart=sum(left.values()))
        if fails:
            raise SystemExit(1)
        r.ok("the ETF universe is corrected: %s, %d funds, $%.2ftn" % (head["as_of"], tot["funds"], tot["aum"] / 1e12))


if __name__ == "__main__":
    main()
