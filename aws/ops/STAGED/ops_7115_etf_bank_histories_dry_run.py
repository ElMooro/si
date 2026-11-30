#!/usr/bin/env python3
"""ops 7115 - dry run of justhodl-etf-bank 1.1.0's histories on the runner. Read-only, re-runnable: the engine's own code
asks State Street and Invesco and builds their ledgers in memory; nothing is written and no function is invoked.

Khalid, 2026-11-30: "Lets do this first i want all etf coverage and composition and inflows and outflows covered".
State Street ($2.1tn) and Invesco ($1.0tn) publish every day of a fund's shares; the bank kept only the days since it
was born, so both families still took their flows from ETF Global (through Massive). 1.1.0 reads the histories.

Checks:
  1. both sources answered, and how many funds' histories were read
  2. how many funds now reach back 21 sessions (the universe's rule for reading a fund from its issuer), and their dollars
  3. the issuers' shares and flows against ETF Global's for the same days, fund by fund
  4. Invesco's quotient (net assets / NAV) against the count its own document gives
  5. side by side: SPY, QQQ, GLD, RSP
  6. (a measure, not a check) FMP's description of the largest funds no issuer source covers: is its net assets a day's figure?
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import gzip
import json
import os
import re
import resource
import statistics
import sys
import time
import urllib.error
import urllib.request

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-etf-bank" / "source"))
NAME = "ops_7115_etf_bank_histories_dry_run"
BUCKET = "justhodl-dashboard-live"
REGION = os.environ.get("AWS_REGION", "us-east-1")
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"), (re.compile(r"\b[0-9a-fA-F]{24,}\b"), "[hex]")]
GAP_DAYS = 5


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def bn(x):
    return "$%.2ftn" % (x / 1e12) if abs(x) >= 1e12 else "$%.1fbn" % (x / 1e9)


def days_between(a, b):
    from datetime import date
    return (date.fromisoformat(b) - date.fromisoformat(a)).days


def flows_of(rows):
    """{day: [flow, shares, nav]} from ledger rows newest first: the universe's own rule (eu_build.series_issuer)."""
    out = {}
    for i in range(len(rows) - 1):
        d, nav, sh = rows[i][0], rows[i][1], rows[i][2]
        d0, sh0 = rows[i + 1][0], rows[i + 1][2]
        if not (nav and sh and sh0) or days_between(d0, d) > GAP_DAYS or days_between(d0, d) <= 0:
            continue
        out[d] = [(sh - sh0) * nav, sh, nav]
    return out


def main():
    from ops_report import report
    import lambda_function as L
    s3 = boto3.client("s3", REGION)
    fails = []
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1900])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:900])
            if not ok:
                fails.append(text)

        def get(key, default=None):
            try:
                raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            except Exception:                    # noqa: BLE001
                return default
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("7115 - the ETF bank 1.1.0: State Street's and Invesco's histories, a dry run (nothing written)")
        before = {name: (get("data/warm/etf-bank/ledger/%s.json.gz" % name) or {}).get("funds") or {} for name in ("ssga", "invesco")}
        for name, led in before.items():
            say("on file now, %-8s %d funds; reaching back 21 sessions: %d" % (name, len(led), sum(1 for f in led.values() if len(flows_of(f["rows"])) >= 21)))

        r.section("1. The run (in memory)")
        t0 = time.time()
        out = L.run({"dry_run": True, "keep": True, "only": ["ssga", "invesco", "histories"], "invesco_holdings": 0}, None)
        secs = time.time() - t0
        led = out.get("ledgers") or {}
        for name, rep in (out.get("sources") or {}).items():
            say("%-8s %s" % (name, json.dumps(rep)))
            read = (rep.get("errors") or {}).get("histories read", 0)
            check(rep["status"] == "ok" and read >= 0.9 * max(1, rep["funds_read_now"]), "%s: %d funds read today, %d histories read, %d requests, %.0f MB, %.0f s%s" % (
                name, rep["funds_read_now"], read, rep["requests"], rep["bytes_read"] / 1e6, rep["seconds"], "" if rep["status"] == "ok" else " - " + rep["status"]))
        say("samples: %s" % json.dumps(out.get("samples"))[:1500])
        say("whole run %.0f s, peak memory %.0f MB, version %s" % (secs, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, out.get("version")))
        check(out.get("version") == "1.1.0" and secs < 600, "version 1.1.0, inside the function's fifteen minutes with room (%.0f s for these two sources)" % secs)

        r.section("2. Funds that now reach back 21 sessions")
        reach = {}
        for name, ledger in led.items():
            lens = {t: len(flows_of(f["rows"])) for t, f in ledger.items() if f.get("rows")}
            long_ = [t for t, n in lens.items() if n >= 21]
            aum = sum(ledger[t]["rows"][0][3] for t in long_)
            all_aum = sum(f["rows"][0][3] for f in ledger.values() if f.get("rows"))
            reach[name] = (len(long_), len(lens), aum, all_aum)
            short = sorted(((ledger[t]["rows"][0][3], t, n) for t, n in lens.items() if n < 21), reverse=True)
            say("%-8s %d of %d funds reach back 21 sessions: %s of %s; days kept, median %d, most %d; exact days in a fund, median %d" % (
                name, len(long_), len(lens), bn(aum), bn(all_aum), statistics.median(lens.values()) if lens else 0, max(lens.values()) if lens else 0,
                statistics.median(len(f.get("exact") or []) for f in ledger.values()) if ledger else 0))
            say("         not yet 21 sessions (a fund younger than that, or a history not read): %s" % [(t, n, bn(a)) for a, t, n in short[:14]])
            check(len(long_) >= 0.85 * len(lens) and aum >= 0.97 * all_aum, "%s: %d of %d funds, %.1f%% of its dollars, are read from the issuer from the next run on" % (name, len(long_), len(lens), 100.0 * aum / max(1.0, all_aum)))

        r.section("3. Against ETF Global for the same days")
        keys = sorted(o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/polygon-bank/etf-global-fund-flows-by-date/").get("Contents", []) if o["Key"].endswith(".json.gz"))[-3:]
        eg = {}
        for k in keys:
            rows = get(k) or []
            rows = rows if isinstance(rows, list) else (rows.get("results") or rows.get("rows") or [])
            for x in rows:
                t, d = str(x.get("composite_ticker") or "").upper(), str(x.get("effective_date") or "")[:10]
                if len(d) == 10 and x.get("shares_outstanding") is not None and x.get("fund_flow") is not None:
                    eg.setdefault(t, {})[d] = (float(x["shares_outstanding"]), float(x.get("nav") or 0), float(x["fund_flow"]))
        eg_days = sorted({d for v in eg.values() for d in v})
        say("ETF Global's files: %s; %d funds, %d days (%s to %s)" % ([k.rsplit("/", 1)[-1] for k in keys], len(eg), len(eg_days), eg_days[:1], eg_days[-1:]))
        say("An issuer and ETF Global do not date a creation alike: a fund's books count a day's creations in the next day's shares, ETF Global counts them that day. "
            "So each fund is first laid against ETF Global a session before, the same session and a session after, and compared at the one that fits.")
        for name, ledger in led.items():
            n = same = near = 0
            pairs, lags = [], Counter()
            for t, f in ledger.items():
                e = eg.get(t) or {}
                if not e:
                    continue
                days = sorted(e)
                at = {d: i for i, d in enumerate(days)}
                mine = flows_of(f["rows"])
                by_day = {row[0]: row for row in f["rows"]}
                # the session ETF Global dates the issuer's count on: the same one, the one before or the one after - whichever makes the most days equal
                score = Counter()
                for d in days:
                    if d in by_day:
                        for lag in (-1, 0, 1):
                            j = at[d] + lag
                            if 0 <= j < len(days) and e[days[j]][0] and abs(by_day[d][2] / e[days[j]][0] - 1) <= 1e-4:
                                score[lag] += 1
                lag = max((-1, 0, 1), key=lambda k: (score[k], k == 0)) if score else 0
                lags[lag] += 1
                for d in days:
                    j = at[d] + lag
                    if d in by_day and 0 <= j < len(days) and e[days[j]][0]:
                        n += 1
                        rel = by_day[d][2] / e[days[j]][0] - 1
                        same += abs(rel) <= 1e-4
                        near += abs(rel) <= 5e-3
                common = [d for d in days if d in mine and 1 <= at[d] + lag < len(days)]
                if len(common) >= 10:
                    fi, fe = sum(mine[d][0] for d in common), sum(e[days[at[d] + lag]][2] for d in common)
                    pairs.append((t, fi, fe, f["rows"][0][3], len(common)))
            if pairs:
                close_ = sum(1 for _t, fi, fe, a, _n in pairs if abs(fi - fe) <= 0.005 * a)
                big = [(t, fi, fe, a) for t, fi, fe, a, _n in pairs if max(abs(fi), abs(fe)) >= 0.01 * a]
                sign = sum(1 for _t, fi, fe, _a in big if (fi > 0) == (fe > 0))
                tot_i, tot_e = sum(p[1] for p in pairs), sum(p[2] for p in pairs)
                far = sorted(pairs, key=lambda p: -abs(p[1] - p[2]))[:6]
                say("%-8s the session ETF Global puts the issuer's count on: the one before %d funds, the same %d funds, the one after %d funds" % (name, lags[-1], lags[0], lags[1]))
                say("         fund-days of shares compared %d: equal within 0.01%% on %.1f%%, within 0.5%% on %.1f%%" % (n, 100.0 * same / max(1, n), 100.0 * near / max(1, n)))
                say("         flows over the days both have (%d funds, median %d days): the two sums within 0.5%% of the fund's assets on %d funds (%.1f%%); of %d funds that moved 1%% of assets, the direction agrees on %d" % (
                    len(pairs), statistics.median(p[4] for p in pairs), close_, 100.0 * close_ / len(pairs), len(big), sign))
                say("         the family's net flow over those days: issuer %s, ETF Global %s" % (bn(tot_i), bn(tot_e)))
                say("         furthest apart: %s" % [(t, bn(fi), bn(fe), "of " + bn(a)) for t, fi, fe, a, _n in far])
                check(near / max(1, n) >= 0.97 and close_ / len(pairs) >= 0.9 and (not big or sign / len(big) >= 0.95),
                      "%s: shares agree within 0.5%% on %.1f%% of %d fund-days; the flow sums agree on %.1f%% of %d funds; direction agrees on %d of %d funds that moved" % (
                          name, 100.0 * near / max(1, n), n, 100.0 * close_ / len(pairs), len(pairs), sign, len(big)))
            else:
                check(False, "%s: no fund in common with ETF Global's files" % name)

        r.section("4. Invesco: the quotient against the count its own document gives")
        hits = []
        for t in ("QQQ", "RSP", "QQQM", "BKLN", "SPLV", "PGX", "PHO", "PBUS"):
            st, raw = L.http(L.INVESCO_PRICES % t, headers=L.INVESCO_HEADERS, timeout=30)
            try:
                known = L.E.invesco_prices(raw.decode("utf-8", "replace"), t)
                st2, raw2 = L.http(L.INVESCO_HISTORY % (t, "2026-11-01"), headers=L.INVESCO_HEADERS, timeout=30)
                hist = {x[0]: x for x in L.E.invesco_history(raw2.decode("utf-8", "replace"), known)}
                q = hist[known[0]][2]
                hits.append(abs(q / known[2] - 1) <= 1e-6)
                say("  %-5s %s: the document %s shares, the quotient %s; days in the list since 1 Nov: %d (%s)" % (t, known[0], "{:,.0f}".format(known[2]), "{:,.0f}".format(q), len(hist), sorted(hist)[:1]))
            except Exception as exc:             # noqa: BLE001
                say("  %-5s not compared: status %s, %s" % (t, st, type(exc).__name__))
        check(len(hits) >= 5 and all(hits), "Invesco's net assets over its NAV is the share count within one part in a million on %d of %d funds compared" % (sum(hits), len(hits)))

        r.section("5. Side by side")
        for t in ("SPY", "GLD", "QQQ", "RSP"):
            for name, ledger in led.items():
                f = ledger.get(t)
                if not f:
                    continue
                mine, e = flows_of(f["rows"]), eg.get(t) or {}
                last = sorted(mine)[-6:]
                say("%s (%s): %d days kept, %d exact, oldest %s" % (t, name, len(f["rows"]), len(f.get("exact") or []), f["rows"][-1][0]))
                for d in last:
                    say("    %s shares %s flow %s | ETF Global %s" % (d, "{:,.0f}".format(mine[d][1]), bn(mine[d][0]), ("shares %s flow %s" % ("{:,.0f}".format(e[d][0]), bn(e[d][2]))) if d in e else "-"))

        r.section("5b. The universe's own steps on these ledgers (a rehearsal of its next run)")
        sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-etf-universe" / "source"))
        import eu_build as B
        market_day = max(row[0] for ledger in led.values() for f in ledger.values() for row in f["rows"][:1])
        for name, ledger in led.items():
            picked, noted = Counter(), Counter()
            win_i, win_e = Counter(), Counter()
            shown = []
            for t, f in ledger.items():
                i_s, i_n = B.round_trips(*B.repair(B.series_issuer(f["rows"])))
                e_s, e_n = B.round_trips(*B.repair({d: [v[2], v[0], v[1]] for d, v in (eg.get(t) or {}).items()}))
                ser, src = B.choose(e_s, i_s, market_day)
                picked[src] += 1
                for _d, text in i_n:
                    noted[re.sub(r"[\d.,]+", "#", text)[:44]] += 1
                rd_i = B.read({d: v + ["issuer"] for d, v in i_s.items()}, market_day) if i_s else None
                rd_e = B.read({d: v + ["etfg"] for d, v in e_s.items()}, market_day) if e_s else None
                if rd_i and rd_e:
                    for k in ("w1", "w5", "w20"):
                        win_i[k] += rd_i.get(k) or 0
                        win_e[k] += rd_e.get(k) or 0
                if i_n and len(shown) < 5:
                    shown.append((t, i_n[-2:]))
            say("%-8s read from: %s (market day %s)" % (name, dict(picked), market_day))
            say("         the family's flows, the issuer's series against ETF Global's: 1 day %s / %s, 5 days %s / %s, 20 days %s / %s" % (
                bn(win_i["w1"]), bn(win_e["w1"]), bn(win_i["w5"]), bn(win_e["w5"]), bn(win_i["w20"]), bn(win_e["w20"])))
            say("         what the universe's repairs noted in 420 days of these ledgers: %s; e.g. %s" % (dict(noted.most_common(6)), shown[:4]))
            check(picked["issuer"] >= 0.85 * sum(picked.values()) and abs(win_i["w20"] - win_e["w20"]) <= max(3e9, 0.25 * abs(win_e["w20"])),
                  "%s: the universe would read %d of %d funds from the issuer; twenty days of flows %s from the issuer's series, %s from ETF Global's" % (
                      name, picked["issuer"], sum(picked.values()), bn(win_i["w20"]), bn(win_e["w20"])))

        r.section("6. FMP's description of the largest funds no issuer source covers (a measure)")
        try:
            key = boto3.client("ssm", region_name=REGION).get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
        except Exception as exc:                 # noqa: BLE001
            key = None
            say("the key was not read: %s" % type(exc).__name__)
        tbl = get("data/etf-universe/funds.json") or {}
        cols = tbl.get("columns") or []
        funds = [dict(zip(cols, row)) for row in tbl.get("rows") or []]
        covered = {"SSgA", "Invesco"}
        rest = sorted((f for f in funds if f.get("src") == "etfg" and f.get("issuer") not in covered and f.get("t") in eg), key=lambda f: -(f.get("aum") or 0))
        say("funds on ETF Global once State Street and Invesco are the issuer's: %d, %s" % (len(rest), bn(sum(f.get("aum") or 0 for f in rest))))
        pick, per = [], Counter()
        for f in rest:
            if per[f.get("issuer")] < 6 and len(pick) < 120:
                per[f.get("issuer")] += 1
                pick.append(f)

        def info(f):
            t = f["t"]
            try:
                with urllib.request.urlopen(urllib.request.Request("https://financialmodelingprep.com/stable/etf/info?symbol=%s&apikey=%s" % (t, key), headers={"User-Agent": "justhodl-ops/1.0"}), timeout=30) as resp:
                    doc = json.loads(resp.read())
                d = doc[0] if isinstance(doc, list) and doc else {}
                return t, d.get("assetsUnderManagement"), d.get("nav"), str(d.get("updatedAt"))[:13]
            except urllib.error.HTTPError as exc:
                return t, None, None, "HTTP %d" % exc.code
            except Exception as exc:             # noqa: BLE001
                return t, None, None, type(exc).__name__
        by_iss = {}
        if key:
            with ThreadPoolExecutor(6) as ex:
                got = {t: (a, nav, upd) for t, a, nav, upd in ex.map(info, pick)}
            say("when FMP last refreshed each of the %d (UTC day and hour): %s" % (len(got), dict(sorted(Counter(v[2] for v in got.values()).items()))))
            for f in pick:
                a, nav, upd = got.get(f["t"], (None, None, None))
                e = eg[f["t"]]
                newest = max(e)
                e_sh, e_nav = e[newest][0], e[newest][1]
                row = by_iss.setdefault(f.get("issuer") or "not named", {"n": 0, "none": 0, "round": 0, "assets_1pct": 0, "assets_01pct": 0, "shares_05pct": 0, "ex": []})
                row["n"] += 1
                if not a or not nav or not e_sh or not e_nav:
                    row["none"] += 1
                    continue
                rounded = a >= 1e9 and a % 1e8 == 0
                row["round"] += rounded
                rel_a = a / (e_sh * e_nav) - 1
                rel_s = (a / nav) / e_sh - 1
                row["assets_1pct"] += abs(rel_a) <= 0.01
                row["assets_01pct"] += abs(rel_a) <= 0.001
                row["shares_05pct"] += abs(rel_s) <= 0.005
                if len(row["ex"]) < 2:
                    row["ex"].append("%s FMP %s nav %s | ETF Global %s %s nav %s" % (f["t"], "{:,.0f}".format(a), nav, newest, "{:,.0f}".format(e_sh * e_nav), e_nav))
            say("ETF Global's newest day against FMP's net assets (FMP does not date the figure; a day or two of flows and of price lie between them):")
            for name, row in sorted(by_iss.items(), key=lambda kv: -kv[1]["n"])[:40]:
                say("  %-28s %d funds: no figure %d, a rounded figure %d, net assets within 1%% on %d (within 0.1%% on %d), shares within 0.5%% on %d   %s" % (
                    str(name)[:28], row["n"], row["none"], row["round"], row["assets_1pct"], row["assets_01pct"], row["shares_05pct"], " ; ".join(row["ex"][:1])))
        r.kv(read_only=True, failed=len(fails), ssga_long=reach.get("ssga", (0,))[0], invesco_long=reach.get("invesco", (0,))[0])
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
