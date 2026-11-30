"""ops 7077 - dry run of justhodl-etf-universe on the runner. Read-only, re-runnable: the engine's own code reads the
warehouse and builds every document in memory; nothing is written and no function is invoked.

Checks:
  1. how many funds it read and from which source; the newest day
  2. its window sums against a sum taken here from ETF Global's rows (an independent reading of the same file)
  3. the totals by asset class add up to the whole; a fund is in one class
  4. holdings: a fund's weights add to about 100; a stock's holders are funds that list it
  5. no document carries an identifier (every CUSIP of FMP's profile file is looked for)
  6. size, time, memory
Fixtures for building the page offline are embedded at the end.
"""
from collections import Counter
from pathlib import Path
import base64
import gzip
import json
import re
import resource
import statistics
import sys
import time

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-etf-universe" / "source"))
NAME = "ops_7077_etf_universe_dry_run"
BUCKET = "justhodl-dashboard-live"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")


def clean(text):
    return ADDR.sub("[address]", MASK.sub(r"\1***", str(text)))


def main():
    from ops_report import report
    import lambda_function as L
    s3 = boto3.client("s3", "us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:900])
            if not ok:
                fails.append(text)

        def embed(name, obj):
            blob = base64.b64encode(gzip.compress(json.dumps(obj, separators=(",", ":"), allow_nan=False).encode(), 9)).decode()
            r.lines.append("<!-- FIXTURE %s %d bytes gzip+base64" % (name, len(blob)))
            r.lines.extend(blob[i:i + 16000] for i in range(0, len(blob), 16000))
            r.lines.append("FIXTURE-END -->")
            say("fixture %s embedded: %d characters" % (name, len(blob)))

        r.heading("1. The run (in memory)")
        t0 = time.time()
        out = L.run({"dry_run": True, "keep": True}, None)
        secs = time.time() - t0
        for line in out.get("notes") or []:
            say(line, 5200 if line.startswith("lines ") else 1900)
        say("result: %s" % json.dumps({k: v for k, v in out.items() if k not in ("kept", "notes")}, default=str)[:1800])
        check(bool(out.get("ok")) and (out.get("funds") or 0) >= 4000, "built in %.0f s with %.0f MB at its peak: %s funds as of %s, %s securities held by a fund" % (
            secs, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, out.get("funds"), out.get("as_of"), out.get("stocks")))
        if not out.get("ok") or not out.get("kept"):
            r.kv(failed_checks=len(fails) or 1)
            raise SystemExit(1)
        kept = out["kept"]
        head = json.loads(kept["data/etf-universe.json"][0])
        funds_doc = json.loads(kept["data/etf-universe/funds.json"][0])
        cols = funds_doc["columns"]
        funds = [dict(zip(cols, row)) for row in funds_doc["rows"]]
        by_t = {f["t"]: f for f in funds}
        say("sources: %s" % json.dumps(head["sources"])[:1500])
        say("totals: %s" % json.dumps(head["totals"]))

        # 1.2.0 (2026-11-30, Request N): the issuers' net assets at FMP (justhodl-etf-assets) as the series that remains when ETF Global stops
        r.heading("1c. The issuers' net assets at FMP: read, and not yet in anyone's way")
        notes_ = [line for line in out.get("notes") or [] if "net assets at FMP" in line]
        for line in notes_:
            say(line)
        m = re.search(r"\(justhodl-etf-assets\): (\d+) funds", " ".join(notes_))
        copied = [f for f in funds if f["src"] == "copy"]
        whole_ = sum(f.get("aum") or 0 for f in funds)
        try:
            raw_live = s3.get_object(Bucket=BUCKET, Key="data/etf-universe.json")["Body"].read()
            live = json.loads(gzip.decompress(raw_live) if raw_live[:2] == b"\x1f\x8b" else raw_live)
        except Exception as exc:                 # noqa: BLE001
            live = {}
            say("the headline on the site was not read: %s" % type(exc).__name__)
        was = (live.get("sources") or {}).get("funds") or {}
        now_ = head["sources"]["funds"]
        say("funds by where their flows come from: now %s; the headline on the site (version %s) %s" % (now_, live.get("version"), was))
        say("read from the copy today (funds no other series knows): %d, $%.1fbn; the largest %s" % (len(copied), sum(f.get("aum") or 0 for f in copied) / 1e9,
            [(f["t"], f.get("issuer"), round((f.get("aum") or 0) / 1e6), f.get("as_of")) for f in sorted(copied, key=lambda f: -(f.get("aum") or 0))[:12]]))
        was_by = {}
        try:
            raw_f = s3.get_object(Bucket=BUCKET, Key="data/etf-universe/funds.json")["Body"].read()
            fdoc = json.loads(gzip.decompress(raw_f) if raw_f[:2] == b"\x1f\x8b" else raw_f)
            was_by = {row[fdoc["columns"].index("t")]: dict(zip(fdoc["columns"], row)) for row in fdoc["rows"]}
        except Exception as exc:                 # noqa: BLE001
            say("the fund table on the site was not read: %s" % type(exc).__name__)
        say("the same funds on the site now (their source, their assets $m) against this run: %s" % [
            (f["t"], (was_by.get(f["t"]) or {}).get("src"), round(((was_by.get(f["t"]) or {}).get("aum") or 0) / 1e6), round((f.get("aum") or 0) / 1e6)) for f in sorted(copied, key=lambda f: -(f.get("aum") or 0))[:14]])
        check(head.get("version") == "1.2.0" and m and int(m.group(1)) >= 5000, "version %s read the copy ledger: %s funds" % (head.get("version"), m.group(1) if m else None))
        w = re.search(r"told by (\{.*?\}); not the listed fund's own.*?not read: (\d+) funds, \$([\d.]+)bn", " ".join(notes_))
        check(bool(w) and int(w.group(2)) <= 400 and "ETF Global, now" in w.group(1),
              "whose fund a copied figure is, is told by ETF Global while it is there (%s); %s funds, $%sbn, carry a whole fund's assets and are not read" % (w.group(1) if w else None, w.group(2) if w else None, w.group(3) if w else None))
        check(sum(f.get("aum") or 0 for f in copied) <= 0.01 * whole_ and abs((now_.get("etfg") or 0) - (was.get("etfg") or 0)) <= 150 + len(copied) and (now_.get("issuer") or 0) >= (was.get("issuer") or 0) - 5,
              "while ETF Global is current nothing moves: %s funds on ETF Global (%s on the site), %s on their issuers' files (%s); %d funds, %.2f%% of the dollars, that had only an estimate now carry the issuer's net assets" % (
                  now_.get("etfg"), was.get("etfg"), now_.get("issuer"), was.get("issuer"), len(copied), 100.0 * sum(f.get("aum") or 0 for f in copied) / max(1.0, whole_)))
        # ---- the estimated tier (FMP's shares): what remains in it, and how far FMP's word on trading can be trusted
        try:
            import fmp_bank
            prof = {str(p.get("symbol") or "").upper(): p for p in fmp_bank.snapshot("profile") or []}
            flag = lambda t: (prof.get(t) or {}).get("isActivelyTrading") not in (False, "false", "False", 0)     # noqa: E731
            live = [f for f in funds if f["src"] in ("etfg", "issuer") and f["current"]]
            off = [f for f in live if f["t"] in prof and not flag(f["t"])]
            say("funds with a current reading from ETF Global or an issuer: %d; FMP says %d of them do not trade ($%.1fbn): %s" % (
                len(live), len(off), sum(f["aum"] or 0 for f in off) / 1e9, [(f["t"], f["src"], round((f["aum"] or 0) / 1e9, 1)) for f in sorted(off, key=lambda f: -(f["aum"] or 0))[:16]]))
            twins = [p for p in fmp_bank.snapshot("profile") or [] if str(p.get("symbol") or "").upper() in ("SNDK", "SQ", "AAPL")]
            say("FMP's profile rows for three tickers: %s" % [(p.get("symbol"), p.get("companyName"), p.get("price"), p.get("marketCap"), p.get("isActivelyTrading"), p.get("exchange"), p.get("ipoDate")) for p in twins])
            est = sorted((f for f in funds if f["src"] == "fmp"), key=lambda f: -(f["aum"] or 0))
            left = head["sources"].get("not_trading_left_out")
            check(left is not None and not [f for f in est if f["t"] in prof and not flag(f["t"])],
                  "no estimated fund is one FMP says does not trade; left out %s; the estimated tier is now %d funds, $%.1fbn" % (left, len(est), sum(f["aum"] or 0 for f in est) / 1e9))
            for f in est[:40]:
                p_ = prof.get(f["t"]) or {}
                fd = json.loads(kept["data/etf-universe/f/%s.json" % f["t"]][0]) if ("data/etf-universe/f/%s.json" % f["t"]) in kept else {}
                hrows = ((fd.get("holdings") or {}).get("rows") or [])
                hsum = sum((x[4] or 0) for x in hrows if len(x) > 4)
                say("  %-6s %-40s $%7.2fbn hold %-4s top holdings worth $%.2fbn | vol %s avg %s px %s ipo %s" % (
                    f["t"], str(f.get("name"))[:40], (f["aum"] or 0) / 1e9, f.get("n_hold"), hsum / 1e9, p_.get("volume"), p_.get("averageVolume"), p_.get("price"), p_.get("ipoDate")))
            fixed = [f for f in est if "holdings are worth" in str(f.get("note"))]
            say("estimated funds whose assets are taken from their holdings: %s" % [(f["t"], round((f["aum"] or 0) / 1e9, 3)) for f in fixed])
            odd = sorted(t for t in by_t if not re.fullmatch(r"[A-Z0-9]{1,6}([.\-][A-Z0-9]{1,3})?", str(t)))
            check(not odd, "every fund's ticker is a ticker (%d are not: %s)" % (len(odd), odd[:12]))
            from collections import Counter as _C
            key = lambda f: re.sub(r"[^a-z0-9]+", " ", str(f.get("name")).lower()).strip()                           # noqa: E731
            names = _C(key(f) for f in funds if f.get("name") and f["current"])
            twice = [(n, [f["t"] for f in funds if f["current"] and key(f) == n]) for n, c in names.items() if c > 1]
            twice = sorted(twice, key=lambda x: -max((by_t[t]["aum"] or 0) for t in x[1]))
            say("current funds whose name stands twice: %d; the largest %s" % (len(twice), [(n[:36], [(t, by_t[t]["src"], round((by_t[t]["aum"] or 0) / 1e9, 1)) for t in ts]) for n, ts in twice[:12]]), 3600)
            say("the largest funds: %s" % [(f["t"], round((f["aum"] or 0) / 1e9), f["src"]) for f in sorted(funds, key=lambda f: -(f["aum"] or 0))[:45]], 3000)
        except Exception as exc:                # noqa: BLE001
            say("estimated tier look: %s %s" % (type(exc).__name__, exc))
        fundlike = [f for f in funds if len(str(f["t"])) == 5 and str(f["t"]).isalpha() and str(f["t"]).endswith("X")]
        left = head["sources"].get("mutual_fund_share_classes_left_out")
        check(not [f for f in fundlike if f["src"] != "etfg"] and left is not None,
              "no fund carries a mutual fund's ticker unless ETF Global lists it; share classes left out %s; such tickers that ETF Global lists: %s" % (
                  left, [(f["t"], f["src"], round((f["aum"] or 0) / 1e9, 2)) for f in fundlike][:12]))
        for b in ("in1", "out1", "in5", "out5", "in20", "out20", "in5_pct", "out5_pct", "runs_in", "runs_out"):
            say("%s: %s" % (b, [(x["t"], round((x.get("w1" if b.endswith("1") else ("w20" if "20" in b else "w5")) or 0) / 1e6), x.get("p5"), x.get("run"), x["src"]) for x in head["boards"][b][:8]]))
        say("asset classes: %s" % [(g["name"], g["n"], round(g["aum"] / 1e9), round(g["w1"] / 1e6), round(g["w5"] / 1e6), round(g["w20"] / 1e6)) for g in head["by"]["asset_class"]])
        say("categories: %s" % [(g["name"], g["n"], round(g["aum"] / 1e9), round(g["w5"] / 1e6)) for g in head["by"]["category"][:16]])
        say("issuers: %s" % [(g["name"], g["n"], round(g["aum"] / 1e9), round(g["w5"] / 1e6)) for g in head["by"]["issuer"][:14]])
        say("leverage: %s; management: %s" % ([(g["name"], g["n"], round(g["aum"] / 1e9), round(g["w5"] / 1e6)) for g in head["by"]["leverage"]],
                                              [(g["name"], g["n"], round(g["aum"] / 1e9), round(g["w5"] / 1e6)) for g in head["by"]["management"]]))
        say("look-through bought: %s" % [(x["t"], round((x["lt5"] or 0) / 1e6), x["funds"], x["out"]) for x in head["lookthrough"]["bought"][:10]])
        say("look-through sold: %s" % [(x["t"], round((x["lt5"] or 0) / 1e6), x["funds"], x["out"]) for x in head["lookthrough"]["sold"][:10]])
        say("most owned by funds: %s" % [(x["t"], x["out"], x["funds"]) for x in head["lookthrough"]["most_owned"][:10]])
        check(head["sources"].get("lines_not_the_us_security") is not None, "lines that carry a US ticker and are not that security are told apart: %s" % head["sources"].get("lines_not_the_us_security"))
        for x in head["lookthrough"]["most_owned"][:12]:                 # the stocks most owned by funds: which holders make it so
            k = "data/etf-universe/s/%s.json" % x["t"]
            if k in kept:
                sd = json.loads(kept[k][0])
                top = sorted(sd.get("funds") or [], key=lambda row: -(row[3] or 0))[:6]
                pct = sd.get("pct_of_shares_out") or 0
                say("  %s (%s): %s funds hold %s%% of its shares, worth $%.2fbn; shares held %s of about %s; largest holders (fund, shares, weight %%, worth $m): %s" % (
                    x["t"], str(sd.get("name"))[:30], sd.get("n_funds"), pct, (sd.get("etf_value_usd") or 0) / 1e9, sd.get("etf_shares"), round((sd.get("etf_shares") or 0) / pct * 100) if pct else None,
                    [(row[0], round(row[3] or 0), row[4], round((row[5] or 0) / 1e6, 1)) for row in top]), 1500)

        r.heading("2. Window sums against ETF Global's rows, summed here")
        eg = {}
        keys = sorted(o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/polygon-bank/etf-global-fund-flows-by-date/").get("Contents", []))[-4:]
        for k in keys:
            raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            rows = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
            rows = rows if isinstance(rows, list) else (rows.get("results") or [])
            for x in rows:
                if x.get("fund_flow") is not None:
                    d = eg.setdefault(x["composite_ticker"], {})
                    if x["effective_date"] not in d or str(x.get("processed_date") or "") >= d[x["effective_date"]][1]:
                        d[x["effective_date"]] = (float(x["fund_flow"]), str(x.get("processed_date") or ""))
        same = n = repaired = 0
        off = []
        for t, f in by_t.items():
            if f["src"] != "etfg" or t not in eg:
                continue
            if json.loads(kept["data/etf-universe/f/%s.json" % L.safe(t)][0]).get("notes"):
                repaired += 1                                           # a split taken out or a day set aside: its sums are not the feed's, by design
                continue
            days = sorted(eg[t])
            for w, k in ((1, "w1"), (5, "w5"), (20, "w20")):
                if len(days) >= w and f[k] is not None:
                    mine = sum(eg[t][d][0] for d in days[-w:])
                    n += 1
                    if abs(mine - f[k]) <= max(1.0, 1e-6 * abs(mine)):
                        same += 1
                    else:
                        off.append((t, k, f[k], round(mine)))
        check(n > 5000 and same == n, "%d window sums of funds read from ETF Global equal the sums taken here: %d of %d%s; %d funds with a split taken out or a day set aside are not compared" % (
            n, same, n, (" - e.g. %s" % off[:4]) if off else "", repaired))
        noted = []
        for k, (b, _m) in kept.items():
            if "/f/" in k and b.find(b'"notes":[[') >= 0:
                d = json.loads(b)
                noted += [(d["t"], x[0], x[1]) for x in d["notes"]]
        say("splits taken out and days set aside (%d): %s" % (len(noted), sorted(noted, key=lambda x: x[1])[-40:]))
        iss = [f for f in funds if f["src"] == "issuer"]
        say("funds read from the issuers' own figures: %d (they appear once the ETF bank has two days on file)" % len(iss))
        for t in ("SPY", "IVV", "QQQ", "VOO", "TLT", "IBIT", "SOXL", "ARKK", "JEPI"):
            f = by_t.get(t)
            if f:
                say("%s: aum $%.1fbn, 1d %s, 5d %s, 20d %s ($m), run %s, as of %s, source %s, holdings %s" % (t, (f["aum"] or 0) / 1e9, None if f["w1"] is None else round(f["w1"] / 1e6),
                    None if f["w5"] is None else round(f["w5"] / 1e6), None if f["w20"] is None else round(f["w20"] / 1e6), f["run"], f["as_of"], f["src"], f["n_hold"]))

        r.heading("3. The classes add up")
        tot = head["totals"]
        for k in ("aum", "w1", "w5", "w20"):
            s = sum(g[k] or 0 for g in head["by"]["asset_class"])
            check(abs(s - tot[k]) <= max(100.0, 1e-9 * abs(tot[k])) + len(head["by"]["asset_class"]), "%s by asset class sums to the whole: %.0f against %.0f" % (k, s, tot[k]))
        check(sum(g["n"] for g in head["by"]["asset_class"]) == tot["current"], "each current fund is in one asset class: %d of %d" % (sum(g["n"] for g in head["by"]["asset_class"]), tot["current"]))
        say("current %d of %d funds; not current by source: %s" % (tot["current"], tot["funds"], dict(Counter(f["src"] for f in funds if not f["current"]))))

        r.heading("4. Holdings")
        sums = []
        for k, (b, _m) in kept.items():
            if "/f/" in k:
                d = json.loads(b)
                h = d["holdings"]
                if h["n"] >= 20 and h["n"] <= 100 and not d["lev"]:
                    sums.append(sum(x[2] or 0 for x in h["rows"]))
        if sums:
            near = sum(1 for s in sums if 90 <= s <= 110) / len(sums)
            check(near >= 0.8, "of %d unleveraged funds with 20 to 100 holdings, the weights add to between 90 and 110 on %.1f%% (median %.1f)" % (len(sums), 100 * near, statistics.median(sums)))
        for t in ("AAPL", "NVDA", "TSLA"):
            k = "data/etf-universe/s/%s.json" % t
            if k in kept:
                d = json.loads(kept[k][0])
                bad = 0
                for row in d["funds"][:15]:
                    fd = json.loads(kept["data/etf-universe/f/%s.json" % row[0]][0])
                    if fd["holdings"]["n"] <= 100 and t not in [x[0] for x in fd["holdings"]["rows"]]:
                        bad += 1
                check(bad == 0, "%s: %d funds hold it (%.2f%% of its shares, $%.1fbn); its largest holders each list it: %s" % (t, d["n_funds"], d["pct_of_shares_out"] or 0, d["etf_value_usd"] / 1e9,
                      [(x[0], x[4]) for x in d["funds"][:6]]))
        # the funds at the head of the boards, day by day: a board led by a reading that is not money moving is a wrong board
        for bname in ("out5", "in5", "out5_pct", "in5_pct"):
            for row in (head["boards"].get(bname) or [])[:5]:
                k = "data/etf-universe/f/%s.json" % L.safe(row["t"])
                if k in kept:
                    fd = json.loads(kept[k][0])
                    say("%s %s (aum $%.0fm, 5d %.0fm = %s%%, 20d %sm): shares in millions %s; notes %s" % (bname, row["t"], (fd.get("aum") or 0) / 1e6, (fd.get("w5") or 0) / 1e6, fd.get("p5"),
                        round((fd.get("w20") or 0) / 1e6), [(x[0][5:], round((x[2] or 0) / 1e6, 2)) for x in fd["series"][-14:]], fd.get("notes")), 2400)
        trips = [(json.loads(kept[k][0])["t"], n) for k in kept if "/f/" in k for n in json.loads(kept[k][0]).get("notes") or [] if "heartbeat" in n[1]]
        say("round trips netted (%d): %s" % (len(trips), trips[:40]), 6000)
        sample = json.loads(kept["data/etf-universe/f/IVV.json"][0]) if "data/etf-universe/f/IVV.json" in kept else None
        if sample:
            say("IVV: series %d days, last %s; holdings %s as of %s from %s; first %s; changes %s" % (len(sample["series"]), sample["series"][-1:], sample["holdings"]["n"], sample["holdings"]["as_of"],
                sample["holdings"]["source"], sample["holdings"]["rows"][:2], (sample["changes"] or {}).get("n")))

        r.heading("4c. Every asset class (1.1.0): what the funds hold line by line, and where their flows went")
        cls = (head.get("lookthrough") or {}).get("classes") or []
        for c in cls:
            say("  %-36s funds hold $%.1fbn; %d funds have 1%% or more in it; flows into it: 1 day $%.2fbn, 5 days $%.2fbn, 20 days $%.2fbn" % (
                c["name"], (c["val"] or 0) / 1e9, c["funds"], (c["lt1"] or 0) / 1e9, (c["lt5"] or 0) / 1e9, (c["lt20"] or 0) / 1e9))
        val = {c["name"]: c["val"] or 0 for c in cls}
        whole = sum(val.values())
        check(val.get("US stocks", 0) > 5e12 and val.get("Treasuries", 0) > 2e11 and val.get("Corporate and other bonds", 0) > 2e11 and val.get("Foreign stocks", 0) > 3e11,
              "US stocks $%.2ftn, foreign stocks $%.2ftn, Treasuries $%.2ftn, agency and mortgage $%.2ftn, municipal $%.2ftn, corporate and other bonds $%.2ftn, cash $%.2ftn" % tuple(
                  val.get(k, 0) / 1e12 for k in ("US stocks", "Foreign stocks", "Treasuries", "Agency, mortgage and asset-backed", "Municipal bonds", "Corporate and other bonds", "Cash")))
        check(val.get("Not told", 0) <= 0.08 * max(1.0, whole), "lines no file and no word names: $%.1fbn of $%.1fbn (%.1f%%)" % (val.get("Not told", 0) / 1e9, whole / 1e9, 100.0 * val.get("Not told", 0) / max(1.0, whole)))
        look = [f for f in funds if f["current"] and not f["lev"]]
        s5, c5 = sum(f["w5"] or 0 for f in look), sum(c["lt5"] or 0 for c in cls)
        check(abs(c5 - s5) <= 0.15 * abs(s5) + 2e9, "the classes' flows add to the unleveraged funds' flows, less the funds with no holdings on file: $%.2fbn against $%.2fbn" % (c5 / 1e9, s5 / 1e9))
        srcs = Counter()
        for k, (b, _m) in kept.items():
            if "/f/" in k:
                srcs[json.loads(b)["holdings"]["source"] or "none"] += 1
        say("funds by where their holdings come from: %s" % dict(srcs.most_common()))
        for t in ("SPY", "BND", "VOO", "AGG", "TLT", "MUB", "HYG", "JEPI", "BIL", "FIXD", "SMH", "ARKK", "BOTZ", "TQQQ", "TSLY", "AOR"):
            k = "data/etf-universe/f/%s.json" % t
            if k in kept:
                fd = json.loads(kept[k][0])
                say("  %-5s holdings from %s as of %s (%d lines): %s" % (t, fd["holdings"]["source"], fd["holdings"]["as_of"], fd["holdings"]["n"], fd.get("mix")))
        for t, want in (("BND", "Treasuries"), ("SPY", "US stocks"), ("MUB", "Municipal bonds")):
            k = "data/etf-universe/f/%s.json" % t
            if k in kept:
                mix = dict(json.loads(kept[k][0]).get("mix") or [])
                check(mix.get(want, 0) >= 30, "%s is %s%% %s" % (t, mix.get(want), want))

        say("files that are a whole fund's portfolio, scaled to the ETF's own share class: %s funds" % head["sources"].get("whole_fund_files_scaled_to_the_etf"))
        for t in ("VOO", "VTI", "BND", "VUG"):
            k = "data/etf-universe/f/%s.json" % t
            if k in kept:
                fd = json.loads(kept[k][0])
                top = (fd["holdings"]["rows"] or [[None, None, None, None, None]])[0]
                if str(fd["holdings"]["source"] or "").startswith("Vanguard") and top[2] and top[4] and fd.get("aum"):
                    ratio = top[4] / (top[2] / 100.0 * fd["aum"])
                    check(0.8 <= ratio <= 1.25, "%s's file is the whole fund, scaled to the ETF's own $%.0fbn: its largest line (%s) is worth $%.1fbn, %.2f%% of the fund (%.2f of weight x assets)" % (
                        t, fd["aum"] / 1e9, top[0] or top[1], top[4] / 1e9, top[2], ratio))
                else:
                    say("%s: holdings from %s as of %s" % (t, fd["holdings"]["source"], fd["holdings"]["as_of"]))
        for a_ in ("AAPL", "NVDA", "MSFT"):
            k = "data/etf-universe/s/%s.json" % a_
            if k in kept:
                sd = json.loads(kept[k][0])
                check((sd.get("pct_of_shares_out") or 0) < 25, "%s: US-listed ETFs hold %s%% of its shares ($%.0fbn in %s funds); the largest %s" % (
                    a_, sd.get("pct_of_shares_out"), (sd.get("etf_value_usd") or 0) / 1e9, sd.get("n_funds"), [(f_[0], round((f_[5] or 0) / 1e9, 1)) for f_ in (sd.get("funds") or [])[:5]]))

        r.heading("5. No identifier in any document")
        cusips = set()
        try:
            import fmp_bank
            for p in fmp_bank.snapshot("profile") or []:
                c = str(p.get("cusip") or "").upper()
                if len(c) == 9:
                    cusips.add(c)
                i = str(p.get("isin") or "").upper()
                if len(i) == 12:
                    cusips.add(i)
        except Exception as exc:                # noqa: BLE001
            say("identifier list: %s %s" % (type(exc).__name__, exc))
        tickers = {k.rsplit("/", 1)[1][:-5] for k in kept if "/s/" in k or "/f/" in k}
        cusips -= tickers
        tok = re.compile(rb'(?<=["\s(/])(?:[0-9A-Z]{9}|[A-Z]{2}[0-9A-Z]{10})(?=["\s),.;/])')       # inside a text: a nine-digit dollar figure is not an identifier
        hits, size = {}, 0
        for k, (b, _m) in kept.items():
            raw = gzip.decompress(b) if k.endswith(".gz") else b
            size += len(raw)
            for t in set(tok.findall(raw)):
                if t.decode() in cusips:
                    hits.setdefault(t.decode(), k)
        for c, k in list(hits.items())[:4]:
            raw = kept[k][0]
            m = re.search(rb'(?<=["\s(/])' + c.encode() + rb'(?=["\s),.;/])', raw)
            shape = re.compile(r"\b(?:[0-9A-Z]{9}|[A-Z]{2}[0-9A-Z]{10})\b")      # the lines around it are printed without any identifier-shaped word
            say("   found in %s: ...%s[the identifier]%s..." % (k, shape.sub("[id]", raw[max(0, m.start() - 110):m.start()].decode("utf-8", "replace")), shape.sub("[id]", raw[m.end():m.end() + 50].decode("utf-8", "replace"))))
        check(len(cusips) > 30000 and not hits, "%d documents (%.0f MB) searched for %d CUSIPs and ISINs of FMP's file: %d found" % (len(kept), size / 1e6, len(cusips), len(hits)))

        r.heading("6. Size")
        for part in ("/f/", "/s/"):
            v = [len(b) for k, (b, _m) in kept.items() if part in k]
            say("%s documents: %d, median %.1f KB, largest %.1f KB, all %.1f MB" % (part, len(v), statistics.median(v) / 1024, max(v) / 1024, sum(v) / 1e6))
        for k in ("data/etf-universe.json", "data/etf-universe/funds.json", "data/etf-universe/stocks.json"):
            say("%s: %.0f KB" % (k, len(kept[k][0]) / 1024))
        check(len(kept["data/etf-universe.json"][0]) < 2.5e6 and secs < 700, "headline %.0f KB; %.0f s on the runner" % (len(kept["data/etf-universe.json"][0]) / 1024, secs))

        trimmed = json.loads(json.dumps(head))
        for b in trimmed["boards"]:
            trimmed["boards"][b] = trimmed["boards"][b][:14]
        for b in trimmed["lookthrough"]:
            trimmed["lookthrough"][b] = trimmed["lookthrough"][b][:14]
        for b in ("focus", "issuer", "category"):
            trimmed["by"][b] = trimmed["by"][b][:24]
        embed("etf-universe-head", trimmed)
        embed("etf-universe-funds-300", {**{k: v for k, v in funds_doc.items() if k != "rows"}, "rows": funds_doc["rows"][:300]})
        st = json.loads(kept["data/etf-universe/stocks.json"][0])
        embed("etf-universe-stocks-300", {**{k: v for k, v in st.items() if k != "rows"}, "rows": st["rows"][:300]})
        for t in ("IVV", "ARKK"):
            if "data/etf-universe/f/%s.json" % t in kept:
                embed("etf-universe-f-%s" % t, json.loads(kept["data/etf-universe/f/%s.json" % t][0]))
        if "data/etf-universe/s/AAPL.json" in kept:
            embed("etf-universe-s-AAPL", json.loads(kept["data/etf-universe/s/AAPL.json"][0]))
        r.kv(failed_checks=len(fails), funds=out.get("funds"), as_of=out.get("as_of"), seconds=round(secs))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
