#!/usr/bin/env python3
"""ops 7038 - READ-ONLY: which gold series to trust, and how good the bank's currency closes are.

ops 7037 found two gold series in the price bank that disagreed on the day (spot XAUUSD +2.4%, the COMEX future GCUSD
-0.5% on 2026-11-27). Before a map prices every currency in gold, this compares them with each other and with the gold
fund GLD from the Polygon bank, and compares the bank's EURUSD with the ECB's reference rate. Nothing is written.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import math
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7038_dollar_map_gold_and_closes"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
FMP_PX = "data/warm/fmp/historical-price-eod-full/"
POLY_EOD = "data/warm/polygon-full/eod/"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1900])

        def doc(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            if key.endswith(".gz") or body[:2] == b"\x1f\x8b":
                body = gzip.decompress(body)
            return json.loads(body)

        def fmp(sym, weekdays_only=True):
            d = doc(FMP_PX + sym + ".json.gz")
            rows = d if isinstance(d, list) else d.get("rows") or d.get("historical") or d.get("data") or []
            out = {}
            for x in rows:
                if isinstance(x, dict) and x.get("date") and isinstance(x.get("close"), (int, float)) and x["close"] > 0:
                    day = x["date"][:10]
                    if weekdays_only and datetime.fromisoformat(day).weekday() >= 5:
                        continue
                    out[day] = float(x["close"])
            return out

        def rets(series, days):
            out = {}
            for a, b in zip(days, days[1:]):
                if a in series and b in series:
                    out[b] = series[b] / series[a] - 1.0
            return out

        def compare(name_a, a, name_b, b, n=250):
            days = sorted(set(a) & set(b))[-n - 1:]
            ra, rb = rets(a, days), rets(b, days)
            common = sorted(set(ra) & set(rb))
            if len(common) < 30:
                say("%s against %s: only %d days in common" % (name_a, name_b, len(common)))
                return
            xa, xb = [ra[d] for d in common], [rb[d] for d in common]
            ma, mb = sum(xa) / len(xa), sum(xb) / len(xb)
            sa = math.sqrt(sum((v - ma) ** 2 for v in xa) / len(xa))
            sb = math.sqrt(sum((v - mb) ** 2 for v in xb) / len(xb))
            corr = sum((u - ma) * (v - mb) for u, v in zip(xa, xb)) / (len(xa) * sa * sb) if sa and sb else None
            gap = sorted(abs(u - v) for u, v in zip(xa, xb))
            level = sorted(abs(a[d] / b[d] / (a[common[0]] / b[common[0]]) - 1.0) for d in common)
            say("%s against %s over %d days: one-day moves correlate %.3f; a day's move is %.2f%% / %.2f%% (one sigma); they differ by %.2f%% on a median day, %.2f%% on the worst tenth, %.2f%% at most; "
                "the ratio of the two wanders %.2f%% (median) and %.2f%% at most from where it began" % (
                    name_a, name_b, len(common), corr, sa * 100, sb * 100, gap[len(gap) // 2] * 100, gap[int(len(gap) * 0.9)] * 100, gap[-1] * 100, level[len(level) // 2] * 100, level[-1] * 100))

        r.heading("7038 - gold and the bank's closes, %s" % now.isoformat(timespec="minutes"))

        r.section("1. Gold: spot, the future and the fund")
        xau, gc, mgc = fmp("XAUUSD"), fmp("GCUSD"), fmp("MGCUSD")
        xau_all = fmp("XAUUSD", weekdays_only=False)
        g = doc(POLY_EOD + "GLD.json.gz")
        say("GLD document: %s" % (list(g.keys())[:12] if isinstance(g, dict) else type(g).__name__))
        rows = g if isinstance(g, list) else g.get("rows") or g.get("bars") or g.get("results") or g.get("data") or []
        say("GLD first row: %s" % (rows[-1] if rows else None))
        gld = {}
        for x in rows:
            if isinstance(x, dict):
                day = x.get("date") or x.get("d") or (datetime.fromtimestamp(x["t"] / 1000, timezone.utc).date().isoformat() if isinstance(x.get("t"), (int, float)) else None)
                close = x.get("close") if x.get("close") is not None else x.get("c")
                if day and isinstance(close, (int, float)) and close > 0:
                    gld[str(day)[:10]] = float(close)
            elif isinstance(x, (list, tuple)) and len(x) >= 5:
                gld[str(x[0])[:10]] = float(x[4])
        say("XAUUSD %d weekday closes (%d with weekends) to %s; GCUSD %d to %s; MGCUSD %d to %s; GLD %d to %s" % (
            len(xau), len(xau_all), max(xau), len(gc), max(gc), len(mgc), max(mgc), len(gld), max(gld) if gld else None))
        days = sorted(set(xau) | set(gc))[-16:]
        say("the last sixteen days (day, spot, future, future less spot, GLD):")
        for d in days:
            say("  %s  %s  %s  %s  %s" % (d, xau.get(d), gc.get(d), None if d not in xau or d not in gc else round(gc[d] - xau[d], 1), gld.get(d)))
        compare("spot XAUUSD", xau, "future GCUSD", gc)
        if gld:
            compare("spot XAUUSD", xau, "fund GLD", gld)
            compare("future GCUSD", gc, "fund GLD", gld)
        for name, s in (("spot XAUUSD", xau), ("future GCUSD", gc)):
            ds = sorted(s)[-261:]
            big = sorted(((abs(s[b] / s[a] - 1.0), b, round((s[b] / s[a] - 1.0) * 100, 2)) for a, b in zip(ds, ds[1:])), reverse=True)[:8]
            say("%s, its eight largest one-day moves of the last year: %s" % (name, [(d, v) for _, d, v in big]))
        for back, label in ((5, "week"), (21, "month"), (63, "three months"), (252, "year")):
            dx, dg = sorted(xau), sorted(gc)
            say("over a %s: spot %+.2f%%, future %+.2f%%%s" % (label, (xau[dx[-1]] / xau[dx[-1 - back]] - 1) * 100, (gc[dg[-1]] / gc[dg[-1 - back]] - 1) * 100,
                                                            "" if not gld else ", GLD %+.2f%%" % ((gld[sorted(gld)[-1]] / gld[sorted(gld)[-1 - back]] - 1) * 100)))

        r.section("2. Currencies: the bank's close against the ECB's reference rate, and what the weekend rows are")
        eur_all, eur = fmp("EURUSD", weekdays_only=False), fmp("EURUSD")
        say("EURUSD: %d closes, %d on a weekday; the last ten rows of all: %s" % (len(eur_all), len(eur), [(d, eur_all[d]) for d in sorted(eur_all)[-10:]]))
        try:
            dsd = doc("data/ciss-dollar-shortage.json")
            say("dollar-shortage document keys: %s" % list(dsd.keys())[:20])
            ser = None
            for holder in (dsd.get("series"), dsd.get("measures"), dsd.get("metrics"), dsd):
                if isinstance(holder, dict) and "AUX_EURUSD" in holder:
                    ser = holder["AUX_EURUSD"]
                    break
                if isinstance(holder, list):
                    ser = next((x for x in holder if isinstance(x, dict) and x.get("id") == "AUX_EURUSD"), None)
                    if ser:
                        break
            if ser is None:
                say("AUX_EURUSD not found at the top of the document")
            else:
                say("AUX_EURUSD entry keys: %s" % (list(ser.keys())[:16] if isinstance(ser, dict) else type(ser).__name__))
                pts = ser.get("history") or ser.get("points") or ser.get("series") or ser.get("rows") or [] if isinstance(ser, dict) else ser
                ecb = {}
                for p in pts:
                    if isinstance(p, (list, tuple)) and len(p) >= 2 and isinstance(p[1], (int, float)):
                        ecb[str(p[0])[:10]] = float(p[1])
                    elif isinstance(p, dict):
                        v = p.get("v") if p.get("v") is not None else p.get("value")
                        if isinstance(v, (int, float)):
                            ecb[str(p.get("d") or p.get("date"))[:10]] = float(v)
                say("ECB reference rate: %d days to %s" % (len(ecb), max(ecb) if ecb else None))
                if ecb:
                    compare("the bank's EURUSD", eur, "the ECB's reference rate", ecb, n=250)
                    common = sorted(set(eur) & set(ecb))[-8:]
                    say("the last eight days in common (day, bank, ECB): %s" % [(d, eur[d], ecb[d]) for d in common])
        except Exception as exc:
            say("the ECB comparison could not be made: %s: %s" % (type(exc).__name__, str(exc)[:200]))
        for sym in ("USDJPY", "USDTRY", "USDCNY", "USDINR", "USDBRL", "USDVND", "VNDUSD", "USDIDR", "USDNGN", "USDEGP", "USDARS", "USDRUB", "USDLBP", "USDSDG", "SDGUSD", "USDMMK", "MMKUSD", "USDSLL", "SLLUSD", "USDIQD", "USDCUP", "USDBGN", "USDETB", "USDKES"):
            try:
                s = fmp(sym)
                ds = sorted(s)[-261:]
                moves = sorted(((abs(s[b] / s[a] - 1.0), b, round((s[b] / s[a] - 1.0) * 100, 2)) for a, b in zip(ds, ds[1:])), reverse=True)[:4]
                flat = sum(1 for a, b in zip(ds, ds[1:]) if s[a] == s[b])
                say("%s: last %s on %s; a year ago %s; unchanged on %d of the last 260 weekdays; largest one-day moves %s" % (sym, s[ds[-1]], ds[-1], s[ds[0]], flat, [(d, v) for _, d, v in moves]))
            except Exception as exc:
                say("%s: %s" % (sym, type(exc).__name__))
        r.ok("read only: nothing was written, invoked or changed")


if __name__ == "__main__":
    main()
