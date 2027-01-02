"""ops 7031 - read-only: the exact shapes the Global Markets engine will read (second audit, after ops 7030).
Nothing is written, nothing is invoked.  Re-runnable.  Kept short on purpose: names and counts, a few sample rows.
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import csv
import gzip
import io
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7031_global_markets_schemas"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
PROFILE = "data/warm/fmp-bank/profile-bulk/"
CHECK = ["AZN.L", "SHEL.L", "NPN.JO", "TEVA.TA", "7203.T", "005930.KS", "2330.TW", "0700.HK", "RELIANCE.NS", "PETR4.SA", "NESN.SW", "ASML.AS", "SAP.DE", "MC.PA",
         "NOVO-B.CO", "2222.SR", "BHP.AX", "RY.TO", "600519.SS", "D05.SI", "BBCA.JK", "AAPL", "KCHOL.IS", "EMAAR.AE", "QNBK.QA", "WALMEX.MX", "NBK.KW", "COMI.CA", "GGAL.BA"]
HOME = {"JPX": "JP", "LSE": "GB", "XETRA": "DE", "PAR": "FR", "KSC": "KR", "KOE": "KR", "NSE": "IN", "BSE": "IN", "SHH": "CN", "SHZ": "CN", "HKSE": "HK", "TAI": "TW", "TWO": "TW",
        "ASX": "AU", "TSX": "CA", "SAO": "BR", "SIX": "CH", "AMS": "NL", "STO": "SE", "CPH": "DK", "HEL": "FI", "OSL": "NO", "MIL": "IT", "BME": "ES", "BRU": "BE", "VIE": "AT",
        "LIS": "PT", "ATH": "GR", "DUB": "IE", "WSE": "PL", "IST": "TR", "MCX": "RU", "TLV": "IL", "SAU": "SA", "DFM": "AE", "DOH": "QA", "KUW": "KW", "EGX": "EG", "JNB": "ZA",
        "MEX": "MX", "BUE": "AR", "SGO": "CL", "BVC": "CO", "SET": "TH", "JKT": "ID", "KLS": "MY", "SES": "SG", "NZE": "NZ", "PRA": "CZ", "BUD": "HU", "ICE": "IS",
        "NASDAQ": "US", "NYSE": "US", "AMEX": "US"}
_IDS = re.compile(r"isin|cusip|sedol|figi|lei$|underlier", re.I)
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
        def say(text, width=1100):
            r.log(clean(text)[:width])

        def raw(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body

        def get(key):
            return json.loads(raw(key))

        def keys(prefix, limit=20000):
            out = []
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix=prefix):
                out += [(o["Key"], o["Size"], o["LastModified"]) for o in page.get("Contents") or []]
                if len(out) >= limit:
                    break
            return out

        def folders(prefix):
            out = []
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix=prefix, Delimiter="/"):
                out += [p["Prefix"][len(prefix):].rstrip("/") for p in page.get("CommonPrefixes") or []]
            return out

        def flat(obj, n=30):
            """One level: key = scalar, or the kind and size of what is under it."""
            out = []
            for k, v in list(obj.items())[:n]:
                if _IDS.search(str(k)):
                    continue
                if isinstance(v, dict):
                    out.append("%s={%d: %s}" % (k, len(v), ",".join(list(v)[:6])))
                elif isinstance(v, list):
                    out.append("%s=[%d %s]" % (k, len(v), (str(v[0])[:70] if v else "")))
                else:
                    out.append("%s=%s" % (k, str(v)[:44]))
            return "; ".join(out)

        def section(title, fn):
            r.section(title)
            try:
                fn()
            except Exception as e:                          # noqa: BLE001
                say("THIS PART FAILED: %s: %s" % (type(e).__name__, str(e)[:300]))

        r.heading("7031 - Global Markets: the shapes the engine will read, %s" % now.isoformat(timespec="minutes"))

        def sovereign():
            w = get("data/ciss-sovereign-world.json")
            say("world: top keys %s" % list(w))
            say("world.sets: %s %s" % (type(w.get("sets")).__name__, str(w.get("sets"))[:500]))
            say("world.countries[0..2]: %s" % str((w.get("countries") or [])[:3])[:500])
            m = w.get("measures") or {}
            say("world.measures: %d ids; by prefix %s" % (len(m), Counter(k.split("_")[0] for k in m)))
            for mid in ("RY_JAPAN", "RC_BRAZIL", "WY_GERMANY", "WC_ITALY"):
                if mid in m:
                    say("  %s: %s" % (mid, flat(m[mid], 40)))
            ser = w.get("series")
            say("world.series: %s; one: %s" % (type(ser).__name__, (str(ser.get("RY_JAPAN"))[:260] if isinstance(ser, dict) else str(ser)[:200])))
            say("world slugs (RY): %s" % " ".join(sorted(k[3:] for k in m if k.startswith("RY_"))))
            say("world slugs (RC): %s" % " ".join(sorted(k[3:] for k in m if k.startswith("RC_"))))
            say("world slugs (WY): %s" % " ".join(sorted(k[3:] for k in m if k.startswith("WY_"))))
            say("world slugs (WC): %s" % " ".join(sorted(k[3:] for k in m if k.startswith("WC_"))))
            gs = get("data/global-sovereign.json")
            say("global-sovereign countries: %s" % [(c.get("country"), c.get("yield_10y_pct"), c.get("cds_bp"), c.get("rating"), c.get("cb_rate_pct"), c.get("as_of")) for c in gs.get("countries") or []], 3200)
            h = get("data/global-sovereign-history.json")
            say("global-sovereign-history: %s" % (flat(h) if isinstance(h, dict) else str(h)[:300]))
            c = get("data/ciss-sovereign.json")
            say("ciss: top keys %s" % list(c))
            say("ciss.countries[0..1]: %s" % str((c.get("countries") or [])[:2])[:700])
            cm = c.get("measures") or {}
            say("ciss measure ids by prefix: %s" % Counter(k.split("_")[0] for k in cm))
            say("ciss SOV ids: %s | CISS ids: %s | SOVM: %s" % (sorted(k for k in cm if k.startswith("SOV_")), sorted(k for k in cm if k.startswith("CISS_")), sorted(k for k in cm if k.startswith("SOVM_"))))
            for mid in ("SOV_FR", "CISS_US", "Y10_FR"):
                if mid in cm:
                    say("  %s: %s" % (mid, flat(cm[mid], 40)))
            say("ciss.world_ciss: %s" % str(c.get("world_ciss"))[:200])
            d = get("data/cds-desk.json")
            say("cds-desk: top keys %s" % list(d))
            g = d.get("groups")
            say("cds-desk.groups: %s %s" % (type(g).__name__, (list(g) if isinstance(g, dict) else str(g)[:200])))
            sov = g.get("sovereign") if isinstance(g, dict) else None
            say("groups.sovereign: %s" % (flat(sov) if isinstance(sov, dict) else str(sov)[:600]))
            rows = sov if isinstance(sov, list) else next((v for v in (sov or {}).values() if isinstance(v, list) and v and isinstance(v[0], dict)), [])
            if rows:
                say("  %d rows; one: %s" % (len(rows), flat(rows[0], 40)))
                say("  names: %s" % [x.get("name") or x.get("label") or x.get("key") for x in rows], 1800)
        section("1. Sovereign documents", sovereign)

        def yields():
            st = get("data/warm/official-yields/_state.json")
            say("official-yields state keys %s" % list(st))
            cat = st.get("catalog")
            say("catalog: %s %s" % (type(cat).__name__, str(cat)[:1500]), 1700)
            ks = keys("data/warm/official-yields/")
            say("official-yields files: %s" % [k[len("data/warm/official-yields/"):] for k, _, _ in ks], 1500)
            for slug in ("de-10y-bbk", "fr-10y-tv", "jp-10y-mof"):
                try:
                    doc = get("data/warm/official-yields/%s.json" % slug)
                    obs = doc.get("observations") or []
                    say("  %s: %s | %d obs, first %s, last %s" % (slug, flat({k: v for k, v in doc.items() if k != "observations"}), len(obs), obs[:1], obs[-2:]))
                except Exception as e:                      # noqa: BLE001
                    say("  %s: %s" % (slug, type(e).__name__))
            for b in ("te-yields", "te-mirror", "bond-warroom", "tv-bars/universe", "treasury-par", "oecd", "bis", "imf-full"):
                f = folders("data/warm/%s/" % b)
                ks = keys("data/warm/%s/" % b, 3000)
                newest = max(ks, key=lambda x: x[2]) if ks else None
                say("%s/: %d folders %s | %d+ files, %.1f MB, newest %s %s" % (b, len(f), f[:40], len(ks), sum(s for _, s, _ in ks) / 1e6,
                                                                              newest and newest[0][len("data/warm/"):][:90], newest and newest[2].strftime("%m-%d %H:%M")), 1500)
            for b in ("te-yields", "te-mirror"):
                ks = sorted(keys("data/warm/%s/" % b, 3000), key=lambda x: x[2])
                say("%s sample names: %s" % (b, [k[len("data/warm/") + len(b) + 1:] for k, _, _ in ks[-40:]]), 1800)
                if ks:
                    try:
                        doc = get(ks[-1][0])
                        say("  newest %s: %s" % (ks[-1][0].rsplit("/", 1)[1], flat(doc, 20) if isinstance(doc, dict) else "[%d] %s" % (len(doc), str(doc[:2])[:500])))
                    except Exception as e:                  # noqa: BLE001
                        say("  newest unreadable: %s" % type(e).__name__)
            ks = keys("data/warm/tv-bars/universe/", 3000)
            say("tv-bars universe: %s" % [k[len("data/warm/tv-bars/universe/"):] for k, _, _ in ks][:80], 1500)
        section("2. Yield banks", yields)

        def profiles():
            ks = sorted(keys(PROFILE), key=lambda x: x[0])
            names = [k[len(PROFILE):] for k, _, _ in ks]
            say("profile-bulk key layout, first and last: %s ... %s" % (names[:6], names[-10:]))
            days = sorted(set(m for n in names for m in re.findall(r"\d{4}-\d{2}-\d{2}", n)))
            say("%d days banked: %s" % (len(days), " ".join(d[5:] for d in days)))
            by_day = Counter(m for n in names for m in re.findall(r"\d{4}-\d{2}-\d{2}", n))
            say("files per day: %s" % Counter(by_day.values()))

            def read_day(day, want=None, cols=("symbol", "price", "marketCap", "changePercentage", "volume", "averageVolume", "companyName", "currency", "exchange", "sector",
                                               "industry", "country", "isEtf", "isActivelyTrading", "isAdr", "isFund", "range")):
                out = {}
                for k, _, _ in ks:
                    if day not in k or "latest" in k:
                        continue
                    rd = csv.reader(io.TextIOWrapper(gzip.GzipFile(fileobj=io.BytesIO(s3.get_object(Bucket=LIVE, Key=k)["Body"].read())), encoding="utf-8-sig", errors="replace", newline=""))
                    header = next(rd)
                    ix = [header.index(c) for c in cols]
                    for row in rd:
                        if len(row) < len(header):
                            continue
                        if want is None or row[ix[0]] in want:
                            out[row[ix[0]]] = {c: row[i] for c, i in zip(cols, ix)}
                return out
            t0 = time.time()
            today = read_day(days[-1])
            say("one day read whole in %.1f s: %d symbols" % (time.time() - t0, len(today)))
            for s in CHECK:
                x = today.get(s)
                say("  %s: %s" % (s, x and {k: x[k] for k in ("price", "marketCap", "changePercentage", "volume", "currency", "exchange", "country", "sector", "isAdr", "range")}), 420)

            def num(v):
                try:
                    return float(v)
                except (TypeError, ValueError):
                    return 0.0
            live = [x for x in today.values() if x["isActivelyTrading"].lower() != "false" and x["isEtf"].lower() != "true" and x["isFund"].lower() != "true" and num(x["marketCap"]) > 0 and num(x["price"]) > 0]
            say("trading companies with a price and a market value: %d" % len(live))
            stat = {}
            for x in live:
                e = x["exchange"]
                s = stat.setdefault(e, [0, 0, Counter(), Counter()])
                s[0] += 1
                s[1] += x["country"] == HOME.get(e)
                s[2][x["currency"]] += 1
                s[3][x["country"]] += 1
            say("exchange: listed / at home / currencies / top domiciles", 200)
            for e, s in sorted(stat.items(), key=lambda kv: -kv[1][0]):
                say("  %s: %d / %d / %s / %s" % (e, s[0], s[1], dict(s[2].most_common(3)), dict(s[3].most_common(6))), 300)
            pick = days[-6:] + ([days[-11]] if len(days) > 11 else []) + [days[0]]
            track = ("7203.T", "SAP.DE", "005930.KS", "AZN.L", "PETR4.SA", "AAPL", "2222.SR", "0700.HK")
            hist = {}
            for d in sorted(set(pick)):
                got = read_day(d, want=set(track), cols=("symbol", "price", "marketCap", "changePercentage"))
                for s in track:
                    hist.setdefault(s, []).append("%s %s (%s%%)" % (d[5:], got.get(s, {}).get("price"), got.get(s, {}).get("changePercentage")))
            for s in track:
                say("  %s by day: %s" % (s, " | ".join(hist[s])), 600)
        section("3. Company profiles day by day", profiles)

        def events():
            ks = sorted(keys("data/warm/fmp/economic-calendar/"), key=lambda x: x[0])
            say("economic-calendar files: %s ... %s" % ([k.rsplit("/", 1)[1] for k, _, _ in ks[:3]], [k.rsplit("/", 1)[1] for k, _, _ in ks[-4:]]))
            month = now.strftime("%Y-%m")
            doc = get("data/warm/fmp/economic-calendar/%s.json.gz" % month)
            rows = doc if isinstance(doc, list) else (doc.get("rows") or doc.get("data") or [])
            say("this month: %s rows; wrapper %s" % (len(rows), "list" if isinstance(doc, list) else list(doc)))
            say("countries: %s" % Counter(x.get("country") for x in rows).most_common(80), 1500)
            say("impact: %s" % Counter(x.get("impact") for x in rows))

            def has(v):
                return v not in (None, "", "None")
            rel = [x for x in rows if has(x.get("actual"))]
            say("released: %d, of them with an estimate: %d" % (len(rel), sum(1 for x in rel if has(x.get("estimate")))))
            for x in [x for x in rel if x.get("impact") == "High" and x.get("country") != "US"][-8:]:
                say("  %s" % {k: x.get(k) for k in ("date", "country", "event", "previous", "estimate", "actual", "impact", "unit")}, 300)
            say("rate decisions: %s" % [(x.get("date", "")[:10], x.get("country"), x.get("event"), x.get("previous"), x.get("estimate"), x.get("actual")) for x in rows if re.search(r"rate decision|interest rate", str(x.get("event")), re.I)][:40], 2600)
            names = "Japan China India Brazil Germany France Italy Spain Korea Taiwan Turkey Argentina Mexico Russia Britain UK Canada Australia Indonesia Saudi Israel Egypt Nigeria Poland Swiss Europe Hong Vietnam Thailand Chile".split()
            for ds in ("news-general-latest", "news-forex-latest", "news-stock-latest", "fmp-articles"):
                ks = sorted(keys("data/warm/fmp/%s/" % ds), key=lambda x: x[0])
                hits, total, syms, pubs = Counter(), 0, Counter(), Counter()
                for k, _, _ in ks[-25:]:
                    try:
                        d = get(k)
                    except Exception:                       # noqa: BLE001
                        continue
                    rws = d if isinstance(d, list) else (d.get("rows") or d.get("data") or [])
                    for x in rws:
                        total += 1
                        t = str(x.get("title") or "")
                        syms[str(x.get("symbol") or x.get("tickers"))[:12]] += 1
                        pubs[str(x.get("publisher") or x.get("site"))[:18]] += 1
                        for n in names:
                            if re.search(r"\b%s" % n, t):
                                hits[n] += 1
                say("%s: %d files (%s..%s), %d rows; titles naming a country: %s" % (ds, len(ks), ks[0][0].rsplit("/", 1)[1][:10] if ks else None, ks[-1][0].rsplit("/", 1)[1][:10] if ks else None, total, hits.most_common(30)), 900)
                say("   symbols %s | publishers %s" % (syms.most_common(14), pubs.most_common(10)), 700)
            for sub in folders("data/warm/provider-bank/newsapi/top-headlines-business/"):
                ks = sorted(keys("data/warm/provider-bank/newsapi/top-headlines-business/%s/" % sub), key=lambda x: x[0])
                n = None
                try:
                    n = len((get(ks[-1][0]) or {}).get("articles") or [])
                except Exception:                           # noqa: BLE001
                    pass
                say("newsapi business/%s: %d files, newest %s holds %s" % (sub, len(ks), ks[-1][0].rsplit("/", 1)[1] if ks else None, n), 200)
            q = sorted(keys("data/warm/fmp/batch-index-quotes/"), key=lambda x: x[0])
            if q:
                d = get(q[-1][0])
                rws = d if isinstance(d, list) else (d.get("rows") or d.get("data") or [])
                say("batch-index-quotes %s: %d rows; one %s" % (q[-1][0].rsplit("/", 1)[1], len(rws), str(rws[:1])[:300]))
        section("4. Events and news", events)

        r.ok("shapes read; nothing written, nothing invoked")


if __name__ == "__main__":
    main()
