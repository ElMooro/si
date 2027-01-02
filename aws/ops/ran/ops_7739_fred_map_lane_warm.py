"""ops 7739 - fill blank watchlist ids from free FRED series (symdir free lanes 1.1, "fred" lane).

Khalid 2026-12-15: "Wire Freds free index series into my watchlist and scan fred for all my watchlist missing
symbols."  Only exact matches go on the map, each checked on FRED (the series exists; its title and last date
are kept):
  A. NASDAQ:<code> / OMXNORDIC:<code>  -> NASDAQ<code> in FRED release 328 (Nasdaq Daily Index Data)
  B. FRED:<id>                         -> the same FRED id
  C. ECONOMICS:<CC><measure> by OECD code on FRED: IRYY CPALTT01<CC>M659N, CIR CPGRLE01<CC>M659N,
     INTR IRSTCB01<CC>M156N, GDPYY NAEXKP01<CC>Q659S, UR LRHUTTTT<CC>M156S, IPYY PRINTO01<CC>M659S
     (kept only when updated in the last 400 days); ECONOMICS:USJC -> ICSA
  D. FX / FX_IDC six-letter pairs of currencies the Fed's H.10 publishes daily (B per A = B per USD / A per USD)
  E. TVC:US03MY -> DGS3MO; CBOE:<code> -> <code>CLS where FRED has it (VIX3M -> VXVCLS)
Then: write data/warm/free-lanes/fred-map.json, wait 11 minutes so warm containers reread it, bank each id
(mode fmp-warm, one id per invoke, paced near 60 a minute to stay inside FRED's 120-a-minute key limit),
retry the empties once, and read a sample back through the public data proxy as the chart does.
Writes only the map and the lane's banks.  Keys never printed.
"""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
import collections
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
BUCKET = "justhodl-dashboard-live"
MAP_KEY = "data/warm/free-lanes/fred-map.json"
OECD = {"IRYY": ("CPALTT01%sM659N", "inflation rate, % a year"),
        "CIR": ("CPGRLE01%sM659N", "core inflation rate, % a year"),
        "INTR": ("IRSTCB01%sM156N", "central bank rate, %"),
        "GDPYY": ("NAEXKP01%sQ659S", "real GDP growth, % a year"),
        "UR": ("LRHUTTTT%sM156S", "unemployment rate, %"),
        "IPYY": ("PRINTO01%sM659S", "industrial production, % a year")}
# units of the currency per one US dollar (exp -1 where H.10 quotes dollars per unit)
H10 = {"JPY": ("DEXJPUS", 1), "CNY": ("DEXCHUS", 1), "CAD": ("DEXCAUS", 1), "CHF": ("DEXSZUS", 1),
       "DKK": ("DEXDNUS", 1), "HKD": ("DEXHKUS", 1), "INR": ("DEXINUS", 1), "KRW": ("DEXKOUS", 1),
       "MYR": ("DEXMAUS", 1), "MXN": ("DEXMXUS", 1), "NOK": ("DEXNOUS", 1), "SEK": ("DEXSDUS", 1),
       "SGD": ("DEXSIUS", 1), "LKR": ("DEXSLUS", 1), "TWD": ("DEXTAUS", 1), "THB": ("DEXTHUS", 1),
       "ZAR": ("DEXSFUS", 1), "BRL": ("DEXBZUS", 1), "EUR": ("DEXUSEU", -1), "GBP": ("DEXUSUK", -1),
       "AUD": ("DEXUSAL", -1), "NZD": ("DEXUSNZ", -1)}


def get_json(url):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl ops check)"})
    with urllib.request.urlopen(req, timeout=60) as h:
        return json.loads(h.read().decode("utf-8", "replace"))


def chart_accepts(sid):
    try:
        d = get_json(PROXY + "/series?id=" + urllib.parse.quote(sid, safe=""))
    except Exception as e:  # noqa: BLE001
        return False, "fetch %s" % type(e).__name__
    rows = d.get("ohlc") or []
    if d.get("id") != sid:
        return False, "id %s" % d.get("id")
    if d.get("via") or d.get("routing_evidence"):
        return False, "via"
    if len(rows) < 8:
        return False, "rows %d" % len(rows)
    return True, "%d rows to %s, last %s" % (len(rows), rows[-1][0], rows[-1][4])


def main():
    from ops_report import report
    from managed_secret import managed_secret
    import boto3
    from botocore.config import Config
    with report("ops_7739_fred_map_lane_warm") as r:
        try:
            lam = boto3.client("lambda", region_name="us-east-1",
                               config=Config(read_timeout=300, connect_timeout=20, retries={"max_attempts": 0}))
            deployed = False
            for _ in range(40):
                cfg = lam.get_function_configuration(FunctionName="justhodl-symdir")
                if "FRED map" in (cfg.get("Description") or ""):
                    deployed = True
                    break
                time.sleep(30)
            env = cfg.get("Environment", {}).get("Variables", {})
            r.kv(symdir_fred_map_deployed=deployed, symdir_has_fred_key=bool(env.get("FRED_API_KEY") or env.get("FRED_KEY")))
            if not deployed:
                r.fail("justhodl-symdir does not run the FRED map lane yet; nothing written")
                sys.exit(1)

            key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))

            def fred(path, **params):
                params.update(api_key=key, file_type="json")
                for attempt in range(4):
                    try:
                        time.sleep(0.6)
                        return get_json("https://api.stlouisfed.org/fred/%s?%s" % (path, urllib.parse.urlencode(params)))
                    except urllib.error.HTTPError as e:
                        if e.code == 400 or e.code == 404:
                            return None
                        time.sleep(5 * (attempt + 1))
                    except Exception:  # noqa: BLE001
                        time.sleep(5 * (attempt + 1))
                return None

            meta_cache = {}

            def meta(sid):
                if sid not in meta_cache:
                    d = fred("series", series_id=sid)
                    s = (d or {}).get("seriess") or []
                    meta_cache[sid] = s[0] if s else None
                return meta_cache[sid]

            ids = json.loads((ROOT / "aws/ops/STAGED/ops_7731_blank_ids.json").read_text())
            ids = [str(i).upper() for i in (ids if isinstance(ids, list) else ids.get("ids", []))]
            m, why_not = {}, collections.Counter()
            recent = (date.today() - timedelta(days=400)).isoformat()

            # A. Nasdaq Daily Index Data
            rel, off = {}, 0
            while True:
                d = fred("release/series", release_id=328, limit=1000, offset=off) or {}
                for s in d.get("seriess", []):
                    rel[s["id"]] = s
                off += 1000
                if off >= int(d.get("count", 0)) or not d.get("seriess"):
                    break
            r.kv(release_328=len(rel))
            for i in ids:
                ns, code = i.split(":", 1)
                if ns in ("NASDAQ", "OMXNORDIC") and re.fullmatch(r"[A-Z0-9]+", code) and ("NASDAQ" + code) in rel:
                    s = rel["NASDAQ" + code]
                    m[i] = {"terms": [[s["id"], 1, "lin"]], "name": s["title"], "rule": "A",
                            "why": "Nasdaq's own index %s, published free on FRED (release 328) to %s" % (code, s["observation_end"])}

            # B. FRED ids
            for i in ids:
                ns, code = i.split(":", 1)
                if ns == "FRED" and re.fullmatch(r"[A-Z0-9_]+", code):
                    s = meta(code)
                    if s:
                        m[i] = {"terms": [[code, 1, "lin"]], "name": s["title"], "rule": "B", "why": "the same FRED series"}
                    else:
                        why_not["FRED id no longer on FRED"] += 1

            # C. economics by OECD code
            for i in ids:
                ns, code = i.split(":", 1)
                if ns != "ECONOMICS" or not re.fullmatch(r"[A-Z]{2}[A-Z0-9]+", code):
                    continue
                if code == "USJC":
                    s = meta("ICSA")
                    if s:
                        m[i] = {"terms": [["ICSA", 1, "lin"]], "name": s["title"], "rule": "C", "why": "US initial jobless claims (FRED ICSA)"}
                    continue
                cc, meas = code[:2], code[2:]
                if meas not in OECD or cc in ("EU", "EA", "WD"):
                    continue
                sid = OECD[meas][0] % cc
                s = meta(sid)
                if not s:
                    why_not["OECD series not on FRED"] += 1
                elif (s.get("observation_end") or "") < recent:
                    why_not["OECD series stopped before %s" % recent] += 1
                else:
                    m[i] = {"terms": [[sid, 1, "lin"]], "name": "%s (OECD via FRED)" % s["title"], "rule": "C",
                            "why": "OECD %s for %s, free on FRED" % (OECD[meas][1], cc)}

            # D. currency pairs from H.10
            h10_ok = {c for c, (sid, _) in H10.items() if (meta(sid) or {}).get("observation_end", "") >= recent}
            h10_ok.add("USD")
            for i in ids:
                ns, code = i.split(":", 1)
                if ns in ("FX", "FX_IDC") and re.fullmatch(r"[A-Z]{6}", code):
                    a, b = code[:3], code[3:]
                    if a in h10_ok and b in h10_ok and a != b:
                        terms = []
                        if b != "USD":
                            terms.append([H10[b][0], H10[b][1], "lin"])
                        if a != "USD":
                            terms.append([H10[a][0], -H10[a][1], "lin"])
                        m[i] = {"terms": terms, "name": "%s per %s (Fed H.10 noon rates via FRED)" % (b, a), "rule": "D",
                                "why": "the Fed's daily H.10 dollar rates for both currencies, crossed"}
                    else:
                        why_not["pair has a currency H.10 does not publish"] += 1

            # E. US bill yield and Cboe closes
            if "TVC:US03MY" in ids and meta("DGS3MO"):
                m["TVC:US03MY"] = {"terms": [["DGS3MO", 1, "lin"]], "name": meta("DGS3MO")["title"], "rule": "E",
                                   "why": "US 3-month Treasury yield (FRED DGS3MO)"}
            for i in ids:
                ns, code = i.split(":", 1)
                if ns == "CBOE" and re.fullmatch(r"[A-Z0-9]+", code):
                    sid = "VXVCLS" if code == "VIX3M" else code + "CLS"
                    s = meta(sid)
                    if s and (s.get("observation_end") or "") >= recent:
                        m[i] = {"terms": [[sid, 1, "lin"]], "name": s["title"], "rule": "E", "why": "Cboe's daily close, free on FRED"}

            by_rule = collections.Counter(v["rule"] for v in m.values())
            by_ns = collections.Counter(k.split(":", 1)[0] for k in m)
            r.kv(mapped=len(m), **{"rule_" + k: v for k, v in sorted(by_rule.items())})
            r.section("Mapped by namespace")
            r.log("\n".join("%s %d" % kv for kv in by_ns.most_common()))
            r.section("Checked and left blank")
            r.log("\n".join("%s: %d" % kv for kv in why_not.most_common()))
            r.section("Sample of the map")
            r.log("\n".join("%s -> %s | %s" % (k, " x ".join("%s^%s" % (t[0], t[1]) for t in v["terms"]), v["name"])
                            for k, v in list(m.items())[::max(1, len(m) // 40)]))
            if len(m) < 100:
                r.fail("fewer than 100 ids mapped; map not written")
                sys.exit(1)
            boto3.client("s3").put_object(
                Bucket=BUCKET, Key=MAP_KEY, ContentType="application/json", CacheControl="no-store",
                Body=json.dumps({"map": m, "made_by": "ops 7739", "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                 "source": "free FRED series matched exactly to blank watchlist ids"}).encode())
            r.log("map written; waiting 11 minutes for warm containers to reread it")
            time.sleep(660)

            def run(sid):
                t0 = time.time()
                try:
                    res = lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                                     Payload=json.dumps({"mode": "fmp-warm", "ids": [sid], "nocache": True, "budget_s": 90}).encode())
                    out = json.loads(res["Payload"].read() or b"{}")
                    v = (out.get("results") or {}).get(sid, "error: %s" % str(out)[:80])
                except Exception as e:  # noqa: BLE001
                    v = "error: invoke %s" % type(e).__name__
                time.sleep(max(0, 3.0 - (time.time() - t0)))   # 3 workers x 1 call / 3 s = about 60 FRED calls a minute
                return sid, v
            results = {}
            with ThreadPoolExecutor(max_workers=3) as ex:
                for sid, v in ex.map(run, sorted(m)):
                    results[sid] = v
            retry = [i for i, v in results.items() if not str(v).startswith("bars:")]
            if retry:
                time.sleep(60)
                with ThreadPoolExecutor(max_workers=2) as ex:
                    for sid, v in ex.map(run, retry):
                        results[sid] = v
            filled = sorted(i for i, v in results.items() if str(v).startswith("bars:"))
            fns = collections.Counter(i.split(":", 1)[0] for i in filled)
            r.kv(warmed=len(results), filled=len(filled), retried=len(retry),
                 empty=sum(1 for v in results.values() if v == "empty"),
                 errors=sum(1 for v in results.values() if str(v).startswith("error")))
            r.section("Filled by namespace")
            r.log("\n".join("%s %d" % kv for kv in fns.most_common()))
            r.section("Not filled")
            r.log("\n".join("%s %s" % (i, v) for i, v in sorted(results.items()) if not str(v).startswith("bars:"))[:5000])
            (ROOT / "aws/ops/STAGED").mkdir(exist_ok=True)
            (ROOT / "aws/ops/STAGED/ops_7739_fred_filled.json").write_text(json.dumps(filled))

            sample = filled[::max(1, len(filled) // 60)][:60]
            ok, lines = 0, []
            for sid in sample:
                a, why = chart_accepts(sid)
                ok += a
                lines.append("%s %s %s" % ("OK " if a else "NO ", sid, why))
            r.kv(chart_sample=len(sample), chart_accepts=ok)
            r.section("Proxy /series as the chart reads it")
            r.log("\n".join(lines))
            try:
                q = get_json(PROXY + "/quote?ids=" + urllib.parse.quote(",".join(sample[:20]), safe=","))
                qs = q.get("quotes", q) if isinstance(q, dict) else {}
                priced = sum(1 for v in qs.values() if isinstance(v, dict) and v.get("ok") and v.get("last") is not None)
                r.kv(quote_sample=min(20, len(sample)), quote_priced=priced)
            except Exception as e:  # noqa: BLE001
                r.warn("quote read failed: %s" % type(e).__name__)
            if filled and ok:
                r.ok("FRED lane fills %d blank ids; %d of %d sampled pass the chart's check" % (len(filled), ok, len(sample)))
            else:
                r.warn("lane filled %d; %d sampled pass the chart's check" % (len(filled), ok))
        except SystemExit:
            raise
        except Exception as e:  # noqa: BLE001
            r.fail("%s: %s" % (type(e).__name__, e))
            sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    main()
