"""ops 7075 - dry run of justhodl-institutions on the runner. Read-only, re-runnable: the engine's own code reads the
warehouse's 13F files and builds every document in memory; nothing is written and no function is invoked.

Checks:
  1. the two quarters it chose, and how much of the filings it could read and name
  2. its figures against FMP's own count of 13F holders and shares for well-known names (a second reading of the same filings)
  3. one manager against FMP's figures for that manager
  4. no document carries a CUSIP (every 9-character identifier of the SEC's file is looked for in every document)
  5. size, time and memory, to set the function
Fixtures for building the page offline are embedded at the end.
"""
from pathlib import Path
import base64
import csv
import gzip
import io
import json
import re
import resource
import statistics
import sys
import time
import urllib.request
import zipfile

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-institutions" / "source"))
NAME = "ops_7075_institutions_dry_run"
BUCKET = "justhodl-dashboard-live"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
NAMES = ["AAPL", "MSFT", "NVDA", "XOM", "JPM", "TSLA", "SPY", "PLTR", "COST", "KO"]


def clean(text):
    return ADDR.sub("[address]", MASK.sub(r"\1***", str(text)))


def rss_mb():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def fmp(path, key):
    url = "https://financialmodelingprep.com/stable/%s%sapikey=%s" % (path, "&" if "?" in path else "?", key)
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=30) as resp:
            return json.loads(resp.read())
    except Exception:                           # noqa: BLE001 - the address holds the key: never printed
        return None


def main():
    from ops_report import report
    import lambda_function as L
    s3 = boto3.client("s3", "us-east-1")
    ssm = boto3.client("ssm", "us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1900])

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
        seen_names = []
        real_names_now = L.B.names_now

        def watched(db, P_, ident, us=None, min_holders=20):         # the engine's own function, with a look at two tickers on the way
            res = real_names_now(db, P_, ident, us, min_holders)
            named = L.B.labels(db)
            held = dict(db.execute("SELECT cusip, COUNT(*) FROM pos WHERE period = ? AND putcall = '' AND kind = 'SH' AND sh > 0 GROUP BY cusip", (P_,)))
            for c, t in ident.items():
                if t in ("XOM", "ANET"):
                    key = L.B.succession_key(named[c][0]) if c in named else None
                    seen_names.append("%s: a CUSIP ending %s, written %r class %r, %s holders now, US listing %s, ordinary %s, key %s, tickers under that key %s" % (
                        t, c[-2:], named.get(c, ("?", "?"))[0], named.get(c, ("?", "?"))[1], held.get(c), us is None or t in us, c in named and L.B.common_like(named[c][1]), key,
                        sorted({ident[c2] for c2 in held if c2 in named and L.B.succession_key(named[c2][0]) == key and not str(ident.get(c2, "#")).startswith("#")})[:8]))
            return res
        L.B.names_now = watched
        real_successions = L.B.successions

        def watched_old(db, period, by_cusip, names, min_holders=20, us=None):  # the engine's own function, with a look at Exxon's lines in the older quarter
            res = real_successions(db, period, by_cusip, names, min_holders, us)
            named = L.B.labels(db)
            held = dict(db.execute("SELECT cusip, COUNT(*) FROM pos WHERE period = ? AND putcall = '' AND kind = 'SH' AND sh > 0 GROUP BY cusip", (period,)))
            present = {}
            for c, n in held.items():
                if c in by_cusip:
                    present[by_cusip[c]] = present.get(by_cusip[c], 0) + n
            for c, (issuer, cls) in named.items():
                if ("EXXON" in str(issuer).upper() or "ARISTA" in str(issuer).upper()) and (held.get(c) or 0) >= 20:
                    seen_names.append("older quarter %s: a CUSIP ending %s written %r class %r, %s holders; the reference names it %s; key %s -> %s; that ticker's present CUSIPs held by %s; joined %s" % (
                        period, c[-2:], issuer, cls, held.get(c), by_cusip.get(c), L.B.succession_key(issuer), names.get(L.B.succession_key(issuer)),
                        present.get(names.get(L.B.succession_key(issuer)), 0), res.get(c)))
            return res
        L.B.successions = watched_old
        out = L.run({"dry_run": True, "keep": True, "force": True, "history": 1}, None)
        L.B.names_now = real_names_now
        L.B.successions = real_successions
        for line in seen_names:
            say(line)
        secs = time.time() - t0
        for line in out.get("notes") or []:
            say(line)
        say("result: %s" % json.dumps({k: v for k, v in out.items() if k not in ("kept", "notes")}, default=str)[:1800])
        check(out.get("ok") and out.get("rebuilt"), "the engine built its documents: period %s against %s in %.0f s, peak memory %.0f MB" % (out.get("period"), out.get("prior"), secs, rss_mb()))
        if not out.get("ok") or not out.get("kept"):
            r.kv(failed_checks=len(fails) or 1)
            raise SystemExit(1)
        kept = out["kept"]
        docs = {k: json.loads(gzip.decompress(b) if k.endswith(".gz") else b) for k, (b, _m) in kept.items() if "/t/" not in k and "/m/" not in k}
        head = docs["data/institutions.json"]
        q = head["quality"]
        tot = head["totals"]
        say("quality: %s" % json.dumps(q))
        say("totals: %s" % json.dumps(tot))
        say("filers by quarter: %s" % head.get("filers_by_quarter"))
        say("quarters on file after this run: %s" % [(x["period"], x["filers"], x["complete"], x["tickers"]) for x in head["quarters"]])
        check(q["managers"] >= 7000 and q["managers_in_both"] >= 6000, "%d managers this quarter, %d the quarter before, %d in both" % (q["managers"], q["managers_before"], q["managers_in_both"]))
        check((q["named_share_pct"] or 0) >= 98.0, "%.2f%% of the dollars held are named by ticker (%d securities named, %d not)" % (q["named_share_pct"] or 0, q["securities_named"], q["securities_unnamed"]))
        check(3e13 < tot["value_usd"] < 1.2e14 and tot["bought_usd"] > 0 and tot["sold_usd"] > 0, "held $%.2ftn; bought $%.2ftn, sold $%.2ftn, net $%.1fbn among managers in both quarters; as reported $%.2ftn" % (
            tot["value_usd"] / 1e12, tot["bought_usd"] / 1e12, tot["sold_usd"] / 1e12, tot["net_usd"] / 1e9, (q["value_as_reported_usd"] or 0) / 1e12))
        say("managers filing in thousands %d; splits read %d; same security under a new CUSIP %d; positions set aside %d (%d rows whose value and shares disagree); "
            "managers whose book changed size %d; named through the OpenFIGI master %d; new listings %d, gone %d" % (q["filed_in_thousands"], q["splits_read"], q["same_security_new_cusip"],
            q["positions_set_aside"], q["rows_value_and_shares_disagree"], q["managers_whose_book_changed_size"], q["named_by_openfigi_master"], q["new_listings"], q["gone"]))
        check(0.6 < tot["bought_usd"] / max(tot["sold_usd"], 1) < 1.9, "what managers in both quarters bought and sold is of one size: $%.2ftn against $%.2ftn (new listings $%.2ftn and delistings $%.2ftn are counted apart)" % (
            tot["bought_usd"] / 1e12, tot["sold_usd"] / 1e12, tot["new_listings_value_usd"] / 1e12, tot["gone_value_usd"] / 1e12))
        say("splits: %s" % head["splits"][:40])
        say("set aside: %s" % [(a["manager"][:24], a["security"], a["shares_filed"], a["why"][:28]) for a in head["set_aside"][:14]])
        say("same security, new CUSIP: %s" % head["same_security_new_cusip"][:12])
        say("new listings: %s" % [(x["t"], x["h"], round((x["val"] or 0) / 1e9, 1)) for x in head["boards"]["new_listings"][:14]])
        say("gone: %s" % [(x["t"], x["hb"], round((x["valb"] or 0) / 1e9, 1)) for x in head["boards"]["gone"][:14]])
        for b in ("bought", "sold", "new_positions", "closed_positions", "holders_up", "holders_down", "etfs_bought", "etfs_sold"):
            rows = head["boards"][b][:8]
            say("%s: %s" % (b, [(x["t"], round((x["net"] or 0) / 1e9, 2), x["h"], x["hb"], x["new"], x["closed"]) for x in rows]))
        say("sectors: %s" % [(g["name"], round(g["val"] / 1e12, 2), round(g["net"] / 1e9, 1), g["net_pct"]) for g in head["sectors"]])
        say("industries bought most: %s" % [(g["name"], round(g["net"] / 1e9, 1)) for g in sorted(head["industries"], key=lambda g: -g["net"])[:8]])
        say("industries sold most: %s" % [(g["name"], round(g["net"] / 1e9, 1)) for g in sorted(head["industries"], key=lambda g: g["net"])[:8]])
        say("largest single buys: %s" % [(m["t"], m["manager"][:28], round(m["usd"] / 1e9, 2), m["status"]) for m in head["moves"]["buys"][:8]])
        say("largest single sells: %s" % [(m["t"], m["manager"][:28], round(m["usd"] / 1e9, 2), m["status"]) for m in head["moves"]["sells"][:8]])
        say("largest managers: %s" % [(m["name"][:26], round(m["value"] / 1e12, 2), m["n"]) for m in head["managers"]["largest"][:8]])
        say("unnamed (largest): %s" % [(x["n"], x.get("cls"), round((x["val"] or 0) / 1e9, 1), x["h"]) for x in head["unnamed"][:10]])

        r.heading("2. Against FMP's reading of the same filings")
        key = None
        try:
            key = ssm.get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
        except Exception as exc:                # noqa: BLE001
            say("no FMP key: %s" % type(exc).__name__)
        y, qn = int(head["period"][:4]), (int(head["period"][5:7]) + 2) // 3
        diffs_h, diffs_s = [], []
        for t in NAMES:
            k = "data/institutions/t/%s.json" % t
            if k not in kept:
                say("%s: no document" % t)
                continue
            d = json.loads(kept[k][0])
            s = d["summary"]
            line = "%s: holders %d (before %d), shares %.3fbn, new %d, closed %d, added %d, cut %d, net $%.2fbn, %s%% of shares out, puts %.1fm calls %.1fm; quarters %d" % (
                t, s["holders"], s["holders_before"], s["shares"] / 1e9, s["new"], s["closed"], s["added"], s["cut"], (s["net_usd"] or 0) / 1e9, s["pct_out"], (s["put_sh"] or 0) / 1e6, (s["call_sh"] or 0) / 1e6, len(d["quarters"]))
            f = fmp("institutional-ownership/symbol-positions-summary?symbol=%s&year=%d&quarter=%d" % (t, y, qn), key) if key else None
            if f and isinstance(f, list) and f:
                f = f[0]
                dh = s["holders"] / f["investorsHolding"] - 1 if f.get("investorsHolding") else None
                ds = s["shares"] / f["numberOf13Fshares"] - 1 if f.get("numberOf13Fshares") else None
                if dh is not None:
                    diffs_h.append(abs(dh))
                if ds is not None:
                    diffs_s.append(abs(ds))
                line += " | FMP: holders %s (%+.1f%%), shares %.3fbn (%+.1f%%), new %s, closed %s, increased %s, reduced %s" % (
                    f.get("investorsHolding"), 100 * (dh or 0), (f.get("numberOf13Fshares") or 0) / 1e9, 100 * (ds or 0), f.get("newPositions"), f.get("closedPositions"), f.get("increasedPositions"), f.get("reducedPositions"))
            say(line)
            time.sleep(0.25)
        if diffs_h:
            # FMP counts every investor with a line (options included) and filings made after the SEC's window closed; shares are the like-for-like figure
            check(statistics.median(diffs_s) < 0.02 and max(diffs_s) < 0.05 and statistics.median(diffs_h) < 0.10, "against FMP on %d names: shares differ by a median of %.1f%% (largest %.1f%%), holders by %.1f%%" % (
                len(diffs_h), 100 * statistics.median(diffs_s), 100 * max(diffs_s), 100 * statistics.median(diffs_h)))
        d = json.loads(kept["data/institutions/t/AAPL.json"][0])
        say("AAPL largest holders: %s" % [(h[1][:24], round(h[2] / 1e6, 1), h[5], h[7]) for h in d["holders"][:8]])
        say("AAPL largest buyers: %s" % [(h[1][:24], round(h[4] / 1e6, 2), h[5], h[7]) for h in d["buyers"][:6]])
        say("AAPL largest sellers: %s" % [(h[1][:24], round(h[4] / 1e6, 2), h[5], h[7]) for h in d["sellers"][:6]])
        say("AAPL quarters: %s" % d["quarters"])

        r.heading("3. One manager")
        mk = "data/institutions/m/1067983.json"
        if mk in kept:
            m = json.loads(kept[mk][0])
            say("%s: $%.1fbn in %d positions; bought $%.2fbn sold $%.2fbn; new %d closed %d added %d cut %d; top: %s" % (m["name"], m["value"] / 1e9, m["n"], m["bought"] / 1e9, m["sold"] / 1e9,
                m["new"], m["closed"], m["added"], m["cut"], [(h[0], round(h[4] / 1e9, 1), h[9]) for h in m["holdings"][:8]]))
            say("   buys %s; sells %s" % ([(h[0], round(h[8] / 1e9, 2), h[9]) for h in m["buys"][:5]], [(h[0], round(h[8] / 1e9, 2), h[9]) for h in m["sells"][:5]]))
            f = fmp("institutional-ownership/holder-performance-summary?cik=0001067983&page=0", key) if key else None
            row = next((x for x in f or [] if x.get("date") == head["period"]), None)
            if row:
                rel = m["value"] / row["marketValue"] - 1 if row.get("marketValue") else None
                check(rel is not None and abs(rel) < 0.03 and abs(m["n"] - (row.get("portfolioSize") or 0)) <= 3,
                      "Berkshire Hathaway: $%.1fbn in %d positions here; FMP $%.1fbn in %s (%+.2f%%)" % (m["value"] / 1e9, m["n"], row["marketValue"] / 1e9, row.get("portfolioSize"), 100 * (rel or 0)))
        else:
            check(False, "no document for CIK 1067983")

        r.heading("4. No identifier in any document")
        cusips = set()
        try:
            man = json.loads(s3.get_object(Bucket=BUCKET, Key="data/warm/sec-datasets/manifest.json")["Body"].read())
            files = {n: rec for n, rec in man["sets"]["form13f"]["files"].items() if "#" not in n and rec.get("key")}
            newest = max(files, key=lambda n: L.window_end(n) or "")
            s3.download_file(BUCKET, files[newest]["key"], "/tmp/f13_check.zip")
            with zipfile.ZipFile("/tmp/f13_check.zip") as zf:
                info = next(i for i in zf.infolist() if i.filename.upper().endswith("INFOTABLE.TSV"))
                rd = csv.reader(io.TextIOWrapper(zf.open(info), encoding="utf-8", errors="replace", newline=""), delimiter="\t", quoting=csv.QUOTE_NONE)
                hdr = next(rd)
                ci = hdr.index("CUSIP")
                for row in rd:
                    if len(row) > ci:
                        cusips.add(row[ci].strip().upper())
        except Exception as exc:                # noqa: BLE001
            say("CUSIP list: %s %s" % (type(exc).__name__, exc))
        tickers = {k.split("/t/")[1][:-5] for k in kept if "/t/" in k}
        cusips = {c for c in cusips if len(c) == 9 and c not in tickers}
        tok = re.compile(rb"[0-9A-Z]{9}")
        hits, scanned, size = {}, 0, 0
        for k, (b, _m) in kept.items():
            raw = gzip.decompress(b) if k.endswith(".gz") else b
            size += len(raw)
            scanned += 1
            for t in set(tok.findall(raw)):
                if t.decode() in cusips:
                    hits.setdefault(t.decode(), k)
        # a 9-character run inside a longer word (a manager's name, a ticker list) is not an identifier: look again as whole tokens
        real = {}
        for c, k in hits.items():
            raw = kept[k][0]
            raw = gzip.decompress(raw) if k.endswith(".gz") else raw
            m = re.search(rb'(?<=["\s(/])' + c.encode() + rb'(?=["\s),.;/])', raw)             # inside a text: a nine-digit dollar figure is not an identifier
            if m:
                real[c] = k
                say("   found in %s: ...%s[the identifier]%s..." % (k, raw[max(0, m.start() - 110):m.start()].decode("utf-8", "replace"), raw[m.end():m.end() + 60].decode("utf-8", "replace")))
        check(len(cusips) > 20000 and not real, "%d documents (%.0f MB) searched for %d CUSIPs of the SEC's file: %d found as a whole word%s" % (
            scanned, size / 1e6, len(cusips), len(real), (" - e.g. in " + ", ".join(sorted(set(real.values()))[:4])) if real else ""))

        r.heading("5. Size")
        by = {"ticker": [len(b) for k, (b, _m) in kept.items() if "/t/" in k], "manager": [len(b) for k, (b, _m) in kept.items() if "/m/" in k]}
        for nm, v in by.items():
            if v:
                say("%s documents: %d, median %.1f KB, largest %.1f KB, all %.1f MB" % (nm, len(v), statistics.median(v) / 1024, max(v) / 1024, sum(v) / 1e6))
        for k in ("data/institutions.json", "data/institutions/stocks.json", "data/institutions/managers.json"):
            say("%s: %.0f KB" % (k, len(kept[k][0]) / 1024))
        check(len(kept["data/institutions.json"][0]) < 2.5e6 and secs < 800, "headline %.0f KB; the whole run took %.0f s on the runner with %.0f MB at its peak" % (len(kept["data/institutions.json"][0]) / 1024, secs, rss_mb()))

        trimmed = json.loads(json.dumps(head))
        for b in trimmed["boards"]:
            trimmed["boards"][b] = trimmed["boards"][b][:14]
        trimmed["industries"] = trimmed["industries"][:40]
        for side in ("buys", "sells"):
            trimmed["moves"][side] = trimmed["moves"][side][:20]
        for b in trimmed["managers"]:
            trimmed["managers"][b] = trimmed["managers"][b][:14]
        embed("institutions-head", trimmed)
        st = docs["data/institutions/stocks.json"]
        embed("institutions-stocks-300", {**{k: v for k, v in st.items() if k != "rows"}, "rows": st["rows"][:300]})
        mg = docs["data/institutions/managers.json"]
        embed("institutions-managers-200", {**{k: v for k, v in mg.items() if k != "rows"}, "rows": mg["rows"][:200]})
        for t in ("AAPL", "NVDA", "SPY"):
            if "data/institutions/t/%s.json" % t in kept:
                embed("institutions-t-%s" % t, json.loads(kept["data/institutions/t/%s.json" % t][0]))
        if mk in kept:
            embed("institutions-m-1067983", json.loads(kept[mk][0]))
        # an older quarter read in this run: a company's earlier CUSIP joined to its ticker by the name filers write
        names = out.get("names") or {}
        say("names filers write now for a US-listed ordinary share: %d; Exxon under %s, Arista under %s" % (
            len(names), [k for k, v in names.items() if v == "XOM"], [k for k, v in names.items() if v == "ANET"]))
        check(any(v == "XOM" for v in names.values()), "Exxon Mobil's present name is among them")
        import gzip as _gz
        for k in sorted(kept):
            if "/periods/" not in k:
                continue
            raw = kept[k][0]
            d = json.loads(_gz.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
            say("%s: complete %s, rule %s, %d tickers; joined by name %d: %s; XOM %s, ANET %s, AAPL %s" % (
                d["period"], d.get("complete"), d.get("rule"), len(d["tickers"]), len(d.get("joined_by_name") or []), (d.get("joined_by_name") or [])[:60],
                d["tickers"].get("XOM"), d["tickers"].get("ANET"), d["tickers"].get("AAPL")))
            if not d.get("complete"):
                check(d.get("rule") == L.B.HISTORY_RULE and (d["tickers"].get("XOM") or [0])[0] >= 3000, "the older quarter %s now carries Exxon Mobil: %s holders" % (d["period"], (d["tickers"].get("XOM") or [None])[0]))
        r.kv(failed_checks=len(fails), period=head["period"], managers=q["managers"], tickers=out.get("tickers"), seconds=round(secs), peak_mb=round(rss_mb()))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
