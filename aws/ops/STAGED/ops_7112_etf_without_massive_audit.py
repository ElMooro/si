#!/usr/bin/env python3
"""ops 7112 - every US-listed ETF without Massive: what is covered today, what is not (READ-ONLY audit and probes).

Khalid, 2026-11-30: "Lets do this first i want all etf coverage and composition and inflows and outflows covered".
Massive resells ETF Global: the fund list and what each fund is, daily shares / NAV / flows, constituents. This op
measures, fund by fund and in dollars, what the warehouse would still have of each the day Massive stops:

  1. flows: which source each fund's flows come from today, and the funds still read from ETF Global, by issuer
  2. the ETF bank's ledgers: funds, days of history (a source takes over once it reaches back 21 days)
  3. FMP as the tier for every fund: what the warehouse keeps of FMP's market value history; a live sample of thirty
     funds - FMP's market value history over the warehouse's closes gives shares a day: how near ETF Global's shares,
     how often they move, how near the twenty-session flow
  4. the fund list: Nasdaq Trader's directory (its ETF flag), FMP's profile file, ETF Global's list - who knows which
  5. composition: holdings by source in dollars, the funds with none, and what N-PORT could name
  6. what each fund is (issuer, asset class, category, leverage): where it comes from, how many funds have none
  7. issuers' own pages: do they print shares outstanding and net assets a day (field and phrase names only)
It writes nothing and starts no engine. Light on FMP: about 95 small requests.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import gzip
import html as htmllib
import json
import re
import statistics
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7112_etf_without_massive_audit"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"), (re.compile(r"\b[0-9a-fA-F]{24,}\b"), "[hex]")]
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
UTC = timezone.utc
FMP = "https://financialmodelingprep.com/stable/"
SAMPLE = 30
PAGES = [  # (issuer, a fund of it, its own page)
    ("Vanguard price", "VOO", "https://investor.vanguard.com/vmf/api/VOO/price"),
    ("Vanguard profile", "VOO", "https://investor.vanguard.com/vmf/api/VOO/profile"),
    ("Vanguard characteristic", "VOO", "https://investor.vanguard.com/vmf/api/VOO/characteristic"),
    ("Vanguard overview", "VOO", "https://investor.vanguard.com/vmf/api/VOO/overview"),
    ("First Trust summary", "FDN", "https://www.ftportfolios.com/Retail/Etf/EtfSummary.aspx?Ticker=FDN"),
    ("Global X fund page", "BOTZ", "https://www.globalxetfs.com/funds/botz/"),
    ("VanEck fund page", "SMH", "https://www.vaneck.com/us/en/investments/semiconductor-etf-smh/"),
    ("KraneShares fund page", "KWEB", "https://kraneshares.com/kweb/"),
    ("ARK fund page", "ARKK", "https://www.ark-funds.com/funds/arkk"),
    ("Schwab fund page", "SCHD", "https://www.schwabassetmanagement.com/products/schd"),
    ("WisdomTree fund page", "DGRW", "https://www.wisdomtree.com/investments/etfs/equity/dgrw"),
    ("Pacer fund page", "COWZ", "https://www.paceretfs.com/products/cowz"),
    ("Avantis fund page", "AVUV", "https://www.avantisinvestors.com/avantis-investments/avantis-us-small-cap-value-etf/"),
    ("Dimensional fund page", "DFAC", "https://www.dimensional.com/us-en/funds/dfac/us-core-equity-2-etf"),
    ("JPMorgan fund page", "JEPI", "https://am.jpmorgan.com/us/en/asset-management/adv/products/jpmorgan-equity-premium-income-etf-etf-shares-46641q332"),
    ("Fidelity fund page", "FBND", "https://www.fidelity.com/etfs/fbnd"),
    ("Capital Group fund page", "CGDV", "https://www.capitalgroup.com/individual/investments/exchange-traded-funds/details/cgdv"),
    ("Goldman fund page", "GSLC", "https://am.gs.com/en-us/advisors/funds/detail/PV102501/381430503/goldman-sachs-activebeta-u-s-large-cap-equity-etf"),
    ("Janus Henderson fund page", "JAAA", "https://www.janushenderson.com/en-us/advisor/product/jaaa-aaa-clo-etf/"),
    ("Franklin fund page", "FLCH", "https://www.franklintempleton.com/investments/options/exchange-traded-funds/products/26356/SINGLCLASS/franklin-ftse-china-etf/FLCH"),
    ("PIMCO fund page", "MINT", "https://www.pimco.com/us/en/investments/etf/enhanced-short-maturity-active-exchange-traded-fund/usetf-usd"),
    ("Xtrackers fund page", "DBEF", "https://etf.dws.com/en-us/DBEF-msci-eafe-hedged-equity-etf/"),
    ("Nasdaq quote info", "SCHD", "https://api.nasdaq.com/api/quote/SCHD/info?assetclass=etf"),
    ("Nasdaq quote summary", "SCHD", "https://api.nasdaq.com/api/quote/SCHD/summary?assetclass=etf"),
]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def fetch(url, timeout=30, headers=None):
    h = {"User-Agent": UA, "Accept": "*/*", "Accept-Language": "en-US,en;q=0.9"}
    h.update(headers or {})
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout) as resp:
            raw = resp.read()
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            return resp.status, raw
    except urllib.error.HTTPError as exc:
        return exc.code, b""
    except Exception as exc:                 # noqa: BLE001
        return 0, type(exc).__name__.encode()


def main():
    import boto3
    from ops_report import report
    import fmp_bank
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(UTC)
    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        def get(key, default=None):
            try:
                body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            except Exception:                    # noqa: BLE001
                return default
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)

        def keys_under(prefix, limit=None):
            out = []
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix=prefix):
                out += [o["Key"] for o in page.get("Contents") or []]
                if limit and len(out) >= limit:
                    break
            return out

        bn = lambda v: "$%.1fbn" % ((v or 0) / 1e9)                              # noqa: E731
        r.heading("7112 - every US-listed ETF without Massive: covered and not, %s (read-only)" % now.isoformat(timespec="minutes"))

        # ------------------------------------------------------------------------------------------------ 1. flows
        r.section("1. Flows today: where each fund's come from")
        head = get("data/etf-universe.json") or {}
        tbl = get("data/etf-universe/funds.json") or {}
        cols = tbl.get("columns") or []
        funds = [dict(zip(cols, row)) for row in tbl.get("rows") or []]
        whole = sum(f.get("aum") or 0 for f in funds)
        say("the universe: version %s, as of %s, %d funds, %s; columns %s" % (head.get("version"), head.get("as_of"), len(funds), bn(whole), cols))
        by_src = Counter()
        aum_src = Counter()
        for f in funds:
            by_src[f.get("src")] += 1
            aum_src[f.get("src")] += f.get("aum") or 0
        for s_, n in by_src.most_common():
            say("  flows from %-8s %5d funds, %s (%.1f%% of assets)" % (s_, n, bn(aum_src[s_]), 100.0 * aum_src[s_] / max(1.0, whole)))
        etfg = [f for f in funds if f.get("src") == "etfg"]
        by_iss = {}
        for f in etfg:
            e = by_iss.setdefault(f.get("issuer") or "not named", [0, 0.0])
            e[0] += 1
            e[1] += f.get("aum") or 0
        ranked = sorted(by_iss.items(), key=lambda kv: -kv[1][1])
        run = 0.0
        say("funds still read from ETF Global (through Massive), by issuer - the largest forty:")
        for name, (n, a) in ranked[:40]:
            run += a
            say("  %-34s %4d funds %10s   running %.1f%% of what ETF Global carries" % (str(name)[:34], n, bn(a), 100.0 * run / max(1.0, aum_src["etfg"])))
        say("issuers behind ETF Global's funds: %d; the forty largest carry %.1f%% of those dollars" % (len(ranked), 100.0 * run / max(1.0, aum_src["etfg"])))

        # ---------------------------------------------------------------------------------------------- 2. ledgers
        r.section("2. The ETF bank's ledgers")
        ledgers = {}
        for src in ("ishares", "ssga", "invesco", "proshares", "direxion", "fmp"):
            led = get("data/warm/etf-bank/ledger/%s.json.gz" % src) or {}
            fs = led.get("funds") or {}
            ledgers[src] = fs
            days = [len(f.get("rows") or []) for f in fs.values()]
            span = Counter("21 days and more" if d >= 21 else "5 to 20" if d >= 5 else "2 to 4" if d >= 2 else "one day" for d in days)
            net = sum(((f.get("rows") or [[None, None, None, 0]])[0][3] or 0) for f in fs.values())
            newest = max(((f.get("rows") or [[""]])[0][0] for f in fs.values()), default=None)
            say("  %-9s %5d funds, %s; newest day %s; rows on file: %s" % (src, len(fs), bn(net), newest, dict(span)))
        man = get("data/warm/etf-issuers/manifest.json") or {}
        say("the second bank (issuers' holdings files): %s" % json.dumps((man.get("on_file") or {}).get("by_issuer")))

        # ------------------------------------------------------------------------------------------ 3. FMP for all
        r.section("3. FMP as the source for every fund")
        wm = fmp_bank.walker_manifest() or {}
        ds = wm.get("datasets") if isinstance(wm.get("datasets"), dict) else wm
        names = sorted(k for k in (ds or {}) if re.search(r"market-cap|shares|float|etf", k, re.I))
        say("FMP walker datasets about market value, shares or funds: %s" % [(k, (ds[k].get("n") or ds[k].get("entities") or ds[k].get("files")) if isinstance(ds[k], dict) else None) for k in names])
        for dset in ("historical-market-capitalization", "market-capitalization", "historical-shares-float", "shares-float", "etf-info"):
            ks = keys_under("data/warm/fmp/%s/" % dset, limit=3000)
            have = [t for t in ("VOO", "SCHD", "JEPI", "DFAC", "AAPL") if any(k.rsplit("/", 1)[-1].split(".")[0].upper() == t for k in ks)]
            say("  data/warm/fmp/%-36s %s objects listed (first 3,000); of VOO SCHD JEPI DFAC AAPL it holds %s" % (dset + "/", len(ks), have))
        key = boto3.client("ssm", region_name=REGION).get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
        for path in ("etf/info?symbol=VOO", "shares-float?symbol=VOO", "market-capitalization?symbol=VOO", "profile?symbol=VOO"):
            st, raw = fetch(FMP + path + "&apikey=" + key)
            try:
                doc = json.loads(raw)
                row = doc[0] if isinstance(doc, list) and doc else doc
                shown = {k: (v if isinstance(v, (int, float)) or (isinstance(v, str) and len(v) < 40) else type(v).__name__) for k, v in (row or {}).items()
                         if re.search(r"share|asset|aum|nav|cap|date|class|float|volume|holding|expense|inception|etf|fund|trading", k, re.I)} if isinstance(row, dict) else str(doc)[:120]
            except Exception:                    # noqa: BLE001
                shown = "not a document (%d bytes)" % len(raw)
            say("  FMP %-34s HTTP %s: %s" % (path, st, shown))

        sample = sorted(etfg, key=lambda f: -(f.get("aum") or 0))[:SAMPLE]
        want = {f["t"] for f in sample}
        eg_keys = sorted(k for k in keys_under("data/warm/polygon-bank/etf-global-fund-flows-by-date/") if k.endswith(".json.gz"))[-3:]
        eg = {}
        for k in eg_keys:
            rows = get(k) or []
            rows = rows if isinstance(rows, list) else (rows.get("results") or rows.get("rows") or [])
            for x in rows:
                t = str(x.get("composite_ticker") or "").upper()
                d = str(x.get("effective_date") or "")[:10]
                if t in want and len(d) == 10 and x.get("shares_outstanding") is not None:
                    eg.setdefault(t, {})[d] = (float(x["shares_outstanding"]), float(x.get("nav") or 0), float(x.get("fund_flow") or 0))
        say("ETF Global's files read for the sample: %s; funds found %d of %d" % ([k.rsplit("/", 1)[-1] for k in eg_keys], len(eg), len(want)))
        days = sorted({d for v in eg.values() for d in v})[-32:]

        def closes(day):
            doc = get("data/warm/polygon-full/grouped/%s/%s.json.gz" % (day[:4], day)) or {}
            rows = doc.get("results") if isinstance(doc, dict) else doc
            return day, {x.get("T"): x.get("c") for x in rows or [] if x.get("T") in want}
        with ThreadPoolExecutor(8) as ex:
            close = dict(ex.map(closes, days))
        say("sessions compared: %d (%s to %s)" % (len(days), days[:1], days[-1:]))

        def cap_history(t):
            st, raw = fetch(FMP + "historical-market-capitalization?symbol=%s&from=%s&to=%s&apikey=%s" % (t, days[0], days[-1], key), timeout=30)
            try:
                doc = json.loads(raw)
            except Exception:                    # noqa: BLE001
                doc = None
            return t, st, {str(x.get("date"))[:10]: float(x.get("marketCap") or 0) for x in doc or [] if isinstance(x, dict)} if isinstance(doc, list) else {}
        with ThreadPoolExecutor(4) as ex:
            caps = list(ex.map(cap_history, sorted(want)))
        answered = sum(1 for _t, st, m in caps if st == 200 and m)
        say("FMP's market value history, a fund at a time: %d of %d answered with rows; statuses %s" % (answered, len(caps), dict(Counter(st for _t, st, _m in caps))))
        gaps, moves, flow_pairs, lines = [], [], [], []
        for t, _st, m in caps:
            e = eg.get(t) or {}
            ds_ = [d for d in days if d in m and d in e and (close.get(d) or {}).get(t)]
            if len(ds_) < 8:
                lines.append((t, "too few common days (%d)" % len(ds_)))
                continue
            sf = {d: m[d] / close[d][t] for d in ds_}
            rel = [abs(sf[d] / e[d][0] - 1.0) for d in ds_ if e[d][0]]
            distinct_f = len({round(sf[d] / max(1.0, e[ds_[-1]][0]), 4) for d in ds_})
            distinct_e = len({e[d][0] for d in ds_})
            flow_e = sum(e[d][2] for d in ds_[1:])
            flow_f = (sf[ds_[-1]] - sf[ds_[0]]) * (e[ds_[-1]][1] or close[ds_[-1]][t])
            gaps.append(statistics.median(rel))
            moves.append((distinct_f, distinct_e, len(ds_)))
            flow_pairs.append((flow_e, flow_f))
            lines.append((t, "shares within %.2f%% (median) of ETF Global's; FMP's shares took %d values in %d days (ETF Global's %d); flow over the window: ETF Global %s, from FMP %s" % (
                100.0 * statistics.median(rel), distinct_f, len(ds_), distinct_e, bn(flow_e), bn(flow_f))))
        for t, text in lines:
            say("  %-6s %s" % (t, text))
        if gaps:
            close_n = sum(1 for g in gaps if g <= 0.01)
            tot_e, tot_f = sum(a for a, _b in flow_pairs), sum(b for _a, b in flow_pairs)
            same_sign = sum(1 for a, b in flow_pairs if (a >= 0) == (b >= 0))
            say("of %d funds compared: FMP's shares within 1%% of ETF Global's on %d; the window's flow has the same sign on %d; all funds together ETF Global %s, from FMP %s" % (
                len(gaps), close_n, same_sign, bn(tot_e), bn(tot_f)))
            say("FMP's shares move on a median of %s of the days (ETF Global's on %s)" % (
                "%.0f%%" % (100.0 * statistics.median(a / c for a, _b, c in moves)), "%.0f%%" % (100.0 * statistics.median(b / c for _a, b, c in moves))))

        # ------------------------------------------------------------------------------------------ 4. the list
        r.section("4. The fund list without ETF Global")
        ours = {f["t"] for f in funds}
        try:
            raw = s3.get_object(Bucket=LIVE, Key="data/warm/us-eod/universe/latest.txt.gz")["Body"].read()
        except Exception:                        # noqa: BLE001
            _st, raw = fetch("https://www.nasdaqtrader.com/dynamic/symdir/nasdaqtraded.txt", timeout=60)
        text = gzip.decompress(raw).decode("utf-8", "replace") if raw[:2] == b"\x1f\x8b" else raw.decode("utf-8", "replace")
        rows = [ln.split("|") for ln in text.splitlines()]
        hdr = rows[0] if rows else []
        i_etf, i_sym, i_cqs, i_test = (hdr.index(c) if c in hdr else None for c in ("ETF", "Symbol", "CQS Symbol", "Test Issue"))
        sym_of = lambda x: ((x[i_cqs] if i_cqs is not None and len(x) > i_cqs else "") or (x[i_sym] if i_sym is not None and len(x) > i_sym else "")).strip().upper()      # noqa: E731
        nt = {sym_of(x) for x in rows[1:] if i_etf is not None and len(x) > i_etf and x[i_etf] == "Y" and (i_test is None or len(x) <= i_test or x[i_test] != "Y")} - {""}
        prof = fmp_bank.snapshot("profile") or []
        us = ("NASDAQ", "NYSE", "AMEX", "CBOE", "BATS", "ARCA")
        fm = {str(p.get("symbol") or "").upper() for p in prof if p.get("isEtf") in (True, "true", "True") and str(p.get("exchange") or "").upper() in us and p.get("isActivelyTrading") not in (False, "false", "False")}
        aum_of = {f["t"]: f.get("aum") or 0 for f in funds}
        say("Nasdaq Trader's directory flags %d funds; FMP's profile file %d trading US funds; the universe lists %d" % (len(nt), len(fm), len(ours)))
        for label, group in (("in Nasdaq Trader's directory", ours & nt), ("in FMP's file", ours & fm), ("in either", ours & (nt | fm)), ("in neither (only ETF Global or an issuer names them)", ours - nt - fm)):
            say("  universe funds %-52s %5d, %s (%.2f%% of assets)" % (label, len(group), bn(sum(aum_of[t] for t in group)), 100.0 * sum(aum_of[t] for t in group) / max(1.0, whole)))
        missing = sorted(ours - nt - fm, key=lambda t: -aum_of[t])[:15]
        say("  the largest in neither: %s" % [(t, bn(aum_of[t])) for t in missing])
        extra = sorted(nt - ours)
        say("  flagged by Nasdaq Trader and not in the universe: %d, e.g. %s" % (len(extra), extra[:25]))

        # ------------------------------------------------------------------------------------- 5. composition
        r.section("5. Composition")
        src_h = ((head.get("sources") or {}).get("holdings")) or {}
        say("holdings by source (funds): %s" % json.dumps(src_h))
        say("what the lines are, all funds: %s" % [(c.get("name"), bn(c.get("val"))) for c in ((head.get("lookthrough") or {}).get("classes")) or []])
        none = sorted((f for f in funds if not f.get("n_hold")), key=lambda f: -(f.get("aum") or 0))
        say("funds with no holdings on file: %d, %s; the largest %s" % (len(none), bn(sum(f.get("aum") or 0 for f in none)), [(f["t"], str(f.get("name"))[:28], bn(f.get("aum"))) for f in none[:14]]))
        fo = get("data/fund-owners/funds.json") or {}
        fcols = fo.get("columns") or []
        frows = [dict(zip(fcols, row)) for row in fo.get("rows") or []]
        etfs = [x for x in frows if x.get("wrapper") in ("ETF", "Fund with an ETF share class")]
        key_of = lambda s: re.sub(r"[^a-z0-9]+", " ", str(s or "").lower().replace("(r)", "").replace("®", "")).strip()      # noqa: E731
        by_name = {key_of(x.get("name")): x for x in etfs}
        hit = [f for f in funds if key_of(f.get("name")) in by_name]
        say("N-PORT (the fund-owners engine): %d ETFs or funds with an ETF class, %s; by name alone %d universe funds match (%s, %.1f%% of assets) - the SEC's series-to-ticker file would name the rest" % (
            len(etfs), bn(sum(x.get("net") or 0 for x in etfs)), len(hit), bn(sum(f.get("aum") or 0 for f in hit)), 100.0 * sum(f.get("aum") or 0 for f in hit) / max(1.0, whole)))

        # ---------------------------------------------------------------------------------- 6. what a fund is
        r.section("6. What each fund is")
        pf = get("data/warm/etf-universe/profiles.json.gz") or {}
        pfunds = pf.get("funds") or {}
        say("ETF Global's profiles on file: %d funds, built %s; fields %s" % (len(pfunds), pf.get("built_at"), sorted(next(iter(pfunds.values()), {}))[:16]))
        for col in ("issuer", "cls", "cat", "focus", "region", "lev", "active"):
            filled = [f for f in funds if f.get(col) not in (None, "", "not named")]
            say("  %-7s filled for %5d of %d funds (%.1f%% of assets)" % (col, len(filled), len(funds), 100.0 * sum(f.get("aum") or 0 for f in filled) / max(1.0, whole)))
        no_prof = [f for f in funds if f["t"] not in pfunds]
        say("universe funds ETF Global has no profile for: %d, %s; with an asset class all the same: %d" % (len(no_prof), bn(sum(f.get("aum") or 0 for f in no_prof)), sum(1 for f in no_prof if f.get("cls"))))
        say("asset classes as published: %s" % dict(Counter(f.get("cls") for f in funds).most_common(12)))

        # ------------------------------------------------------------------------------- 7. issuers' own pages
        r.section("7. Issuers' own pages: do they print shares outstanding and net assets a day")
        for label, t, url in PAGES:
            st, raw = fetch(url, headers={"Referer": url.split("/", 3)[0] + "//" + url.split("/", 3)[2] + "/", "Origin": "https://www.nasdaq.com"} if "nasdaq.com" in url else None)
            body = raw.decode("utf-8", "replace")
            if st != 200 or not body:
                say("  %-26s %-5s HTTP %s (%d bytes)" % (label, t, st, len(raw)))
                continue
            try:
                doc = json.loads(body)
                found = []

                def walk(node, path=""):
                    if isinstance(node, dict):
                        for k, v in node.items():
                            p = path + "." + k if path else k
                            if re.search(r"share|asset|outstanding|aum|nav|asof|date", k, re.I) and not isinstance(v, (dict, list)):
                                found.append("%s=%s" % (p, str(v)[:28]))
                            walk(v, p)
                    elif isinstance(node, list) and node:
                        walk(node[0], path + "[0]")
                walk(doc)
                say("  %-26s %-5s HTTP 200, a document (%d bytes): %s" % (label, t, len(raw), found[:22]))
            except ValueError:
                flat = re.sub(r"\s+", " ", htmllib.unescape(re.sub(r"<(script|style)\b.*?</\1>", " ", body, flags=re.S | re.I)))
                flat = re.sub(r"<[^>]+>", " ", flat)
                flat = re.sub(r"\s+", " ", flat)
                seen = []
                for phrase in ("Shares Outstanding", "Outstanding Shares", "Net Assets", "Total Net Assets", "Assets Under Management", "Fund Net Assets", "NAV"):
                    m = re.search(re.escape(phrase) + r"(.{0,70})", flat, re.I)
                    if m:
                        seen.append("%s ->%s" % (phrase, m.group(1)[:70]))
                in_script = [p for p in ("sharesOutstanding", "SharesOutstanding", "shares_outstanding", "netAssets", "totalNetAssets", "NetAssets", "aum") if p in body]
                say("  %-26s %-5s HTTP 200, a page (%d bytes): %s; names in its scripts: %s" % (label, t, len(raw), seen[:5] or "none of the phrases", in_script or "none"))
        r.kv(funds=len(funds), assets_bn=round(whole / 1e9), etf_global_funds=len(etfg), etf_global_bn=round(aum_src["etfg"] / 1e9), issuer_bn=round(aum_src["issuer"] / 1e9), sample=len(gaps))


if __name__ == "__main__":
    main()
