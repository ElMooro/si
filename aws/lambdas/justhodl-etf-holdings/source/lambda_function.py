"""justhodl-etf-holdings - what every US-listed fund holds, line by line, and what it bought and sold.

Khalid, 2026-12-15: "Anything to track institutional foot print and what they buying and what their selling and etf
composition etc. I always want to be aligned to smart money" ... "Add ETF holdings".

Reads the warehouse only (no provider is asked):
  * data/warm/etf-universe/holdings/<FUND>.json.gz   every line of each fund's newest holdings file, as justhodl-etf-universe
                                                      keeps it (the issuers' own files, FMP's whole-universe file), with the
                                                      issuer's previous publication where the issuer file carries it
  * data/etf-universe/funds.json, stocks.json        the fund table (issuer, active, leverage, net assets) and every
                                                      stock's sector and shares in funds

Keeps, in data/warm/etf-holdings/h/<FUND>.json.gz, every publication of the last 10 days and the last of each month for
40 months, so each fund's "what it did" can be read against its previous file, about a month, a quarter and a year back.

Publishes:
  data/etf-holdings.json              headline: what active funds bought and sold most, new positions, the S&P 500 funds
  data/etf-holdings/funds.json        one row per fund: lines, concentration, largest sector, overlap with SPY, buys and cuts
  data/etf-holdings/stocks.json       one row per US stock: funds holding it, what funds (and active funds) bought or sold
  data/etf-holdings/f/<FUND>.json     a fund: every line, sector mix against the S&P 500, what it added and cut, weights
                                      over time, the funds it overlaps most
  data/etf-holdings/s/<TICKER>.json   a stock: every fund holding it and what each did

A fund's buys and cuts are flow-adjusted (eh_build.diff): what money coming in or going out made it buy in proportion is
taken out, so what is left is the fund's own decision. No published document carries a security identifier. It starts
nothing. Events: {} | {"dry_run": true} | {"only": ["SPY", ...]} (a dry run over a few funds)
"""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
import re
import threading
import time

import boto3
from botocore.config import Config

import eh_build as B

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT = "data/etf-holdings"
HEAD_KEY = OUT + ".json"
FUNDS_KEY = OUT + "/funds.json"
STOCKS_KEY = OUT + "/stocks.json"
WARM = "data/warm/etf-holdings/"
HIST = WARM + "h/%s.json.gz"
STATE_KEY = WARM + "_state/state.json.gz"
LINES = "data/warm/etf-universe/holdings/%s.json.gz"
U_FUNDS = "data/etf-universe/funds.json"
U_STOCKS = "data/etf-universe/stocks.json"
NOT_A_HOLDING = ("Cash", "Swaps, futures and options")   # what a fund's money sits in, not what it chose to own
PEERS = 500                    # the largest unleveraged funds with stock lines: what each fund's overlap is read against
PEER_LINES = 300               # a peer's largest lines read for overlap
OWN_LINES = 400                # a fund's largest lines read for overlap
OVERLAP_SHOWN = 25
SHOWN_LINES = 5000
WEIGHT_HISTORY = 10            # the largest lines whose weight is drawn over time
BOARD = 60
THREADS = 48

_S3 = None
_LOCK = threading.Lock()


def s3():
    global _S3
    if _S3 is None:
        _S3 = boto3.client("s3", config=Config(retries={"max_attempts": 4, "mode": "standard"}, max_pool_connections=THREADS + 8))
    return _S3


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def get_json(key, default=None):
    try:
        body = s3().get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    except Exception:                         # noqa: BLE001
        return default
    if body[:2] == b"\x1f\x8b":
        body = gzip.decompress(body)
    return json.loads(body)


def pack(doc, gz=False):
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    basis = json.dumps({k: v for k, v in doc.items() if k != "generated_at"}, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return (gzip.compress(body, 6) if gz else body), hashlib.sha1(basis).hexdigest()[:14]


def put(key, body, cache="max-age=300"):
    extra = {"ContentEncoding": "gzip"} if key.endswith(".gz") else {}
    s3().put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache, **extra)


def safe(t):
    return re.sub(r"[^A-Z0-9.\-]", "_", str(t).upper())[:24]


def r0(x):
    return None if x is None else int(round(x))


def r2(x):
    return None if x is None else round(x, 2)


def r4(x):
    return None if x is None else round(x, 4)


def table(doc):
    cols = (doc or {}).get("columns") or []
    return [dict(zip(cols, r)) for r in (doc or {}).get("rows") or []]


class Writer:
    """Writes a document only when it differs from what was last written (by a hash kept in the state file)."""

    def __init__(self, hashes, dry):
        self.old, self.new, self.dry = hashes, {}, dry
        self.n, self.bytes = 0, 0

    def write(self, key, doc, gz=False, cache="max-age=1800"):
        body, mark = pack(doc, gz)
        with _LOCK:
            self.new[key] = mark
            if self.old.get(key) == mark:
                return
            self.n += 1
            self.bytes += len(body)
        if not self.dry:
            put(key, body, cache)


# ------------------------------------------------------------------------------------------------------------ a fund
def fund_lines(t):
    doc = get_json(LINES % safe(t))
    if not doc or not doc.get("rows"):
        return None, []
    return doc, B.lines_of(doc)


def weights_by_ticker(lines, cap):
    """{US ticker: weight %} of a fund's largest stock lines."""
    out = {}
    for ln in sorted((x for x in lines if x[7] and x[1] and x[3] and x[3] > 0 and x[6] not in NOT_A_HOLDING), key=lambda x: -x[3]):
        if ln[1] in out:
            out[ln[1]] += ln[3]
            continue
        if len(out) >= cap:
            break
        out[ln[1]] = ln[3]
    return out


def change_doc(d, since, shown):
    if not d:
        return None
    return {"since": since, "scale": d["scale"], "n": d["n"], "kinds": d["kinds"], "splits": d["splits"], "bought_usd": d["bought_usd"], "sold_usd": d["sold_usd"],
            "columns": ["ticker", "name", "shares_now", "shares_before", "shares_change", "decision_shares", "decision_usd", "weight_now", "weight_before", "kind"],
            "lines": [[x[0] if x[10] else None, x[1] if x[10] else ("%s (%s)" % (x[1], x[0]) if x[1] and x[1] != x[0] else (x[1] or x[0])),
                       r4(x[2]), r4(x[3]), r4(x[4]), r4(x[5]), r0(x[6]), r4(x[7]), r4(x[8]), x[9]] for x in d["lines"][:shown]]}


def one_fund(f, ctx):
    """Reads one fund, keeps its history, writes its page document. Returns what the stock side and the tables need."""
    t = f["t"]
    doc, lines = fund_lines(t)
    if not lines:
        return None
    as_of = doc.get("as_of")
    names = {}
    for ln in lines:
        names.setdefault(ln[0], ln[2] or ln[1])
    snap = B.snapshot([ln for ln in lines if ln[6] not in NOT_A_HOLDING])
    hist = get_json(HIST % safe(t)) or {}
    snaps = hist.get("snaps") or []
    for sn in snaps:                                                     # a seeded file (no weights) keeps only lines still held
        if sn.get("q") and all(v[1] is None for v in sn["q"].values()):
            sn["q"] = {k: v for k, v in sn["q"].items() if k in snap}
    for k, n in (hist.get("names") or {}).items():                       # a line it has since sold out keeps its name
        names.setdefault(k, n)

    prev = doc.get("prev") or {}
    if not snaps and prev.get("as_of") and prev.get("q") and as_of and prev["as_of"] < as_of:   # the issuer's previous file seeds the history
        seen = Counter(ln[7] for ln in lines)                             # a key two lines share (a stock and a cash line) is not seeded
        snaps = [{"as_of": prev["as_of"], "q": {k: [q, None, None, snap.get(k, [None, None, None, 0])[3]] for k, q in prev["q"].items()
                                                if q is not None and seen.get(k, 0) < 2 and k in snap}}]   # only lines it still holds: the
                                                                                                         # previous file's other lines carry no class
    snaps = B.keep(snaps, as_of, snap)
    changes = {}
    for name, back in B.WINDOWS:
        then = B.then_of(snaps, as_of, back)
        if then:
            for k in then["q"]:
                if k not in names:
                    names[k] = ((ctx.get("smeta") or {}).get(k) or {}).get("n") or k
        d = B.diff(snap, then["q"], names) if then else None
        if d:
            changes[name] = (then["as_of"], d)
    mix = B.mix(lines, ctx["secmap"])
    top10, eff = B.concentration(lines)
    own = weights_by_ticker(lines, OWN_LINES)
    acc, cnt = B.overlap(own, ctx["inverse"], len(ctx["peers"]))
    ovl = sorted(((acc[j], cnt[j], j) for j in range(len(acc)) if cnt[j] and ctx["peers"][j] != t), reverse=True)
    spy_ovl = None
    if ctx["spy_w"]:
        spy_ovl = sum(min(w, ctx["spy_w"].get(k, 0.0)) for k, w in own.items())
    tilt = B.tilt(mix, ctx["spy_mix"]) if ctx["spy_mix"] and t != B.BENCH else []
    top_keys = [ln[0] for ln in sorted(lines, key=lambda x: -(x[3] or 0.0)) if ln[6] not in NOT_A_HOLDING][:WEIGHT_HISTORY]
    whist = {"dates": [s["as_of"] for s in snaps], "lines": [[k, names.get(k), [r4((s["q"].get(k) or [None, None])[1]) for s in snaps]] for k in top_keys]}
    meta = ctx["funds"]
    page = {
        "schema": "etf-holdings-fund.v1", "generated_at": ctx["generated"], "t": t, "name": f.get("name"), "issuer": f.get("issuer"), "cls": f.get("cls"),
        "active": f.get("active"), "lev": f.get("lev"), "aum": f.get("aum"), "as_of": as_of, "source": doc.get("source"), "n_lines": len(lines),
        "top10_pct": top10, "effective_lines": eff,
        "holdings": {"columns": ["ticker", "name", "weight_pct", "shares", "value_usd", "what_the_line_is", "sector"],
                     "rows": [[ln[1] if ln[7] else None, ln[2] if ln[7] or not ln[1] else "%s (%s)" % (ln[2], ln[1]) if ln[2] else ln[1], r4(ln[3]), r4(ln[4]), r0(ln[5]), ln[6],
                               B.sector_of(ln, ctx["secmap"]) if ln[7] and ln[1] else None] for ln in sorted(lines, key=lambda x: -(x[3] or 0.0))[:SHOWN_LINES]]},
        "mix_columns": ["sector or what the lines are", "share_pct"], "mix": mix,
        "tilt_columns": ["sector", "fund_pct", "sp500_pct", "difference"], "tilt": tilt,
        "changes": {name: change_doc(d, since, B.TOP_CHANGES if name == "last" else 60) for name, (since, d) in changes.items()},
        "weights_over_time": whist,
        "kept": len(snaps), "kept_from": snaps[0]["as_of"] if snaps else None,
        "overlap_columns": ["fund", "name", "overlap_pct", "shared_lines", "aum"],
        "overlap": [[B.BENCH, (meta.get(B.BENCH) or {}).get("name"), r2(spy_ovl), None, (meta.get(B.BENCH) or {}).get("aum")]] if spy_ovl is not None and t != B.BENCH else [],
        "notes": ["What a fund added or cut is its own decision: what money coming in or going out made it buy or sell in proportion is taken out.",
                  "Overlap is the sum, over the stocks both funds hold, of the smaller of the two weights, over each fund's largest %d stock lines and the %d largest unleveraged funds." % (OWN_LINES, PEERS),
                  "History is kept from each fund's own holdings files from December 2026 on."]}
    for a, c, j in ovl[:OVERLAP_SHOWN]:
        p = ctx["peers"][j]
        if p == B.BENCH:
            continue
        page["overlap"].append([p, (meta.get(p) or {}).get("name"), r2(a), c, (meta.get(p) or {}).get("aum")])
    ctx["writer"].write("%s/f/%s.json" % (OUT, safe(t)), page)
    kept_keys = set(k for sn in snaps for k in sn["q"])
    ctx["writer"].write(HIST % safe(t), {"t": t, "version": B.VERSION, "snaps": snaps, "names": {k: names[k] for k in sorted(kept_keys) if names.get(k)}}, gz=True, cache="no-cache")

    # what the stock side needs: (ticker, weight, shares, value) of each US line, and what the fund did in each
    held = {}
    for ln in lines:
        if ln[7] and ln[1] and ln[6] not in NOT_A_HOLDING:
            h = held.get(ln[1])
            held[ln[1]] = [ln[3] or 0.0, ln[4] or 0.0, ln[5] or 0.0] if h is None else [h[0] + (ln[3] or 0.0), h[1] + (ln[4] or 0.0), h[2] + (ln[5] or 0.0)]
    did = {}
    for name in ("last", "m1"):
        if name in changes:
            did[name] = {x[0]: (x[9], x[6]) for x in changes[name][1]["lines"] if x[10]}
    last = changes.get("last")
    m1 = changes.get("m1")
    sec1 = mix[0] if mix else (None, None)
    row = {"t": t, "name": f.get("name"), "issuer": f.get("issuer"), "cls": f.get("cls"), "active": f.get("active"), "lev": f.get("lev"), "aum": r0(f.get("aum")),
           "as_of": as_of, "src": doc.get("source"), "lines": len(lines), "top10": top10, "eff": eff, "sector": sec1[0], "sector_pct": sec1[1], "ovl_spy": r2(spy_ovl),
           "since": last[0] if last else None, "added": (last[1]["kinds"].get("added", 0) + last[1]["kinds"].get("new", 0)) if last else None,
           "cut": (last[1]["kinds"].get("cut", 0) + last[1]["kinds"].get("closed", 0)) if last else None, "bought": last[1]["bought_usd"] if last else None,
           "sold": last[1]["sold_usd"] if last else None, "m1_since": m1[0] if m1 else None, "m1_bought": m1[1]["bought_usd"] if m1 else None,
           "m1_sold": m1[1]["sold_usd"] if m1 else None, "kept": len(snaps)}
    new_pos = [[t, x[0], x[1], r0(x[6])] for x in (last[1]["lines"] if last else []) if x[9] == "new" and x[10] and x[6]][:10]
    return {"row": row, "held": held, "did": did, "new": new_pos, "as_of": as_of}


# ------------------------------------------------------------------------------------------------------------ the run
def build(event, log, generated, writer):
    funds = [f for f in table(get_json(U_FUNDS)) if f.get("current") and (f.get("n_hold") or 0) > 0]
    stocks = table(get_json(U_STOCKS))
    if not funds or not stocks:
        return {"error": "justhodl-etf-universe's fund or stock table could not be read"}
    only = set(event.get("only") or [])
    meta = {f["t"]: f for f in funds}
    secmap = {s["t"]: s.get("sec") for s in stocks if s.get("t") and s.get("sec")}
    smeta = {s["t"]: s for s in stocks if s.get("t")}
    log.append("%d funds with holdings, %d stocks with a sector" % (len(funds), len(secmap)))

    # the benchmark and the peers overlap is read against
    _d, spy_lines = fund_lines(B.BENCH)
    spy_mix = B.mix(spy_lines, secmap) if spy_lines else []
    spy_w = weights_by_ticker(spy_lines, OWN_LINES) if spy_lines else {}
    peer_rows = [f for f in funds if not f.get("lev") and f.get("cls") in ("Equity", None) and (f.get("aum") or 0) > 0]
    peer_rows = B.fund_order(peer_rows)[:PEERS]
    with ThreadPoolExecutor(THREADS) as ex:
        peer_lines = list(ex.map(lambda f: fund_lines(f["t"])[1], peer_rows))
    peers, inverse = [], defaultdict(list)
    for f, lines in zip(peer_rows, peer_lines):
        w = weights_by_ticker(lines, PEER_LINES)
        if not w:
            continue
        j = len(peers)
        peers.append(f["t"])
        for k, v in w.items():
            inverse[k].append((j, v))
    del peer_lines
    log.append("benchmark %s: %d sectors; %d peers for overlap" % (B.BENCH, len(spy_mix), len(peers)))
    ctx = {"secmap": secmap, "spy_mix": spy_mix, "spy_w": spy_w, "peers": peers, "inverse": inverse, "funds": meta, "generated": generated, "writer": writer, "smeta": smeta}

    todo = [f for f in funds if not only or f["t"] in only]
    rows, new_pos, as_ofs = [], [], Counter()
    by_stock = defaultdict(list)        # ticker -> [fund, weight, shares, value, last kind, last $, month $]
    failures, dates = 0, {}
    with ThreadPoolExecutor(THREADS) as ex:
        for f, res in zip(todo, ex.map(lambda f: safe_one(f, ctx), todo)):
            if res is None:
                continue
            if res == "error":
                failures += 1
                continue
            rows.append(res["row"])
            new_pos += res["new"]
            as_ofs[(res["as_of"] or "")[:7]] += 1
            dates[f["t"]] = res["as_of"]
            last, m1 = res["did"].get("last") or {}, res["did"].get("m1") or {}
            for k, (w, q, mv) in res["held"].items():
                lk = last.get(k)
                mk = m1.get(k)
                by_stock[k].append((f["t"], w, q, mv, lk[0] if lk else None, lk[1] if lk else None, mk[1] if mk else None))
            for k in set(last) | set(m1):          # what a fund closed out of is not among its lines any more
                if k in res["held"]:
                    continue
                lk, mk = last.get(k), m1.get(k)
                by_stock[k].append((f["t"], 0.0, 0.0, 0.0, lk[0] if lk else None, lk[1] if lk else None, mk[1] if mk else None))
    log.append("%d funds read, %d could not be read" % (len(rows), failures))
    return {"funds": rows, "by_stock": by_stock, "new": new_pos, "meta": meta, "smeta": smeta, "as_ofs": as_ofs, "dates": dates, "failures": failures, "only": bool(only)}


def safe_one(f, ctx):
    try:
        return one_fund(f, ctx)
    except Exception as e:                    # noqa: BLE001  one fund's odd file never stops the rest
        print(json.dumps({"fund": f.get("t"), "error": str(e)[:200]}))
        return "error"


def stock_side(res, writer, generated):
    meta, smeta = res["meta"], res["smeta"]
    first = {t: i for i, t in enumerate(B.SP500)}
    rows = []
    for k, hs in res["by_stock"].items():
        m = smeta.get(k)
        if not m or m.get("etf"):
            continue
        held = [h for h in hs if h[2] > 0]
        act = [h for h in hs if (meta.get(h[0]) or {}).get("active")]
        def net(xs, i):
            v = [h[i] for h in xs if h[i] is not None]
            return r0(sum(v)) if v else None
        sh = sum(h[2] for h in held)
        row = {"t": k, "n": m.get("n"), "sec": m.get("sec"), "funds": len(held), "val": r0(sum(h[3] for h in held)), "sh": r0(sh), "out": m.get("out"),
               "added": sum(1 for h in hs if h[4] in ("new", "added")), "cut": sum(1 for h in hs if h[4] in ("cut", "closed")),
               "net": net(hs, 5), "net_m1": net(hs, 6), "a_funds": sum(1 for h in act if h[2] > 0), "a_net": net(act, 5), "a_net_m1": net(act, 6),
               "a_added_m1": sum(1 for h in act if h[6] and h[6] > 0), "a_cut_m1": sum(1 for h in act if h[6] and h[6] < 0)}
        rows.append(row)
        order = sorted(hs, key=lambda h: (0, first[h[0]]) if h[0] in first else (1, -h[3]))
        writer.write("%s/s/%s.json" % (OUT, safe(k)), {
            "schema": "etf-holdings-stock.v1", "generated_at": generated, "t": k, "name": m.get("n"), "sector": m.get("sec"), **{x: row[x] for x in ("funds", "val", "sh", "out", "added", "cut", "net", "net_m1", "a_funds", "a_net", "a_net_m1", "a_added_m1", "a_cut_m1")},
            "columns": ["fund", "name", "issuer", "active", "weight_pct", "shares", "value_usd", "last_kind", "last_decision_usd", "month_decision_usd", "fund_as_of"],
            "rows": [[h[0], (meta.get(h[0]) or {}).get("name"), (meta.get(h[0]) or {}).get("issuer"), (meta.get(h[0]) or {}).get("active"), r4(h[1]), r0(h[2]), r0(h[3]),
                      h[4], r0(h[5]), r0(h[6]), res["dates"].get(h[0]) or (meta.get(h[0]) or {}).get("as_of")] for h in order],
            "notes": ["A fund's decision is flow-adjusted: what money coming in or going out made it buy or sell in proportion is taken out.",
                      "Last is each fund's newest holdings file against its previous one; month is against its file about a month before."]})
    return rows


def headline(res, stocks, generated, run_s):
    funds = res["funds"]
    win = "month" if any(s.get("a_net_m1") or s.get("net_m1") for s in stocks) else "last"   # month boards once a month of files is kept
    ak, nk = ("a_net_m1", "net_m1") if win == "month" else ("a_net", "net")
    act = [s for s in stocks if s.get(ak)]
    alls = [s for s in stocks if s.get(nk)]
    pick = lambda xs, key, rev: sorted(xs, key=lambda s: s[key], reverse=rev)[:BOARD]
    scols = ["t", "n", "sec", "funds", "val", "a_funds", "a_net", "a_net_m1", "a_added_m1", "a_cut_m1", "net", "net_m1"]
    board = lambda xs: {"columns": scols, "rows": [[s.get(c) for c in scols] for s in xs]}
    meta = res["meta"]
    act_new = sorted((n for n in res["new"] if (meta.get(n[0]) or {}).get("active")), key=lambda n: -(n[3] or 0))[:BOARD]
    fb, fs = ("m1_bought", "m1_sold") if win == "month" else ("bought", "sold")
    act_funds = sorted((f for f in funds if f.get("active") and f.get("cls") == "Equity" and (f.get(fb) or f.get(fs))),
                       key=lambda f: -((f.get(fb) or 0) + (f.get(fs) or 0)))[:BOARD]
    fcols = ["t", "name", "issuer", "aum", "as_of", "m1_since", "m1_bought", "m1_sold", "since", "bought", "sold"]
    sp = [f for f in funds if f["t"] in B.SP500]
    sp = sorted(sp, key=lambda f: B.SP500.index(f["t"]))
    return {"schema": "etf-holdings.v1", "generated_at": generated, "version": B.VERSION, "run_seconds": run_s,
            "funds": len(funds), "stocks": len(stocks), "lines": sum(f["lines"] for f in funds), "with_changes": sum(1 for f in funds if f.get("since")),
            "with_month": sum(1 for f in funds if f.get("m1_since")), "n_active": sum(1 for f in funds if f.get("active")),
            "holdings_month": dict(sorted(res["as_ofs"].items(), reverse=True)), "sources": dict(Counter(f.get("src") for f in funds)),
            "sp500": [{c: f.get(c) for c in ("t", "name", "aum", "as_of", "lines", "top10", "since", "bought", "sold", "m1_bought", "m1_sold")} for f in sp],
            "boards_window": win,
            "active_bought": board(pick([s for s in act if s[ak] > 0], ak, True)),
            "active_sold": board(pick([s for s in act if s[ak] < 0], ak, False)),
            "all_bought": board(pick([s for s in alls if s[nk] > 0], nk, True)),
            "all_sold": board(pick([s for s in alls if s[nk] < 0], nk, False)),
            "active_new_columns": ["fund", "ticker", "name", "usd"], "active_new": act_new,
            "active_funds_columns": fcols, "active_funds": [[f.get(c) for c in fcols] for f in act_funds],
            "notes": ["Active funds are the ones their own profiles call actively managed: their buys and cuts are a manager's choice.",
                      "Every buy and cut is flow-adjusted: what money coming in or going out made a fund buy or sell in proportion is taken out.",
                      "Boards add each fund's decisions against its holdings file about a month before, in dollars at today's prices; until a month of files is kept they use each fund's newest file against its previous one.",
                      "History is kept from each fund's own holdings files; the issuers do not publish older daily files."]}


def run(event, context):
    t0 = time.time()
    dry = bool(event.get("dry_run") or event.get("only"))
    log = []
    generated = now_iso()
    state = get_json(STATE_KEY) or {}
    writer = Writer(dict(state.get("hashes") or {}), dry)
    res = build(event, log, generated, writer)
    if res.get("error"):
        return {"ok": False, "reason": res["error"], "notes": log}
    stocks = stock_side(res, writer, generated) if not res["only"] else []
    summary = {"ok": True, "dry_run": dry, "funds": len(res["funds"]), "stocks": len(stocks), "failures": res["failures"], "notes": log}
    if res["only"]:
        summary.update(rows=res["funds"], seconds=round(time.time() - t0, 1), documents_changed=writer.n)
        return summary
    fcols = ["t", "name", "issuer", "cls", "active", "lev", "aum", "as_of", "src", "lines", "top10", "eff", "sector", "sector_pct", "ovl_spy", "since", "added", "cut",
             "bought", "sold", "m1_since", "m1_bought", "m1_sold", "kept"]
    scols = ["t", "n", "sec", "funds", "val", "sh", "out", "added", "cut", "net", "net_m1", "a_funds", "a_net", "a_net_m1", "a_added_m1", "a_cut_m1"]
    writer.write(FUNDS_KEY, {"schema": "etf-holdings-funds.v1", "generated_at": generated, "columns": fcols,
                             "rows": [[f.get(c) for c in fcols] for f in B.fund_order(res["funds"])]}, cache="max-age=300")
    writer.write(STOCKS_KEY, {"schema": "etf-holdings-stocks.v1", "generated_at": generated, "columns": scols,
                              "rows": [[s.get(c) for c in scols] for s in sorted(stocks, key=lambda s: -(s["val"] or 0))]}, cache="max-age=300")
    head = headline(res, stocks, generated, round(time.time() - t0, 1))
    head["documents_changed"] = writer.n
    body, _m = pack(head)
    if not dry:
        put(HEAD_KEY, body)                                               # the headline last: it names the others
        state.update(hashes=writer.new, updated_at=generated, version=B.VERSION)
        put(STATE_KEY, pack(state, gz=True)[0], "no-cache")
    summary.update(documents_changed=writer.n, bytes_changed=writer.bytes, seconds=round(time.time() - t0, 1),
                   boards={k: len(head[k]["rows"]) for k in ("active_bought", "active_sold", "all_bought", "all_sold")}, active_new=len(head["active_new"]))
    return summary


def lambda_handler(event, context):
    out = run(event or {}, context)
    print(json.dumps({k: v for k, v in out.items() if k != "rows"}, default=str)[:6000])
    return out
