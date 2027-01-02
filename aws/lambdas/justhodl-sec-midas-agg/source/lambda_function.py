"""justhodl-sec-midas-agg 1.0.2 - market-wide daily series from the SEC's MIDAS market structure files.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart. justhodl-sec-midas
banks the SEC's quarterly "individual security and exchange" files verbatim (data/warm/sec-midas/raw/*.zip, one row per
security per exchange per day since 2012). Those rows are per security; this engine adds them up into daily series anyone
can chart:

  GROUPS   every security, stocks, ETFs, each exchange, and stocks by market-cap decile (the file's own McapRank)
  MEASURES every count and volume column the file carries (summed), plus the SEC's own ratios: cancel-to-trade,
           odd-lot rate, hidden (off-book) rate, trade-to-order volume, odd-lot volume share, hidden volume share
  FILES    data/warm/sec-midas-agg/q/<year>_q<n>.json.gz   one quarter's sums by group and day (built once per zip ETag)
           data/sec-midas-agg/series.json.gz              every series, whole history (read by provider series as "sec-midas")
           data/sec-midas-agg.json                        summary: quarters, groups, latest day's readings
           data/warm/sec-midas-agg/_state.json            lease and the ETag of each quarter done
  CHAIN    one run at a time; continues itself (chain_guard) while zips are left; daily schedule picks up new quarters

Newer files (2023 on) open with a title line ("MAR User Data") above the header, and a zip may carry a read-me member: the
header is looked for in the first 40 lines, and members without one are skipped (1.0.1); zips held inside the quarter zip (2012 Q1, 2014 Q1) are read too (1.0.2).

Columns are read from each file's own header (names compared without spaces, case or the "('000)" thousands mark), so a
renamed or added column is carried, not dropped.
"""
import csv
import gzip
import io
import json
import os
import re
import time
import zipfile
from datetime import datetime, timezone

import chain_guard  # bounded self-continuation (aws/shared)

ENGINE = "justhodl-sec-midas-agg"
VERSION = "1.0.2"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
RAW = "data/warm/sec-midas/raw/"
ROOT = "data/warm/sec-midas-agg/"
STATE = ROOT + "_state.json"
QDIR = ROOT + "q/"
SERIES = "data/sec-midas-agg/series.json.gz"
SUMMARY = "data/sec-midas-agg.json"
BUDGET_S = int(os.environ.get("MIDAS_AGG_BUDGET_S", "820") or 820)
SOURCE = "U.S. Securities and Exchange Commission, MIDAS market structure metrics (individual security and exchange)"
LINK = "https://www.sec.gov/data-research/sec-markets-data/market-structure-data-security-exchange"
_t0 = [time.time()]
_s3 = [None]

ID_COLS = {"date", "exchange", "security", "ticker", "type", "securitytype"}
RANK_RE = re.compile(r"rank$")
QRE = re.compile(r"individual_security_exchange_(\d{4})_q([1-4])\.zip$")

# ratios the SEC itself publishes, from summed columns: (id, name, unit, numerator, denominator, scale)
RATIOS = [
    ("cancel_to_trade", "Cancel-to-trade ratio", "ratio", "cancels", "littrades", 1.0),
    ("odd_lot_rate", "Odd-lot rate (share of trades)", "%", "oddlots", "littrades", 100.0),
    ("hidden_rate", "Hidden rate (share of trades executed off the visible book)", "%", "hidden", "tradesforhidden", 100.0),
    ("trade_to_order_vol", "Trade-to-order volume ratio", "%", "litvol", "ordervol", 100.0),
    ("odd_lot_vol_rate", "Odd-lot volume share", "%", "oddlotvol", "litvol", 100.0),
    ("hidden_vol_rate", "Hidden volume share", "%", "hiddenvol", "tradevolforhidden", 100.0),
]
NAMES = {
    "cancels": ("Cancels", "orders"), "littrades": ("Lit trades", "trades"), "oddlots": ("Odd-lot trades", "trades"),
    "hidden": ("Hidden trades", "trades"), "tradesforhidden": ("Trades (hidden-rate base)", "trades"),
    "ordervol": ("Order volume", "thousand shares"), "tradevol": ("Trade volume", "thousand shares"),
    "litvol": ("Lit trade volume", "thousand shares"), "oddlotvol": ("Odd-lot volume", "thousand shares"),
    "hiddenvol": ("Hidden volume", "thousand shares"), "tradevolforhidden": ("Trade volume (hidden-rate base)", "thousand shares"),
}


def s3():
    if _s3[0] is None:
        import boto3
        _s3[0] = boto3.client("s3", region_name="us-east-1")
    return _s3[0]


def left():
    return BUDGET_S - (time.time() - _t0[0])


def now():
    return datetime.now(timezone.utc)


def jget(key):
    try:
        b = s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if key.endswith(".gz"):
        b = gzip.decompress(b)
    return json.loads(b)


def jput(key, obj, gz=False):
    b = json.dumps(obj, separators=(",", ":"), default=str).encode()
    kw = {"ContentType": "application/json"}
    if gz or key.endswith(".gz"):
        b = gzip.compress(b, 6)
        kw = {"ContentType": "application/json", "ContentEncoding": "gzip"} if not key.endswith(".gz") else {"ContentType": "application/gzip"}
    s3().put_object(Bucket=BUCKET, Key=key, Body=b, **kw)


def norm(col):
    c = re.sub(r"\(\s*'?000\s*\)", "", str(col))
    return re.sub(r"[^a-z0-9]", "", c.lower())


def iso(d):
    d = str(d).strip()
    if re.fullmatch(r"\d{8}", d):
        return "%s-%s-%s" % (d[:4], d[4:6], d[6:])
    m = re.fullmatch(r"(\d{1,2})/(\d{1,2})/(\d{4})", d)
    if m:
        return "%s-%02d-%02d" % (m.group(3), int(m.group(1)), int(m.group(2)))
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}.*", d):
        return d[:10]
    return None


def num(v):
    if v is None:
        return 0.0
    v = v.strip().replace(",", "")
    if not v or v in ("-", "NA", "N/A", "null"):
        return 0.0
    try:
        return float(v)
    except ValueError:
        return 0.0


def slug(s):
    return re.sub(r"[^a-z0-9]+", "-", str(s).lower()).strip("-") or "x"


def aggregate(rows_iter):
    """rows_iter yields lists (first item = header). Returns (cols, {group: {date: [sums...]}}) with groups
    all, type:<t>, ex:<exchange>, mcap:<rank> (stocks only)."""
    it = iter(rows_iter)
    first = None
    for _ in range(40):                           # title lines may sit above the header
        header = next(it, None)
        if header is None:
            break
        first = first or header
        if {"date", "exchange"} <= {norm(h) for h in header}:
            break
    else:
        header = None
    if header is None or not {"date", "exchange"} <= {norm(h) for h in header}:
        raise ValueError("no Date/Exchange column in header %s" % (first or [])[:8])
    keys = [norm(h) for h in header]
    pos = {k: i for i, k in enumerate(keys)}
    di = pos.get("date")
    ei = pos.get("exchange")
    ti = pos.get("security") if "security" in pos else pos.get("type", pos.get("securitytype"))
    mi = pos.get("mcaprank")
    if di is None or ei is None:
        raise ValueError("no Date/Exchange column in header %s" % header[:8])
    numi = [i for i, k in enumerate(keys) if k and k not in ID_COLS and not RANK_RE.search(k)]
    cols = [keys[i] for i in numi]
    base = {}                                     # (date, exchange, type, mcap) -> sums
    n = len(numi)
    for row in it:
        if len(row) <= di:
            continue
        d = row[di]
        k = (d, row[ei] if ei < len(row) else "", row[ti] if ti is not None and ti < len(row) else "", row[mi] if mi is not None and mi < len(row) else "")
        acc = base.get(k)
        if acc is None:
            acc = base[k] = [0.0] * n
        for j in range(n):
            i = numi[j]
            if i < len(row):
                v = row[i]
                if v:
                    try:
                        acc[j] += float(v)
                    except ValueError:
                        try:
                            acc[j] += num(v)
                        except Exception:  # noqa: BLE001
                            pass
    out = {}

    def add(g, d, acc):
        gd = out.setdefault(g, {})
        cur = gd.get(d)
        if cur is None:
            gd[d] = list(acc)
        else:
            for j in range(n):
                cur[j] += acc[j]
    for (d, ex, ty, mc), acc in base.items():
        day = iso(d)
        if not day:
            continue
        add("all", day, acc)
        if ty:
            add("type:" + ty.strip(), day, acc)
        if ex:
            add("ex:" + ex.strip(), day, acc)
        if mc and ty.strip().lower() == "stock":
            try:
                add("mcap:%d" % int(float(mc)), day, acc)
            except ValueError:
                pass
    return cols, out


def _members(z, prefix="", depth=0):
    """(name, open file) for every csv/txt member, inside zips held in the zip too (2012 Q1 and 2014 Q1 hold one zip per month)."""
    names = z.namelist()
    data = [nm for nm in names if nm.lower().endswith((".csv", ".txt"))]
    inner = [nm for nm in names if nm.lower().endswith(".zip")]
    if not data and not inner:
        data = names
    for nm in data:
        with z.open(nm) as f:
            yield prefix + nm, f
    if depth < 2:
        for nm in inner:
            with zipfile.ZipFile(io.BytesIO(z.read(nm))) as z2:
                yield from _members(z2, prefix + nm + "/", depth + 1)


def read_zip(path):
    with zipfile.ZipFile(path) as z:
        cols, groups, skipped = None, {}, []
        for nm, f in _members(z):
            if True:
                try:
                    c, g = aggregate(csv.reader(io.TextIOWrapper(f, encoding="utf-8", errors="replace", newline="")))
                except ValueError as e:              # a read-me or a member without the data header
                    skipped.append("%s: %s" % (nm, e))
                    continue
            if cols is None:
                cols = c
            if c != cols:                      # a second member with other columns: line them up by name
                idx = [c.index(x) if x in c else None for x in cols]
                g = {gk: {d: [v[i] if i is not None else 0.0 for i in idx] for d, v in gv.items()} for gk, gv in g.items()}
            for gk, gv in g.items():
                tgt = groups.setdefault(gk, {})
                for d, v in gv.items():
                    if d in tgt:
                        tgt[d] = [a + b for a, b in zip(tgt[d], v)]
                    else:
                        tgt[d] = v
        if cols is None and skipped:
            raise ValueError("; ".join(skipped)[:300])
        return cols or [], groups


def group_name(g):
    if g == "all":
        return "All securities", "all", "Every security"
    kind, _, v = g.partition(":")
    if kind == "type":
        return {"stock": "Stocks", "etf": "ETFs"}.get(v.lower(), v), "type-" + slug(v), "By security type"
    if kind == "ex":
        return v, "ex-" + slug(v), "By exchange"
    if kind == "mcap":
        return "Stocks, market-cap decile %s (1 = largest)" % v, "mcap-" + slug(v), "Stocks by market-cap decile"
    return g, slug(g), "Other"


def build_series(quarters):
    """quarters: list of {"cols": [...], "groups": {...}} -> series rows for provider series."""
    by = {}                                        # group -> date -> {col: v}
    for q in quarters:
        cols = q.get("cols") or []
        for g, gd in (q.get("groups") or {}).items():
            tgt = by.setdefault(g, {})
            for d, v in gd.items():
                tgt[d] = dict(zip(cols, v))
    out = []
    order = sorted(by, key=lambda g: (0 if g == "all" else 1 if g.startswith("type:") else 2 if g.startswith("mcap:") else 3, g))
    for g in order:
        gd = by[g]
        days = sorted(gd)
        gname, gid, cat_name = group_name(g)
        cat = {"all": "all", "By security type": "types", "By exchange": "exchanges", "Stocks by market-cap decile": "mcap"}.get(cat_name, "other") \
            if g != "all" else "all"
        present = set()
        for d in days:
            present.update(k for k, v in gd[d].items() if v)
        for rid, rname, unit, a, b, sc in RATIOS:
            if a in present and b in present:
                obs = []
                for d in days:
                    x, y = gd[d].get(a) or 0.0, gd[d].get(b) or 0.0
                    if y > 0:
                        obs.append([d, round(sc * x / y, 6)])
                if obs:
                    out.append({"id": "%s.%s" % (gid, rid), "name": "%s: %s" % (gname, rname), "unit": unit, "freq": "D", "cat": cat,
                                "cat_name": cat_name, "obs": obs})
        for col in sorted(present):
            nm, unit = NAMES.get(col, (col, ""))
            obs = [[d, round(gd[d].get(col) or 0.0, 3)] for d in days if col in gd[d]]
            if obs:
                out.append({"id": "%s.%s" % (gid, col), "name": "%s: %s" % (gname, nm), "unit": unit, "freq": "D", "cat": cat,
                            "cat_name": cat_name, "obs": obs})
    return out


def list_raw():
    out, tok = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": RAW}
        if tok:
            kw["ContinuationToken"] = tok
        r = s3().list_objects_v2(**kw)
        for o in r.get("Contents") or []:
            m = QRE.search(o["Key"])
            if m:
                out.append((m.group(1) + "_q" + m.group(2), o["Key"], o.get("ETag", "").strip('"'), o.get("Size", 0)))
        if not r.get("IsTruncated"):
            break
        tok = r.get("NextContinuationToken")
    return sorted(out, reverse=True)               # newest quarter first


def assemble(state):
    qs = []
    for qid in sorted(state.get("done") or {}):
        q = jget(QDIR + qid + ".json.gz")
        if q:
            qs.append(q)
    rows = build_series(qs)
    jput(SERIES, {"engine": ENGINE, "version": VERSION, "updated_at": now().isoformat(timespec="seconds"), "source": SOURCE, "link": LINK,
                  "quarters": sorted(state.get("done") or {}), "series": rows}, gz=True)
    latest = {}
    for r in rows:
        if r["id"].startswith("all.") and r["obs"]:
            latest[r["id"]] = {"name": r["name"], "unit": r["unit"], "date": r["obs"][-1][0], "value": r["obs"][-1][1]}
    jput(SUMMARY, {"engine": ENGINE, "version": VERSION, "updated_at": now().isoformat(timespec="seconds"), "source": SOURCE, "link": LINK,
                   "quarters": len(state.get("done") or {}), "first": min((r["obs"][0][0] for r in rows if r["obs"]), default=None),
                   "last": max((r["obs"][-1][0] for r in rows if r["obs"]), default=None), "series": len(rows),
                   "groups": sorted({r["cat_name"] for r in rows}), "latest_all": latest,
                   "how": "Sums of the SEC's per-security, per-exchange daily counts; ratios computed from those sums the way the SEC defines them."})
    return len(rows)


def lambda_handler(event=None, context=None):
    event = event or {}
    _t0[0] = time.time()
    chain_guard.begin(event, context)
    state = jget(STATE) or {}
    if float(state.get("lease_until") or 0) > time.time() and not event.get("ignore_lease"):
        return {"engine": ENGINE, "version": VERSION, "skipped": "another run holds the lease"}
    state["lease_until"] = time.time() + BUDGET_S + 90
    jput(STATE, state)
    done = state.setdefault("done", {})
    errors = state.setdefault("errors", {})
    if state.get("errors_version") != VERSION:      # a new version reads again what the old one could not
        errors.clear()
        state["errors_version"] = VERSION
    raw = list_raw()
    todo = [x for x in raw if done.get(x[0], {}).get("etag") != x[2] and (errors.get(x[0]) or {}).get("tries", 0) < 3]
    built, timings = [], []
    for qid, key, etag, size in todo:
        need = 60 + size / 2.5e6                  # seconds, a cautious guess: ~2.5 MB of zip a second
        if left() < need + 60:
            break
        t = time.time()
        path = "/tmp/midas.zip"
        try:
            s3().download_file(BUCKET, key, path)
            cols, groups = read_zip(path)
            jput(QDIR + qid + ".json.gz", {"quarter": qid, "etag": etag, "cols": cols, "groups": groups}, gz=True)
            done[qid] = {"etag": etag, "at": now().isoformat(timespec="seconds"), "days": len(groups.get("all") or {}), "cols": len(cols),
                         "groups": len(groups), "s": round(time.time() - t, 1)}
            errors.pop(qid, None)
            built.append(qid)
        except Exception as e:  # noqa: BLE001
            er = errors.setdefault(qid, {"tries": 0})
            er["tries"] += 1
            er["err"] = str(e)[:200]
        finally:
            try:
                os.remove(path)
            except OSError:
                pass
        timings.append(round(time.time() - t, 1))
        jput(STATE, state)
    left_q = sum(1 for x in raw if done.get(x[0], {}).get("etag") != x[2] and (errors.get(x[0]) or {}).get("tries", 0) < 3)
    n_series = None
    if built or event.get("assemble") or not left_q and not state.get("assembled_at"):
        n_series = assemble(state)
        state["assembled_at"] = now().isoformat(timespec="seconds")
    state["lease_until"] = 0
    state["updated_at"] = now().isoformat(timespec="seconds")
    jput(STATE, state)
    chained = None
    if left_q and built and not event.get("no_chain"):
        try:
            chained = chain_guard.chain_invoke({"continued": True}, context=context)
        except Exception as e:  # noqa: BLE001
            chained = {"error": str(e)[:120]}
    return {"engine": ENGINE, "version": VERSION, "zips": len(raw), "built": built, "timings_s": timings, "left": left_q,
            "series": n_series, "errors": {k: v.get("err") for k, v in errors.items()}, "chained": chained, "left_s": round(left())}
