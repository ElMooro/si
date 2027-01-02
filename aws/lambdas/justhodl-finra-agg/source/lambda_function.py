"""justhodl-finra-agg 1.0.0 - market-wide series from FINRA's public OTC market datasets.

Khalid, 2026-12-12: every provider's data under its own provider, every series findable and on the chart. justhodl-finra-full
banks FINRA's public otcMarket datasets verbatim (data/warm/finra-full/src/otcMarket__<dataset>.jsonl.gz, one row per issue,
firm or day). This engine adds those rows up into series anyone can chart:

  weeklySummary              weekly OTC (off-exchange) and ATS (dark pool) shares and trades, by summary type and NMS tier
  monthlySummary             the same, monthly
  regShoDaily                daily short sale volume reported to FINRA, all and by reporting facility and market, with the
                             short share of reported volume
  consolidatedShortInterest  short interest twice a month, all and by market class, with days to cover (short / average volume)
  blocksSummary, otcBlocksSummary  ATS and OTC block trading summaries, by every type field they carry

Rows of different summary types are never added together (an issue-level and a firm-level summary of the same trades would
count them twice). Numeric fields are read from the rows themselves (names ending in Quantity, Count, Amount or Volume), so
a field FINRA adds is carried, not dropped.

  FILES  data/warm/finra-agg/d/<dataset>.json.gz  one dataset's sums by group and date (rebuilt when the source ETag changes)
         data/finra-agg/series.json.gz           every series (read by provider series as "finra")
         data/finra-agg.json                     summary
         data/warm/finra-agg/_state.json         lease and the ETag of each dataset done
  CHAIN  one run at a time; continues itself while datasets are left; daily schedule picks up refreshed files
"""
import gzip
import io
import json
import os
import re
import time
from datetime import datetime, timezone

import chain_guard  # bounded self-continuation (aws/shared)

ENGINE = "justhodl-finra-agg"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
SRC = "data/warm/finra-full/src/otcMarket__%s.jsonl.gz"
ROOT = "data/warm/finra-agg/"
STATE = ROOT + "_state.json"
DDIR = ROOT + "d/"
SERIES = "data/finra-agg/series.json.gz"
SUMMARY = "data/finra-agg.json"
BUDGET_S = int(os.environ.get("FINRA_AGG_BUDGET_S", "820") or 820)
SOURCE = "FINRA, public OTC market data (OTC transparency, Reg SHO daily short sale volume, consolidated short interest)"
LINK = "https://developer.finra.org/docs#query_api-equity"
_t0 = [time.time()]
_s3 = [None]

DATE_FIELDS = ("weekStartDate", "monthStartDate", "tradeReportDate", "settlementDate", "summaryStartDate", "weekStartDt",
               "reportDate", "tradeDate", "date")
MEASURE_RE = re.compile(r"(Quantity|Count|Amount|Volume|Number)$")
SKIP_RE = re.compile(r"(Percent|YearMonth|Identifier|CRD|crd|Rank|daysToCover|Days|Price|Ratio|Rate|SequenceNumber|^firm)", re.I)
TYPE_FIELDS = ("summaryTypeCode", "tierIdentifier", "tierDescription", "marketCode", "reportingFacilityCode", "marketClassCode",
               "productTypeCode", "summaryTypeDescription")

# dataset -> (label, freq, grouping dimension tuples). () is "everything"; only datasets whose rows are all the same kind of
# record get it.
DATASETS = {
    "weeklySummary": ("Weekly off-exchange and ATS volume", "W", [("summaryTypeCode",), ("summaryTypeCode", "tierIdentifier")]),
    "monthlySummary": ("Monthly off-exchange and ATS volume", "M", [("summaryTypeCode",), ("summaryTypeCode", "tierIdentifier")]),
    "regShoDaily": ("Daily short sale volume (Reg SHO)", "D", [(), ("reportingFacilityCode",), ("marketCode",)]),
    "consolidatedShortInterest": ("Short interest", "SM", [(), ("marketClassCode",)]),
    "blocksSummary": ("ATS block trading", "M", None),
    "otcBlocksSummary": ("OTC block trading", "M", None),
}
ABBR = {"weeklySummary": "weekly", "monthlySummary": "monthly", "regShoDaily": "regsho", "consolidatedShortInterest": "short-interest",
        "blocksSummary": "ats-blocks", "otcBlocksSummary": "otc-blocks"}
CODES = {
    "ATS_W_SMBL": "ATS (dark pool) trading, by issue", "ATS_W_FIRM": "ATS (dark pool) trading, by firm",
    "ATS_W_SMBL_FIRM": "ATS (dark pool) trading, by issue and firm", "OTC_W_SMBL": "Other off-exchange trading, by issue",
    "OTC_W_FIRM": "Other off-exchange trading, by firm", "OTC_W_SMBL_FIRM": "Other off-exchange trading, by issue and firm",
    "ATS_M_SMBL": "ATS (dark pool) trading, by issue", "ATS_M_FIRM": "ATS (dark pool) trading, by firm",
    "OTC_M_SMBL": "Other off-exchange trading, by issue", "OTC_M_FIRM": "Other off-exchange trading, by firm",
    "OTC_M_SMBL_FIRM": "Other off-exchange trading, by issue and firm", "ATS_M_SMBL_FIRM": "ATS (dark pool) trading, by issue and firm",
    "T1": "NMS Tier 1", "T2": "NMS Tier 2", "OTCE": "OTC equities", "NMS": "NMS stocks",
}
NAMES = {
    "totalWeeklyShareQuantity": ("Shares traded", "shares"), "totalWeeklyTradeCount": ("Trades", "trades"),
    "totalMonthlyShareQuantity": ("Shares traded", "shares"), "totalMonthlyTradeCount": ("Trades", "trades"),
    "shortParQuantity": ("Short sale volume", "shares"), "shortExemptParQuantity": ("Short exempt volume", "shares"),
    "totalParQuantity": ("Total reported volume", "shares"), "currentShortPositionQuantity": ("Short interest", "shares"),
    "previousShortPositionQuantity": ("Short interest, prior report", "shares"),
    "averageDailyVolumeQuantity": ("Average daily volume", "shares"), "changePreviousNumber": ("Change in short interest", "shares"),
}
# (dataset, id, name, unit, numerator, denominator, scale)
RATIOS = [
    ("regShoDaily", "short_share", "Short share of reported volume", "%", "shortParQuantity", "totalParQuantity", 100.0),
    ("consolidatedShortInterest", "days_to_cover", "Days to cover (short interest / average daily volume)", "days",
     "currentShortPositionQuantity", "averageDailyVolumeQuantity", 1.0),
]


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


def jput(key, obj):
    b = json.dumps(obj, separators=(",", ":"), default=str).encode()
    if key.endswith(".gz"):
        s3().put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(b, 6), ContentType="application/gzip")
    else:
        s3().put_object(Bucket=BUCKET, Key=key, Body=b, ContentType="application/json")


def slug(s):
    return re.sub(r"[^a-z0-9]+", "-", str(s).lower()).strip("-") or "x"


def day(v):
    s = str(v or "").strip()
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}.*", s):
        return s[:10]
    if re.fullmatch(r"\d{8}", s):
        return "%s-%s-%s" % (s[:4], s[4:6], s[6:])
    return None


def numval(v):
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v)
    try:
        return float(str(v).replace(",", ""))
    except ValueError:
        return None


def aggregate(dataset, lines):
    """lines: iterable of JSON text lines (one FINRA row each). Returns {"groups": {gkey: {date: {measure: sum}}}, "rows": n,
    "date_field": f, "dims": [...]}. Group keys: "all", or "field=value|field=value"."""
    spec = DATASETS.get(dataset)
    groupings = spec[2] if spec else None
    datef, measures, n, bad = None, None, 0, 0
    base = {}                                        # (date, dim values tuple) -> {measure: sum}
    dims = None
    for line in lines:
        if not line or not line.strip():
            continue
        try:
            row = json.loads(line)
        except ValueError:
            bad += 1
            continue
        if not isinstance(row, dict):
            continue
        if datef is None:
            datef = next((f for f in DATE_FIELDS if f in row), None) or next((k for k in row if k.lower().endswith("date")), None)
            if datef is None:
                bad += 1
                continue
        if dims is None:
            if groupings is None:                    # unknown layout: group by every type field it carries
                dims = [f for f in TYPE_FIELDS if f in row and not f.endswith("Description")]
                groupings = [tuple(dims[:1])] + ([tuple(dims[:2])] if len(dims) > 1 else []) if dims else [()]
            else:
                dims = sorted({f for g in groupings for f in g})
        d = day(row.get(datef))
        if not d:
            bad += 1
            continue
        n += 1
        key = (d, tuple(str(row.get(f) or "").strip() for f in dims))
        acc = base.get(key)
        if acc is None:
            acc = base[key] = {}
        for k, v in row.items():
            if MEASURE_RE.search(k) and not SKIP_RE.search(k):
                x = numval(v)
                if x is not None:
                    acc[k] = acc.get(k, 0.0) + x
    out = {}
    pos = {f: i for i, f in enumerate(dims or [])}
    for (d, vals), acc in base.items():
        for g in groupings or [()]:
            if g:
                parts = [(f, vals[pos[f]]) for f in g]
                if any(not v for _, v in parts):
                    continue
                gk = "|".join("%s=%s" % p for p in parts)
            else:
                gk = "all"
            tgt = out.setdefault(gk, {}).setdefault(d, {})
            for k, v in acc.items():
                tgt[k] = tgt.get(k, 0.0) + v
    return {"groups": out, "rows": n, "bad": bad, "date_field": datef, "dims": dims or [], "groupings": [list(g) for g in groupings or []]}


def group_label(gk):
    if gk == "all":
        return "All", "all"
    names, ids = [], []
    for part in gk.split("|"):
        f, _, v = part.partition("=")
        names.append(CODES.get(v, v))
        ids.append(slug(v))
    return ", ".join(names), "-".join(ids)


def build_series(docs):
    """docs: {dataset: aggregate(...) result} -> provider series rows."""
    out = []
    for ds in sorted(docs, key=lambda x: list(DATASETS).index(x) if x in DATASETS else 99):
        doc = docs[ds]
        label, freq = (DATASETS.get(ds) or (ds, "M"))[:2]
        ab = ABBR.get(ds, slug(ds))
        groups = doc.get("groups") or {}
        for gk in sorted(groups, key=lambda g: (g != "all", g.count("|"), g)):
            gd = groups[gk]
            dates = sorted(gd)
            gname, gid = group_label(gk)
            present = sorted({k for d in dates for k, v in gd[d].items() if v})
            for rds, rid, rname, unit, a, b, sc in RATIOS:
                if rds == ds and a in present and b in present:
                    obs = [[d, round(sc * gd[d].get(a, 0.0) / gd[d][b], 6)] for d in dates if gd[d].get(b)]
                    if obs:
                        out.append({"id": "%s.%s.%s" % (ab, gid, rid), "name": "%s - %s: %s" % (label, gname, rname), "unit": unit,
                                    "freq": freq, "cat": ab, "cat_name": label, "obs": obs})
            for m in present:
                if SKIP_RE.search(m):
                    continue                      # identifiers that only look numeric (e.g. accounting year-month)
                nm, unit = NAMES.get(m, (re.sub(r"(?<!^)([A-Z])", r" \1", m).capitalize(), ""))
                obs = [[d, round(gd[d][m], 3)] for d in dates if m in gd[d]]
                if obs:
                    out.append({"id": "%s.%s.%s" % (ab, gid, m), "name": "%s - %s: %s" % (label, gname, nm), "unit": unit, "freq": freq,
                                "cat": ab, "cat_name": label, "obs": obs})
    return out


def iter_lines(body):
    """Lines of a (possibly multi-member) gzip stream, decoded."""
    with gzip.GzipFile(fileobj=body) as gz:
        for raw in io.BufferedReader(gz, 1 << 20):
            yield raw.decode("utf-8", "replace")


def assemble(state):
    docs = {}
    for ds in sorted(state.get("done") or {}):
        d = jget(DDIR + ds + ".json.gz")
        if d:
            docs[ds] = d
    rows = build_series(docs)
    stamp = now().isoformat(timespec="seconds")
    jput(SERIES, {"engine": ENGINE, "version": VERSION, "updated_at": stamp, "source": SOURCE, "link": LINK,
                  "datasets": {ds: {"rows": d.get("rows"), "source_at": (state["done"].get(ds) or {}).get("source_at")} for ds, d in docs.items()},
                  "series": rows})
    latest = {}
    for r in rows:
        if ".all." in r["id"] or r["id"].endswith(".all") or r["id"].split(".")[1] in ("ats-w-smbl", "otc-w-smbl"):
            latest[r["id"]] = {"name": r["name"], "unit": r["unit"], "date": r["obs"][-1][0], "value": r["obs"][-1][1]}
    jput(SUMMARY, {"engine": ENGINE, "version": VERSION, "updated_at": stamp, "source": SOURCE, "link": LINK, "series": len(rows),
                   "datasets": {ds: {"rows": d.get("rows"), "first": min(min(g) for g in d["groups"].values()) if d.get("groups") else None,
                                     "last": max(max(g) for g in d["groups"].values()) if d.get("groups") else None,
                                     "source_at": (state["done"].get(ds) or {}).get("source_at")} for ds, d in docs.items()},
                   "latest": latest,
                   "how": "Sums of FINRA's per-issue public rows by date; summary types are kept apart so no trade is counted twice."})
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
    srcs = []
    for ds in DATASETS:
        try:
            h = s3().head_object(Bucket=BUCKET, Key=SRC % ds)
        except Exception:  # noqa: BLE001
            continue
        srcs.append((ds, h.get("ETag", "").strip('"'), int(h.get("ContentLength") or 0), h["LastModified"].isoformat()))
    todo = [x for x in srcs if done.get(x[0], {}).get("etag") != x[1] and (errors.get(x[0]) or {}).get("tries", 0) < 3]
    built, timings = [], []
    for ds, etag, size, lm in sorted(todo, key=lambda x: x[2]):
        need = 40 + size / 1.2e6                  # ~1.2 MB of compressed rows a second, cautious
        if left() < need + 40:
            continue
        t = time.time()
        try:
            body = s3().get_object(Bucket=BUCKET, Key=SRC % ds)["Body"]
            doc = aggregate(ds, iter_lines(body))
            doc.update({"dataset": ds, "etag": etag, "source_at": lm})
            jput(DDIR + ds + ".json.gz", doc)
            done[ds] = {"etag": etag, "at": now().isoformat(timespec="seconds"), "source_at": lm, "rows": doc["rows"], "bad": doc["bad"],
                        "groups": len(doc["groups"]), "s": round(time.time() - t, 1)}
            errors.pop(ds, None)
            built.append(ds)
        except Exception as e:  # noqa: BLE001
            er = errors.setdefault(ds, {"tries": 0})
            er["tries"] += 1
            er["err"] = str(e)[:200]
        timings.append(round(time.time() - t, 1))
        jput(STATE, state)
    left_n = sum(1 for x in srcs if done.get(x[0], {}).get("etag") != x[1] and (errors.get(x[0]) or {}).get("tries", 0) < 3)
    n_series = None
    if built or event.get("assemble") or state.get("assembled_version") != VERSION:
        n_series = assemble(state)
        state["assembled_at"] = now().isoformat(timespec="seconds")
        state["assembled_version"] = VERSION
    state["lease_until"] = 0
    state["updated_at"] = now().isoformat(timespec="seconds")
    jput(STATE, state)
    chained = None
    if left_n and built and not event.get("no_chain"):
        try:
            chained = chain_guard.chain_invoke({"continued": True}, context=context)
        except Exception as e:  # noqa: BLE001
            chained = {"error": str(e)[:120]}
    return {"engine": ENGINE, "version": VERSION, "sources": len(srcs), "built": built, "timings_s": timings, "left": left_n,
            "series": n_series, "errors": {k: v.get("err") for k, v in errors.items()}, "chained": chained, "left_s": round(left())}
