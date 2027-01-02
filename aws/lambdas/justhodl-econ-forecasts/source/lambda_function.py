"""justhodl-econ-forecasts -- economic forecasts on one screen (Bloomberg ECFC / Fed projections monitor).

  - IMF World Economic Outlook: real growth, inflation, unemployment, government debt, budget balance and current
    account for every economy and region, last year, this year, next year and five years out, with the history back
    to 1980 and the change since the IMF's previous outlook once a new one comes out (kept by this engine);
  - the Federal Reserve's Summary of Economic Projections: the median path, the range and central tendency for the
    funds rate, growth, unemployment and inflation, how the median moved at each meeting since 2015, the longer-run
    figures since 2012, and the latest actual figures beside them;
  - the Philadelphia Fed's Survey of Professional Forecasters: unemployment and 10-year Treasury forecasts against what
    happened each year since 1996, 10-year inflation expectations since 1991, and the odds forecasters give a fall in GDP.

The United States comes first, then the world and the large groups, then every economy largest first.
Sources: IMF DataMapper API, FRED / ALFRED (St. Louis Fed), Philadelphia Fed. Writes data/econ-forecasts.json,
data/econ-forecasts/history.json (gzipped) and data/econ-forecasts/_state.json. Runs once a day. No signal.
"""
from __future__ import annotations
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass

from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import ef_core as C

ENGINE = "justhodl-econ-forecasts"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/econ-forecasts.json"
HIST = "data/econ-forecasts/history.json"
STATE = "data/econ-forecasts/_state.json"
UA = "justhodl-econ-forecasts/1.0 (+https://justhodl.ai)"
IMF_KEPT = "data/econ-forecasts/_imf/"
WAREHOUSE = "data/world-data/imf/"
IMF = "https://www.imf.org/external/datamapper/api/v1/"
SPF = "https://www.philadelphiafed.org/-/media/frbp/assets/surveys-and-data/survey-of-professional-forecasters/historical-data/"
SPF_PROB = ("prob.xlsx", "meanProb.xlsx", "Prob.xlsx")
SOURCES = [
    {"name": "IMF World Economic Outlook (DataMapper)", "url": "https://www.imf.org/external/datamapper", "note": "figures for years not yet over are IMF forecasts; the latest past year may be an estimate"},
    {"name": "Federal Reserve Summary of Economic Projections, via FRED and ALFRED", "url": "https://fred.stlouisfed.org/", "note": "median, range and central tendency of FOMC participants' projections"},
    {"name": "Federal Reserve Bank of Philadelphia, Survey of Professional Forecasters", "url": "https://www.philadelphiafed.org/surveys-and-data/real-time-data-research/survey-of-professional-forecasters", "note": "median forecasts each quarter since 1968"},
]


def s3():
    import boto3
    return boto3.client("s3")


def fred_key():
    from managed_secret import managed_secret
    return managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))


def http(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2 * (k + 1))
    raise last


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        return json.loads(raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, gz=False, max_age=900):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "public, max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 9)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)


def fred(key, sid, **params):
    q = {"series_id": sid, "api_key": key, "file_type": "json"}
    q.update(params)
    d = json.loads(http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(q)))
    return d.get("observations") or []


def _imf_live_or_kept(client, name, status, notes):
    """IMF DataMapper JSON for an indicator or a list, fetched one at a time (the IMF's front door refuses bursts); a good
    answer is kept in S3, and the kept copy is used when the IMF does not answer"""
    try:
        raw = http(IMF + name, timeout=60, tries=2)
        d = json.loads(raw)
        if not isinstance(d, dict) or not (d.get("values") or d.get(name)):
            raise ValueError("empty answer")
        client.put_object(Bucket=BUCKET, Key=IMF_KEPT + name + ".json.gz", Body=gzip.compress(raw), ContentType="application/json")
        status[name] = "live"
        return d
    except Exception as e:  # noqa: BLE001
        why = "HTTP %s" % e.code if hasattr(e, "code") else type(e).__name__
        d = get_json(client, IMF_KEPT + name + ".json.gz")
        status[name] = ("kept copy (IMF %s)" % why) if d else ("missing (IMF %s)" % why)
        if not d:
            notes.append("IMF %s not read (%s) and no kept copy" % (name, why))
        return d or {}


def read_warehouse(client, inds, notes):
    """the IMF outlook kept in this system's world-data warehouse, used only when neither the IMF nor a kept copy answers"""
    vals, labels, groups, vintage = {}, {}, set(), None
    for ind in inds:
        d = get_json(client, WAREHOUSE + ind + ".json")
        if not d:
            continue
        vintage = vintage or d.get("updated")
        per = [str(p) for p in d.get("periods") or []]
        out = {}
        for src, is_group in ((d.get("rows") or {}, False), (d.get("others") or {}, True)):
            for a, vs in src.items():
                s = {p: v for p, v in zip(per, vs) if v is not None}
                if s:
                    out[a] = s
                    if is_group:
                        groups.add(a)
        vals[ind] = out
        labels.update(d.get("names") or {})
    ue = get_json(client, "data/unemployment.json") or {}
    for w in ue.get("world") or []:
        if w.get("iso") and w.get("name") and not w.get("aggregate"):
            labels.setdefault(w["iso"], w["name"])
    if vals:
        notes.append("the IMF did not answer; showing the IMF outlook of %s kept in this system" % vintage)
    return vals, labels, groups, vintage


def read_imf(client, notes):
    inds = [i for i, _, _ in C.IMF_INDICATORS] + [C.SIZE_IND]
    status, vals = {}, {}
    for ind in inds:
        vals[ind] = (_imf_live_or_kept(client, ind, status, notes).get("values") or {}).get(ind) or {}
        time.sleep(0.5)
    labels, groups = {}, set()
    for meta in ("countries", "groups", "regions"):
        d = _imf_live_or_kept(client, meta, status, notes).get(meta) or {}
        time.sleep(0.5)
        for k, v in d.items():
            if isinstance(v, dict) and v.get("label"):
                labels.setdefault(k, v["label"])
                if meta != "countries":
                    groups.add(k)
    source = {"kind": "imf", "status": status}
    if not any(vals.get(i) for i, _, _ in C.IMF_INDICATORS) or not labels:
        w_vals, w_labels, w_groups, vintage = read_warehouse(client, inds, notes)
        if w_vals:
            vals, labels, groups = w_vals, w_labels, w_groups
            source = {"kind": "warehouse", "status": status, "outlook": vintage}
    size = vals.pop(C.SIZE_IND, {})
    return vals, labels, groups, size, source


def build_sep(key, notes):
    out = {"series": []}
    for k, label, med, stem, lr in C.SEP:
        item = {"key": k, "label": label}
        try:
            item["median"] = C.fred_values(fred(key, med))
            for suf in ("RH", "RL", "CTH", "CTL"):
                try:
                    item[suf.lower()] = C.fred_values(fred(key, stem + suf))
                except Exception:  # noqa: BLE001
                    item[suf.lower()] = []
            item["paths"] = C.sep_paths(fred(key, med, realtime_start="2015-01-01", realtime_end="9999-12-31"))
            item["longer_run"] = C.fred_values(fred(key, lr)) if lr else []
        except Exception as e:  # noqa: BLE001
            notes.append("Fed projection %s not read (%s)" % (med, type(e).__name__))
        out["series"].append(item)
    acts = {}
    for k, sid, units, what in C.ACTUALS:
        try:
            v = C.fred_values(fred(key, sid, units=units, sort_order="desc", limit=5))
            if v:
                acts[k] = {"value": v[0][1], "date": v[0][0], "what": what}
        except Exception as e:  # noqa: BLE001
            notes.append("FRED %s not read (%s)" % (sid, type(e).__name__))
    out["actual"] = acts
    return out


def annual(key, sid, units="lin"):
    return {int(d[:4]): v for d, v in C.fred_values(fred(key, sid, frequency="a", aggregation_method="avg", units=units))}


def build_spf(key, notes):
    out = {}
    try:
        raw = http(SPF + "medianLevel.xlsx", timeout=120)
        book = C.read_xlsx(raw, want={"UNEMP", "TBOND", "CPI10", "RGDP10", "CPI"})
    except Exception as e:  # noqa: BLE001
        notes.append("forecasters' survey not read (%s)" % type(e).__name__)
        return out
    ur = C.sheet_table(book.get("UNEMP"))
    tb = C.sheet_table(book.get("TBOND"))
    try:
        out["unemployment"] = C.forecast_vs_actual(ur, "UNEMPA", "UNEMPB", annual(key, "UNRATE"))
    except Exception as e:  # noqa: BLE001
        notes.append("unemployment outcomes not read (%s)" % type(e).__name__)
    try:
        out["ten_year"] = C.forecast_vs_actual(tb, "TBONDA", "TBONDB", annual(key, "GS10"))
    except Exception as e:  # noqa: BLE001
        notes.append("10-year yield outcomes not read (%s)" % type(e).__name__)
    out["cpi10"] = C.survey_quarters(C.sheet_table(book.get("CPI10")), "CPI10")
    out["rgdp10"] = C.survey_quarters(C.sheet_table(book.get("RGDP10")), "RGDP10")
    cpi = C.sheet_table(book.get("CPI"))
    out["cpi_next4"] = C.survey_quarters(cpi, "CPI6")
    out["latest_survey"] = (out["cpi10"] or [[None]])[-1][0]
    for fn in SPF_PROB:
        try:
            pb = C.read_xlsx(http(SPF + fn, timeout=120), want={"RECESS"})
            rec = C.sheet_table(pb.get("RECESS"))
            if rec:
                out["recession_next_q"] = C.survey_quarters(rec, "RECESS2")
                out["recession_this_q"] = C.survey_quarters(rec, "RECESS1")
                break
        except Exception:  # noqa: BLE001
            continue
    if "recession_next_q" not in out:
        notes.append("forecasters' recession odds not found this run")
    return out


def lambda_handler(event=None, context=None):
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    year = now.year
    notes = []
    hist_old = get_json(client, HIST) or {}
    vint = hist_old.get("vintages") or []
    vals, labels, groups, size, imf_src = read_imf(client, notes)
    snap = C.snapshot(C.imf_rows(vals, labels, groups, size, year), year)
    # only the IMF's own answers count as an outlook; the warehouse copy may be an older one
    if snap and imf_src["kind"] == "imf" and (not vint or C.changed_share(vint[-1]["values"], snap) > 0.05):
        vint.append({"first_seen": now.strftime("%Y-%m-%d"), "values": snap})
        vint = vint[-8:]
    prior = vint[-2]["values"] if len(vint) >= 2 else None
    rows = C.imf_rows(vals, labels, groups, size, year, prior=prior)
    key = fred_key()
    sep = build_sep(key, notes)
    spf = build_spf(key, notes)
    doc = {
        "engine": ENGINE, "version": VERSION, "generated": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "year": year,
        "imf": {"indicators": [{"id": i, "label": l, "unit": u} for i, l, u in C.IMF_INDICATORS], "rows": rows,
                "vintage_first_seen": vint[-1]["first_seen"] if vint else None,
                "prior_vintage_first_seen": vint[-2]["first_seen"] if len(vint) >= 2 else None,
                "source": imf_src},
        "fed": sep, "spf": spf,
        "notes": [
            "IMF figures for %d onward are forecasts; %d may still be an estimate. The IMF publishes a new outlook each April and October, "
            "with updates in January and July; the change column fills in once a new outlook arrives after this desk started keeping them." % (year, year - 1),
            "Fed projections are the median of the participants' figures for the end of each year; the funds rate is the midpoint of the target range.",
            "Forecasters' figures for a year are taken from the first-quarter survey of that year, and from the first-quarter survey a year before.",
        ] + notes,
        "sources": SOURCES,
    }
    put_json(client, DOC, doc)
    put_json(client, HIST, {"engine": ENGINE, "generated": doc["generated"], "series": C.history_series(vals) or hist_old.get("series") or {}, "vintages": vint}, gz=True)
    put_json(client, STATE, {"at": doc["generated"], "rows": len(rows), "notes": notes, "elapsed": round(time.time() - t0, 1)})
    return {"ok": True, "rows": len(rows), "notes": notes, "elapsed": round(time.time() - t0, 1)}
