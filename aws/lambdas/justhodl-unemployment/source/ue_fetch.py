"""ue_fetch - the unemployment engine's only doors to its sources.

FRED (US measures, every state, weekly claims), Eurostat (une_rt_m), the OECD data service (harmonised monthly rates),
the ILO (ILOSTAT monthly and quarterly rates), Hong Kong's Census and Statistics Department, Peru's central bank
(BCRP) and the World Bank / IMF documents the world-data warehouse keeps. Every door returns plain series
{key: [(period, value), ...]} oldest first, plus a list of what did not answer and why; a door that fails is
reported, never raised. Keys come from managed configuration (SSM), never from source.
"""
import csv
import gzip
import io
import json
import time
import urllib.error
import urllib.parse
import urllib.request

CLIENT = "JustHodl-research/1.0 (+https://justhodl.ai)"
FRED_PAUSE = 0.5


def _raw(url, timeout=90, tries=3):
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": CLIENT, "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
            return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
        except urllib.error.HTTPError as e:
            last = "HTTP %s" % e.code
            if e.code in (400, 401, 403, 404):
                break
            time.sleep(2.0 * (i + 1) + (8 if e.code == 429 else 0))
        except Exception as e:  # noqa: BLE001 - reported by the caller
            last = type(e).__name__
            time.sleep(2.0 * (i + 1))
    raise RuntimeError(last or "no answer")


def _json(url, timeout=90):
    return json.loads(_raw(url, timeout).decode("utf-8-sig", "replace"))


def _num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if f == f else None


def fred(ids, key, start="1990-01-01", weekly=False, log=print, pause=FRED_PAUSE):
    """Monthly series come back keyed YYYY-MM, weekly series keyed YYYY-MM-DD."""
    out, missing = {}, []
    for sid in ids:
        url = "https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
            {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": start})
        try:
            d = _json(url, timeout=45)
            pts = []
            for o in d.get("observations", []):
                v = _num(o.get("value"))
                if v is not None:
                    pts.append((o["date"] if weekly else o["date"][:7], v))
            if pts:
                out[sid] = pts
            else:
                missing.append((sid, "empty"))
        except Exception as e:  # noqa: BLE001
            missing.append((sid, str(e)[:60]))
        time.sleep(pause)
    log("[fred] %d of %d %s series answered" % (len(out), len(ids), "weekly" if weekly else "monthly"))
    return out, missing


def eurostat(since="2000-01", log=print):
    """une_rt_m: seasonally adjusted, both sexes, % of labour force; ages TOTAL, Y_LT25 (youth), Y25-74."""
    url = ("https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/une_rt_m?format=JSON&lang=EN"
           "&s_adj=SA&sex=T&unit=PC_ACT&sinceTimePeriod=" + since)
    try:
        d = _json(url, timeout=150)
    except Exception as e:  # noqa: BLE001
        log("[eurostat] %s" % e)
        return {}, [("une_rt_m", str(e)[:60])], None
    ids, size = d["id"], d["size"]
    cats = {k: d["dimension"][k]["category"]["index"] for k in ids}
    inv = {k: {v: kk for kk, v in cats[k].items()} for k in ids}
    strides, s = {}, 1
    for k, n in zip(reversed(ids), reversed(size)):
        strides[k] = s
        s *= n
    out = {}
    for kk, v in d.get("value", {}).items():
        i = int(kk)
        pos = {k: (i // strides[k]) % n for k, n in zip(ids, size)}
        geo, age, t = inv["geo"][pos["geo"]], inv["age"][pos["age"]], inv["time"][pos["time"]]
        val = _num(v)
        if val is not None:
            out.setdefault((geo, age), []).append((t, val))
    for k in out:
        out[k].sort()
    log("[eurostat] %d series, updated %s" % (len(out), d.get("updated")))
    return out, [], d.get("updated")


def oecd(since="1990-01", log=print):
    """OECD harmonised monthly unemployment, seasonally adjusted, total 15+ and youth 15-24."""
    url = ("https://sdmx.oecd.org/public/rest/data/OECD.SDD.TPS,DSD_LFS@DF_IALFS_UNE_M,1.0/"
           ".UNE_LF_M.PT_LF_SUB._Z.Y._T.Y_GE15+Y15T24._Z.M?startPeriod=%s&format=csvfile" % since)
    try:
        body = _raw(url, timeout=180)
    except Exception as e:  # noqa: BLE001
        log("[oecd] %s" % e)
        return {}, [("DF_IALFS_UNE_M", str(e)[:60])]
    out = {}
    for x in csv.DictReader(io.StringIO(body.decode("utf-8-sig", "replace"))):
        v = _num(x.get("OBS_VALUE"))
        t = x.get("TIME_PERIOD", "")
        if v is None or len(t) != 7:
            continue
        out.setdefault((x["REF_AREA"], "youth" if x["AGE"] == "Y15T24" else "total"), []).append((t, v))
    for k in out:
        out[k].sort()
    log("[oecd] %d series" % len(out))
    return out, []


def _ilo_period(t):
    if "M" in t:
        y, m = t.split("M")
        return "%s-%02d" % (y, int(m))
    if "Q" in t:
        y, q = t.split("Q")
        return "%s-Q%s" % (y, q)
    return t


def ilo(indicator, classif="AGE_YTHADULT_YGE15", since="2000", log=print):
    """ILOSTAT rates; where a country has more than one survey, the one with the newest reading is kept."""
    url = "https://rplumber.ilo.org/data/indicator/?" + urllib.parse.urlencode(
        {"id": indicator, "sex": "SEX_T", "classif1": classif, "timefrom": since, "type": "code", "format": ".csv"})
    try:
        body = _raw(url, timeout=180)
    except Exception as e:  # noqa: BLE001
        log("[ilo] %s %s" % (indicator, e))
        return {}, [(indicator, str(e)[:60])]
    by = {}
    for x in csv.DictReader(io.StringIO(body.decode("utf-8-sig", "replace"))):
        v = _num(x.get("obs_value"))
        if v is None:
            continue
        by.setdefault(x["ref_area"], {}).setdefault(x.get("source", ""), []).append((_ilo_period(x["time"]), v))
    out = {}
    for area, srcs in by.items():
        best = max(srcs.values(), key=lambda pts: (max(p[0] for p in pts), len(pts)))
        out[area] = sorted(dict(best).items())
    log("[ilo] %s %s: %d areas" % (indicator, classif, len(out)))
    return out, []


def hong_kong(log=print):
    """C&SD tables 210-06101 (rates, labour force, underemployment) and 210-06103 (by age): 3 month periods."""
    out, missing = {}, []
    try:
        d = _json("https://www.censtatd.gov.hk/api/get.php?id=210-06101&lang=en&full_series=1", timeout=120)
        for row in d.get("dataSet", []):
            if row.get("freq") != "M3M" or row.get("SEX") not in ("", None):
                continue
            v, p = _num(row.get("figure")), str(row.get("period", ""))
            if v is None or len(p) != 6:
                continue
            out.setdefault(row["sv"], []).append(("%s-%s" % (p[:4], p[4:]), v))
    except Exception as e:  # noqa: BLE001
        missing.append(("210-06101", str(e)[:60]))
    try:
        d = _json("https://www.censtatd.gov.hk/api/get.php?id=210-06103&lang=en&full_series=1", timeout=150)
        for row in d.get("dataSet", []):
            if row.get("freq") != "M3M" or row.get("SEX") not in ("", None) or row.get("sv") != "UR":
                continue
            age = row.get("AGE") or ""
            if not age:
                continue
            v, p = _num(row.get("figure")), str(row.get("period", ""))
            if v is None or len(p) != 6:
                continue
            out.setdefault("UR_" + age, []).append(("%s-%s" % (p[:4], p[4:]), v))
    except Exception as e:  # noqa: BLE001
        missing.append(("210-06103", str(e)[:60]))
    for k in out:
        out[k] = sorted(dict(out[k]).items())
    log("[hong kong] %d series" % len(out))
    return out, missing


_ES_MONTHS = {"Ene": 1, "Feb": 2, "Mar": 3, "Abr": 4, "May": 5, "Jun": 6, "Jul": 7, "Ago": 8, "Set": 9, "Sep": 9,
              "Oct": 10, "Nov": 11, "Dic": 12}


def bcrp(codes, start="2000-1", end="2030-12", log=print):
    out, missing = {}, []
    for code in codes:
        try:
            raw = _raw("https://estadisticas.bcrp.gob.pe/estadisticas/series/api/%s/json/%s/%s" % (code, start, end),
                       timeout=60).decode("utf-8", "replace").strip().lstrip("﻿")
            d = json.loads(raw)
            pts = []
            for p in d.get("periods", []):
                name = p.get("name", "")
                mon, _, yr = name.partition(".")
                v = _num((p.get("values") or [None])[0])
                if v is not None and mon in _ES_MONTHS and yr.isdigit():
                    pts.append(("%s-%02d" % (yr, _ES_MONTHS[mon]), v))
            if pts:
                out[code] = sorted(pts)
            else:
                missing.append((code, "empty"))
        except Exception as e:  # noqa: BLE001
            missing.append((code, str(e)[:60]))
        time.sleep(0.3)
    log("[bcrp] %d of %d series" % (len(out), len(codes)))
    return out, missing


def warehouse(s3, bucket, key, log=print):
    """A world-data warehouse document: {iso3: [(year, value), ...]} with projections (IMF) left out."""
    try:
        raw = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        d = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    except Exception as e:  # noqa: BLE001
        log("[warehouse] %s: %s" % (key, str(e)[:80]))
        return {}, None
    per = [str(p) for p in d.get("periods", [])]
    cut = str(d.get("projection_from") or "9999")
    out = {}
    for iso, vals in (d.get("rows") or {}).items():
        pts = [(p, float(v)) for p, v in zip(per, vals) if v is not None and p < cut]
        if pts:
            out[iso] = pts
    return out, {"name": d.get("name"), "updated": d.get("updated"), "projection_from": d.get("projection_from"),
                 "names": d.get("names") or {}}
