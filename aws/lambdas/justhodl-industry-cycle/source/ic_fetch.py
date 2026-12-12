"""ic_fetch - the engine's only doors to its sources: FRED, BLS (JOLTS), Census (M3 and trade by NAICS).

Each door returns {series id: [(YYYY-MM, value), ...]} oldest first, plus a list of what did not answer and why.
Keys come from managed configuration (SSM), never from source. Requests are paced so the shared FRED key stays
under its rate limit.
"""
import gzip
import json
import time
import urllib.error
import urllib.parse
import urllib.request

CLIENT = "JustHodl-research/1.0 (+https://justhodl.ai)"
FRED_PAUSE = 0.55


def _get(url, data=None, timeout=45, tries=3):
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, data=data, headers={"User-Agent": CLIENT, "Accept": "application/json",
                                                                     **({"Content-Type": "application/json"} if data else {})})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except urllib.error.HTTPError as e:
            last = "HTTP %s" % e.code
            if e.code in (400, 404):
                break
            time.sleep(2.0 * (i + 1) + (8 if e.code == 429 else 0))
        except Exception as e:  # noqa: BLE001 - a door that does not answer is reported, never raised
            last = type(e).__name__
            time.sleep(2.0 * (i + 1))
    raise RuntimeError(last or "no answer")


def fred(ids, key, start="1990-01-01", log=print, pause=FRED_PAUSE):
    out, missing = {}, []
    for sid in ids:
        url = "https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
            {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": start})
        try:
            d = _get(url)
            pts = []
            for o in d.get("observations", []):
                v = o.get("value")
                if v not in (None, ".", ""):
                    try:
                        pts.append((o["date"][:7], float(v)))
                    except ValueError:
                        pass
            if pts:
                out[sid] = pts
            else:
                missing.append((sid, "empty"))
        except Exception as e:  # noqa: BLE001
            missing.append((sid, str(e)[:60]))
        time.sleep(pause)
    log("[fred] %d of %d series answered" % (len(out), len(ids)))
    return out, missing


def bls(ids, key, first_year, last_year, log=print):
    """BLS API v2: 50 series and 20 years per keyed request."""
    out, missing = {}, []
    spans = []
    y = first_year
    while y <= last_year:
        spans.append((y, min(y + 19, last_year)))
        y += 20
    got = {}
    for i in range(0, len(ids), 50):
        chunk = ids[i:i + 50]
        for a, b in spans:
            body = {"seriesid": chunk, "startyear": str(a), "endyear": str(b)}
            if key:
                body["registrationkey"] = key
            try:
                d = _get("https://api.bls.gov/publicAPI/v2/timeseries/data/", data=json.dumps(body).encode(), timeout=60)
                if d.get("status") != "REQUEST_SUCCEEDED":
                    log("[bls] %s-%s: %s %s" % (a, b, d.get("status"), (d.get("message") or [""])[:2]))
                for s in (d.get("Results") or {}).get("series", []):
                    for o in s.get("data", []):
                        p = o.get("period", "")
                        if p.startswith("M") and p != "M13":
                            try:
                                got.setdefault(s["seriesID"], {})["%s-%s" % (o["year"], p[1:])] = float(o["value"])
                            except (ValueError, KeyError):
                                pass
            except Exception as e:  # noqa: BLE001
                log("[bls] %s-%s refused: %s" % (a, b, e))
            time.sleep(0.6)
    for sid in ids:
        if got.get(sid):
            out[sid] = sorted(got[sid].items())
        else:
            missing.append((sid, "empty"))
    log("[bls] %d of %d series answered" % (len(out), len(ids)))
    return out, missing


def census_m3(cats, key, start="1992-01", log=print):
    """Census EITS M3, seasonally adjusted: new orders (NO), unfilled orders (UO), shipments (VS), inventories (TI)."""
    out, missing = {}, []
    for cat in cats:
        q = {"get": "cell_value,data_type_code,category_code,seasonally_adj", "for": "us:*", "time": "from " + start,
             "category_code": cat, "seasonally_adj": "yes"}
        if key:
            q["key"] = key
        url = "https://api.census.gov/data/timeseries/eits/m3?" + urllib.parse.urlencode(q)
        try:
            rows = _get(url, timeout=60)
            head = rows[0]
            iv, it, idt = head.index("cell_value"), head.index("time"), head.index("data_type_code")
            n = 0
            for r in rows[1:]:
                dt = r[idt]
                if dt in ("NO", "UO", "VS", "TI"):
                    try:
                        out.setdefault("%s:%s" % (cat, dt), {})[r[it][:7]] = float(r[iv])
                        n += 1
                    except ValueError:
                        pass
            if not n:
                missing.append((cat, "empty"))
        except Exception as e:  # noqa: BLE001
            missing.append((cat, str(e)[:60]))
        time.sleep(0.4)
    out = {k: sorted(v.items()) for k, v in out.items()}
    log("[census m3] %d series from %d categories" % (len(out), len(cats)))
    return out, missing


def census_m3_labels(key, log=print):
    try:
        d = _get("https://api.census.gov/data/timeseries/eits/m3/variables/category_code.json", timeout=40)
        vals = ((d.get("values") or {}).get("item")) or {}
        return dict(vals)
    except Exception as e:  # noqa: BLE001
        log("[census m3] labels refused: %s" % e)
        return {}


def census_trade(codes, key, start="2013-01", log=print):
    """Census international trade by NAICS: exports (total value) and general imports, monthly, not seasonally adjusted."""
    out, missing = {}, []
    for flow, var in (("exports", "ALL_VAL_MO"), ("imports", "GEN_VAL_MO")):
        for code in codes:
            q = {"get": "NAICS,%s" % var, "NAICS": code, "time": "from " + start}
            if key:
                q["key"] = key
            url = "https://api.census.gov/data/timeseries/intltrade/%s/naics?%s" % (flow, urllib.parse.urlencode(q))
            try:
                rows = _get(url, timeout=60)
                head = rows[0]
                iv, it = head.index(var), head.index("time")
                pts = {}
                for r in rows[1:]:
                    try:
                        pts[r[it][:7]] = float(r[iv])
                    except ValueError:
                        pass
                if pts:
                    out["%s:%s" % (flow, code)] = sorted(pts.items())
                else:
                    missing.append(("%s:%s" % (flow, code), "empty"))
            except Exception as e:  # noqa: BLE001
                missing.append(("%s:%s" % (flow, code), str(e)[:60]))
            time.sleep(0.4)
    log("[census trade] %d series" % len(out))
    return out, missing
