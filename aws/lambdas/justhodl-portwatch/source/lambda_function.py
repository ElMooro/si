"""PortWatch retained shipping research and complete query membership.

The protected wrapper records complete source responses and both outputs,
retains every prior history row, and publishes only a whole calculation.
The separate measurement_review uses exact calendar count fields. The original
legacy statistics below are preserved for inspection, not qualified as economic
forecasts or portfolio instructions. Query membership is reconciled with source
counts/IDs; separate HTTP requests do not constitute an atomic provider snapshot.
"""
import gzip
import json
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

import boto3
import portwatch_acquisition as acquisition

VERSION = "1.6.9"
BUCKET = "justhodl-dashboard-live"
KEY = "data/portwatch.json"
UA = {"User-Agent": "JustHodl research admin@justhodl.ai"}
S3 = boto3.client("s3", region_name="us-east-1")

BASE = "https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services"
CHOKE_REF = BASE + "/PortWatch_chokepoints_database/FeatureServer/0/query"
DAILY_CHOKE = BASE + "/Daily_Chokepoints_Data/FeatureServer/0/query"
DAILY_PORTS = BASE + "/Daily_Ports_Data/FeatureServer/0/query"
DISRUPT = BASE + "/portwatch_disruptions_database/FeatureServer/0/query"
PORTS_REF = BASE + "/PortWatch_ports_database/FeatureServer/0/query"
MAJOR_PORTS = ("shanghai", "singapore", "ningbo", "shenzhen",
               "qingdao", "busan", "rotterdam", "antwerp",
               "los angeles", "long beach", "hamburg",
               "jebel ali", "dubai", "houston", "santos",
               "tanjung pelepas", "port klang", "kaohsiung",
               "new york", "savannah", "yokohama", "tokyo",
               "haiphong", "ho chi minh", "cai mep", "mundra",
               "nhava sheva", "jawaharlal", "manzanillo",
               "bremerhaven", "colombo", "tanjung priok",
               "laem chabang", "gwangyang", "incheon", "pusan",
               "yangshan", "hai phong", "vung tau", "jawaharlal",
               "nhava", "klang", "priok", "bremen", "felixstowe",
               "algeciras", "valencia", "yokkaichi", "osaka", "kobe",
               "san antonio", "valparaiso", "mejillones", "callao",
               "matarani", "kotka", "hamina", "helsinki", "rauma",
               "jeddah", "dammam", "king abdulaziz", "jubail",
               "ras tanura", "yanbu", "antofagasta", "bahia de valparaiso",
               "san vicente", "coronel", "iquique", "quintero",
               "keelung", "taichung", "mailiao", "taipei", "hualien",
               "lirquen", "caleta patillos", "puerto caldera",
               "bahia quintero", "ventanas",
               "port hedland", "dampier", "hay point", "abbot point",
               "gladstone", "newcastle", "port walcott", "cape lambert",
               "port botany", "melbourne", "brisbane", "fremantle",
               "ras laffan", "hamad port", "doha-umm said", "al ruwais")
# v1.3: port-name -> nation fallback (ref country field is unreliable/blank
# for some rows; a known gateway's nation is a fact)
PORT_NATION = (("shanghai", "China"), ("yangshan", "China"),
               ("ningbo", "China"), ("shenzhen", "China"),
               ("qingdao", "China"), ("busan", "Korea"), ("pusan", "Korea"),
               ("gwangyang", "Korea"), ("incheon", "Korea"),
               ("kaohsiung", "Taiwan"), ("yokohama", "Japan"),
               ("tokyo", "Japan"), ("osaka", "Japan"), ("kobe", "Japan"),
               ("yokkaichi", "Japan"), ("singapore", "Singapore"),
               ("haiphong", "Vietnam"), ("hai phong", "Vietnam"),
               ("ho chi minh", "Vietnam"), ("cai mep", "Vietnam"),
               ("vung tau", "Vietnam"), ("hamburg", "Germany"),
               ("bremen", "Germany"), ("rotterdam", "Netherlands"),
               ("antwerp", "Belgium"), ("mundra", "India"),
               ("nhava", "India"), ("jawaharlal", "India"),
               ("manzanillo", "Mexico"), ("klang", "Malaysia"),
               ("tanjung pelepas", "Malaysia"), ("priok", "Indonesia"),
               ("laem chabang", "Thailand"), ("santos", "Brazil"),
               ("jebel ali", "UAE"), ("dubai", "UAE"),
               ("colombo", "Sri Lanka"),
               ("port hedland", "Australia"), ("dampier", "Australia"),
               ("hay point", "Australia"), ("abbot point", "Australia"),
               ("gladstone", "Australia"), ("port walcott", "Australia"),
               ("cape lambert", "Australia"), ("port botany", "Australia"),
               ("fremantle", "Australia"), ("brisbane", "Australia"),
               ("ras laffan", "Qatar"), ("hamad port", "Qatar"),
               ("umm said", "Qatar"), ("al ruwais", "Qatar"),
               ("antofagasta", "Chile"), ("valparaiso", "Chile"),
               ("san vicente", "Chile"), ("coronel", "Chile"),
               ("iquique", "Chile"), ("quintero", "Chile"),
               ("lirquen", "Chile"), ("patillos", "Chile"),
               ("caldera", "Chile"), ("mejillones", "Chile"),
               ("ventanas", "Chile"),
               ("keelung", "Taiwan"), ("taichung", "Taiwan"),
               ("mailiao", "Taiwan"), ("hualien", "Taiwan"),
               ("callao", "Peru"),
               ("matarani", "Peru"), ("kotka", "Finland"),
               ("hamina", "Finland"), ("helsinki", "Finland"),
               ("rauma", "Finland"), ("jeddah", "Saudi Arabia"),
               ("dammam", "Saudi Arabia"), ("king abdulaziz", "Saudi Arabia"),
               ("jubail", "Saudi Arabia"), ("ras tanura", "Saudi Arabia"),
               ("yanbu", "Saudi Arabia"),
               ("los angeles", "United States"),
               ("long beach", "United States"), ("houston", "United States"),
               ("new york", "United States"), ("savannah", "United States"))
# v1.2: export-nation aggregation — country -> gateway-port pulse
CODE3 = {"China": "CHN", "Chile": "CHL", "Korea": "KOR", "Japan": "JPN",
         "Taiwan": "TWN", "Singapore": "SGP", "Vietnam": "VNM",
         "Germany": "DEU", "India": "IND", "Mexico": "MEX",
         "Netherlands": "NLD", "United States": "USA", "Malaysia": "MYS",
         "Thailand": "THA", "Indonesia": "IDN", "Brazil": "BRA",
         "UAE": "ARE", "Sri Lanka": "LKA", "Belgium": "BEL", "Peru": "PER",
         "Finland": "FIN", "Saudi Arabia": "SAU", "Australia": "AUS",
         "Qatar": "QAT", "Switzerland": "CHE", "Canada": "CAN",
         "Norway": "NOR"}

EXPORT_NATIONS = (("taiwan province of china", "Taiwan"),
                  ("china", "China"), ("hong kong", "China"),
                  ("korea", "Korea"), ("japan", "Japan"),
                  ("taiwan province of china", "Taiwan"),
                  ("taiwan", "Taiwan"), ("singapore", "Singapore"),
                  ("viet", "Vietnam"), ("german", "Germany"),
                  ("india", "India"), ("mexico", "Mexico"),
                  ("netherland", "Netherlands"),
                  ("united states", "United States"), ("u.s.", "United States"),
                  ("malaysia", "Malaysia"), ("thailand", "Thailand"),
                  ("indonesia", "Indonesia"), ("brazil", "Brazil"),
                  ("emirates", "UAE"), ("sri lanka", "Sri Lanka"),
                  ("australia", "Australia"), ("qatar", "Qatar"),
                  ("belgium", "Belgium"), ("chile", "Chile"),
                  ("peru", "Peru"), ("finland", "Finland"),
                  ("saudi", "Saudi Arabia"))


_REQ = {"n": 0, "throttled": 0}
REQ_BUDGET = 140         # Unchanged native cap; incomplete batches cannot publish.


def _q(url, params, timeout=30, retries=3):
    """One ArcGIS query with 429 backoff (20s / 60s / 120s). The IMF layer is
    shared and keyless; Lambda's egress IPs are shared too, so a 429 says
    nothing about our own volume -- back off, then fall back to history."""
    if _REQ["n"] >= REQ_BUDGET:
        return {"_err": f"request budget {REQ_BUDGET} exhausted"}
    qs = urllib.parse.urlencode({**params, "f": "json"})
    last = None
    for i in range(retries):
        _REQ["n"] += 1
        try:
            # v1.6.2: long where-clauses (quoted id lists) exceed what the layer accepts on
            # a GET ('Unable to perform query. Please check your parameters.') -> POST
            if len(qs) > 1200:
                req = urllib.request.Request(url, data=qs.encode(), headers={**UA, "Content-Type": "application/x-www-form-urlencoded"})
            else:
                req = urllib.request.Request(url + "?" + qs, headers=UA)
            r = urllib.request.urlopen(req, timeout=timeout)
            j = json.loads(r.read())
            if isinstance(j, dict) and j.get("error"):
                err = j["error"]
                last = str(err)[:160]
                if str(err.get("code")) == "429" or "Too many" in last or "quota" in last.lower():
                    _REQ["throttled"] += 1
                    if i < retries - 1:
                        time.sleep((20, 60, 120)[min(i, 2)])
                        continue
                return {"_err": last}
            return j
        except Exception as e:
            last = str(e)[:120]
            if i < retries - 1:
                time.sleep(5)
    return {"_err": last or "unknown"}


def _feats(j):
    return [f.get("attributes") or {} for f in (j.get("features") or [])]


# ═══════════════════════════════════════════════════════════════════════════
# INDUSTRY EXPOSURE PER PORT (ops 3846)
# ═══════════════════════════════════════════════════════════════════════════
# Khalid: attach the industries most likely affected by each port, and by how
# much. THE TRAP AVOIDED: port throughput is TOTAL cargo, so "Shanghai -50.7%
# therefore Chinese electronics -50.7%" is a fabrication. A defensible figure
# needs real country x industry composition, which justhodl-import-canary
# already builds from US Census (HS6/NAICS x country, 16 industries, measured
# per-country shares_pct).
#
#   share_pct    = that country's MEASURED share of US imports in that line
#   exposure_pct = port_yoy_pct x share_pct/100
#
# EXPOSURE ARITHMETIC, NOT A FORECAST — same discipline as catchup_pct. Limits
# ship on every row and must never be stripped.

_IC_ALIASES = {
    "south korea": "Korea, South", "korea": "Korea, South",
    "the netherlands": "Netherlands", "viet nam": "Vietnam",
    "taiwan province of china": "Taiwan", "taiwan, province of china": "Taiwan",
}


def _ic_norm(name):
    n = str(name or "").strip()
    return _IC_ALIASES.get(n.lower(), n)


def load_industry_map():
    """{country: [{industry, line, code, share_pct, hhi, fragile, top_source}]}"""
    try:
        ic = json.loads(S3.get_object(
            Bucket=BUCKET, Key="data/import-canary.json")["Body"].read())
    except Exception as e:
        print("[industry] import-canary unavailable: %s" % str(e)[:90])
        return {}, None
    by_country = {}
    for ln in (ic.get("lines") or []):
        if not isinstance(ln, dict):
            continue
        con = ln.get("concentration") or {}
        shares = con.get("shares_pct")
        if not isinstance(shares, dict):
            continue
        for cty, share in shares.items():
            if not isinstance(share, (int, float)) or share <= 0:
                continue
            by_country.setdefault(str(cty).strip(), []).append({
                "industry": ln.get("industry"), "line": ln.get("label"),
                "code": ln.get("code"), "share_pct": round(float(share), 2),
                "hhi": con.get("hhi"), "fragile": con.get("fragile"),
                "top_source": con.get("top_source"),
            })
    for c in by_country:
        by_country[c].sort(key=lambda r: -r["share_pct"])
    return by_country, ic.get("generated_at")


def attach_industry_exposure(port, ind_map):
    cty = _ic_norm(port.get("country"))
    rows = ind_map.get(cty)
    if not rows:
        return {"available": False,
                "reason": ("no US-import trade composition for '%s' - this "
                           "country does not appear in the Census country "
                           "splits" % port.get("country"))}
    y = port.get("yoy_pct")
    out = []
    for r in rows[:8]:
        exp = (round(y * r["share_pct"] / 100.0, 2)
               if isinstance(y, (int, float)) else None)
        direction = None
        if isinstance(y, (int, float)):
            direction = ("SUPPLY HEADWIND - volumes falling, upstream input "
                         "risk and price pressure for buyers" if y < 0 else
                         "SUPPLY TAILWIND - volumes rising, easing input "
                         "availability for buyers")
        out.append(dict(r, exposure_pct=exp, direction=direction))
    return {
        "available": True, "country_matched": cty, "port_yoy_pct": y,
        "n_industries": len(out),
        "top_industry": out[0]["industry"] if out else None,
        "industries": out,
        "method": ("exposure_pct = port_yoy_pct x (country share of US imports "
                   "in that industry line). Shares are MEASURED from US Census "
                   "via import-canary, not assumed."),
        "limits": ("EXPOSURE ARITHMETIC, NOT A FORECAST. (1) Port throughput is "
                   "ALL cargo, so applying it to one industry assumes the "
                   "port's change is proportional across cargo types. "
                   "(2) Shares are US-IMPORT shares, not global trade shares. "
                   "(3) A port can fall for supply-side or weather reasons "
                   "unrelated to demand. A ranked exposure map, never a "
                   "prediction."),
    }


HIST_KEY = "data/warm/portwatch/history/daily-rows.json.gz"
HIST_DAYS = 450


def _row_date(a):
    d = a.get("date")
    try:
        if isinstance(d, (int, float)):
            return datetime.fromtimestamp(d / 1000, tz=timezone.utc).date()
        return datetime.fromisoformat(str(d)[:10]).date()
    except Exception:
        return None


def _load_history():
    try:
        o = S3.get_object(Bucket=BUCKET, Key=HIST_KEY)
        return json.loads(gzip.decompress(o["Body"].read()))
    except Exception:
        return {"choke": {}, "ports": {}, "through": {}, "version": VERSION}


def _save_history(h):
    try:
        S3.put_object(Bucket=BUCKET, Key=HIST_KEY, Body=gzip.compress(json.dumps(h).encode()),
                      ContentType="application/gzip")
    except Exception as e:
        print(f"[portwatch] history save failed: {e}")


def _merge_rows(store, rows, id_keys=("portid", "chokepoint_id")):
    """store: {"pid|YYYY-MM-DD": attrs}. Returns number of new/updated rows."""
    return acquisition.merge_rows(store, rows)


def _store_rows(store):
    return list(store.values())


def _store_through(store):
    return max((k.split("|", 1)[1] for k in store), default=None)


def _native_calculation(event=None, context=None):
    now = datetime.now(timezone.utc)
    since = now - timedelta(days=400)
    since_ms = int(since.timestamp() * 1000)
    _REQ["n"], _REQ["throttled"] = 0, 0
    hist = _load_history()
    query_reviews = []
    def complete_query(url, where):
        return acquisition.all_features(_q, url, where, lambda: REQ_BUDGET - _REQ["n"], query_reviews)

    out = {"ok": False, "version": VERSION, "generated_at": now.isoformat(),
           "chokepoints": [], "disruptions": [], "errors": [],
           "attribution": "IMF PortWatch (portwatch.imf.org) — UN Global "
                          "Platform AIS; public ArcGIS FeatureServer, keyless"}

    # 1) chokepoint reference (id -> name)
    ref = {"features": [{"attributes": a} for a in complete_query(CHOKE_REF, "1=1")]}
    names = {}
    reference_ids = set()
    for a in _feats(ref):
        if not isinstance(a.get("portid"), str) or not a["portid"] or a["portid"] in reference_ids:
            raise acquisition.AcquisitionError("Ambiguous chokepoint reference identity")
        reference_ids.add(a["portid"])
        pid = a.get("portid") or a.get("chokepoint_id") or a.get("id")
        nm = a.get("portname") or a.get("name") or a.get("fullname")
        if pid is not None and nm:
            names[str(pid)] = str(nm)
    out["ref_n"] = len(names)

    # 2) daily chokepoint series (primary layer; fallback = Daily_Ports
    #    filtered to chokepoint ids)
    def fetch_daily(url, entity_ids, store, filter_ids=False):
        first, today = since.date(), now.date()
        start = acquisition.cohort_start(store, entity_ids, first, today)
        where = f"date >= timestamp '{start.isoformat()}' AND date <= timestamp '{today.isoformat()}'"
        if filter_ids:
            where += " AND portid IN (" + acquisition.quoted_ids(entity_ids) + ")"
        rows = complete_query(url, where)
        for row in rows:
            day = acquisition.source_date(row.get('date'))
            ident = row.get('portid', row.get('chokepoint_id'))
            if day is None or not start <= day <= today or (filter_ids and ident not in entity_ids):
                raise acquisition.AcquisitionError('Provider row outside the declared calendar cohort')
        _merge_rows(store, rows)
        return _store_rows(store), None

    rows, err = fetch_daily(DAILY_CHOKE, sorted(set(names) | {k.split("|", 1)[0] for k in hist.get("choke", {})}), hist.setdefault("choke", {}))
    src_layer = "Daily_Chokepoints_Data"
    if err:
        out["errors"].append("daily_choke: " + err)
    if not rows and names:
        # ids are strings on this layer: quote them (v1.5 sent chokepoint1 bare -> 'Invalid field: chokepoint1')
        rows, err2 = fetch_daily(DAILY_PORTS, sorted(names), hist.setdefault("choke_fallback", {}), filter_ids=True)
        src_layer = "Daily_Ports_Data(filtered)"
        if err2:
            out["errors"].append("daily_ports: " + err2)
    out["daily_layer"] = src_layer
    out["daily_rows"] = len(rows)
    out["history_through"] = {"choke": _store_through(hist.get("choke") or {})}

    # 3) aggregate per chokepoint
    by = {}
    metric_field = None
    for a in rows:
        pid = str(a.get("portid") or a.get("chokepoint_id") or "")
        d = a.get("date")
        if not pid or d is None:
            continue
        if metric_field is None:
            for cand in ("n_total", "n_transit", "transit_calls", "n_cargo",
                         "n_ships", "capacity"):
                if isinstance(a.get(cand), (int, float)):
                    metric_field = cand
                    break
        v = a.get(metric_field) if metric_field else None
        if not isinstance(v, (int, float)):
            continue
        try:
            if isinstance(d, (int, float)):
                ds = datetime.fromtimestamp(d / 1000, tz=timezone.utc).date()
            else:
                ds = datetime.fromisoformat(str(d)[:10]).date()
        except Exception:
            continue
        by.setdefault(pid, []).append((ds, float(v)))
    out["metric_field"] = metric_field
    out["pids_seen"] = {p: len(v) for p, v in list(by.items())[:6]}
    out["date_span"] = ([str(min(d for d, _ in v)) + ".." + str(max(d for d, _ in v))
                          for v in list(by.values())[:1]] or [None])[0]

    def stats(series):
        series.sort()
        vals = [v for _, v in series]
        if len(vals) < 20:
            return None
        last7 = vals[-7:]
        prev30 = vals[-37:-7] or vals[-30:]
        base = vals[:-7][-358:]
        m = sum(base) / len(base)
        var = sum((x - m) ** 2 for x in base) / len(base)
        sd = var ** 0.5
        l7 = sum(last7) / len(last7)
        p30 = sum(prev30) / len(prev30)
        # same-window prior year if depth allows
        yoy = None
        if len(vals) >= 370:
            yr = vals[-372:-358]
            if yr:
                yprior = sum(yr) / len(yr)
                if yprior:
                    yoy = round(100 * (l7 / yprior - 1), 1)
        z = round((l7 - m) / sd, 2) if sd > 0 else None
        pvy = round(100 * (l7 / m - 1), 1) if m > 0 else None
        status = ("UNAVAILABLE" if z is None or pvy is None else
                  "DISRUPTED" if (z <= -1.5 or pvy <= -25) else
                  "ELEVATED" if (z >= 1.5 or pvy >= 25) else "NORMAL")
        return {"latest_7d_avg": round(l7, 1), "prev_30d_avg": round(p30, 1),
                "baseline_1y": round(m, 1), "z": z, "vs_baseline_pct": pvy,
                "yoy_pct": yoy, "n_days": len(vals),
                "last_date": str(series[-1][0]), "status": status}

    for pid, series in by.items():
        st = stats(series)
        if not st:
            continue
        out["chokepoints"].append({"id": pid,
                                   "name": names.get(pid, pid), **st})
    out["chokepoints"].sort(key=lambda c: (c["z"] is None, c["z"] or 0))

    # 4) IMF disruptions table (recent)
    disruption_rows = complete_query(DISRUPT, "1=1")
    out["disruption_reference"] = disruption_rows
    # Retain complete attributes as well as the backward-compatible selected fields.
    for a in disruption_rows:
        out["disruptions"].append({k: v for k, v in a.items()
            if k.lower() in ("portname", "name", "date", "start", "end", "comment",
                             "type", "status", "chokepoint", "objectid")})

    # v1.1: port-level activity layer (major ports, same stats frame)
    out["ports"] = []
    try:
        cand = {}
        _pref_rows = complete_query(PORTS_REF, "1=1")
        out["ports_ref_total"] = len(_pref_rows)
        out["ref_search"] = [
            {"name": (r2.get("portname") or "")[:36],
             "full": (r2.get("fullname") or "")[:36],
             "country": r2.get("country")}
            for r2 in _pref_rows
            if any(t in ((str(r2.get("portname") or "") + " " +
                          str(r2.get("fullname") or "")).lower())
                   for t in ("hambur", "phong", "kaohsiung", "callao", "kotka", "jeddah"))][:8]
        reference_ids = set()
        for a2 in _pref_rows:
            if not isinstance(a2.get("portid"), str) or not a2["portid"] or a2["portid"] in reference_ids:
                raise acquisition.AcquisitionError("Ambiguous port reference identity")
            reference_ids.add(a2["portid"])
            nm = (str(a2.get("portname") or "") + " " +
                  str(a2.get("fullname") or "")).lower()
            pid2 = a2.get("portid")
            if pid2 is None:
                continue
            for mp in MAJOR_PORTS:
                if mp in nm:
                    cand[str(pid2)] = {"name": a2.get("portname") or nm,
                                       "country": a2.get("country")}
                    break
        out["ports_ref_matched"] = len(cand)
        out["port_reference_review"] = [{"attributes": row,
            "selected_by_existing_name_rule": str(row.get("portid")) in cand,
            "matching_terms": [term for term in MAJOR_PORTS if term in
                (str(row.get("portname") or "") + " " + str(row.get("fullname") or "")).lower()]}
            for row in _pref_rows]
        if cand:
            # Preserve the old deterministic priority order; every match is queried.
            _PRIO = ("chile", "peru", "finland", "saudi", "taiwan",
                     "australia", "indonesia", "qatar", "germany",
                     "switzerland")
            def _pk(i2):
                c3 = str(cand[i2].get("country") or "").lower()
                return (0 if any(p3 in c3 for p3 in _PRIO) else 1, i2)
            _ids_all = sorted(cand, key=_pk)
            out["ports_ref_matched_total"] = len(_ids_all)
            # Bound query complexity, not universe/history. All cohorts must complete.
            prow, perr = [], None
            _chunks = [_ids_all[k:k + 10] for k in range(0, len(_ids_all), 10)]
            for _ch in _chunks:
                _rows, _err = fetch_daily(DAILY_PORTS, _ch, hist.setdefault("ports", {}), filter_ids=True)
                if _err:
                    perr = (perr + " | " if perr else "") + _err[:160]
            prow = _store_rows(hist.get("ports") or {})
            if perr:
                out["errors"].append("ports_daily: " + perr)
            out["history_through"]["ports"] = _store_through(hist.get("ports") or {})
            pby = {}
            pmetric = None
            for a2 in prow:
                pid2 = str(a2.get("portid") or "")
                d2 = a2.get("date")
                if pid2 not in cand or d2 is None:
                    continue
                if pmetric is None:
                    for c2 in ("portcalls", "n_total", "calls",
                               "import", "export"):
                        if isinstance(a2.get(c2), (int, float)):
                            pmetric = c2
                            break
                v2 = a2.get(pmetric) if pmetric else None
                if not isinstance(v2, (int, float)):
                    continue
                try:
                    if isinstance(d2, (int, float)):
                        ds2 = datetime.fromtimestamp(
                            d2 / 1000, tz=timezone.utc).date()
                    else:
                        ds2 = datetime.fromisoformat(str(d2)[:10]).date()
                except Exception:
                    continue
                pby.setdefault(pid2, []).append((ds2, float(v2)))
            out["ports_metric"] = pmetric
            # v1.4.3 forensics: trace Chile through every pipeline stage
            _cl_ids = [i3 for i3, m3 in cand.items()
                       if "chile" in str(m3.get("country") or "").lower()]
            out["chile_trace"] = {
                "in_cand": _cl_ids[:12],
                "in_query": [i3 for i3 in _cl_ids if i3 in _ids_all][:12],
                "rows_returned": {i3: len(pby.get(i3) or [])
                                   for i3 in _cl_ids[:8]},
                "sample": [(str(d3), v3) for d3, v3 in
                            (pby.get(_cl_ids[0]) or [])[-3:]]
                           if _cl_ids else []}
            for pid2, ser2 in pby.items():
                st2 = stats(ser2)
                if st2:
                    out["ports"].append({"id": pid2,
                                         "name": cand[pid2]["name"],
                                         "country": cand[pid2]["country"],
                                         **st2})
            out["ports"].sort(key=lambda p: (p["z"] is None, p["z"] or 0))
    except Exception as _pe:
        out["errors"].append("ports_layer: " + str(_pe)[:90])
    out["ports_ref_sample"] = [
        {"name": p["name"], "country": p.get("country")}
        for p in out["ports"][:14]]
    _matched_names = " ".join(p["name"].lower() for p in out["ports"])
    out["ref_misses"] = [mp for mp in MAJOR_PORTS
                         if mp not in _matched_names][:20]
    out["ports_disrupted"] = sum(1 for p in out["ports"]
                                 if p["status"] == "DISRUPTED")
    # v1.2: exporters pulse — group ports by country code
    exp = {}
    for p in out["ports"]:
        raw = str(p.get("country") or "").lower()
        pnm = str(p.get("name") or "").lower()
        nm = (next((v for k, v in EXPORT_NATIONS if k in raw), None)
              or next((v for k, v in PORT_NATION if k in pnm), None))
        if not nm:
            continue
        # v1.4.4 BUGFIX: nm[:3] made Chile AND China both "CHI" — Chile's
        # ports were silently merged into China's bucket (and China's larger
        # port count dominated the average). Key by full nation name.
        cc = CODE3.get(nm) or nm.upper().replace(" ", "")[:4]
        exp.setdefault(cc, {"country": nm, "ports": [], "pcts": [],
                            "zs": []})
        exp[cc]["ports"].append(p["name"])
        exp[cc]["pcts"].append(p["vs_baseline_pct"])
        exp[cc]["zs"].append(p["z"])
    out["exporters"] = []
    for cc, e in exp.items():
        avg = round(sum(e["pcts"]) / len(e["pcts"]), 1) if all(x is not None for x in e["pcts"]) else None
        az = round(sum(e["zs"]) / len(e["zs"]), 2) if all(x is not None for x in e["zs"]) else None
        verdict = ("UNAVAILABLE" if avg is None or az is None else
                   "SLOWING" if (avg <= -12 or az <= -1.2) else
                   "ACCELERATING" if (avg >= 12 or az >= 1.2) else "STABLE")
        out["exporters"].append({"code": cc, "country": e["country"],
                                 "n_ports": len(e["ports"]),
                                 "ports": e["ports"][:4],
                                 "avg_vs_baseline_pct": avg,
                                 "avg_z": az, "verdict": verdict})
    out["exporters"].sort(key=lambda x: (x["avg_vs_baseline_pct"] is None, x["avg_vs_baseline_pct"] or 0))
    out["exporters_slowing"] = [x["country"] for x in out["exporters"]
                                if x["verdict"] == "SLOWING"]

    worst = worst_lane(out["chokepoints"])
    out["worst"] = ({"name": worst["name"], "z": worst["z"],
                     "vs_baseline_pct": worst["vs_baseline_pct"],
                     "status": worst["status"]} if worst else None)
    out["n_disrupted"] = sum(1 for c in out["chokepoints"]
                             if c["status"] == "DISRUPTED")
    out["ok"] = len(out["chokepoints"]) >= 5

    # ── industry exposure per port (ops 3846) ──
    try:
        _imap, _ic_gen = load_industry_map()
        _n_ok = 0
        for _p in out.get("ports", []):
            _p["industry_exposure"] = attach_industry_exposure(_p, _imap)
            if _p["industry_exposure"].get("available"):
                _n_ok += 1
        out["industry_exposure_summary"] = {
            "source": "data/import-canary.json",
            "import_canary_generated_at": _ic_gen,
            "countries_with_composition": len(_imap),
            "ports_with_exposure": _n_ok,
            "ports_total": len(out.get("ports", [])),
            "industries_covered": sorted({r["industry"] for v in _imap.values()
                                          for r in v if r.get("industry")}),
            "method": ("exposure_pct = port_yoy_pct x measured country share of "
                       "US imports in each industry line"),
            "limits": ("Exposure arithmetic, not a forecast. Port volumes are "
                       "all-cargo; shares are US-import, not global."),
        }
        print("[industry] %d/%d ports carry exposure; %d countries"
              % (_n_ok, len(out.get("ports", [])), len(_imap)))
    except Exception as _ie:
        out["industry_exposure_summary"] = {"error": str(_ie)[:200]}
        print("[industry] failed: %s" % str(_ie)[:120])

    out["acquisition_review"] = {"contract": acquisition.CONTRACT, "queries": query_reviews,
        "port_name_selection_terms": list(MAJOR_PORTS),
        "port_selection": "All matches to the inherited name rules; not a world-port census or an economic weighting.",
        "calendar_acquisition": "Each queried entity contributes its earliest missing calendar date or three-day revision overlap within the existing 400-day lookback (up to 401 calendar dates). Older revisions are not proven complete.",
        "provider_snapshot_atomic": False, "point_in_time_verified": False,
        "request_budget": REQ_BUDGET, "partial_publication_allowed": False}
    out["acquisition_review"]["port_cohort_max_ids"] = 10
    _save_history(hist)
    out["requests"] = {"n": _REQ["n"], "throttled_429": _REQ["throttled"], "budget": REQ_BUDGET}
    S3.put_object(Bucket=BUCKET, Key=KEY,
                  Body=json.dumps(out, default=str).encode(),
                  ContentType="application/json",
                  CacheControl="public, max-age=900")
    print(f"[portwatch] layer={src_layer} rows={len(rows)} "
          f"chokepoints={len(out['chokepoints'])} metric={metric_field} "
          f"worst={out['worst']}")
    return {"ok": out["ok"], "chokepoints": len(out["chokepoints"]),
            "worst": out["worst"], "rows": len(rows)}


def worst_lane(chokepoints, least_ships=5):
    """The sea lane furthest below its own usual traffic. The list is in z order, and a lane that swings a lot has a
    small z even when it is almost empty, so its first row can be a lane in normal state (Cape of Good Hope while the
    Kerch and Hormuz straits were 94% and 80% down). A lane with under five ships a day is too thin to judge."""
    known = [c for c in chokepoints if c.get("vs_baseline_pct") is not None and (c.get("baseline_1y") or 0) >= least_ships]
    return min(known, key=lambda c: c["vs_baseline_pct"]) if known else None


def lambda_handler(event=None, context=None):
    import sys
    from portwatch_store import run
    try:
        result=run(sys.modules[__name__],event,context)
        return {"statusCode":200 if result["published"] else 409,"body":json.dumps(result)}
    except Exception as exc:
        # The message says which check stopped the run (fixed wording, no keys).
        detail=str(exc)[:240]
        print("PortWatch preserved publication failed: "+type(exc).__name__+": "+detail)
        return {"statusCode":503,"body":json.dumps({"ok":False,"error":type(exc).__name__,"detail":detail})}


if __name__ == "__main__":
    print(json.dumps(lambda_handler(), indent=2)[:2000])
