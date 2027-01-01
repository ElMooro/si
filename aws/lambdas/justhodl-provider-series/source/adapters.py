"""adapters - one reader per provider whose data the platform stores only as files.

Each adapter has:
  sig(ctx)   -> a short text that changes when the provider's stored files change (cheap: one small read or HEAD)
  build(ctx) -> {"series": [{id, name, unit, freq, cat, cat_name, obs}], "ext": [...], "note": str}
     series: local id (made into lib:<provider>/<id>) with its observations, stored by this engine
     ext:    rows for series another resolver already serves (full id, e.g. official-yields:au-10y-rba or fred:DGS10),
             listed under this provider without copying the data
ctx gives get_json(key), get_bytes(key), head(key) and list_keys(prefix).  Adapters read only the platform's own stored
files (never the network), so the data is exactly what the provider engines banked.
"""
import ps_core as P

# justhodl-* engines built on aws/shared/risk_sources.py: hot packet data/<slug>.json + one gzip file per series
# data/warm/<slug>/series/<id>.json.gz + data/warm/<slug>/state.json
PACKET = {
    "eba-risk-dashboard": "EBA risk dashboard",
    "epu": "Economic policy uncertainty",
    "esma-ratings": "ESMA credit ratings",
    "fao-food-price-index": "FAO food price index",
    "fdic-bankfind": "FDIC BankFind",
    "fhfa-hpi": "FHFA house prices",
    "fragile-states-index": "Fragile States Index",
    "nyfed-cmdi": "NY Fed corporate bond market distress",
    "nyfed-hhdc": "NY Fed household debt and credit",
    "risk": "Risk",
    "world-uncertainty-index": "World Uncertainty Index",
    "worldbank-wgi": "World Bank governance indicators",
}


def _title(s):
    s = str(s or "").replace("_", " ").replace("-", " ").strip()
    return (s[:1].upper() + s[1:]) if s else "All series"


def packet_adapter(slug):
    def sig(ctx):
        st = ctx.get_json("data/warm/%s/state.json" % slug) or {}
        return "%s:%s" % (st.get("generated_at"), st.get("n_series"))

    def build(ctx):
        hot = ctx.get_json("data/%s.json" % slug) or {}
        st = ctx.get_json("data/warm/%s/state.json" % slug) or {}
        meta = hot.get("series") or {}
        order = hot.get("series_order") or st.get("catalog") or list(meta)
        keys = ["data/warm/%s/series/%s.json.gz" % (slug, sid) for sid in order]
        bodies = ctx.get_many(keys)
        out = []
        for sid, key in zip(order, keys):
            w = bodies.get(key) or {}
            m = meta.get(sid) or {}
            obs = P.clean_obs(w.get("points") or [])
            if not obs:
                continue
            grp = m.get("group") or ""
            out.append({"id": sid, "name": m.get("label") or w.get("label") or sid, "unit": m.get("unit") or w.get("unit"),
                        "freq": m.get("freq") or w.get("freq"), "cat": P.slug(grp) if grp else "all", "cat_name": _title(grp), "obs": obs})
        return {"series": out, "note": (hot.get("description") or hot.get("title") or "")[:300]}
    return {"name": PACKET[slug], "sig": sig, "build": build}


def official_yields():
    st_key = "data/warm/official-yields/_state.json"

    def sig(ctx):
        st = ctx.get_json(st_key) or {}
        return "%s:%s" % (st.get("banked_at"), st.get("count"))

    def build(ctx):
        st = ctx.get_json(st_key) or {}
        cat = st.get("catalog") or []
        bodies = ctx.get_many([c["key"] for c in cat if c.get("key")])
        ext = []
        for c in cat:
            j = bodies.get(c.get("key")) or {}
            obs = P.clean_obs(j.get("observations") or j.get("points") or j.get("series") or [])
            country = c["id"].split("-")[0].upper()
            ext.append({"id": "official-yields:" + c["id"], "name": j.get("title") or j.get("name") or c["id"], "unit": "Percent", "freq": "D",
                        "first": obs[0][0] if obs else None, "last": obs[-1][0] if obs else c.get("last"), "n": len(obs) or c.get("n_obs"),
                        "cat": "country-" + country.lower(), "cat_name": country})
        return {"ext": ext, "note": "Government bond yields from central banks' own files (RBA, BoC, Bundesbank, ECB and others)."}
    return {"name": "Official government bond yields", "sig": sig, "build": build}


def te_mirror():
    st_key = "data/warm/te-mirror/_state.json"

    def sig(ctx):
        st = ctx.get_json(st_key) or {}
        return "%s:%s" % (st.get("as_of"), len(st.get("done") or []))

    def build(ctx):
        st = ctx.get_json(st_key) or {}
        done = set(st.get("done") or [])
        ext = [{"id": "fred:" + sid, "name": sid, "unit": None, "freq": None, "first": None, "last": None, "n": None,
                "cat": "fred-copies", "cat_name": "Kept copies of FRED series"} for sid in st.get("catalog") or [] if sid in done]
        return {"ext": ext, "note": "A kept copy of FRED series; each row opens the FRED series itself."}
    return {"name": "FRED mirror", "sig": sig, "build": build}


ADAPTERS = {slug: packet_adapter(slug) for slug in PACKET}
ADAPTERS["official-yields"] = official_yields()
ADAPTERS["te-mirror"] = te_mirror()


# ------------------------------------------------------------------ readers for single providers (v1.1.0)
import csv as _csv  # noqa: E402
import io as _io  # noqa: E402
import re as _re  # noqa: E402
import zipfile as _zip  # noqa: E402
import gzip as _gzip  # noqa: E402

import walk as W  # noqa: E402


def _gunzip(raw):
    import gzip
    if raw and raw[:2] == b"\x1f\x8b":
        return gzip.decompress(raw)
    return raw


def _keys_sig(ctx, prefixes, suffixes=None):
    out = []
    for p in prefixes:
        for k, size, etag in ctx.list_keys(p):
            if not suffixes or k.lower().endswith(suffixes):
                out.append("%s:%s" % (k.rsplit("/", 1)[-1], etag[:8]))
    import hashlib
    return "%d:%s" % (len(out), hashlib.sha1("|".join(sorted(out)).encode()).hexdigest()[:16])


BEA_UNIT_MULT = {"3": "thousands", "6": "millions", "9": "billions"}


def bea_table_name(t):
    m = _re.fullmatch(r"T(\d)(\d{2})(\d{2})([A-Z]?)", t)
    if not m:
        return t
    a, b, c, s = m.group(1), int(m.group(2)), int(m.group(3)), m.group(4)
    return "Table %s.%d%s%s" % (a, b, (".%d" % c) if c else "", s)


def bea():
    prefix = "data/warm/usgov/bea/tables/"

    def sig(ctx):
        return _keys_sig(ctx, [prefix], (".json.gz", ".json"))

    def build(ctx):
        keys = [k for k, size, _ in ctx.list_keys(prefix) if k.endswith((".json.gz", ".json"))]

        def series():
            for i in range(0, len(keys), 24):
                docs = ctx.get_many(keys[i:i + 24])
                for key in keys[i:i + 24]:
                    d = docs.get(key) or {}
                    rows = d.get("rows") or []
                    if not rows:
                        continue
                    dataset = key[len(prefix):].split("/")[0]
                    table = d.get("table") or key.rsplit("/", 1)[-1].split(".")[0]
                    acc, meta, names = {}, {}, {}
                    for r in rows:
                        tp = str(r.get("TimePeriod") or "")
                        f = "Q" if "Q" in tp else "M" if "M" in tp else "A"
                        k = (r.get("SeriesCode"), r.get("LineNumber"), f)
                        acc.setdefault(k, []).append([tp, r.get("DataValue")])
                        if k not in meta:
                            unit = r.get("CL_UNIT") or ""
                            mult = BEA_UNIT_MULT.get(str(r.get("UNIT_MULT") or ""))
                            if unit == "Level" and r.get("METRIC_NAME"):
                                unit = r["METRIC_NAME"] + ((", " + mult) if mult else "")
                            elif r.get("METRIC_NAME") and r["METRIC_NAME"] not in unit:
                                unit = "%s (%s)" % (unit, r["METRIC_NAME"])
                            meta[k] = (r.get("LineDescription") or r.get("SeriesCode"), unit)
                            names.setdefault((meta[k][0], f), []).append(k)
                    tname = bea_table_name(table)
                    for k, obs in acc.items():
                        code, line, f = k
                        nm, unit = meta[k]
                        if len(names.get((nm, f)) or []) > 1:
                            nm = "%s (line %s)" % (nm, line)
                        yield {"id": "%s.%s.L%s.%s" % (table, code, line, f), "name": "%s · %s" % (nm, tname), "unit": unit, "freq": f,
                               "cat": P.slug("%s-%s" % (dataset, table)), "cat_name": "%s %s" % (dataset, tname), "obs": P.clean_obs(obs)}
        return {"series": series(), "note": "Every line of every BEA table the platform stores (NIPA and the others), quarterly, monthly and yearly as BEA publishes them."}
    return {"name": "BEA national accounts tables", "sig": sig, "build": build}


FED_MULT = {"1000": "thousands", "1000000": "millions", "1000000000": "billions"}
FED_PREFIXES = ("data/warm/frbddp-full/", "data/warm/usgov/fed-ddp/", "data/warm/usgov/ddp/")


def fed_board():
    def sig(ctx):
        return _keys_sig(ctx, FED_PREFIXES, (".zip",))

    def build(ctx):
        import xml.etree.ElementTree as ET
        pick = {}
        for p in FED_PREFIXES:
            for k, size, etag in ctx.list_keys(p):
                if k.lower().endswith(".zip"):
                    stem = k.rsplit("/", 1)[-1][:-4].upper()
                    pick.setdefault(stem, k)                  # the full package lane first
        releases = sorted(pick)

        def series():
            seen = set()
            for rel in releases:
                raw = ctx.get_bytes(pick[rel])
                if not raw:
                    continue
                try:
                    z = _zip.ZipFile(_io.BytesIO(raw))
                except Exception:  # noqa: BLE001
                    continue
                for member in [n for n in z.namelist() if n.lower().endswith("_data.xml")]:
                    title = rel
                    for ev, el in ET.iterparse(z.open(member), events=("end",)):
                        tag = el.tag.rsplit("}", 1)[-1]
                        if tag == "Name" and title == rel and el.text and "message" in el.tag:
                            title = el.text.strip()
                        if tag != "Series":
                            continue
                        sid = el.get("SERIES_NAME")
                        desc = {}
                        for a in el.iter():
                            if a.tag.endswith("Annotation"):
                                t = [x.text for x in a if x.tag.endswith("AnnotationType")]
                                v = [x.text for x in a if x.tag.endswith("AnnotationText")]
                                if t and v:
                                    desc[(t[0] or "").strip()] = (v[0] or "").strip()
                        obs = [[o.get("TIME_PERIOD"), o.get("OBS_VALUE")] for o in el if o.tag.endswith("Obs")]
                        unit = (el.get("UNIT") or "").replace(":_", " ").replace("_", " ")
                        mult = el.get("UNIT_MULT")
                        el.clear()
                        if not sid or sid in seen:
                            continue
                        seen.add(sid)
                        obs = [o for o in P.clean_obs(obs) if W.valid(o[0])]
                        if len(obs) < 2:
                            continue
                        if mult and mult not in ("1", "0"):
                            unit = "%s (%s)" % (unit, FED_MULT.get(mult, "x" + mult))
                        yield {"id": sid, "name": desc.get("Long Description") or desc.get("Short Description") or sid,
                               "unit": unit or None, "freq": W.freq_of(obs), "cat": P.slug(rel), "cat_name": title if title != rel else rel, "obs": obs}
        return {"series": series(), "note": "Every series in the Federal Reserve Board's release packages the platform stores (H.15 rates, H.10 dollar, H.8 banks, H.4.1 balance sheet, G.19 credit, Z.1 financial accounts, commercial paper and the rest)."}
    return {"name": "Federal Reserve Board releases", "sig": sig, "build": build}


TIC_MONTHS = {m: i + 1 for i, m in enumerate(("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"))}


def tic_holders(text):
    """Treasury's mfhhis01.txt (major foreign holders, 12-month blocks) -> {country: [[date, value]]}."""
    out, dates = {}, None
    months = None
    for line in text.splitlines():
        cells = [c.strip().strip('"') for c in next(_csv.reader([line], delimiter="\t"))] if line.strip() else []
        if not cells:
            continue
        low = [c.lower()[:3] for c in cells]
        if sum(1 for c in low if c in TIC_MONTHS) >= 6:
            months = [(j, TIC_MONTHS[c]) for j, c in enumerate(low) if c in TIC_MONTHS]
            dates = None
            continue
        if months and sum(1 for c in cells if _re.fullmatch(r"\d{4}", c)) >= 6:
            dates = {j: "%s-%02d-01" % (cells[j], m) for j, m in months if j < len(cells) and _re.fullmatch(r"\d{4}", cells[j])}
            continue
        if dates and cells[0] and not cells[0].startswith("-"):
            vals = {j: P.num(cells[j]) for j in dates if j < len(cells)}
            if sum(1 for v in vals.values() if v is not None) >= 3:
                lab = _re.sub(r"\s+\d+/$", "", cells[0]).strip()
                for j, v in vals.items():
                    if v is not None:
                        out.setdefault(lab, []).append([dates[j], v])
    return out


def tic():
    key = "data/warm/tic-full/mfhhis01.txt"

    def sig(ctx):
        return ctx.head(key)

    def build(ctx):
        raw = ctx.get_bytes(key)
        text = (raw or b"").decode("latin-1")
        out = []
        for lab, obs in tic_holders(text).items():
            o = P.clean_obs(obs)
            if len(o) >= 3:
                out.append({"id": "holders." + W.make_local([lab]), "name": "%s: holdings of US Treasury securities" % lab, "unit": "Billions of dollars",
                            "freq": "M", "cat": "major-foreign-holders", "cat_name": "Major foreign holders of Treasury securities", "obs": o})
        return {"series": out, "note": "Treasury International Capital: major foreign holders of US Treasury securities, every country Treasury lists, month by month."}
    return {"name": "US Treasury TIC", "sig": sig, "build": build}


# ETA 539 (weekly claims), columns as the Department of Labor's data map names them
DOL_539 = {"c3": ("ic", "Initial claims, state programs", "Claims"), "c4": ("fic", "Initial claims, federal employees (UCFE)", "Claims"),
           "c5": ("xic", "Initial claims, former service members (UCX)", "Claims"), "c8": ("cw", "Continued weeks claimed, state programs", "Weeks claimed"),
           "c9": ("fcw", "Continued weeks claimed, federal employees (UCFE)", "Weeks claimed"), "c10": ("xcw", "Continued weeks claimed, former service members (UCX)", "Weeks claimed"),
           "c18": ("ce", "Covered employment", "Persons"), "c19": ("iur", "Insured unemployment rate", "Percent"),
           "c20": ("iur13", "Insured unemployment rate, 13-week average", "Percent")}
STATES = {"AK": "Alaska", "AL": "Alabama", "AR": "Arkansas", "AZ": "Arizona", "CA": "California", "CO": "Colorado", "CT": "Connecticut", "DC": "District of Columbia",
          "DE": "Delaware", "FL": "Florida", "GA": "Georgia", "HI": "Hawaii", "IA": "Iowa", "ID": "Idaho", "IL": "Illinois", "IN": "Indiana", "KS": "Kansas", "KY": "Kentucky",
          "LA": "Louisiana", "MA": "Massachusetts", "MD": "Maryland", "ME": "Maine", "MI": "Michigan", "MN": "Minnesota", "MO": "Missouri", "MS": "Mississippi", "MT": "Montana",
          "NC": "North Carolina", "ND": "North Dakota", "NE": "Nebraska", "NH": "New Hampshire", "NJ": "New Jersey", "NM": "New Mexico", "NV": "Nevada", "NY": "New York",
          "OH": "Ohio", "OK": "Oklahoma", "OR": "Oregon", "PA": "Pennsylvania", "PR": "Puerto Rico", "RI": "Rhode Island", "SC": "South Carolina", "SD": "South Dakota",
          "TN": "Tennessee", "TX": "Texas", "UT": "Utah", "VA": "Virginia", "VI": "Virgin Islands", "VT": "Vermont", "WA": "Washington", "WI": "Wisconsin", "WV": "West Virginia", "WY": "Wyoming"}


def dol():
    key = "data/warm/dol-full/src/ar539.csv"

    def sig(ctx):
        return ctx.head(key)

    def build(ctx):
        raw = _gunzip(ctx.get_bytes(key) or b"")
        rd = _csv.DictReader(_io.StringIO(raw.decode("latin-1")))
        acc = {}
        for r in rd:
            st, d = (r.get("st") or "").strip(), (r.get("rptdate") or "").strip()
            if not st or not W.as_date(d):
                continue
            ref = (r.get("c2") or "").strip()                 # continued weeks are counted for the week before the report week
            for c, (code, _, _) in DOL_539.items():
                v = P.num(r.get(c))
                if v is not None:
                    day = ref if code in ("cw", "fcw", "xcw") and W.as_date(ref) else d
                    acc.setdefault((st, c), []).append([day, v])
        out = []
        for (st, c), obs in acc.items():
            code, label, unit = DOL_539[c]
            o = P.clean_obs(obs)
            if len(o) >= 3:
                out.append({"id": "ar539.%s.%s" % (st, code), "name": "%s: %s (weekly, not seasonally adjusted)" % (STATES.get(st, st), label), "unit": unit,
                            "freq": "W", "cat": "weekly-claims-" + code, "cat_name": "Weekly claims by state · " + label, "obs": o})
        return {"series": out, "note": "Unemployment insurance weekly claims by state from the Labor Department's ETA 539 report, since 1986 (not seasonally adjusted)."}
    return {"name": "US Labor Department unemployment insurance", "sig": sig, "build": build}


BMX_UNITS = {"SF43718": "Pesos per US dollar", "SF61745": "Percent", "SP68257": "Pesos per UDI"}


def banxico():
    key = "data/warm/banxico/core-series.json.gz"

    def sig(ctx):
        return ctx.head(key)

    def build(ctx):
        j = ctx.get_json(key) or {}
        out = []
        for s in (((j.get("payload") or {}).get("bmx") or {}).get("series") or []):
            obs = []
            for x in s.get("datos") or []:
                m = _re.fullmatch(r"(\d{1,2})/(\d{1,2})/(\d{4})", str(x.get("fecha") or ""))
                if m:
                    obs.append(["%s-%02d-%02d" % (m.group(3), int(m.group(2)), int(m.group(1))), x.get("dato")])
            o = [p for p in P.clean_obs(obs) if W.valid(p[0])]
            if len(o) >= 3:
                out.append({"id": s.get("idSerie"), "name": _re.sub(r"\s+", " ", s.get("titulo") or s.get("idSerie")).strip(), "unit": BMX_UNITS.get(s.get("idSerie")),
                            "freq": W.freq_of(o), "cat": "sie", "cat_name": "Banxico SIE", "obs": o})
        return {"series": out, "note": "Banco de México's own series kept by the platform (peso fix rate, target rate, UDIS)."}
    return {"name": "Banco de México", "sig": sig, "build": build}


def taiwan_revenue():
    pkey, ckey, hot = "data/warm/taiwan-revenue/panel.json.gz", "data/warm/taiwan-revenue/companies.json.gz", "data/taiwan-revenue.json"

    def sig(ctx):
        return "%s|%s" % (ctx.head(pkey), ctx.head(hot))

    def build(ctx):
        p = ctx.get_json(pkey) or {}
        comp = ctx.get_json(ckey) or {}
        months = [W.as_date(m) for m in p.get("months") or []]
        out = []
        for code, vals in (p.get("revenue") or {}).items():
            obs = [[d, v] for d, v in zip(months, vals or []) if d and v is not None]
            o = P.clean_obs(obs)
            if len(o) < 3:
                continue
            c = comp.get(code) or {}
            ind = c.get("industry") or "other"
            out.append({"id": "company." + code, "name": "%s %s monthly revenue" % (code, c.get("name") or ""), "unit": "Thousand New Taiwan dollars",
                        "freq": "M", "cat": "companies-" + P.slug(ind) if P.slug(ind) != "other" else "companies-" + W.make_local([ind]).lower()[:40],
                        "cat_name": "Companies · %s" % ind, "obs": o})
        f = W.walk(ctx.get_json(hot) or {}, ("Taiwan market",))
        out += W.to_series(f, cat_depth=2, skip_parts=0)
        return {"series": out, "note": "Monthly revenue of every company listed in Taiwan (TWSE and TPEx), as each company filed it, plus the market totals."}
    return {"name": "Taiwan monthly company revenue", "sig": sig, "build": build}


def dtcc():
    key = "data/cds-desk-history.json"

    def sig(ctx):
        return ctx.head(key)

    def build(ctx):
        j = ctx.get_json(key) or {}
        out = []
        for name, v in (j.get("names") or {}).items():
            o = P.clean_obs(v.get("points") or [])
            if len(o) >= 3:
                out.append({"id": "cds." + W.make_local([name]), "name": "%s 5-year CDS spread" % (v.get("raw") or name), "unit": "Basis points",
                            "freq": "D", "cat": "cds-names", "cat_name": "Credit default swap spreads by name", "obs": o})
        return {"series": out, "note": "Credit default swap spreads read from DTCC's public trade reports, one series per reference name (days with trades)."}
    return {"name": "DTCC credit default swaps", "sig": sig, "build": build}


def files_adapter(name, files=(), prefixes=(), note="", units=None, drop=(), suffixes=(".json", ".json.gz", ".csv", ".csv.gz", ".zip", ".txt")):
    """Any provider whose stored files are JSON or CSV: every series found inside, named by where it sits."""
    def keys_of(ctx):
        ks = [(k, lab) for k, lab in files]
        for p in prefixes:
            for k, size, _ in ctx.list_keys(p):
                if k.lower().endswith(suffixes) and not k.rsplit("/", 1)[-1].startswith("_") and size < 60_000_000:
                    ks.append((k, None))
        return ks

    def sig(ctx):
        hs = [str(ctx.head(k)) for k, _ in files]
        return "%s|%s" % ("|".join(hs), _keys_sig(ctx, prefixes, suffixes) if prefixes else "")

    def build(ctx):
        out = []
        for k, lab in keys_of(ctx):
            raw = _gunzip(ctx.get_bytes(k))
            if not raw:
                continue
            label = lab or _re.sub(r"(__[0-9a-f-]{20,})?\.(json|csv|zip|txt)(\.gz)?$", "", k.rsplit("/", 1)[-1], flags=_re.I).replace("-", " ")
            f = W.bytes_series(raw, (label,), W.Found(drop=drop))
            out += W.to_series(f, cat_depth=2 if lab else 1, units=units)
        return {"series": out, "note": note}
    return {"name": name, "sig": sig, "build": build}


ADAPTERS["bea"] = dict(bea(), need=240)
ADAPTERS["fed-board"] = dict(fed_board(), need=480)
ADAPTERS["tic"] = tic()
ADAPTERS["dol"] = dict(dol(), need=180)
ADAPTERS["banxico"] = banxico()
ADAPTERS["taiwan-revenue"] = taiwan_revenue()
ADAPTERS["dtcc"] = dtcc()
ADAPTERS["cryptoquant"] = files_adapter("CryptoQuant", files=[("data/cryptoquant-series.json", "On-chain"), ("data/crypto-exchange-flows-history.json", "Exchange flows")],
                                        note="CryptoQuant on-chain and exchange-flow series the platform keeps.")
ADAPTERS["coinbase"] = files_adapter("Coinbase", files=[("data/coinbase-premium-history.json", "Coinbase premium")],
                                     units={"btc": "Percent", "eth": "Percent"}, note="Coinbase price premium over other exchanges (percent, last reading each day).")
# the banks keep their own folders; the library reads each bank's published reading at the key its shared reader names
import korea_trade_read
import rents_read

ADAPTERS["korea-trade"] = files_adapter("Korea trade", files=[(korea_trade_read.DOCUMENT, "Monthly release")],
                                        units={"usd": "Billions of US dollars", "_bn": "Billions of US dollars", "yoy": "Percent change on a year earlier"},
                                        note="Korea's monthly exports and imports release (Ministry of Trade, Industry and Resources): totals, items and regions.")
ADAPTERS["peru-copper"] = files_adapter("Peru copper", files=[("data/peru-copper.json", "Copper production")], units={"copper": "Fine metric tons"},
                                        note="Peru's copper production from the central bank (BCRP), monthly.")
ADAPTERS["taiwan-moea"] = files_adapter("Taiwan economics ministry", files=[("data/taiwan-moea.json", "MOEA")],
                                        note="Taiwan export orders and semiconductor production and inventory (Ministry of Economic Affairs).")
ADAPTERS["ici-flows"] = files_adapter("ICI fund flows", files=[("data/ici-fund-flows.json", "Fund flows")], units={"": "Millions of dollars"},
                                      note="Investment Company Institute weekly fund flows and money market fund assets.")
ADAPTERS["rents-housing"] = files_adapter("Rents and housing", files=[(rents_read.DOCUMENT, "Rents and housing")],
                                          note="US rents and housing: price index rents, new-tenant rent research index, vacancy, home prices and listings.")
# the PBoC tables only: the bank's own summary reading is left to the shared reader that other engines use
ADAPTERS["china-money"] = files_adapter("China money and credit", files=[("data/warm/china-money/panel.json.gz", "PBoC tables")],
                                        note="The People's Bank of China's money supply and total social financing tables, month by month.")
ADAPTERS["nasa"] = files_adapter("NASA POWER weather", prefixes=["data/warm/nasa-power/"], drop=(-999.0,),
                                 units={"t2m": "Degrees Celsius", "prectot": "Millimetres a day"}, note="NASA POWER daily weather at the platform's farm-belt points (temperature, rain).")
ADAPTERS["hk-data"] = files_adapter("Hong Kong statistics", prefixes=["data/warm/asia-trade/hk/"], suffixes=(".json.gz", ".csv.gz", ".json", ".csv"),
                                    note="Hong Kong government open data the platform keeps (trade and Census and Statistics tables).")
ADAPTERS["cl-datos"] = files_adapter("Chile open data", prefixes=["data/warm/asia-trade/cl/"], suffixes=(".csv.gz", ".csv"),
                                     note="Chile's open data tables the platform keeps (mining and trade by country, yearly).")
# ---- regional Federal Reserve Banks (v1.6.x): each bank's own series, wherever the platform can open them
# Two places hold them: FRED, which hosts many regional Fed series (named by an FRB<bank> suffix or prefix, or by the bank in the
# title), listed from the platform's FRED catalogue (data/warm/fred-catalog/series-meta/); and the reviewed regional Fed
# directory (regionalfed:<dataset>:<key>, read straight from each bank's site), kept by the data library.  Rows point at those
# ids (ext rows), so the chart opens them through their own resolvers; nothing is copied.
RF_BANKS = {"ATL": "Atlanta", "CLE": "Cleveland", "DAL": "Dallas", "PHI": "Philadelphia", "NY": "New York", "RIC": "Richmond",
            "SF": "San Francisco", "STL": "St. Louis", "MIN": "Minneapolis", "BOS": "Boston", "CHI": "Chicago", "KC": "Kansas City"}
RF_SLUG = {v: _re.sub(r"[^a-z]+", "-", v.lower()).strip("-") for v in RF_BANKS.values()}
RF_ID = _re.compile(r"FRB(ATL|CLE|DAL|PHI|NY|RIC|SF|STL|MIN|BOS|CHI|KC)$|^FRB(ATL|CLE|DAL|PHI|NY|RIC|SF|STL|MIN|BOS|CHI|KC)")
RF_TITLE = _re.compile(r"\b(Atlanta|Cleveland|Dallas|Philadelphia|New York|Richmond|San Francisco|St\. Louis|Minneapolis|Boston|Chicago|"
                       r"Kansas City) Fed\b|Federal Reserve Bank of (Atlanta|Cleveland|Dallas|Philadelphia|New York|Richmond|San Francisco|"
                       r"St\. Louis|Minneapolis|Boston|Chicago|Kansas City)")
# well-known bank series whose FRED id and title don't name the bank
RF_KNOWN = [(_re.compile(r"^GDPNOW$|^ATLSBUS"), "Atlanta"), (_re.compile(r"^EXPINF\d+YR$"), "Cleveland"),
            (_re.compile(r"^KCFSI$"), "Kansas City"), (_re.compile(r"^WEI$"), "Dallas")]
RF_GROUPS = [("surveys", "Business surveys", r"^(Current|Future) |Survey|SORCE|Diffusion|Respondents|Expectations|Outlook"),
             ("prices", "Prices and inflation", r"Price|CPI|PCE|Inflation"),
             ("wages", "Wages", r"Wage"),
             ("financial", "Financial conditions and stress", r"Financial Conditions|Stress|Policy Rate|Spread|Discount Rate"),
             ("jobs", "Jobs and labor", r"Employment|Payroll|Labor|Jobs"),
             ("activity", "Activity and nowcasts", r"Activity|Economy Index|Nowcast|GDP|Manufacturing Index|Retail|Tech Pulse|Goods|"
                                                   r"Economic Index|Trade Summary"),
             ("dollar", "Dollar value by state", r"Trade-Weighted|dollar")]
RF_REVIEWED = "data/library/_reviewed.json.gz"
_RF_MEMO = {}


def _rf_group(title):
    for gid, gname, pat in RF_GROUPS:
        if _re.search(pat, title or ""):
            return gid, gname
    return "other", "Other series"


def _rf_bank_of(sid, title):
    m = RF_ID.search(sid)
    if m:
        return RF_BANKS[m.group(1) or m.group(2)]
    for rx, bank in RF_KNOWN:
        if rx.search(sid):
            return bank
    t = RF_TITLE.search(title or "")
    return (t.group(1) or t.group(2)) if t else None


def _rf_sig(ctx):
    return "%s|%s" % (ctx.head("data/providers/fred/catalog-manifest.json"), ctx.head(RF_REVIEWED))


def _rf_rows(ctx):
    """{bank name: [(id, title, unit, freq, first, group id, group name)]} from the FRED catalogue and the reviewed directory."""
    key = _rf_sig(ctx)
    if key in _RF_MEMO:
        return _RF_MEMO[key]
    man = ctx.get_json("data/providers/fred/catalog-manifest.json") or {}
    pages = int(man.get("n_pages") or 0)
    out = {b: [] for b in RF_BANKS.values()}
    seen = set()
    for lo in range(0, pages, 256):
        got = ctx.get_many(["data/warm/fred-catalog/series-meta/page-%04d.json" % i for i in range(lo, min(pages, lo + 256))])
        for doc in got.values():
            for r in (doc or {}).get("rows") or []:
                sid = str(r.get("id") or "")
                if not sid or sid in seen:
                    continue
                bank = _rf_bank_of(sid, r.get("title"))
                if not bank:
                    continue
                seen.add(sid)
                title = str(r.get("title") or sid)
                g = _rf_group(title)
                out[bank].append(("fred:" + sid, title, r.get("units"), r.get("freq"), r.get("obs_start"), g[0], g[1]))
    kept = ((ctx.get_json(RF_REVIEWED) or {}).get("lists") or {}).get("regionalfed") or {}
    for row in kept.get("rows") or []:
        if not isinstance(row, list) or len(row) < 10:
            continue
        m = _re.search(r"Federal Reserve Bank of ([A-Za-z. ]+?)(?: ·|$)", str(row[9]))
        bank = m.group(1).strip() if m else None
        if bank not in out:
            continue
        part = str(row[9]).split(" · ", 1)[-1]
        out[bank].append((row[0], row[1], row[3], row[4], row[5], "site-" + _re.sub(r"[^a-z0-9]+", "-", part.lower()).strip("-"),
                          "From the bank's site: " + part))
    _RF_MEMO.clear()
    _RF_MEMO[key] = out
    return out


def _rf_ext(rows, prefix=""):
    return [{"id": r[0], "name": r[1], "unit": r[2], "freq": r[3], "first": r[4], "last": None, "n": None,
             "cat": prefix + r[5], "cat_name": r[6]} for r in rows]


def regional_bank(bank, files=(), units=None, note=""):
    stored = files_adapter(bank + " Fed", files=files, units=units) if files else None

    def sig(ctx):
        return "%s|%s" % (stored["sig"](ctx) if stored else "", _rf_sig(ctx))

    def build(ctx):
        series = stored["build"](ctx)["series"] if stored else []
        return {"series": series, "ext": _rf_ext(_rf_rows(ctx).get(bank) or []), "note": note}
    return {"name": "Federal Reserve Bank of " + bank, "sig": sig, "build": build}


def regional_all():
    def build(ctx):
        rows = _rf_rows(ctx)
        ext = []
        for bank in sorted(rows, key=lambda b: -len(rows[b])):
            for e in _rf_ext(rows[bank], RF_SLUG[bank] + "-"):
                e["cat_name"] = "%s Fed: %s" % (bank, e["cat_name"])
                ext.append(e)
        return {"series": [], "ext": ext,
                "note": "Every regional Federal Reserve Bank series the platform can open: those FRED hosts for the banks, and the "
                        "surveys and indexes read straight from each bank's site, grouped by bank."}
    return {"name": "Regional Federal Reserve Banks", "sig": _rf_sig, "build": build}


ADAPTERS["chicagofed"] = dict(regional_bank("Chicago", files=[("data/warm/fred-canary/nfci.csv.gz", "National financial conditions")],
                                            note="Chicago Fed financial conditions (kept weekly since 1971), national activity, Midwest economy, "
                                                 "retail and survey series."), need=200)
ADAPTERS["atlantafed"] = dict(regional_bank("Atlanta", files=[("data/warm/fred-canary/atlanta_gdpnow.csv.gz", "GDPNow")],
                                            units={"gdpnow": "Percent, annual rate"},
                                            note="Atlanta Fed GDPNow (kept), wage growth tracker, sticky and flexible prices and business "
                                                 "expectations."), need=200)
# The old Cleveland file held St. Louis Fed recession probabilities and a Treasury spread, not Cleveland Fed data: no longer listed here.
ADAPTERS["clevelandfed"] = dict(regional_bank("Cleveland", note="Cleveland Fed median and trimmed-mean CPI, expected inflation 1 to 30 "
                                                                  "years, the SORCE index and financial stress parts."), need=200)
ADAPTERS["regionalfed"] = dict(regional_all(), need=200)


# ------------------------------------------------------------------ spreadsheet providers (v1.2.0)
import sheets as S  # noqa: E402

NYFED_PREFIX = "data/warm/nyfed-research/"
# what each stored workbook is, by a piece of its file name (first match wins); None leaves the file out
NYFED_FILES = [
    ("microdata", None),                       # one row per survey answer, not series
    ("DFA_", None),                            # the Desk's operation-by-operation records, not series
    ("tsy_data", None),                        # Treasury operation-by-operation records, not series
    ("frbny-sce-data", ("sce", "Consumer expectations")),
    ("sce-credit-access-data", ("sce-credit-access", "Consumer expectations · Credit access")),
    ("sce_housing_chartdata", ("sce-housing", "Consumer expectations · Housing survey")),
    ("hhd_c_report", ("household-debt", "Household debt and credit report")),
    ("area_report_by_year", ("household-debt-states", "Household debt by state, yearly")),
    ("student-loan", ("student-loans", "Student loans")),
    ("studentloan", ("student-loans", "Student loans")),
    ("tri-party-repo", ("tri-party-repo", "Tri-party repo: volumes, haircuts and concentration")),
    ("first-time-homebuyer", ("homebuyers", "First-time homebuyers")),
    ("", ("research-charts", "Research chart data (Liberty Street Economics)")),
]


def _nyfed_kind(key):
    base = key.rsplit("/", 1)[-1]
    for frag, kind in NYFED_FILES:
        if frag in base:
            return kind
    return None


def _nyfed_label(key, kind):
    """The first part of every series id from this file (short: the id is what charts and links carry)."""
    base = key.rsplit("/", 1)[-1]
    if kind[0] != "research-charts":
        return kind[0] if kind[0] != "student-loans" else ("student-loans-update" if "update" in base else "student-loans")
    stem = _re.sub(r"\.(xlsx|xls)$", "", base, flags=_re.I)
    stem = _re.sub(r"^(medialibrary_(interactives|media)_|wp-content_uploads_sites_\d+_)", "", stem)
    stem = _re.sub(r"^(householdcredit_data_xls_|research_blog_|microeconomics_microeconomics_data_xls_|sce_sce_downloads_data_)", "", stem)
    return W.make_local([stem])[:48]


def nyfed_research():
    def keys_of(ctx):
        ks = []
        for k, size, _ in ctx.list_keys(NYFED_PREFIX):
            if k.lower().endswith((".xlsx", ".xls")) and size < 6_000_000 and _nyfed_kind(k):
                ks.append(k)
        # the household debt report repeats every quarter with the whole history: keep only the newest
        hhd = sorted(k for k in ks if "hhd_c_report" in k)
        return [k for k in ks if "hhd_c_report" not in k or k == hhd[-1]]

    def sig(ctx):
        return _keys_sig(ctx, [NYFED_PREFIX], (".xlsx", ".xls"))

    def build(ctx):
        acc, cats = S.Acc(), {}
        for k in sorted(keys_of(ctx)):                     # older files first, so newer ones win a shared date
            raw = _gunzip(ctx.get_bytes(k))
            if not raw:
                continue
            kind = _nyfed_kind(k)
            label = _nyfed_label(k, kind)
            cats[label] = kind
            try:
                S.book_series(S.book(raw), (label,), acc, use_title=True)
            except Exception:  # noqa: BLE001 - one unreadable workbook must not stop the rest
                continue
        acc.done()

        def cat_of(parts):
            kind = cats.get(parts[0]) or ("research-charts", "Research chart data")
            if kind[0] == "sce" and len(parts) > 1:
                topic = _re.sub(r"\s*demo$", "", parts[1], flags=_re.I).strip()
                return "sce-" + P.slug(topic), "Consumer expectations · " + topic[:1].upper() + topic[1:]
            return kind
        return {"series": S.acc_series(acc, cat_of),
                "note": "New York Fed research data the platform keeps: the Survey of Consumer Expectations, the Quarterly Report on Household Debt "
                        "and Credit, household debt by state, student loans, tri-party repo haircuts and the data behind Liberty Street Economics charts."}
    return {"name": "New York Fed research data", "sig": sig, "build": build}


EIOPA_HIST, EIOPA_LATEST = "data/warm/eiopa/hist/", "data/warm/eiopa/rfr-latest.zip.gz"
EIOPA_MATURITIES = (1, 2, 3, 5, 7, 10, 15, 20, 25, 30, 40, 50, 60)


def eiopa_curve(raw):
    """One EIOPA monthly zip -> (date, {country: {"code", "spot": {years: percent}, "va": bp, "ufr": percent}}) or None."""
    try:
        z = _zip.ZipFile(_io.BytesIO(raw))
    except Exception:  # noqa: BLE001
        return None
    member = next((n for n in z.namelist() if "term_structures" in n.lower() and n.lower().endswith(".xlsx")), None)
    m = _re.search(r"(\d{8})", member or "")
    if not member or not m:
        return None
    d = "%s-%s-%s" % (m.group(1)[:4], m.group(1)[4:6], m.group(1)[6:])
    if not W.valid(d):
        return None
    bk = S.xlsx_book(z.read(member), only=lambda n: n.strip().lower() in ("rfr_spot_no_va", "rfr_spot_with_va"))
    out = {}
    for sheet, rows in bk["sheets"].items():
        with_va = "with" in sheet.lower()
        hi = next((i for i, r in enumerate(rows[:12]) if len(r) > 1 and str(r[1] or "").strip().lower() == "main menu"), None)
        if hi is None:
            continue
        names, codes = rows[hi], rows[hi + 1] if hi + 1 < len(rows) else []
        for r in rows[hi + 2:]:
            if len(r) < 3:
                continue
            tag = r[1]
            for j in range(2, len(names)):
                nm = str(names[j] or "").strip()
                if not nm or j >= len(r):
                    continue
                v = P.num(r[j])
                if v is None:
                    continue
                c = out.setdefault(nm, {"code": str(codes[j] if j < len(codes) else "").split("_")[0] or nm, "spot": {}, "va": None, "ufr": None})
                if isinstance(tag, float) and tag.is_integer() and int(tag) in EIOPA_MATURITIES and not with_va:
                    c["spot"][int(tag)] = round(v * 100, 6)
                elif str(tag).strip() == "VA" and with_va:
                    c["va"] = v
                elif str(tag).strip() == "UFR" and not with_va:
                    c["ufr"] = v
    return (d, out) if out else None


def eiopa():
    def keys_of(ctx):
        ks = [k for k, size, _ in ctx.list_keys(EIOPA_HIST)
              if k.lower().endswith(".zip") and "fsr" not in k.lower() and "dual" not in k.lower() and size < 60_000_000]
        return ks + [EIOPA_LATEST]

    def sig(ctx):
        return "%s|%s" % (_keys_sig(ctx, [EIOPA_HIST], (".zip",)), ctx.head(EIOPA_LATEST))

    def build(ctx):
        series = {}
        for k in keys_of(ctx):
            raw = _gunzip(ctx.get_bytes(k))
            got = eiopa_curve(raw) if raw else None
            if not got:
                continue
            d, curves = got
            for country, c in curves.items():
                code = P.slug(c["code"]).upper().replace("-", "")
                for yrs, v in c["spot"].items():
                    series.setdefault((country, code, "spot", yrs), []).append([d, v])
                if c["va"] is not None:
                    series.setdefault((country, code, "va", 0), []).append([d, c["va"]])
                if c["ufr"] is not None:
                    series.setdefault((country, code, "ufr", 0), []).append([d, c["ufr"]])
        out = []
        for (country, code, kind, yrs), obs in series.items():
            o = P.clean_obs(obs)
            if len(o) < 3:
                continue
            if kind == "spot":
                sid, name, unit = "rfr.%s.%dy" % (code, yrs), "%s risk-free rate, %d-year spot (no volatility adjustment)" % (country, yrs), "Percent"
            elif kind == "va":
                sid, name, unit = "va.%s" % code, "%s volatility adjustment" % country, "Basis points"
            else:
                sid, name, unit = "ufr.%s" % code, "%s ultimate forward rate" % country, "Percent"
            out.append({"id": sid, "name": name, "unit": unit, "freq": W.freq_of(o), "cat": "country-" + P.slug(country), "cat_name": country, "obs": o})
        return {"series": out, "note": "EIOPA's monthly risk-free interest rate term structures for insurers (Solvency II): spot rates by maturity "
                                       "for every currency, the volatility adjustment and the ultimate forward rate, one point per published month."}
    return {"name": "EIOPA risk-free rates", "sig": sig, "build": build}


ADAPTERS["nyfed-research"] = dict(nyfed_research(), need=120)
ADAPTERS["eiopa"] = dict(eiopa(), need=150)


# ---- US Census Bureau tables beyond the monthly indicators (2026-12-13) ----
# The monthly indicator family (eits) is served as "US Census Bureau (series)"; the census bank also keeps the annual surveys
# (manufactures, government finances and employment, business dynamics, poverty, health insurance, household pulse ...). Each table
# is header row + rows; a series is one measure for one combination of the table's dimensions, over the table's "time" column.
CENSUS_PREFIX = "data/warm/census-us/"
CENSUS_DIM = _re.compile(r"^(NAICS|STATE|COUNTY|NATION|US|GEO|SUMLEVEL|GOVTYPE|ITEM_CODE|AGG_DESC|PSCODE|NAPCS|SECTOR|SUBSECTOR|INDGROUP|INDLEVEL|"
                         r"CATEGORY|AGECAT|IPRCAT|RACECAT|SEXCAT|RACE|SEX|AGE|EMPSZ|FIRMSZ|ESTABSZ|METRO|RANK|YEAR|TIME|CIPCODE|DEGREE|FINSRC|EXPENDTYPE|"
                         r"SD|CBSA|MEASURE|PHASE|LFO|FAGE|EAGE|INST|GRAD|AGG_LEVEL|ORIG|FOR|IN|UCGID|NAME|PLACE|PERIOD|SCHDIST|TYPE|CODE|LEVEL|DESC)",
                         _re.I)
CENSUS_SKIP_COL = _re.compile(r"(_F|_S|_S_F|_CV|_MOE|_LB90|_UB90|_FORMATTED|_IMP|_TTL|_LABEL|_NAME|_DESCRIPTION|_ID|_DATE)$", _re.I)
CENSUS_GEO = {"US", "NATION", "GEO_ID", "GEOID", "GEOCOMP", "SUMLEVEL", "UCGID"}
CENSUS_LABEL = {"NAICS": ("NAICS_TTL", "NAICS2017_TTL", "NAICS2022_TTL"), "PSCODE": ("PSCODE_TTL",), "STATE": ("NAME", "GEO_TTL", "GEO_NAME"),
                "NAPCS2017": ("NAPCS2017_TTL",), "NAICS2017": ("NAICS2017_TTL",), "MEASURE_NAME": ("MEASURE_LABEL",), "GEO_ID": ("GEO_TTL", "NAME", "GEO_NAME")}
CENSUS_MAX_SERIES = 40000


def census_table(rows, slug, title, family, variables=None):
    """One Census table -> series rows (annual, keyed by the table's dimensions). variables: the dataset's own variable list
    (labels and code lists, kept by the census bank beside the rows) names measures and codes in words where it has them."""
    variables = variables or {}

    def vlabel(name):
        lab = str((variables.get(name) or {}).get("label") or "").replace("!!", " ").strip()
        return lab or W.pretty(name)

    def vcode(name, code):
        return str(((variables.get(name) or {}).get("values") or {}).get(code) or code)
    if not rows or len(rows) < 3 or not isinstance(rows[0], list):
        return []
    hdr, seen = [], {}
    for c in rows[0]:
        c = str(c)
        seen[c] = seen.get(c, 0) + 1
        hdr.append(c if seen[c] == 1 else "%s_%d" % (c, seen[c]))
    ix = {h: i for i, h in enumerate(hdr)}
    if "time" not in ix:
        return []
    ti = ix["time"]
    body = [r for r in rows[1:] if isinstance(r, list) and len(r) == len(hdr)]
    # the nation and the states: counties, places, school districts and geographic components below them stay in the bank
    if "SUMLEVEL" in ix:
        body = [r for r in body if str(r[ix["SUMLEVEL"]]) in ("010", "040", "None", "")]
    if "GEOCOMP" in ix:
        body = [r for r in body if str(r[ix["GEOCOMP"]]) in ("00", "None", "")]
    if "COUNTY" in ix:
        body = [r for r in body if str(r[ix["COUNTY"]]) in ("None", "", "000")]
    times = {str(r[ti]) for r in body}
    if len(times) < 2:
        return []
    sample = body[:4000]

    def numeric_share(i):
        vals = [r[i] for r in sample if r[i] not in (None, "", "N", "X", "D", "S", "Z")]
        return (sum(1 for v in vals if P.num(v) is not None) / len(vals)) if vals else 0.0

    label_cols = set()
    for d in ix:
        for lab in CENSUS_LABEL.get(d, ()) + (d + "_TTL", d + "_LABEL", d + "_DESC"):
            if lab in ix and lab != d:
                label_cols.add(lab)
    dims, measures, labels = [], [], {}
    for h, i in ix.items():
        if i == ti or h in label_cols or CENSUS_SKIP_COL.search(h):
            continue
        if CENSUS_DIM.match(h) or numeric_share(i) < 0.6:
            if h.upper() not in CENSUS_GEO and h.upper() != "COUNTY" and len({r[i] for r in body}) > 1:
                dims.append(h)
        else:
            measures.append(h)
    for d in dims:
        for lab in CENSUS_LABEL.get(d, ()) + (d + "_TTL", d + "_LABEL", d + "_DESC"):
            if lab in ix:
                labels[d] = ix[lab]
                break
    if not measures:
        return []
    acc = {}
    names = {}
    for r in body:
        t = P.iso(str(r[ti]))
        if not t:
            continue
        key = tuple(str(r[ix[d]]) for d in dims)
        if key not in names:
            names[key] = [str(r[labels[d]]) if d in labels and r[labels[d]] not in (None, "") else vcode(d, str(r[ix[d]])) for d in dims]
        for m in measures:
            v = P.num(r[ix[m]])
            if v is None:
                continue
            acc.setdefault((key, m), {})[t] = v
    out = []
    cat = "%s" % slug
    for (key, m), pts in acc.items():
        if len(pts) < 2:
            continue
        obs = P.clean_obs(sorted(pts.items()))
        if len(obs) < 2:
            continue
        parts = [d + "-" + k for d, k in zip(dims, key) if k not in ("None", "")]
        label = " · ".join(n for n in names[key] if n not in ("None", ""))
        out.append({"id": W.make_local([slug] + [k for k in key if k not in ("None", "")] + [m]),
                    "name": "%s: %s%s" % (vlabel(m), label + " · " if label else "", title[:70]),
                    "unit": None, "freq": "A", "cat": cat, "cat_name": title[:90], "obs": obs, "_parts": parts})
        if len(out) >= CENSUS_MAX_SERIES:
            break
    used = {}
    for s in out:
        s.pop("_parts", None)
        n = used.get(s["id"], 0)
        used[s["id"]] = n + 1
        if n:
            s["id"] = "%s~%d" % (s["id"], n)
    return out


def census_us():
    def keys_of(ctx):
        cat = _gunzip_json(ctx.get_bytes(CENSUS_PREFIX + "catalog.json.gz")) or {}
        return [(d.get("slug"), d.get("family"), d.get("title") or d.get("slug")) for d in cat.get("datasets") or []
                if d.get("slug") and d.get("family") != "eits"]

    def sig(ctx):
        return "|".join("%s,%s" % (ctx.head(CENSUS_PREFIX + "%s/full.json.gz" % s), ctx.head(CENSUS_PREFIX + "%s/variables.json.gz" % s))
                        for s, _, _ in keys_of(ctx))

    def build(ctx):
        out, missing = [], []
        for slug, fam, title in keys_of(ctx):
            rows = _gunzip_json(ctx.get_bytes(CENSUS_PREFIX + "%s/full.json.gz" % slug))
            if not rows:
                missing.append(slug)
                continue
            title = _re.sub(r"^(Time Series|Annual Economic Surveys|Economic Surveys|Public Sector)\s*[:\-]*\s*", "", title).strip(" :-")
            vdoc = _gunzip_json(ctx.get_bytes(CENSUS_PREFIX + "%s/variables.json.gz" % slug)) or {}
            out += census_table(rows, slug, title, fam, vdoc.get("variables"))
        note = ("The Census Bureau's annual surveys the platform keeps: manufactures, government finances, employment and pensions, business "
                "dynamics, poverty, health insurance and more. The monthly indicators (retail sales, durable goods, housing starts, trade ...) "
                "are under US Census Bureau (series).")
        if missing:
            note += " Not stored yet: %s." % ", ".join(sorted(missing))
        return {"series": out, "note": note}
    return {"name": "US Census Bureau annual surveys", "sig": sig, "build": build}


def _gunzip_json(raw):
    raw = _gunzip(raw)
    if not raw:
        return None
    try:
        import json as _json
        return _json.loads(raw)
    except Exception:  # noqa: BLE001
        return None


ADAPTERS["census-us"] = dict(census_us(), need=200)


# ---------------------------------------------------------------- Banco Central do Brasil (justhodl-bcb-sgs)
BCB_PREFIX = "data/warm/bcb/"
BCB_NB = 256


def bcb():
    def sig(ctx):
        return "%s|%s" % (ctx.head(BCB_PREFIX + "catalog.json.gz"), ctx.head(BCB_PREFIX + "_state.json"))

    def build(ctx):
        cat = _gunzip_json(ctx.get_bytes(BCB_PREFIX + "catalog.json.gz")) or {}
        codes = cat.get("codes") or {}
        out = []
        for b in range(BCB_NB):
            doc = _gunzip_json(ctx.get_bytes(BCB_PREFIX + "series/%03d.json.gz" % b)) or {}
            for code, s in doc.items():
                o = P.clean_obs(list(zip(s.get("d") or [], s.get("v") or [])))
                if len(o) < 2:
                    continue
                m = codes.get(code) or {}
                title = _re.sub(r"^\s*%s\s*[-–]\s*" % _re.escape(code), "", m.get("title") or ("SGS %s" % code)).strip()
                group = ((m.get("groups") or [None])[0] or m.get("org") or "Other").strip()
                out.append({"id": "sgs." + code, "name": "%s (SGS %s)" % (title, code), "unit": None,
                            "freq": m.get("freq") or W.freq_of(o), "cat": "g-" + (P.slug(group) or "other"), "cat_name": group, "obs": o})
        note = ("Banco Central do Brasil's time series system (SGS): every series its open data portal lists, whole history, read from "
                "api.bcb.gov.br. %s of %s listed codes held." % (cat.get("codes_held"), cat.get("codes_listed")))
        return {"series": out, "note": note}
    return {"name": "Banco Central do Brasil", "sig": sig, "build": build}


ADAPTERS["bcb"] = dict(bcb(), need=200)


# ---------------------------------------------------------------- SEC MIDAS market structure (justhodl-sec-midas-agg)

MIDAS_SERIES = "data/sec-midas-agg/series.json.gz"


def sec_midas():
    def sig(ctx):
        return ctx.head(MIDAS_SERIES)

    def build(ctx):
        doc = _gunzip_json(ctx.get_bytes(MIDAS_SERIES)) or {}
        out = []
        for s in doc.get("series") or []:
            o = P.clean_obs(s.get("obs") or [])
            if len(o) < 2:
                continue
            out.append({"id": s["id"], "name": s["name"], "unit": s.get("unit"), "freq": s.get("freq") or "D",
                        "cat": s.get("cat") or "other", "cat_name": s.get("cat_name") or "Other", "obs": o})
        q = doc.get("quarters") or []
        note = ("The SEC's MIDAS market structure metrics added up across every security: daily trades, cancels, odd lots, hidden "
                "trades, order and trade volume, and the SEC's own ratios, for all securities, stocks, ETFs, each exchange and stocks by "
                "market-cap decile. %d quarterly files%s." % (len(q), (" from %s to %s" % (q[0], q[-1])) if q else ""))
        return {"series": out, "note": note}
    return {"name": "SEC MIDAS - market structure", "sig": sig, "build": build}


ADAPTERS["sec-midas"] = dict(sec_midas(), need=120)


FINRA_SERIES = "data/finra-agg/series.json.gz"


def finra_agg():
    def sig(ctx):
        return ctx.head(FINRA_SERIES)

    def build(ctx):
        doc = _gunzip_json(ctx.get_bytes(FINRA_SERIES)) or {}
        out = []
        for s in doc.get("series") or []:
            o = P.clean_obs(s.get("obs") or [])
            if len(o) < 2:
                continue
            out.append({"id": s["id"], "name": s["name"], "unit": s.get("unit"), "freq": s.get("freq") or "M",
                        "cat": s.get("cat") or "other", "cat_name": s.get("cat_name") or "Other", "obs": o})
        ds = doc.get("datasets") or {}
        note = ("FINRA's public OTC market data added up across every issue: weekly and monthly off-exchange and ATS (dark pool) "
                "shares and trades by summary type and NMS tier, daily Reg SHO short sale volume with its short share, short interest "
                "with days to cover, and block trading. %d datasets; summary types are kept apart so no trade is counted twice." % len(ds))
        return {"series": out, "note": note}
    return {"name": "FINRA - OTC market data", "sig": sig, "build": build}


ADAPTERS["finra"] = dict(finra_agg(), need=120)


# ---------------------------------------------------------------- Swiss National Bank (justhodl-snb)

SNB_PREFIX = "data/warm/snb/"


def snb():
    def sig(ctx):
        return ctx.head(SNB_PREFIX + "catalog.json.gz")

    def build(ctx):
        cat = _gunzip_json(ctx.get_bytes(SNB_PREFIX + "catalog.json.gz")) or {}

        def gen():
            # one cube at a time, each series handed on as it is read: the whole portal as objects (136k series, tens of
            # millions of points) filled the engine's 3008 MB on Dec 14; the engine turns each into JSON text at once
            for cid, m in sorted((cat.get("cubes") or {}).items()):
                if not m.get("series"):
                    continue
                doc = _gunzip_json(ctx.get_bytes(SNB_PREFIX + "cubes/%s.json.gz" % cid)) or {}
                title = (doc.get("title") or m.get("title") or cid).strip()
                topic = (doc.get("topic") or m.get("topic") or title).strip()
                ser = doc.pop("series", None) or []
                del doc
                ser.reverse()
                while ser:
                    s = ser.pop()
                    o = P.clean_obs(list(zip(s.get("d") or [], s.get("v") or [])))
                    if len(o) < 2:
                        continue
                    nm = s.get("name") or s.get("key") or s["id"]
                    yield {"id": s["id"], "name": "%s: %s" % (title, nm) if title.lower() not in nm.lower() else nm, "unit": s.get("unit"),
                           "freq": s.get("freq") or W.freq_of(o), "cat": "t-" + (P.slug(topic) or "other"), "cat_name": topic, "obs": o}
        note = ("Swiss National Bank data portal: every table (cube) it lists, every series in it, whole history, read from data.snb.ch. "
                "%s cubes, %s series held." % (cat.get("cubes_held"), cat.get("series_held")))
        return {"series": gen(), "note": note}
    return {"name": "Swiss National Bank", "sig": sig, "build": build}


ADAPTERS["snb"] = dict(snb(), need=150)


# ---------------------------------------------------------------- CoinMarketCap (justhodl-provider-bank's CMC files)

CMC_PREFIX = "data/warm/provider-bank/cmc/"
CMC_NAMES = {"total_market_cap": ("Total crypto market value", "US dollars"), "total_volume_24h": ("Total crypto trading volume, 24 hours", "US dollars"),
             "total_volume_24h_reported": ("Total crypto trading volume, 24 hours, as exchanges report it", "US dollars"),
             "altcoin_market_cap": ("Market value of every coin but bitcoin", "US dollars"), "altcoin_volume_24h": ("Trading volume of every coin but bitcoin, 24 hours", "US dollars"),
             "altcoin_volume_24h_reported": ("Trading volume of every coin but bitcoin, 24 hours, as exchanges report it", "US dollars"),
             "btc_dominance": ("Bitcoin's share of the crypto market", "Percent"), "eth_dominance": ("Ether's share of the crypto market", "Percent"),
             "defi_market_cap": ("DeFi market value", "US dollars"), "defi_volume_24h": ("DeFi trading volume, 24 hours", "US dollars"),
             "stablecoin_market_cap": ("Stablecoin market value", "US dollars"), "stablecoin_volume_24h": ("Stablecoin trading volume, 24 hours", "US dollars"),
             "derivatives_volume_24h": ("Crypto derivatives trading volume, 24 hours", "US dollars"), "active_cryptocurrencies": ("Coins actively traded", "Count"),
             "total_cryptocurrencies": ("Coins listed", "Count"), "active_market_pairs": ("Active market pairs", "Count"), "active_exchanges": ("Active exchanges", "Count"),
             "total_exchanges": ("Exchanges listed", "Count")}
CMC_SKIP = _re.compile(r"change|yesterday|timestamp|last_updated|^id$", _re.I)


def _cmc_flat(row, into):
    if not isinstance(row, dict):
        return
    for k, v in row.items():
        if k == "quote" and isinstance(v, dict):
            _cmc_flat(v.get("USD") or {}, into)
        elif isinstance(v, (int, float)) and not isinstance(v, bool) and not CMC_SKIP.search(k):
            into[k] = float(v)


def cmc():
    def sig(ctx):
        return _keys_sig(ctx, [CMC_PREFIX + "global-metrics-historical/", CMC_PREFIX + "global-metrics/", CMC_PREFIX + "fear-and-greed-historical/"], (".json.gz",))

    def build(ctx):
        from datetime import datetime as _dt, timezone as _tz
        gm, fg = {}, {}
        hist = sorted(k for k, _s, _e in ctx.list_keys(CMC_PREFIX + "global-metrics-historical/") if k.endswith(".json.gz"))
        for k in hist:                                                      # oldest first: later pulls win on the same day
            doc = _gunzip_json(ctx.get_bytes(k)) or {}
            for q in ((doc.get("data") or {}).get("quotes") or []) if isinstance(doc.get("data"), dict) else []:
                d = str(q.get("timestamp") or "")[:10]
                if len(d) == 10:
                    _cmc_flat(q, gm.setdefault(d, {}))
        for k in sorted(k for k, _s, _e in ctx.list_keys(CMC_PREFIX + "global-metrics/daily/") if k.endswith(".json.gz")):
            data = (_gunzip_json(ctx.get_bytes(k)) or {}).get("data")
            if not isinstance(data, dict):
                continue
            d = str(data.get("last_updated") or "")[:10] or k.rsplit("/", 1)[-1][:10]
            if len(d) == 10:
                _cmc_flat(data, gm.setdefault(d, {}))
        for k in sorted(k for k, _s, _e in ctx.list_keys(CMC_PREFIX + "fear-and-greed-historical/") if k.endswith(".json.gz")):
            for row in (_gunzip_json(ctx.get_bytes(k)) or {}).get("data") or []:
                try:
                    d = _dt.fromtimestamp(int(row["timestamp"]), _tz.utc).strftime("%Y-%m-%d")
                    fg[d] = float(row["value"])
                except Exception:  # noqa: BLE001
                    continue
        fields = sorted({f for v in gm.values() for f in v})
        out = []
        for f in fields:
            o = P.clean_obs([(d, gm[d][f]) for d in sorted(gm) if f in gm[d]])
            if len(o) < 20 or not any(v for _d, v in o):
                continue
            nm, unit = CMC_NAMES.get(f, (_title(f.replace("_", " ")), None))
            out.append({"id": "global." + f, "name": nm, "unit": unit, "freq": "D", "cat": "global", "cat_name": "Crypto market totals", "obs": o})
        o = P.clean_obs(sorted(fg.items()))
        if len(o) >= 20:
            out.append({"id": "fear-greed.value", "name": "CoinMarketCap crypto fear and greed index (0 extreme fear, 100 extreme greed)", "unit": "Index",
                        "freq": "D", "cat": "sentiment", "cat_name": "Sentiment", "obs": o})
        first = min(gm) if gm else None
        note = ("CoinMarketCap's whole-market figures, read from the copies our provider bank keeps: total crypto market value, volume, "
                "bitcoin and ether shares, DeFi and stablecoin values and counts, daily%s, plus its crypto fear and greed index. "
                "Coin-by-coin prices live under stocks and funds and on the crypto desks." % ((" since %s" % first) if first else ""))
        return {"series": out, "note": note}
    return {"name": "CoinMarketCap - market totals", "sig": sig, "build": build}


ADAPTERS["cmc"] = dict(cmc(), need=90)


# ---------------------------------------------------------------- engines that already write named series (justhodl-crypto-history-bank)

def series_doc_adapter(name, key, note, freq="D"):
    def sig(ctx):
        return ctx.head(key)

    def build(ctx):
        doc = _gunzip_json(ctx.get_bytes(key)) or {}
        out = []
        for s in doc.get("series") or []:
            o = P.clean_obs(s.get("obs") or [])
            if len(o) < 2:
                continue
            out.append({"id": s["id"], "name": s["name"], "unit": s.get("unit"), "freq": s.get("freq") or freq,
                        "cat": s.get("cat") or "other", "cat_name": s.get("cat_name") or "Other", "obs": o})
        return {"series": out, "note": note + (" Read from %s." % doc["source"] if doc.get("source") else "")}
    return {"name": name, "sig": sig, "build": build}


ADAPTERS["defillama"] = dict(series_doc_adapter("DefiLlama", "data/warm/defillama/series.json.gz",
                                                "DefiLlama's daily histories: total DeFi value locked since 2018, the 40 largest chains and 30 largest "
                                                "protocols, stablecoin supply by peg and for the 25 largest coins, DEX volume on the 40 busiest chains, and DEX, fee, revenue, options and "
                                                "perpetuals totals."), need=60)
ADAPTERS["altsbtc"] = dict(series_doc_adapter("Altcoins against Bitcoin (JustHodl)", "data/warm/alts-vs-btc/series.json.gz",
                                              "Altcoin breadth and the median coin against bitcoin since 2017, bitcoin dominance by market size, equal-weight "
                                              "baskets, altcoin risk gauges, hash ribbons and the macro ratios around crypto."), need=60)
ADAPTERS["embaskets"] = dict(series_doc_adapter("Emerging and frontier market baskets (JustHodl)", "data/warm/em-baskets/series.json.gz",
                                                "Emerging and frontier market currencies as equal-weight baskets against the dollar since 1994, dollar and "
                                                "local currency bond baskets with interest, their yields and their spreads over US Treasuries."), need=60)
ADAPTERS["worldcurves"] = dict(series_doc_adapter("World yield curves (JustHodl)", "data/warm/world-curves/series.json.gz",
                                                  "Yield curves and yield gaps of 40 countries in percentage points: US Treasury slopes, every European country "
                                                  "against Germany, the gaps the carry trade lives on, each country's own curve and the share of curves upside down."), need=100)
ADAPTERS["cryptovenues"] = dict(series_doc_adapter("Crypto exchanges (public market data)", "data/warm/crypto-venues/series.json.gz",
                                                   "Volume, open interest and funding summed over eleven exchanges each day, and Gate's daily record of "
                                                   "liquidations, open interest and long/short ratios for the largest coins."), need=60)
ADAPTERS["cryptodesk"] = dict(series_doc_adapter("Crypto desk (JustHodl)", "data/warm/crypto-desk/series.json.gz",
                                                 "The lines of the crypto pages: Bitcoin and stablecoin dominance, altseason, coins held on exchanges, fund flows, funding, option skew, Ether "
                                                 "staking, fear and greed, miners' income, money in DeFi and cycle signals. Weekly before the last two years."), need=30)
ADAPTERS["deribit"] = dict(series_doc_adapter("Deribit", "data/warm/deribit/series.json.gz",
                                              "Deribit's DVOL implied volatility indexes, daily close, high and low since 2021."), need=30)
ADAPTERS["occ"] = dict(series_doc_adapter("OCC (Options Clearing Corporation)", "data/warm/occ/series.json.gz",
                                          "Options and futures cleared each day through OCC, from OCC's own daily volume totals: all options, "
                                          "equity options and index options, market total and every exchange, with calls, puts, put/call ratio "
                                          "and market share; futures by exchange."), need=60)
# National statistics offices and central banks read at the source by justhodl-national-stats (one bank document each).  The names here
# are the ones in that engine's plans; tests/deployment/test_national_stats.py keeps the two lists the same.
NATSTATS = {
    "ns-norway": "Statistics Norway",
    "ns-sweden": "Statistics Sweden",
    "ns-finland": "Statistics Finland",
    "ns-denmark": "Statistics Denmark",
    "ns-iceland": "Statistics Iceland",
    "ns-greenland": "Statistics Greenland",
    "ns-ireland": "Central Statistics Office Ireland",
    "ns-netherlands": "Statistics Netherlands (CBS)",
    "ns-estonia": "Statistics Estonia",
    "ns-latvia": "Official statistics of Latvia",
    "ns-slovenia": "Statistical Office of Slovenia",
    "ns-croatia": "Croatian Bureau of Statistics",
    "ns-cyprus": "Statistical Service of Cyprus",
    "ns-north-macedonia": "State Statistical Office of North Macedonia",
    "ns-moldova": "National Bureau of Statistics of Moldova",
    "ns-armenia": "Statistical Committee of Armenia",
    "ns-georgia": "National Statistics Office of Georgia",
    "ns-philippines": "Philippine Statistics Authority",
    "ns-kosovo": "Kosovo Agency of Statistics",
    "ns-australia": "Australian Bureau of Statistics",
    "ns-belgium": "National Bank of Belgium",
    "ns-israel": "Bank of Israel",
    "ns-norges-bank": "Norges Bank (more series)",
    "ns-chile": "INE Chile",
    "ns-pacific": "Pacific Community (SPC)",
    "ns-france": "INSEE France",
    "ns-uk-ons": "UK Office for National Statistics",
    "ns-japan": "Japan Statistics Dashboard (Statistics Bureau)",
    "ns-singapore": "Singapore Department of Statistics",
    "ns-malaysia": "OpenDOSM, Department of Statistics Malaysia",
    "ns-peru": "Central Reserve Bank of Peru",
    "ns-argentina": "Central Bank of Argentina and open time series",
    "ns-brazil": "IBGE and Ipeadata Brazil",
    "ns-rba": "Reserve Bank of Australia",
    "ns-riksbank": "Sveriges Riksbank",
    "ns-india": "MOSPI India",
    "ns-world-gem": "World Bank Global Economic Monitor",
    "ns-pink-sheet": "World Bank commodity prices (Pink Sheet)",
    "ns-ukraine": "National Bank of Ukraine",
    "ns-russia": "Bank of Russia",
    "ns-taiwan": "Central Bank of the Republic of China (Taiwan)",
    "ns-taiwan-stats": "Statistics office of Taiwan (DGBAS)",
    "ns-imf-prices": "IMF consumer and producer prices, every country",
    "ns-imf-money": "IMF money, credit, reserves and rates, every country",
    "ns-imf-trade": "IMF trade and balance of payments, every country",
    "ns-imf-gdp": "IMF GDP, government accounts and activity, every country",
    "ns-un-accounts": "United Nations national accounts",
    "ns-ilo": "International Labour Organization, jobs and pay",
    "ns-tax-foundation": "Tax Foundation corporate tax rates",
    "ns-africa": "African national data pages (21 countries)",
    "ns-latin-america": "CEPALSTAT, UN commission for Latin America and the Caribbean",
    "ns-saudi": "Saudi Arabia, DataSaudi (statistics authority and central bank)",
    "ns-qatar": "Qatar open data (planning council and central bank)",
    "ns-bahrain": "Bahrain open data (statistics authority and central bank)",
    "ns-new-zealand": "Stats NZ",
    "ns-mongolia": "National Statistics Office of Mongolia",
    "ns-luxembourg": "STATEC Luxembourg",
    "ns-south-africa": "South African Reserve Bank",
    "ns-nigeria": "Central Bank of Nigeria",
    "ns-dominican-republic": "Central Bank of the Dominican Republic",
    "ns-azerbaijan": "State Statistical Committee of Azerbaijan",
    "ns-indonesia": "Bank Indonesia",
    "ns-morocco": "High Commission for Planning, Morocco",
    "ns-canada-cfib": "CFIB small business survey",
    "ns-eu-oil-bulletin": "European Commission weekly oil bulletin",
    "ns-hong-kong-hkma": "Hong Kong Monetary Authority",
    "ns-uzbekistan": "National Statistics Committee of Uzbekistan",
    "ns-kazakhstan": "Bureau of National Statistics of Kazakhstan",
    "ns-macau": "Statistics and Census Service of Macau",
    "ns-germany-bundesbank": "Deutsche Bundesbank",
    "ns-uk-nationwide": "Nationwide house price index, United Kingdom",
    "ns-germany-ifo": "ifo Institute, Munich",
    "ns-uk-insolvency": "The Insolvency Service (UK)",
    "ns-poland-nbp": "National Bank of Poland",
    "ns-uk-boe": "Bank of England statistical database",
    "ns-hong-kong-csd": "Census and Statistics Department, Hong Kong",
    "ns-bceao": "Central Bank of West African States (BCEAO)",
}
for _slug, _name in NATSTATS.items():
    ADAPTERS[_slug] = dict(series_doc_adapter(_name, "data/warm/natstats/%s/series.json.gz" % _slug,
                                              "Official statistics read each day at the publisher's own free service: prices, output, jobs, trade, money and more, "
                                              "each series with its whole published history.", freq="M"), need=60)


def parts_adapter(name, slug, note):
    """an engine's index (data/warm/<slug>/series.json.gz) naming parts, read one part at a time"""
    key = "data/warm/%s/series.json.gz" % slug

    def sig(ctx):
        return ctx.head(key)

    def build(ctx):
        idx = _gunzip_json(ctx.get_bytes(key)) or {}
        parts = [p for p in idx.get("parts") or [] if isinstance(p, str) and p.startswith("data/warm/%s/series-" % slug)]

        def gen():
            for p in parts:
                doc = _gunzip_json(ctx.get_bytes(p)) or {}
                for s in doc.get("series") or []:
                    o = P.clean_obs(s.get("obs") or [])
                    if len(o) >= 2:
                        yield {"id": s["id"], "name": s["name"], "unit": s.get("unit"), "freq": s.get("freq") or "D",
                               "cat": s.get("cat") or "other", "cat_name": s.get("cat_name") or "Other", "obs": o}
                del doc
        return {"series": gen(), "ext": [], "note": note}
    return {"name": name, "sig": sig, "build": build}


# written by justhodl-coinmetrics, parts of about 1.5M points each
ADAPTERS["coinmetrics"] = dict(parts_adapter("Coin Metrics", "coinmetrics",
                                             "Coin Metrics community data, daily: active addresses, transactions, hash rate, fees, issuance, supply, market "
                                             "cap, MVRV, exchange inflows and outflows, reference rates and price for every coin that has more than a trading "
                                             "volume figure, bitcoin since 2009. Free community data under CC BY-NC 4.0, credited to Coin Metrics."), need=200)
# written by justhodl-bitcoin-onchain (Khalid, 2026-12-31 22:52 UTC: "all the crypto data from all the top crypto paltforms that my system dont have")
ADAPTERS["bitview"] = dict(parts_adapter("Bitcoin on-chain (Bitview)", "bitview",
                                         "Bitcoin's chain, daily since 2009: what holders paid and their gains and losses, short and long-term holders, coins by "
                                         "age and by wallet size, SOPR, MVRV, NUPL and the cycle models, coins destroyed, mining power, difficulty, fees, pools "
                                         "and activity. Open data under CC BY 4.0, credited to Bitview (bitview.space)."), need=300)


ADAPTERS["sentiment-surveys"] = files_adapter("Sentiment surveys", files=[("data/sentiment-surveys.json", "Surveys")],
                                              units={"bullish": "Percent", "neutral": "Percent", "bearish": "Percent", "exposure": "Percent"},
                                              note="AAII's weekly investor sentiment survey since 1987 and the NAAIM exposure index (free history ends "
                                                   "June 24, 2026, when NAAIM moved to a subscription).")


# ---------------------------------------------------------------- Bank of England (justhodl-boe-full's curve archives + IADB copies)

BOE_PREFIX = "data/warm/boe-full/"
BOE_CURVES = [("glcnominal", "nominal", "Nominal gilt curve", "UK nominal gilt"),
              ("glcreal", "real", "Real (index-linked) gilt curve", "UK real (index-linked) gilt"),
              ("glcinflation", "inflation", "Implied inflation curve", "UK"),
              ("ois", "ois", "SONIA (OIS) curve", "UK SONIA (OIS)"),
              ("blcnom", "blc", "Bank liability curve (stopped 2021)", "UK bank liability curve")]
BOE_FILES = {"blcnom": ("blcnomddata.zip", "blcnominalmonthedata.zip")}   # names that break the <base>ddata pattern
BOE_LATEST = {"nominal": "GLC Nominal daily", "real": "GLC Real daily", "inflation": "GLC Inflation daily", "ois": "OIS daily"}
BOE_DAILY_MONTHS = (1, 3, 6, 9)            # short-end points kept daily (whole years come from the full curve)
# IADB codes the platform keeps (justhodl-boe-full CODES): names only where the code's meaning is certain
BOE_IADB_NAMES = {
    "IUDSOIA": ("SONIA overnight rate, daily", "Percent"), "IUMSOIA": ("SONIA overnight rate, monthly average", "Percent"),
    "IUDBEDR": ("Bank Rate, daily", "Percent"),
    "XUDLUSS": ("US dollars per pound sterling, daily spot", "US dollars"), "XUDLERS": ("Euros per pound sterling, daily spot", "Euros"),
    "XUDLJYS": ("Japanese yen per pound sterling, daily spot", "Yen"), "XUDLSFS": ("Swiss francs per pound sterling, daily spot", "Swiss francs"),
    "XUDLCDS": ("Canadian dollars per pound sterling, daily spot", "Canadian dollars"),
    "XUDLADS": ("Australian dollars per pound sterling, daily spot", "Australian dollars"),
    "XUDLDKS": ("Danish kroner per pound sterling, daily spot", "Danish kroner"),
    "XUDLNKS": ("Norwegian kroner per pound sterling, daily spot", "Norwegian kroner"),
    "XUDLSKS": ("Swedish kronor per pound sterling, daily spot", "Swedish kronor"),
    "XUDLHDS": ("Hong Kong dollars per pound sterling, daily spot", "Hong Kong dollars"),
    "XUDLSGS": ("Singapore dollars per pound sterling, daily spot", "Singapore dollars"),
    "XUDLTWS": ("Taiwan dollars per pound sterling, daily spot", "Taiwan dollars"),
}


def _boe_day(text):
    from datetime import datetime as _dt
    t = str(text or "").strip()
    for fmt in ("%d %b %Y", "%d %B %Y", "%d/%b/%Y"):
        try:
            return _dt.strptime(t, fmt).date().isoformat()
        except ValueError:
            pass
    return P.iso(t)


def _boe_label(m, months):
    if months:
        return "%dm" % round(m)
    return ("%dy" % m) if float(m).is_integer() else ("%gy" % m)


def _boe_label_name(m, months):
    if months:
        n = int(round(m))
        return "%d month%s" % (n, "" if n == 1 else "s")
    return ("%d year%s" % (m, "" if m == 1 else "s")) if float(m).is_integer() else ("%g years" % m)


def boe_curve_sheet(rows, d1904=False):
    """One curve sheet -> (months?, {column: maturity}, {date: {column: value}})."""
    mats, months, data = {}, False, {}
    for r in rows:
        if not r:
            continue
        head = r[0]
        if isinstance(head, str):
            h = head.strip().lower()
            if h.startswith("months") and not mats:
                months = True
                mats = {j: v for j, v in enumerate(r) if j and isinstance(v, (int, float))}
            elif h.startswith("years") and not mats:
                mats = {j: v for j, v in enumerate(r) if j and isinstance(v, (int, float))}
            continue
        d = S.num_date(head, d1904, serial=True)
        if not d or not mats:
            continue
        vals = {j: v for j, v in enumerate(r) if j in mats and isinstance(v, (int, float)) and not isinstance(v, bool)}
        if vals:
            data.setdefault(d, {}).update(vals)
    return months, mats, data


def boe():
    def zkeys(ctx):
        return [k for k, size, _ in ctx.list_keys(BOE_PREFIX + "curves/") if k.endswith(".zip")]

    def sig(ctx):
        return _keys_sig(ctx, [BOE_PREFIX + "curves/", BOE_PREFIX + "iadb/"], (".zip", ".csv.gz"))

    def build(ctx):
        keys = set(zkeys(ctx))
        latest = {}
        lk = BOE_PREFIX + "curves/latest-yield-curve-data.zip"
        if lk in keys:
            try:
                lz = _zip.ZipFile(_io.BytesIO(ctx.get_bytes(lk)))
                for nm in lz.namelist():
                    for typ, pre in BOE_LATEST.items():
                        if nm.startswith(pre) and nm.lower().endswith(".xlsx"):
                            latest[typ] = lz.read(nm)
            except Exception:  # noqa: BLE001
                latest = {}
        out = []
        for base, typ, cat_name, label in BOE_CURVES:
            dname, mname = BOE_FILES.get(base, ("%sddata.zip" % base, "%smonthedata.zip" % base))
            for freq, fname, fword in (("d", dname, "daily"), ("m", mname, "month end")):
                key = BOE_PREFIX + "curves/" + fname
                books = []
                if key in keys:
                    try:
                        z = _zip.ZipFile(_io.BytesIO(ctx.get_bytes(key)))
                        books = [z.read(nm) for nm in sorted(z.namelist()) if nm.lower().endswith(".xlsx")]
                    except Exception:  # noqa: BLE001
                        books = []
                if freq == "d" and typ in latest:
                    books.append(latest[typ])
                acc = {}                                  # (kind, short, maturity) -> {date: value}
                for raw in books:
                    try:
                        bk = S.xlsx_book(raw, only=lambda s: s[:1].isdigit() and ("fwd" in s.lower() or "spot" in s.lower()))
                    except Exception:  # noqa: BLE001
                        continue
                    for sname, rows in bk["sheets"].items():
                        kind = "fwd" if "fwd" in sname.lower() else "spot"
                        months, mats, data = boe_curve_sheet(rows, bk.get("date1904"))
                        for j, m in mats.items():
                            mm, mo = round(m, 3), months
                            if mo and round(mm) % 12 == 0:            # 12, 24 ... months are the 1, 2 ... year points
                                mm, mo = round(mm) // 12, False
                            if freq == "d":
                                if mo and round(mm) not in BOE_DAILY_MONTHS:
                                    continue
                                if not mo and not float(mm).is_integer():
                                    continue
                            sk = (kind, mo, float(mm))
                            tgt = acc.setdefault(sk, {})
                            for d, vals in data.items():
                                if j in vals:
                                    tgt[d] = vals[j]
                    del bk
                for (kind, months, m), pts in sorted(acc.items()):
                    o = [[d, pts[d]] for d in sorted(pts)]
                    if len(o) < 12:
                        continue
                    lab = _boe_label(m, months)
                    word = "spot yield" if kind == "spot" else "instantaneous forward rate"
                    if typ == "inflation":
                        word = "implied spot inflation" if kind == "spot" else "implied forward inflation"
                    out.append({"id": "%s.%s.%s.%s" % (typ, freq, kind, lab), "name": "%s %s, %s (%s)" % (label, word, _boe_label_name(m, months), fword),
                                "unit": "Percent", "freq": "D" if freq == "d" else "M", "cat": "%s-%s" % (typ, "daily" if freq == "d" else "monthly"),
                                "cat_name": "%s, %s" % (cat_name, fword), "obs": o})
                del acc
        ext = []
        for k, size, _ in ctx.list_keys(BOE_PREFIX + "iadb/"):
            if not k.endswith(".csv.gz"):
                continue
            code = k.rsplit("/", 1)[-1][:-7]
            ds = []
            try:
                for row in _csv.reader(_io.StringIO(_gzip.decompress(ctx.get_bytes(k)).decode("utf-8", "replace"))):
                    if len(row) >= 2:
                        d = _boe_day(row[0])
                        if d and P.num(row[1]) is not None:
                            ds.append(d)
            except Exception:  # noqa: BLE001
                ds = []
            nm, unit = BOE_IADB_NAMES.get(code, ("Bank of England database series %s" % code, None))
            ds.sort()
            ext.append({"id": "boe:%s" % code, "name": "%s (%s)" % (nm, code) if code in BOE_IADB_NAMES else nm, "unit": unit,
                        "freq": None, "first": ds[0] if ds else None, "last": ds[-1] if ds else None, "n": len(ds) or None,
                        "cat": "iadb", "cat_name": "Bank of England database (IADB)"})
        note = ("Bank of England: the full UK yield curves (nominal and real gilts, implied inflation, SONIA OIS, and the bank liability curve until 2021), spot and forward, daily since "
                "1979 at whole-year maturities and month end at every published maturity, read from the Bank's own curve archives, plus "
                "the %d database (IADB) series the platform keeps." % len(ext))
        return {"series": out, "ext": ext, "note": note}
    return {"name": "Bank of England", "sig": sig, "build": build}


ADAPTERS["boe"] = dict(boe(), need=300)


# ---------------------------------------------------------------------------------------------------------------------
# New York Fed (markets.newyorkfed.org, banked by justhodl-nyfed-markets-full under data/warm/nyfed-markets/): every
# primary dealer statistics series since 1998 (one CSV, all series breaks, named from the NY Fed's own catalog), the five
# reference rates with their percentiles and volumes, repo and reverse repo operations, agency MBS and Treasury
# operations, dollar liquidity swaps by central bank, and SOMA holdings. The ten reference-rate ids the platform already
# serves (nyfed:sofr ...) stay listed as they are.
# ---------------------------------------------------------------------------------------------------------------------
NYM = "data/warm/nyfed-markets/"
NY_RATES = (("sofr", "Secured Overnight Financing Rate (SOFR)"), ("bgcr", "Broad General Collateral Rate (BGCR)"),
            ("tgcr", "Tri-Party General Collateral Rate (TGCR)"), ("effr", "Effective Federal Funds Rate (EFFR)"),
            ("obfr", "Overnight Bank Funding Rate (OBFR)"))
NY_RATE_FIELDS = (("percentRate", "rate", "", "Percent"), ("percentPercentile1", "p1", ", 1st percentile", "Percent"),
                  ("percentPercentile25", "p25", ", 25th percentile", "Percent"),
                  ("percentPercentile75", "p75", ", 75th percentile", "Percent"),
                  ("percentPercentile99", "p99", ", 99th percentile", "Percent"),
                  ("volumeInBillions", "volume", " volume", "Billions of US dollars"))
NY_SOMA = (("total", "Total"), ("bills", "Treasury bills"), ("notesbonds", "Treasury notes and bonds"),
           ("tips", "Treasury inflation-protected securities (TIPS)"), ("tipsInflationCompensation", "TIPS inflation compensation"),
           ("frn", "Treasury floating rate notes"), ("mbs", "Agency mortgage-backed securities"),
           ("cmbs", "Agency commercial mortgage-backed securities"), ("agencies", "Agency debt"))


def _nyf(v):
    try:
        x = float(str(v).replace(",", ""))
    except (TypeError, ValueError):
        return None
    return x if x == x else None


def _ny_slug(t):
    return _re.sub(r"[^a-z0-9]+", "-", str(t).lower()).strip("-")[:40] or "x"


def _ny_pd_cat(desc):
    d = (desc or "").upper()
    if "FAIL" in d:
        return "pd-fails", "Primary dealers: fails to deliver and receive"
    if "FINANC" in d or "SECURITIES IN" in d or "SECURITIES OUT" in d or "REVERSE REPURCHASE" in d or "REPURCHASE" in d:
        return "pd-financing", "Primary dealers: financing (repo, reverse repo, securities borrowed and lent)"
    if "TRANSACTION" in d or "TRADING" in d or "VOLUME" in d:
        return "pd-transactions", "Primary dealers: transactions"
    if "SETTLEMENT" in d or "FORWARD" in d or "FUTURE" in d:
        return "pd-forwards", "Primary dealers: futures, forwards and settlement"
    if "POSITION" in d or "LONG" in d or "SHORT" in d:
        return "pd-positions", "Primary dealers: positions"
    return "pd-other", "Primary dealers: other statistics"


def _ny_daily(acc, key, day, val):
    if day and val is not None:
        acc.setdefault(key, {})
        acc[key][day] = acc[key].get(day, 0.0) + val


def nyfed():
    def sig(ctx):
        return _keys_sig(ctx, [NYM + "pd-all", NYM + "pd-catalog", NYM + "hist/", NYM + "soma_summary"], (".gz",))

    def hist(ctx, fam):
        try:
            d = ctx.get_json(NYM + "hist/%s.json.gz" % fam)
        except Exception:  # noqa: BLE001
            return None
        return (d or {}).get("payload") or None

    def build(ctx):
        out, ext = [], []

        def add(sid, name, unit, freq, cat, cat_name, by_day, scale=1.0, digits=4):
            obs = [[d, round(v * scale, digits)] for d, v in sorted(by_day.items()) if v is not None]
            if len(obs) >= 2:
                out.append({"id": sid, "name": name, "unit": unit, "freq": freq, "cat": cat, "cat_name": cat_name, "obs": obs})

        # reference rates, with percentiles and volume -----------------------------------------------------------
        for rid, rname in NY_RATES:
            p = hist(ctx, "rates_" + rid) or {}
            rows = p.get("refRates") or []
            cols = {f: {} for f, *_ in NY_RATE_FIELDS}
            for r in rows:
                day = str(r.get("effectiveDate") or "")[:10]
                for f, *_ in NY_RATE_FIELDS:
                    v = _nyf(r.get(f))
                    if day and v is not None:
                        cols[f][day] = v
            for f, short, suffix, unit in NY_RATE_FIELDS:
                add("rates.%s.%s" % (rid, short), rname + suffix, unit, "D", "rates", "Reference rates (with percentiles and volume)",
                    cols[f], digits=4)
            for f, legacy in (("percentRate", "nyfed:%s" % rid), ("volumeInBillions", "nyfed:%s:volume" % rid)):
                days = sorted(cols[f])
                if days:
                    ext.append({"id": legacy, "name": rname + (" volume ($bn)" if "volume" in legacy else ""),
                                "unit": "$bn" if "volume" in legacy else "Percent", "freq": "D", "first": days[0], "last": days[-1],
                                "n": len(days), "cat": "rates", "cat_name": "Reference rates (with percentiles and volume)"})

        # repo and reverse repo operations ----------------------------------------------------------------------
        p = hist(ctx, "repo_ops") or {}
        acc = {}
        for op in (p.get("repo") or {}).get("operations") or []:
            day = str(op.get("operationDate") or "")[:10]
            kind = "rrp" if "reverse" in str(op.get("operationType") or "").lower() else "repo"
            _ny_daily(acc, kind + ".accepted", day, _nyf(op.get("totalAmtAccepted")))
            _ny_daily(acc, kind + ".submitted", day, _nyf(op.get("totalAmtSubmitted")))
            for dt in op.get("details") or []:
                st = str(dt.get("securityType") or "")
                if st:
                    _ny_daily(acc, "%s.accepted.%s" % (kind, _ny_slug(st)), day, _nyf(dt.get("amtAccepted")))
                    acc.setdefault("_names", {})["%s.accepted.%s" % (kind, _ny_slug(st))] = st
        names = acc.pop("_names", {})
        for k in sorted(acc):
            kind, what = k.split(".")[0], k.split(".")[1]
            label = "Reverse repo operations" if kind == "rrp" else "Repo operations"
            extra = (", " + names[k]) if k in names else ""
            add("ops.%s" % k, "%s: amount %s%s (all operations that day)" % (label, what, extra), "Billions of US dollars", "D",
                "repo-ops", "Repo and reverse repo operations", acc[k], scale=1e-9, digits=3)

        # agency MBS and Treasury outright operations ---------------------------------------------------------------
        p = hist(ctx, "ambs_ops") or {}
        acc = {}
        for op in (p.get("ambs") or {}).get("auctions") or []:
            day = str(op.get("operationDate") or "")[:10]
            dirn = "purchases" if str(op.get("operationDirection") or "").upper() == "P" else "sales"
            v = _nyf(op.get("totalAcceptedCurrFace")) or _nyf(op.get("totalAmtAcceptedPar")) or _nyf(op.get("totalAcceptedOrigFace"))
            _ny_daily(acc, dirn, day, v)
        for k in sorted(acc):
            add("ops.ambs.%s" % k, "Agency MBS operations: %s accepted (current face)" % k, "Billions of US dollars", "D",
                "outright-ops", "Agency MBS and Treasury operations", acc[k], scale=1e-9, digits=3)
        p = hist(ctx, "tsy_ops") or {}
        acc, names = {}, {}
        for op in (p.get("treasury") or {}).get("auctions") or []:
            day = str(op.get("operationDate") or "")[:10]
            v = _nyf(op.get("totalParAmtAccepted"))
            dirn = "purchases" if str(op.get("operationDirection") or "").upper() == "P" else "sales"
            _ny_daily(acc, dirn, day, v)
            t = str(op.get("operationType") or "")
            if t:
                names[_ny_slug(t)] = t
                _ny_daily(acc, "type." + _ny_slug(t), day, v)
        for k in sorted(acc):
            nm = ("Treasury operations: %s accepted (par)" % k) if not k.startswith("type.") else \
                ("Treasury operations: %s, accepted (par)" % names[k[5:]])
            add("ops.tsy.%s" % k, nm, "Billions of US dollars", "D", "outright-ops", "Agency MBS and Treasury operations", acc[k],
                scale=1e-9, digits=3)

        # central bank liquidity swaps: drawn each day and outstanding ------------------------------------------------
        p = hist(ctx, "fxs_all") or {}
        drawn, events, cps = {}, {}, {}
        for op in (p.get("fxSwaps") or {}).get("operations") or []:
            cp = str(op.get("counterparty") or "").strip()
            amt = _nyf(op.get("amount"))
            td, sd, md = (str(op.get(x) or "")[:10] for x in ("tradeDate", "settlementDate", "maturityDate"))
            if not cp or amt is None or not sd:
                continue
            c = _ny_slug(cp)
            cps[c] = cp
            for key in (c, "all"):
                _ny_daily(drawn, key, td or sd, amt)
                events.setdefault(key, []).append((sd, amt))
                if md:
                    events[key].append((md, -amt))
        for c in sorted(events, key=lambda x: (x != "all", x)):
            nm = "all central banks" if c == "all" else cps[c]
            run, by = 0.0, {}
            today = __import__("datetime").datetime.utcnow().strftime("%Y-%m-%d")
            for day, amt in sorted(events[c]):
                run += amt
                if day <= today:                            # scheduled maturities after today are not history yet
                    by[day] = max(0.0, run)
            add("swaps.%s.outstanding" % c, "Dollar liquidity swaps outstanding: %s" % nm, "Billions of US dollars", "D", "swaps",
                "Central bank liquidity swaps", by, scale=1e-9, digits=3)
            add("swaps.%s.drawn" % c, "Dollar liquidity swaps drawn: %s (by trade date)" % nm, "Billions of US dollars", "D", "swaps",
                "Central bank liquidity swaps", drawn.get(c) or {}, scale=1e-9, digits=3)

        # SOMA holdings (weekly) -----------------------------------------------------------------------------------
        try:
            sd = (ctx.get_json(NYM + "soma_summary.json.gz") or {}).get("payload") or {}
        except Exception:  # noqa: BLE001
            sd = {}
        rows = (sd.get("soma") or {}).get("summary") or []
        for f, nm in NY_SOMA:
            by = {str(r.get("asOfDate"))[:10]: _nyf(r.get(f)) for r in rows if r.get("asOfDate")}
            by = {d: v for d, v in by.items() if v is not None}
            add("soma.%s" % f, "Fed System Open Market Account holdings: %s" % nm, "Billions of US dollars", "W", "soma",
                "SOMA holdings (Fed balance sheet securities)", by, scale=1e-9, digits=3)

        # primary dealer statistics: every series in the NY Fed's all-series CSV -----------------------------------------
        desc = {}
        try:
            for r in (ctx.get_json(NYM + "pd-catalog.json.gz") or {}).get("timeseries") or []:
                if r.get("keyid"):
                    desc[str(r["keyid"])] = _re.sub(r"\s+", " ", str(r.get("description") or "")).strip(" .")
        except Exception:  # noqa: BLE001
            pass
        pd_series = {}
        try:
            raw = _gunzip(ctx.get_bytes(NYM + "pd-all.csv.gz"))
        except Exception:  # noqa: BLE001
            raw = None
        if raw:
            for line in raw.decode("utf-8", "replace").splitlines()[1:]:
                parts = [x.strip().strip('"') for x in line.split(",")]
                if len(parts) < 3:
                    continue
                v = _nyf(parts[2])
                if v is None or len(parts[0]) != 10:
                    continue
                pd_series.setdefault(parts[1], {})[parts[0]] = v
        for key in sorted(pd_series):
            by = pd_series[key]
            d0 = desc.get(key)
            if d0:
                cat, cat_name = _ny_pd_cat(d0)
                nm = "Primary dealers: %s (%s)" % (d0[:220], key)
            else:
                cat, cat_name = "pd-earlier", "Primary dealers: earlier reporting forms (series no longer published)"
                nm = "Primary dealers: series %s, earlier reporting form (%s to %s)" % (key, min(by)[:4], max(by)[:4])
            obs = [[d, v] for d, v in sorted(by.items())]
            if len(obs) >= 2:
                out.append({"id": "pd.%s" % key, "name": nm, "unit": "Millions of US dollars", "freq": "W", "cat": cat,
                            "cat_name": cat_name, "obs": obs})

        n_pd = sum(1 for s in out if s["id"].startswith("pd."))
        note = ("New York Fed markets data: every primary dealer statistics series since 1998 (%d series, named from the NY Fed's "
                "catalog; positions, financing, fails and transactions), the five reference rates with percentiles and volumes, "
                "repo and reverse repo operations, agency MBS and Treasury operations, dollar liquidity swaps by central bank, and "
                "SOMA holdings, read from markets.newyorkfed.org." % n_pd)
        return {"series": out, "ext": ext, "note": note}

    return {"name": "New York Fed", "sig": sig, "build": build}


ADAPTERS["nyfed"] = dict(nyfed(), need=200)


# ---------------------------------------------------------------------------------------------------------------------
# CFTC Commitments of Traders (justhodl-cftc-full-datasets banks every report whole, by year, under
# data/warm/cftc/history/<report>/<year>.csv.gz): for every market each report has ever carried, open interest and each
# trader group's long, short, net and spread positions, weekly since the report began (legacy 1986, the rest 2006).
# Six reports: legacy, disaggregated and traders in financial futures, each futures only and futures-and-options combined.
# ---------------------------------------------------------------------------------------------------------------------
CFTC_ROOT = "data/warm/cftc/history/"
CFTC_GROUPS = {
    "legacy": (("noncomm", "non-commercial (large speculators)", "noncomm_positions_long_all", "noncomm_positions_short_all", "noncomm_positions_spread"),
               ("comm", "commercial (hedgers)", "comm_positions_long_all", "comm_positions_short_all", None),
               ("nonrept", "non-reportable (small traders)", "nonrept_positions_long_all", "nonrept_positions_short_all", None)),
    "disagg": (("prod", "producers, merchants, processors and users", "prod_merc_positions_long", "prod_merc_positions_short", None),
               ("swap", "swap dealers", "swap_positions_long_all", "swap__positions_short_all", "swap__positions_spread_all"),
               ("mm", "managed money", "m_money_positions_long_all", "m_money_positions_short_all", "m_money_positions_spread"),
               ("other", "other reportables", "other_rept_positions_long", "other_rept_positions_short", "other_rept_positions_spread"),
               ("nonrept", "non-reportable (small traders)", "nonrept_positions_long_all", "nonrept_positions_short_all", None)),
    "tff": (("dealer", "dealers and intermediaries", "dealer_positions_long_all", "dealer_positions_short_all", "dealer_positions_spread_all"),
            ("am", "asset managers and institutional investors", "asset_mgr_positions_long", "asset_mgr_positions_short", "asset_mgr_positions_spread"),
            ("lev", "leveraged funds", "lev_money_positions_long", "lev_money_positions_short", "lev_money_positions_spread"),
            ("other", "other reportables", "other_rept_positions_long", "other_rept_positions_short", "other_rept_positions_spread"),
            ("nonrept", "non-reportable (small traders)", "nonrept_positions_long_all", "nonrept_positions_short_all", None)),
}
CFTC_REPORTS = (("legacy", "legacy", "Legacy, futures only"), ("disagg", "disagg", "Disaggregated, futures only"),
                ("tff", "tff", "Traders in Financial Futures, futures only"),
                ("legacy_combined", "legacy", "Legacy, futures and options combined"),
                ("disagg_combined", "disagg", "Disaggregated, futures and options combined"),
                ("tff_combined", "tff", "Traders in Financial Futures, futures and options combined"))


def _cftc_alt(h, name):
    """Column index for a CFTC column name, tolerating the API's doubled underscores and _all suffix differences."""
    if not name:
        return None
    if name in h:
        return h[name]
    want = _re.sub(r"_+", "_", name)
    for k, i in h.items():
        kk = _re.sub(r"_+", "_", k)
        if kk == want or kk == want + "_all" or kk + "_all" == want:
            return i
    return None


def cftc():
    def sig(ctx):
        return _keys_sig(ctx, [CFTC_ROOT], (".csv.gz",))

    def report_series(ctx, rep, kind, rname):
        keys = sorted(k for k, size, _ in ctx.list_keys(CFTC_ROOT + rep + "/") if k.endswith(".csv.gz"))
        groups = CFTC_GROUPS[kind]
        data, meta = {}, {}                                   # code -> {date: tuple}, code -> (name, group)
        for k in keys:
            raw = _gunzip(ctx.get_bytes(k))
            if not raw:
                continue
            rd = _csv.reader(_io.StringIO(raw.decode("utf-8", "replace")))
            del raw
            try:
                hdr = next(rd)
            except StopIteration:
                continue
            h = {c: i for i, c in enumerate(hdr)}
            ic, idt, inm, igr = h.get("cftc_contract_market_code"), h.get("report_date_as_yyyy_mm_dd"), h.get("market_and_exchange_names"), \
                h.get("commodity_group_name")
            ioi = h.get("open_interest_all")
            cols = [ioi]
            for g in groups:
                cols += [_cftc_alt(h, g[2]), _cftc_alt(h, g[3]), _cftc_alt(h, g[4])]
            if ic is None or idt is None:
                continue
            for row in rd:
                if len(row) < len(hdr):
                    continue
                code, day = row[ic].strip(), row[idt][:10]
                if not code or len(day) != 10:
                    continue
                vals = []
                for i in cols:
                    v = None
                    if i is not None:
                        try:
                            v = float(row[i]) if row[i] not in ("", ".") else None
                        except ValueError:
                            v = None
                    vals.append(v)
                data.setdefault(code, {})[day] = tuple(vals)
                nm = row[inm].strip() if inm is not None else code
                gr = row[igr].strip().title() if igr is not None and row[igr].strip() else "Other"
                prev = meta.get(code)
                if not prev or day >= prev[2]:
                    meta[code] = (nm, gr, day)
        for code in sorted(data):
            by = data[code]
            days = sorted(by)
            if len(days) < 2:
                continue
            nm, gr, _ = meta[code]
            cat, cat_name = "%s-%s" % (rep, _ny_slug(gr)), "%s: %s" % (rname, gr)
            base = "%s.%s" % (rep, code)

            def ser(sid, label, idx=None, f=None):
                obs = []
                for d in days:
                    t = by[d]
                    v = f(t) if f else t[idx]
                    if v is not None:
                        obs.append([d, v])
                if len(obs) >= 2:
                    return {"id": "%s.%s" % (base, sid), "name": "%s: %s (CFTC %s)" % (nm, label, rname.lower()), "unit": "Contracts",
                            "freq": "W", "cat": cat, "cat_name": cat_name, "obs": obs}
                return None

            out = [ser("oi", "open interest", 0)]
            for gi, g in enumerate(groups):
                j = 1 + 3 * gi
                out.append(ser("%s.long" % g[0], "%s long" % g[1], j))
                out.append(ser("%s.short" % g[0], "%s short" % g[1], j + 1))
                out.append(ser("%s.net" % g[0], "%s net (long minus short)" % g[1],
                               f=lambda t, j=j: (t[j] - t[j + 1]) if t[j] is not None and t[j + 1] is not None else None))
                if g[4]:
                    out.append(ser("%s.spread" % g[0], "%s spreading" % g[1], j + 2))
            for s in out:
                if s:
                    yield s
        data.clear()

    def build(ctx):
        held = {rep: 0 for rep, *_ in CFTC_REPORTS}

        def gen():
            for rep, kind, rname in CFTC_REPORTS:
                for s in report_series(ctx, rep, kind, rname):
                    held[rep] += 1
                    yield s
        note = ("CFTC Commitments of Traders: for every market each report has ever carried, open interest and every trader "
                "group's long, short, net and spread positions, weekly since the report began (legacy 1986, combined legacy 1995, "
                "disaggregated and financial futures 2006), from the CFTC's own public reports banked whole by year.")
        return {"series": gen(), "ext": [], "note": note}

    return {"name": "CFTC Commitments of Traders", "sig": sig, "build": build}


ADAPTERS["cftc"] = dict(cftc(), need=420)
