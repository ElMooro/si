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
