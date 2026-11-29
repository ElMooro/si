"""The trade and shipping map's document, cut from two documents the site already has.

Khalid, 2026-11-29: "Ports and chokepoints (Suez, Panama, Hormuz) as dots sized by volume and coloured by change".

The port-cargo document is 15 MB and the PortWatch document 9 MB: a page cannot fetch them a second time for a map.  This
module takes from them only what a map draws and puts it in one small document:
  cargo   estimated shipment weight, the last seven days against the 28 before, for every port (with its coordinates
          from PortWatch's own catalogue) and every country, exports and imports apart - the port-cargo engine's
          calendar measurements, nothing recomputed;
  calls   vessel calls a day at each chokepoint and at each port the PortWatch engine follows: the last seven days, the
          same seven days a year before, and the 358 days before - that engine's calendar measurements;
  notices PortWatch's own disruption notices, newest first (the research engine marks its labels unvalidated).
Nothing is estimated or filled in: a comparison the source engine does not define stays undefined here.
A chokepoint is placed by its name from the table below; one whose name is not in the table is listed, not drawn.
"""
import hashlib
import json

SCHEMA = "trade-map.v1"
VERSION = "1.0.0"
MIN_PORTS, MIN_COUNTRIES, MIN_STRAITS = 1500, 100, 20
NOTICES = 40
# where each strait or canal is: the middle of the passage (longitude, latitude)
STRAITS = {
    "Suez Canal": (32.35, 30.6), "Panama Canal": (-79.75, 9.1), "Bosporus Strait": (29.05, 41.1), "Bab el-Mandeb Strait": (43.4, 12.6), "Malacca Strait": (100.5, 3.2),
    "Strait of Hormuz": (56.4, 26.6), "Cape of Good Hope": (18.5, -34.6), "Gibraltar Strait": (-5.6, 35.95), "Dover Strait": (1.5, 51.0), "Oresund Strait": (12.7, 55.8),
    "Taiwan Strait": (119.5, 24.5), "Korea Strait": (129.3, 34.5), "Tsugaru Strait": (140.6, 41.5), "Luzon Strait": (121.5, 20.5), "Lombok Strait": (115.8, -8.6),
    "Ombai Strait": (125.0, -8.5), "Bohai Strait": (121.0, 38.3), "Torres Strait": (142.2, -10.3), "Sunda Strait": (105.7, -6.0), "Makassar Strait": (118.0, -2.0),
    "Magellan Strait": (-71.0, -53.5), "Yucatan Channel": (-85.9, 21.6), "Windward Passage": (-73.8, 20.0), "Mona Passage": (-67.8, 18.3), "Balabac Strait": (117.0, 7.6),
    "Mindoro Strait": (120.3, 12.5), "Kerch Strait": (36.6, 45.2), "Bering Strait": (-168.9, 65.9),
}
PORT_COLS = ["id", "name", "iso3", "lon", "lat", "exp_now", "exp_before", "exp_pct", "imp_now", "imp_before", "imp_pct", "last"]


def num(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) and v == v and abs(v) != float("inf") else None


def r0(v):
    v = num(v)
    return None if v is None else int(round(v))


def r2(v):
    v = num(v)
    return None if v is None else round(v, 2)


def cargo_leg(x):
    """One direction of the port-cargo engine's comparison, as it stands: a percent only where that engine defines one."""
    x = x or {}
    cmp_ = x.get("comparison") or {}
    out = {"now": r0((x.get("current_7d") or {}).get("mean_metric_tons_per_day")), "before": r0((x.get("previous_28d") or {}).get("mean_metric_tons_per_day")),
           "pct": r2(cmp_.get("percent")) if cmp_.get("status") == "defined" else None, "status": cmp_.get("status")}
    if num(x.get("matched_ports")) is not None:
        out["ports"] = x["matched_ports"]
    return out


def calls_row(e):
    """One chokepoint or port of the PortWatch engine's calendar measurements."""
    def mean(k):
        w = e.get(k) or {}
        return r2(w.get("mean")) if w.get("status") == "complete" else None

    def pct(k):
        c = e.get(k) or {}
        return r2(c.get("percent")) if c.get("status") == "defined" else None
    names = e.get("names") or []
    return {"id": e.get("entity_id"), "name": names[0] if names else e.get("entity_id"), "last": e.get("last_observation_date"), "now": mean("current_7d"), "previous_30d": mean("previous_30d"),
            "prior_year": mean("prior_year_7d"), "yoy": pct("year_over_year"), "yoy_status": (e.get("year_over_year") or {}).get("status"),
            "preceding": mean("preceding_358d"), "vs_preceding": pct("versus_preceding_358d")}


def day(ms):
    """PortWatch gives a notice's dates as milliseconds since 1970 (UTC)."""
    v = num(ms)
    if v is None:
        return None
    import datetime
    return datetime.datetime.fromtimestamp(v / 1000.0, datetime.timezone.utc).strftime("%Y-%m-%d")


def build(pw, pc, now):
    mr, rv = pw.get("measurement_review") or {}, pc.get("measurement_review") or {}
    where = {}
    for x in pw.get("port_reference_review") or []:
        a = x.get("attributes") or {}
        if a.get("portid") and num(a.get("lat")) is not None and num(a.get("lon")) is not None:
            where[a["portid"]] = (round(a["lon"], 3), round(a["lat"], 3), a.get("ISO3"), a.get("portname"), a.get("country"), a.get("vessel_count_total"))
    ports, unplaced, window = [], [], None
    for p in rv.get("ports") or []:
        legs = p.get("legs") or {}
        ex, im = cargo_leg(legs.get("export")), cargo_leg(legs.get("import"))
        at = where.get(p.get("port_id"))
        if window is None:
            cur, prev = (legs.get("export") or {}).get("current_7d") or {}, (legs.get("export") or {}).get("previous_28d") or {}
            if cur.get("start") and prev.get("start"):
                window = {"now": [cur.get("start"), cur.get("end")], "before": [prev.get("start"), prev.get("end")]}
        if not at:
            unplaced.append(p.get("port_id"))
            continue
        names = p.get("names") or []
        ports.append([p.get("port_id"), at[3] or (names[0] if names else p.get("port_id")), p.get("country_code") or at[2], at[0], at[1], ex["now"], ex["before"], ex["pct"], im["now"], im["before"], im["pct"], p.get("last_observation_date")])
    countries = []
    for c in rv.get("countries") or []:
        legs = c.get("legs") or {}
        countries.append({"iso3": c.get("country_code"), "ports": c.get("population_ports"), "export": cargo_leg(legs.get("export")), "import": cargo_leg(legs.get("import"))})
    cohort = (rv.get("covered_port_cohort") or {}).get("legs") or {}
    straits, calls, lost = [], [], []
    for e in mr.get("entities") or []:
        row = calls_row(e)
        if e.get("family") == "choke":
            at = STRAITS.get(row["name"])
            if not at:
                lost.append(row["name"])
            row["lon"], row["lat"] = (at[0], at[1]) if at else (None, None)
            straits.append(row)
        else:
            at = where.get(row["id"])
            row["lon"], row["lat"], row["iso3"] = (at[0], at[1], at[2]) if at else (None, None, None)
            row["country"] = (e.get("countries") or [None])[0] or (at[4] if at else None)
            if at and at[3]:
                row["name"] = at[3] if not str(row["name"]).strip() else row["name"]
            calls.append(row)
    notices = []
    for x in sorted(pw.get("disruption_reference") or [], key=lambda x: num(x.get("fromdate")) or 0, reverse=True)[:NOTICES]:
        notices.append({"name": x.get("eventname"), "title": x.get("htmlname"), "type": x.get("eventtype"), "alert": x.get("alertlevel"), "country": x.get("country"), "from": day(x.get("fromdate")), "to": day(x.get("todate")),
                        "lon": r2(x.get("long")), "lat": r2(x.get("lat")), "ports": x.get("n_affectedports")})
    doc = {
        "schema": SCHEMA, "version": VERSION, "engine": "justhodl-trade-map", "generated_at": now,
        "as_of": {"cargo": rv.get("source_latest_date") or pc.get("latest_data_date"), "calls_ports": (pw.get("history_through") or {}).get("ports"), "calls_chokepoints": (pw.get("history_through") or {}).get("choke")},
        "sources": {"cargo": {"key": "data/port-cargo.json", "generated_at": pc.get("generated_at"), "contract": rv.get("contract")},
                    "calls": {"key": "data/portwatch.json", "generated_at": pw.get("generated_at"), "contract": mr.get("contract")}, "attribution": pw.get("attribution")},
        "cargo": {"unit": "estimated metric tons a day", "window": window, "world": {"export": cargo_leg(cohort.get("export")), "import": cargo_leg(cohort.get("import"))},
                  "countries": countries, "port_cols": PORT_COLS, "ports": ports},
        "calls": {"unit": "vessel calls a day", "chokepoints": straits, "ports": calls},
        "notices": notices,
        "unplaced": {"ports": unplaced[:50], "ports_n": len(unplaced), "chokepoints": lost},
        "counts": {"ports": len(ports), "countries": len(countries), "chokepoints": len(straits), "chokepoints_placed": len(straits) - len(lost), "call_ports": len(calls), "notices": len(notices)},
        "quality": {"cargo": (rv.get("definitions") or {}).get("interpretation"), "calls": (mr.get("definitions") or {}).get("interpretation"),
                    "notices": "PortWatch's own notices, as PortWatch words them. The research engine marks disruption labels as not validated."},
        "rules": {
            "cargo": "Estimated shipment weight a day at each port: the mean of the last seven calendar days against the mean of the 28 days before, exports and imports apart. Not adjusted for season or holidays.",
            "countries": "A country's figure is the port-cargo engine's own: the same ports in both windows, every day required.",
            "undefined": "Where the earlier window is zero the source engine defines no percent; none is shown.",
            "calls": "Vessel calls a day: the last seven days, the same seven days a year before, and the 358 days before those. A window with a missing day has no figure.",
            "places": "A port is placed by PortWatch's own catalogue. A chokepoint is placed by its name at the middle of the passage; an unknown name is listed, not drawn.",
        },
    }
    body = json.dumps({k: v for k, v in doc.items() if k != "generated_at"}, sort_keys=True, separators=(",", ":"), allow_nan=False)
    doc["content_sha256"] = hashlib.sha256(body.encode("utf-8")).hexdigest()
    return doc


def check(doc):
    """Why this document must not be published, or None."""
    c = doc["counts"]
    if c["ports"] < MIN_PORTS:
        return "only %d ports could be placed (%d needed)" % (c["ports"], MIN_PORTS)
    if c["countries"] < MIN_COUNTRIES:
        return "only %d countries (%d needed)" % (c["countries"], MIN_COUNTRIES)
    if c["chokepoints_placed"] < MIN_STRAITS:
        return "only %d chokepoints could be placed (%d needed)" % (c["chokepoints_placed"], MIN_STRAITS)
    if not doc["as_of"]["cargo"] or not doc["cargo"]["window"]:
        return "the cargo document names no dates"
    return None
