#!/usr/bin/env python3
"""ops 7057 - READ-ONLY audit before the trade and shipping map (Khalid, 2026-11-29: "add it to all these", 4 of 9).

The two documents behind port-cargo.html and physical-trade.html are 15 MB and 9 MB.  This op reads them and says exactly
what a map can draw from them: the calendar measurements of every chokepoint and port (vessel calls), the port catalogue
with its coordinates, the cargo measurements by port and by country, the disruptions; and embeds a cut (FIXTURE).
Nothing is deployed, invoked or written.  Re-runnable.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7057_trade_map_audit"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def lean(v, depth=0):
    """A value with its long lists of ids cut to their length, so one row can be read whole."""
    if isinstance(v, dict):
        return {k: lean(x, depth + 1) for k, x in v.items()}
    if isinstance(v, list):
        if len(v) > 8 and all(not isinstance(x, (dict, list)) for x in v):
            return "[%d values, first %s]" % (len(v), json.dumps(v[:3]))
        return [lean(x, depth + 1) for x in v[:8]]
    return v[:200] if isinstance(v, str) else v


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text, limit=2600):
            r.log(clean(text)[:limit])

        def read(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)

        r.heading("7057 - what a trade and shipping map can draw, %s (read-only)" % now.isoformat(timespec="minutes"))
        r.section("1. Vessel calls: data/portwatch.json")
        pw = read("data/portwatch.json")
        mr = pw.get("measurement_review") or {}
        ents = mr.get("entities") or []
        say("measurement_review: %s" % json.dumps({k: v for k, v in mr.items() if k != "entities"})[:2200], 2400)
        fams = {}
        for e in ents:
            fams.setdefault(str(e.get("family") or e.get("kind") or e.get("entity_type")), []).append(e)
        say("entities: %d; by family %s; keys of one %s" % (len(ents), {k: len(v) for k, v in fams.items()}, sorted(ents[0].keys()) if ents else None), 1500)
        for k, v in fams.items():
            say("one %s entity whole: %s" % (k, json.dumps(lean(v[0]))[:2400]), 2600)
        say("chokepoints (the first document's own rows): %s" % [(c.get("id"), c.get("name")) for c in pw.get("chokepoints") or []], 2400)
        ref = pw.get("port_reference_review") or []
        say("port catalogue: %d rows; attributes of one: %s" % (len(ref), json.dumps((ref[0] or {}).get("attributes"))[:900] if ref else None), 1300)
        with_xy = sum(1 for x in ref if isinstance((x.get("attributes") or {}).get("lat"), (int, float)) and isinstance((x.get("attributes") or {}).get("lon"), (int, float)))
        say("ports with coordinates: %d of %d; with an ISO3: %d" % (with_xy, len(ref), sum(1 for x in ref if (x.get("attributes") or {}).get("ISO3"))))
        dr = pw.get("disruption_reference") or []
        say("disruption_reference: %d; keys %s" % (len(dr), sorted(dr[0].keys()) if dr else None), 900)

        def day(ms):
            try:
                return datetime.fromtimestamp(ms / 1000.0, timezone.utc).strftime("%Y-%m-%d")
            except Exception:                        # noqa: BLE001
                return None
        recent = sorted(dr, key=lambda x: x.get("fromdate") or 0, reverse=True)[:12]
        say("the twelve newest disruptions: %s" % [(day(x.get("fromdate")), day(x.get("todate")), x.get("eventtype"), x.get("alertlevel"), x.get("eventname"), x.get("country"), x.get("n_affectedports")) for x in recent], 2400)
        say("ports (vessel calls, the first document's own 90 rows): one %s" % json.dumps(lean((pw.get("ports") or [{}])[0]))[:700], 900)
        say("exporters: %s" % json.dumps((pw.get("exporters") or [])[:2])[:700], 900)

        r.section("2. Cargo: data/port-cargo.json")
        pc = read("data/port-cargo.json")
        rv = pc.get("measurement_review") or {}
        say("measurement_review (without its lists): %s" % json.dumps({k: (v if not isinstance(v, (list, dict)) else "...") for k, v in rv.items()})[:1500], 1700)
        say("one country whole: %s" % json.dumps(lean((rv.get("countries") or [{}])[0]))[:2000], 2200)
        say("one port whole: %s" % json.dumps(lean((rv.get("ports") or [{}])[0]))[:2400], 2600)
        st = {}
        for p in rv.get("ports") or []:
            for leg in ("export", "import"):
                k = ((p.get("legs") or {}).get(leg) or {}).get("comparison", {}).get("status")
                st[(leg, k)] = st.get((leg, k), 0) + 1
        say("ports by comparison status: %s; catalog_status %s" % ({"%s/%s" % k: v for k, v in st.items()}, {s: sum(1 for p in rv.get("ports") or [] if p.get("catalog_status") == s) for s in set(p.get("catalog_status") for p in rv.get("ports") or [])}), 1500)
        say("covered_port_cohort (without ids): %s" % json.dumps(lean(rv.get("covered_port_cohort")))[:1500], 1700)
        say("global_pulse %s | legacy countries rows %d | chokepoints_context %s" % (json.dumps(pc.get("global_pulse")), len(pc.get("countries") or []), json.dumps(pc.get("chokepoints_context"))))
        ids_ref = {(x.get("attributes") or {}).get("portid") for x in ref}
        ids_cargo = {p.get("port_id") for p in rv.get("ports") or []}
        say("cargo ports found in the catalogue with coordinates: %d of %d (not found, first ten: %s)" % (len(ids_cargo & ids_ref), len(ids_cargo), sorted(ids_cargo - ids_ref)[:10]))

        r.section("3. A cut for the page and the engine tests")
        cut = {"portwatch": {"generated_at": pw.get("generated_at"), "date_span": pw.get("date_span"), "history_through": pw.get("history_through"), "research_limits": pw.get("research_limits"), "attribution": pw.get("attribution"),
                             "measurement_review": {k: (v if k != "entities" else [lean(e) for e in ents]) for k, v in mr.items()},
                             "chokepoints": pw.get("chokepoints"), "ports": [{k: v for k, v in p.items() if k != "industry_exposure"} for p in pw.get("ports") or []],
                             "port_reference_review": [{"attributes": {k: (x.get("attributes") or {}).get(k) for k in ("portid", "portname", "fullname", "ISO3", "country", "lat", "lon", "vessel_count_total", "share_country_maritime_import", "share_country_maritime_export")}} for x in ref],
                             "disruption_reference": [{k: x.get(k) for k in ("eventid", "eventname", "eventtype", "alertlevel", "country", "fromdate", "todate", "lat", "long", "n_affectedports", "htmlname", "severitytext")} for x in sorted(dr, key=lambda x: x.get("fromdate") or 0, reverse=True)[:40]]},
               "cargo": {"generated_at": pc.get("generated_at"), "complete_through": pc.get("complete_through"), "latest_data_date": pc.get("latest_data_date"), "research_limits": pc.get("research_limits"), "method": pc.get("method"),
                         "global_pulse": pc.get("global_pulse"),
                         "measurement_review": {k: (v if k not in ("countries", "ports", "covered_port_cohort") else None) for k, v in rv.items()}}}
        cut["cargo"]["measurement_review"]["covered_port_cohort"] = lean(rv.get("covered_port_cohort"))
        cut["cargo"]["measurement_review"]["countries"] = [lean(x) for x in rv.get("countries") or []]
        cut["cargo"]["measurement_review"]["ports"] = [lean(x) for x in rv.get("ports") or []]
        text = json.dumps(cut, separators=(",", ":"), sort_keys=True)
        if "\x40" in text:
            text = text.replace("\x40", " at ")
        packed = gzip.compress(text.encode(), 9)
        say("the cut: %d bytes as text, %d packed" % (len(text), len(packed)))
        b64 = base64.b64encode(packed).decode()
        r.lines.append("<!-- FIXTURE trade %d bytes" % len(packed))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("FIXTURE-END -->")
        r.kv(entities=len(ents), ports=len(ref), cargo_ports=len(rv.get("ports") or []), cargo_countries=len(rv.get("countries") or []), packed=len(packed))
        r.ok("READ-ONLY: nothing was deployed, invoked or written")


if __name__ == "__main__":
    main()
