#!/usr/bin/env python3
"""ops 7053 - READ-ONLY, second part of the audit before the world maps (Khalid, 2026-11-29: "add it to all these").

ops 7052 printed the outline of every document.  This one cuts the large documents down to what a map reads and embeds the
cut (FIXTURE), so the pages are built and tested against real figures; and it opens four banks far enough to know what a
map of them can show: the Treasury's by-country transactions original kept by the capital-inflows engine, the TIC bank's
text files, the World Bank catalogue, the IMF bank's list of data flows.

Nothing is deployed, invoked or written.  Re-runnable.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import io
import json
import re
import sys
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7053_world_map_fixtures_audit"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
PRIVATE_FIELD = re.compile(r'"(isin|cusip|figi|sedol|underlier_id)[^"]*"\s*:', re.I)
CURRENCY = re.compile(r"EURO FX|JAPANESE YEN|BRITISH POUND|CANADIAN DOLLAR|SWISS FRANC|AUSTRALIAN DOLLAR|NZ DOLLAR|NEW ZEALAND|MEXICAN PESO|BRAZILIAN REAL|AFRICAN RAND|RUSSIAN RUBLE|USD INDEX|U\.S\. DOLLAR INDEX|DOLLAR INDEX", re.I)
MARK = "\x40"


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def scrub(v, count):
    """A string carrying an address mark is emptied (data-flow names of the OECD carry one); the count is reported."""
    if isinstance(v, dict):
        return {k: scrub(x, count) for k, x in v.items()}
    if isinstance(v, list):
        return [scrub(x, count) for x in v]
    if isinstance(v, str) and MARK in v:
        count[0] += 1
        return ""
    return v


def scalars(d):
    return {k: v for k, v in d.items() if not isinstance(v, (dict, list))}


def flat(row, limit=90):
    """A row cut to its own scalar fields (long strings shortened)."""
    return {k: (v[:limit] if isinstance(v, str) else v) for k, v in row.items() if not isinstance(v, (dict, list))}


def leg(x):
    x = x or {}
    return {"pct": (x.get("comparison") or {}).get("percent"), "status": (x.get("comparison") or {}).get("status"),
            "now": (x.get("current_7d") or {}).get("mean_metric_tons_per_day"), "before": (x.get("previous_28d") or {}).get("mean_metric_tons_per_day"),
            "ports": x.get("matched_ports")}


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(timezone.utc)
    keep = []
    with report(NAME) as r:
        def say(text, limit=2400):
            r.log(clean(text)[:limit])

        def read(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body

        def embed(name, obj):
            count = [0]
            obj = scrub(obj, count)
            text = json.dumps(obj, separators=(",", ":"), sort_keys=True)
            if PRIVATE_FIELD.search(text):
                say("%s carries identifier fields: not embedded" % name)
                return
            packed = gzip.compress(text.encode(), 9)
            keep.append((name, packed))
            say("%s: %d bytes as text, %d packed; %d strings with an address mark emptied" % (name, len(text), len(packed), count[0]))

        def attempt(title, fn):
            r.section(title)
            try:
                fn()
            except Exception as exc:                     # noqa: BLE001
                say("COULD NOT: %s: %s" % (type(exc).__name__, str(exc)[:300]))

        r.heading("7053 - the documents cut to what a map reads, and four banks opened, %s (read-only)" % now.isoformat(timespec="minutes"))

        def cycle():
            d = json.loads(read("data/global-business-cycle.json"))
            rows = {iso: {k: v for k, v in row.items() if k not in ("components", "source_attempts")} for iso, row in d["by_country"].items()}
            say("top-level keys: %s" % sorted(d.keys()), 1500)
            say("scalars: %s" % json.dumps(scalars(d))[:1500], 1700)
            one = d["by_country"]["USA"]
            say("USA components (%d), the first three: %s" % (len(one.get("components") or []), json.dumps((one.get("components") or [])[:3])[:900]), 1100)
            embed("cycle", dict(scalars(d), aggregate=d.get("aggregate"), by_country=rows, interpretation=d.get("interpretation"), quality=d.get("quality"),
                                research_limits=d.get("research_limits"), decision=d.get("decision"), caveats=d.get("caveats"), methodology=d.get("methodology")))
            embed("oecd-cli", json.loads(read("data/oecd-cli.json")))
        attempt("1. The business cycle and the OECD leading indicator", cycle)

        def ports():
            d = json.loads(read("data/portwatch.json"))
            say("scalars: %s" % json.dumps(scalars(d))[:900], 1100)
            ref = d.get("port_reference_review") or []
            say("port_reference_review: %d rows; fields %s; one row %s" % (len(ref), sorted(ref[0].keys()) if ref else None, json.dumps(ref[0])[:900] if ref else None), 1900)
            ch = d.get("chokepoints") or []
            say("chokepoints: %d; fields %s; one %s" % (len(ch), sorted(ch[0].keys()) if ch else None, json.dumps(ch[0])[:1100] if ch else None), 2100)
            for k in ("measurement_review", "history_through", "pids_seen", "industry_exposure_summary", "acquisition_review", "chile_trace"):
                v = d.get(k)
                say("%s: %s" % (k, json.dumps(v)[:500] if not isinstance(v, dict) else {kk: (json.dumps(vv)[:110]) for kk, vv in list(v.items())[:14]}), 1900)
            dis = d.get("disruptions") or []
            say("disruptions: %d; fields %s; one %s" % (len(dis), sorted(dis[0].keys()) if dis else None, json.dumps(dis[0])[:700] if dis else None), 1500)
            embed("portwatch", dict(scalars(d), chokepoints=ch, ports=[dict(flat(p), industry=((p.get("industry_exposure") or {}).get("available"))) for p in d.get("ports") or []],
                                    exporters=d.get("exporters"), exporters_slowing=d.get("exporters_slowing"), disruptions=[flat(x, 160) for x in dis],
                                    port_reference=[flat(x, 60) for x in ref]))
            c = json.loads(read("data/port-cargo.json"))
            say("port-cargo scalars: %s" % json.dumps(scalars(c))[:1200], 1400)
            mr = c.get("measurement_review") or {}
            say("measurement_review definitions: %s" % json.dumps(mr.get("definitions"))[:1500], 1700)
            say("covered_port_cohort: %s" % json.dumps(mr.get("covered_port_cohort"))[:600], 800)
            one = (mr.get("ports") or [{}])[0]
            say("a port row whole: %s" % json.dumps(one)[:2200], 2400)
            embed("port-cargo", dict(scalars(c), global_pulse=c.get("global_pulse"), chokepoints_context=c.get("chokepoints_context"), countries=c.get("countries"),
                                     accelerating_ports=c.get("accelerating_ports"), decelerating_ports=c.get("decelerating_ports"), coverage=c.get("coverage"),
                                     review=dict(scalars(mr), definitions=mr.get("definitions"),
                                                 countries=[{"iso3": x.get("country_code"), "ports": x.get("population_ports"), "export": leg((x.get("legs") or {}).get("export")),
                                                             "import": leg((x.get("legs") or {}).get("import"))} for x in mr.get("countries") or []],
                                                 ports=[{"id": x.get("port_id"), "iso3": x.get("country_code"), "country": x.get("country_name"),
                                                         "name": (x.get("names") or [None])[0] if isinstance(x.get("names"), list) else x.get("names"), "last": x.get("last_observation_date"),
                                                         "export": leg((x.get("legs") or {}).get("export")), "import": leg((x.get("legs") or {}).get("import"))} for x in mr.get("ports") or []])))
        attempt("4. Ports, chokepoints and the cargo measurements", ports)

        def geo():
            d = json.loads(read("data/geopolitical-risk.json"))
            say("scalars: %s" % json.dumps(scalars(d))[:900], 1100)
            say("methodology: %s" % json.dumps(d.get("methodology"))[:1800], 2000)
            say("quality: %s | gssi_cross: %s" % (json.dumps(d.get("quality"))[:600], json.dumps(d.get("gssi_cross"))[:700]), 1500)
            say("an entry's fields: %s" % sorted((d.get("entries") or [{}])[0].keys()), 900)
            embed("geopolitical-risk", dict(scalars(d), rankings=[{k: v for k, v in x.items() if k != "entry_ids"} for x in d.get("rankings") or []], methodology=d.get("methodology"),
                                            quality=d.get("quality"), gssi_cross=d.get("gssi_cross"), escalating=d.get("escalating"), feeds_n=len(d.get("feeds") or []), entries_n=len(d.get("entries") or [])))
        attempt("6. Geopolitical risk", geo)

        def cot():
            d = json.loads(read("data/cot-desk.json"))
            say("top-level keys: %s" % sorted(d.keys()), 1200)
            say("scalars: %s" % json.dumps(scalars(d))[:700], 900)
            rows = [m for m in d.get("markets") or [] if CURRENCY.search(json.dumps([m.get("name"), m.get("market"), m.get("title"), m.get("group"), m.get("sector")]))]
            say("currency markets: %d -> %s" % (len(rows), [(m.get("code"), m.get("name") or m.get("market")) for m in rows][:60]), 2300)
            if rows:
                say("fields of a market row: %s" % sorted(rows[0].keys()), 1500)
                say("one row: %s" % json.dumps(rows[0])[:2300], 2400)
            embed("cot-currencies", dict(scalars(d), markets=rows, rules=d.get("rules"), reports=d.get("reports")))
        attempt("9. COT: the currency futures", cot)

        def flows():
            d = json.loads(read("data/global-flow-map-funds.json"))
            say("top-level keys: %s" % (sorted(d.keys()) if isinstance(d, dict) else type(d).__name__), 900)
            cols = d.get("columns") or d.get("cols")
            say("columns: %s" % cols, 1500)
            rows = d.get("rows") or d.get("funds") or []
            say("%d funds; the first two: %s" % (len(rows), json.dumps(rows[:2])[:1500]), 1700)
        attempt("2. The money map's fund table", flows)

        def tic():
            cap = json.loads(read("data/capital-inflows.json"))
            ev = cap["sources"]["native_archive"]["evidence"]
            say("the Treasury original the engine keeps: %s (%s bytes, first received %s)" % (ev["key"], ev.get("bytes"), ev.get("first_received_at")))
            raw = read(ev["key"])
            zf = zipfile.ZipFile(io.BytesIO(raw))
            doc = json.loads(zf.read(zf.namelist()[0]))
            series = doc["series"]
            say("release %s version %s, sent %s: %d series; keys of a series %s; metadata keys %s" % (doc.get("releaseID"), doc.get("version"), doc.get("transmissionDt"), len(series), sorted(series[0].keys()), sorted(series[0]["metadata"].keys())), 1500)
            say("one series (without its observations): %s" % json.dumps({k: v for k, v in series[0].items() if k != "observations"})[:1700], 1900)
            fam = {}
            for s in series:
                sid = s.get("source_id") or ""
                m = re.match(r"^(.*?)_?(\d+)$", sid)
                fam.setdefault(m.group(1) if m else sid, []).append((m.group(2) if m else "", s))
            say("families (name before the country code): %s" % {k: len(v) for k, v in sorted(fam.items())}, 2400)
            pick = "for_lt_treas_net"
            if pick in fam:
                geo_types = {}
                for code, s in fam[pick]:
                    g = ((s["metadata"].get("additional") or {}).get("geography") or {})
                    geo_types.setdefault(g.get("type"), []).append("%s=%s" % (code, g.get("name")))
                for t, names in geo_types.items():
                    say("%s, geography type %s: %d -> %s" % (pick, t, len(names), "; ".join(names)), 6000)
                last = {}
                for code, s in fam[pick]:
                    obs = [o for o in s["observations"] if o[1] not in (None, "", ".")]
                    if obs:
                        last[obs[-1][0]] = last.get(obs[-1][0], 0) + 1
                say("%s: newest month with a figure, by count of geographies: %s" % (pick, dict(sorted(last.items())[-8:])), 900)
                say("status marks: %s" % {st: sum(1 for _, s in fam[pick] if ((s["metadata"].get("additional") or {}).get("status")) == st) for st in ("A", "I", None)})
            cut = {}
            for name, rows in fam.items():
                if not re.match(r"^(for_lt_(treas|agcy|corp|eqty|total)_net|for_st_treas_net|us_lt_total_net|for_lt_total_pos|for_lt_treas_pos)$", name):
                    continue
                cut[name] = {code: {"g": ((s["metadata"].get("additional") or {}).get("geography") or {}), "st": (s["metadata"].get("additional") or {}).get("status"),
                                    "t": s["metadata"].get("title"), "o": s["observations"][-26:]} for code, s in rows}
            embed("tic-by-country", {"release": doc.get("releaseID"), "version": doc.get("version"), "sent": doc.get("transmissionDt"), "families": cut})
            for name in ("mfhhis01.txt", "mfh.txt", "slt1d.txt", "slt2d.txt", "slt3d.txt", "bctype.txt"):
                try:
                    text = read("data/warm/tic-full/" + name).decode("utf-8", "replace")
                    lines = text.splitlines()
                    say("%s: %d lines; lines 1-16:" % (name, len(lines)))
                    for line in lines[:16]:
                        say("    " + line[:230], 260)
                except Exception as exc:                 # noqa: BLE001
                    say("%s: %s" % (name, type(exc).__name__))
            say("tic-full state: %s" % read("data/warm/tic-full/_state/state.json").decode()[:1500], 1700)
        attempt("3. Treasury's transactions by country (the original the capital-inflows engine keeps) and the TIC bank", tic)

        def world():
            cat = json.loads(read("data/warm/worldbank-full/catalog.json.gz"))
            items = cat if isinstance(cat, list) else (cat.get("indicators") or cat.get("items") or list(cat.values()))
            say("catalogue: %s, %d entries; top-level %s" % (type(cat).__name__, len(items), sorted(cat.keys())[:12] if isinstance(cat, dict) else ""), 900)
            say("two entries: %s" % json.dumps(items[:2])[:1600], 1800)
            tally = {}
            for it in items if isinstance(items, list) else []:
                if isinstance(it, dict):
                    src = it.get("source")
                    src = src.get("value") if isinstance(src, dict) else src
                    tally[str(src)] = tally.get(str(src), 0) + 1
            say("by source database: %s" % dict(sorted(tally.items(), key=lambda kv: -kv[1])[:45]), 2400)
            st = json.loads(read("data/warm/worldbank-full/_state/state.json"))
            say("state: top-level %s" % {k: (len(v) if isinstance(v, (dict, list)) else v) for k, v in st.items()}, 900)
            for k, v in st.items():
                if isinstance(v, dict) and len(v) > 100:
                    first = list(v.items())[:3]
                    say("state.%s: %d entries, e.g. %s" % (k, len(v), json.dumps(first)[:700]), 900)
            wgi = json.loads(read("data/warm/worldbank-wgi/state.json"))
            say("governance bank state: %s" % json.dumps(wgi)[:900], 1100)
            one = json.loads(read("data/warm/worldbank-wgi/series/CC_ARE.json.gz"))
            say("a governance series: %s" % json.dumps(one)[:700], 900)
            imf = json.loads(read("data/warm/imf-full/_state/state.json"))
            say("IMF state: top-level %s" % {k: (len(v) if isinstance(v, (dict, list)) else v) for k, v in imf.items()}, 900)
            for k, v in imf.items():
                if isinstance(v, dict) and len(v) > 50:
                    say("IMF %s: %s" % (k, sorted(v.keys())), 5200)
                    say("   one: %s" % json.dumps(list(v.items())[0])[:500], 700)
            page = s3.list_objects_v2(Bucket=LIVE, Prefix="data/warm/imf-full/src/WEO", MaxKeys=40)
            say("IMF files named WEO*: %s" % [(o["Key"].split("/")[-1], o["Size"], o["LastModified"].strftime("%Y-%m-%d")) for o in page.get("Contents") or []], 2400)
        attempt("5. The World Bank catalogue, the governance bank, the IMF bank", world)

        for name, packed in keep:
            b64 = base64.b64encode(packed).decode()
            r.lines.append("<!-- FIXTURE %s %d bytes" % (name, len(packed)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("FIXTURE-END -->")
        r.kv(embedded=len(keep), embedded_bytes=sum(len(p) for _, p in keep))
        r.ok("READ-ONLY: nothing was deployed, invoked or written")


if __name__ == "__main__":
    main()
