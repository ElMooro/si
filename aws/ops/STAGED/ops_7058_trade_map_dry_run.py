#!/usr/bin/env python3
"""ops 7058 - DRY RUN of the trade and shipping map engine against the live warehouse (READ-ONLY).

Khalid, 2026-11-29: "Ports and chokepoints (Suez, Panama, Hormuz) as dots sized by volume and coloured by change".
The engine (aws/lambdas/justhodl-trade-map) cuts one small document out of the port-cargo and PortWatch documents.  This
op runs the engine's own handler on the runner, with {"dry_run": true}, through a bucket wrapper that refuses every write:
  - reads the two documents as the engine will, and says how old each is;
  - builds the map's document and applies the engine's own refusal rule;
  - checks it against the two documents: every port's and country's figure, every chokepoint's, re-read independently;
  - says what it holds, and time and memory, to size the function;
  - embeds the document (FIXTURE) so the pages are built and tested against real figures.
Nothing is deployed, invoked or written.  Re-runnable.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import re
import resource
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7058_trade_map_dry_run"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
SRC = ROOT / "aws" / "lambdas" / "justhodl-trade-map" / "source"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


class ReadOnly:
    """The live bucket for reading; a write is a fault in this op."""

    def __init__(self, client):
        self.client, self.reads, self.bytes = client, [], {}

    def get_object(self, **kw):
        self.reads.append(kw.get("Key"))
        return self.client.get_object(**kw)

    def put_object(self, **kw):
        raise RuntimeError("a dry run writes nothing: %s" % kw.get("Key"))


def main():
    import boto3
    from ops_report import report
    now = datetime.now(timezone.utc)
    fails = []
    sys.path.insert(0, str(SRC))
    import tm_build as B
    import lambda_function as L
    raw = boto3.client("s3", region_name=REGION)
    ro = ReadOnly(raw)
    L.s3 = ro
    with report(NAME) as r:
        def say(text, limit=2300):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:2300])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7058 - trade and shipping map: dry run on the live warehouse, %s (read-only)" % now.isoformat(timespec="minutes"))
        r.section("1. The two documents it reads")
        for key in (L.CALLS_KEY, L.CARGO_KEY):
            h = raw.head_object(Bucket=LIVE, Key=key)
            say("%s: %d bytes, written %s (%.1f hours ago)" % (key, h["ContentLength"], h["LastModified"].isoformat(timespec="minutes"), (now - h["LastModified"]).total_seconds() / 3600.0))
        try:
            raw.head_object(Bucket=LIVE, Key=L.OUT_KEY)
            say("%s exists already" % L.OUT_KEY)
        except Exception:                                # noqa: BLE001
            say("%s does not exist yet: the first run will write it" % L.OUT_KEY)

        r.section("2. The engine's own handler, dry")
        t0 = time.time()
        out = L.lambda_handler({"dry_run": True}, None)
        t1 = time.time()
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
        check(out.get("dry_run") is True and out["changed"] is True, "the handler ran dry in %.1f s (it reports %s s), peak memory %.0f MB: %s" % (t1 - t0, out.get("seconds"), peak, json.dumps(out)[:900]))
        check(peak < 900, "it fits the function's 1,024 MB with room (%.0f MB on the runner)" % peak)
        check([k for k in ro.reads if k != L.OUT_KEY] == [L.CALLS_KEY, L.CARGO_KEY], "it read its two documents, looked for its own, and nothing else: %s" % ro.reads)

        r.section("3. The document, re-read against the two engines' own")
        pw, pc = L._json(L.CALLS_KEY), L._json(L.CARGO_KEY)
        doc = B.build(pw, pc, now.replace(microsecond=0).isoformat())
        body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode()
        c = doc["counts"]
        check(B.check(doc) is None, "the engine's own rule lets it publish: %s" % json.dumps(c))
        say("as of %s; cargo windows %s; %d bytes (%d packed); sources %s" % (json.dumps(doc["as_of"]), json.dumps(doc["cargo"]["window"]), len(body), len(gzip.compress(body, 6)), json.dumps(doc["sources"])[:500]))
        rv, mr = pc["measurement_review"], pw["measurement_review"]
        cols = doc["cargo"]["port_cols"]
        mine = {row[0]: dict(zip(cols, row)) for row in doc["cargo"]["ports"]}
        bad, n = [], 0
        for p in rv["ports"]:
            m = mine.get(p["port_id"])
            if not m:
                continue
            for leg, a, b, q in (("export", "exp_now", "exp_before", "exp_pct"), ("import", "imp_now", "imp_before", "imp_pct")):
                x = p["legs"][leg]
                want_pct = round(x["comparison"]["percent"], 2) if x["comparison"]["status"] == "defined" else None
                n += 1
                if m[a] != int(round(x["current_7d"]["mean_metric_tons_per_day"])) or m[b] != int(round(x["previous_28d"]["mean_metric_tons_per_day"])) or m[q] != want_pct:
                    bad.append((p["port_id"], leg))
        check(not bad and n >= 3000, "every port's figure is the port-cargo engine's own: %d legs of %d ports compared, %d differ %s" % (n, len(mine), len(bad), bad[:5]))
        ref = {x["attributes"]["portid"]: x["attributes"] for x in pw["port_reference_review"]}
        off = [k for k, m in mine.items() if abs(m["lon"] - ref[k]["lon"]) > 0.001 or abs(m["lat"] - ref[k]["lat"]) > 0.001 or (m["iso3"] != ref[k]["ISO3"])]
        check(not off, "every port stands where PortWatch's catalogue puts it, in the country it names (%d differ %s)" % (len(off), off[:5]))
        cbad = []
        for x in rv["countries"]:
            m = next((y for y in doc["cargo"]["countries"] if y["iso3"] == x["country_code"]), None)
            for leg in ("export", "import"):
                cmp_ = x["legs"][leg]["comparison"]
                if not m or m[leg]["pct"] != (round(cmp_["percent"], 2) if cmp_["status"] == "defined" else None):
                    cbad.append((x["country_code"], leg))
        check(not cbad, "every country's change is the port-cargo engine's own (%d countries, %d differ %s)" % (len(rv["countries"]), len(cbad), cbad[:5]))
        sbad = []
        for e in mr["entities"]:
            rows = doc["calls"]["chokepoints"] if e["family"] == "choke" else doc["calls"]["ports"]
            m = next((y for y in rows if y["id"] == e["entity_id"]), None)
            yo = e["year_over_year"]
            if not m or m["yoy"] != (round(yo["percent"], 2) if yo["status"] == "defined" else None) or (e["current_7d"]["status"] == "complete" and m["now"] != round(e["current_7d"]["mean"], 2)):
                sbad.append(e["entity_id"])
        check(not sbad, "every chokepoint's and port's vessel calls are the PortWatch engine's own (%d entities, %d differ %s)" % (len(mr["entities"]), len(sbad), sbad[:5]))
        check(not doc["unplaced"]["chokepoints"], "every chokepoint the PortWatch engine names has a place in the engine's table (not placed: %s)" % doc["unplaced"]["chokepoints"])
        say("ports the catalogue gives no place for: %d %s" % (doc["unplaced"]["ports_n"], doc["unplaced"]["ports"][:10]))

        r.section("4. What it says")
        W = doc["cargo"]["world"]
        say("the world, same ports in both windows: exports %s%% (%s t/day), imports %s%% (%s t/day)" % (W["export"]["pct"], W["export"]["now"], W["import"]["pct"], W["import"]["now"]))
        cs = [x for x in doc["cargo"]["countries"] if isinstance(x["export"]["pct"], (int, float)) and (x["export"].get("ports") or x["ports"]) >= 5]
        say("exports rising most (five ports or more): %s" % ", ".join("%s %+.1f%%" % (x["iso3"], x["export"]["pct"]) for x in sorted(cs, key=lambda x: -x["export"]["pct"])[:8]))
        say("exports falling most: %s" % ", ".join("%s %+.1f%%" % (x["iso3"], x["export"]["pct"]) for x in sorted(cs, key=lambda x: x["export"]["pct"])[:8]))
        say("undefined changes (earlier window zero): exports %s, imports %s" % ([x["iso3"] for x in doc["cargo"]["countries"] if x["export"]["pct"] is None], [x["iso3"] for x in doc["cargo"]["countries"] if x["import"]["pct"] is None]))
        say("chokepoints, calls a day now / a year ago / change: %s" % "; ".join("%s %s/%s/%s" % (x["name"], x["now"], x["prior_year"], x["yoy"]) for x in doc["calls"]["chokepoints"]), 3200)
        big = sorted(mine.values(), key=lambda m: -(m["exp_now"] or 0))[:8]
        say("largest export ports: %s" % ", ".join("%s (%s) %s t/day %s%%" % (m["name"], m["iso3"], m["exp_now"], m["exp_pct"]) for m in big))
        say("newest notices: %s" % "; ".join("%s [%s] %s to %s" % (x["title"] or x["name"], x["alert"], x["from"], x["to"] or "open") for x in doc["notices"][:6]), 1800)
        say("quality notes carried: %s" % json.dumps(doc["quality"])[:900], 1200)
        text = body.decode()
        check("\x40" not in text and not re.search(r'"(isin|cusip|figi|sedol)', text, re.I), "nothing in it that should not be published")

        packed = gzip.compress(json.dumps(doc, separators=(",", ":"), sort_keys=True).encode(), 9)
        b64 = base64.b64encode(packed).decode()
        r.lines.append("<!-- FIXTURE trade-map %d bytes" % len(packed))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("FIXTURE-END -->")
        r.kv(failed_checks=len(fails), ports=c["ports"], countries=c["countries"], chokepoints=c["chokepoints_placed"], as_of=doc["as_of"]["cargo"], peak_mb=int(peak), seconds=round(t1 - t0, 1))
        print("EXIT: %d failed" % len(fails))
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("the trade map engine can go live")


if __name__ == "__main__":
    main()
