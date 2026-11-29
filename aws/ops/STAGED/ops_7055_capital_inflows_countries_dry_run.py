#!/usr/bin/env python3
"""ops 7055 - DRY RUN of the capital-inflows-by-country engine against the live warehouse (READ-ONLY).

Khalid, 2026-11-29: a world map of who is buying and selling US Treasuries, agencies, corporates and stocks, by country.
The engine (aws/lambdas/justhodl-capital-inflows-countries) reads the Treasury file the capital-inflows research engine
keeps.  This op runs the engine's own code on the runner, through a bucket wrapper that refuses every write:
  - finds the kept file through the research engine's document, as the engine will;
  - builds the by-country document and applies the engine's own refusal rule;
  - says what it holds: countries, groups, late and unmapped names, the check against the research engine's grand total,
    the largest buyers and sellers, the largest holders; time and memory, to size the function;
  - embeds the document (FIXTURE) so the page is built and tested against real figures.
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
NAME = "ops_7055_capital_inflows_countries_dry_run"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
SRC = ROOT / "aws" / "lambdas" / "justhodl-capital-inflows-countries" / "source"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


class ReadOnly:
    """The live bucket for reading; a write is a fault in this op."""

    def __init__(self, client):
        self.client, self.reads = client, []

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
    import cc_build as B
    import lambda_function as L
    ro = ReadOnly(boto3.client("s3", region_name=REGION))
    L.s3 = ro
    with report(NAME) as r:
        def say(text, limit=2300):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:2300])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7055 - capital inflows by country: dry run on the live warehouse, %s (read-only)" % now.isoformat(timespec="minutes"))
        r.section("1. The file the research engine keeps")
        research = L._json(L.RESEARCH_KEY)
        pointer = L.pointer_of(research)
        say("the research engine's document of %s names %s (first received %s); its verified grand total: %s for %s" % (
            research.get("generated_at"), pointer["key"], pointer["first_received_at"], pointer["grand_total"]["usd_million"], pointer["grand_total"]["date"]))
        t0 = time.time()
        text = L.text_of(pointer["key"])
        t1 = time.time()
        head = B.header(text)
        say("opened in %.1f s: %d characters; release %s, file version %s, sent %s" % (t1 - t0, len(text), head.get("release"), head.get("version"), head.get("sent")))

        r.section("2. The document the engine would write")
        doc = B.build(B.series_of(text), head, pointer, now.replace(microsecond=0).isoformat())
        t2 = time.time()
        del text
        c = doc["counts"]
        refused = B.check(doc)
        body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode()
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
        check(refused is None, "the engine's own rule lets it publish (%s)" % (refused or "nothing against it"))
        check(doc["checks"]["grand_total_matches_research"], "the grand total read here, %s for %s, is the research engine's verified %s for %s" % (
            doc["checks"]["grand_total_here"], doc["checks"]["grand_total_month"], doc["checks"]["research_grand_total"], doc["checks"]["research_month"]))
        say("as of %s: %d countries (%d current, %d late), %d groups, %d names not known as a country; %d of %d series read (skipped: %s); built in %.1f s; %d bytes (%d packed); peak memory %.0f MB" % (
            doc["as_of"], c["countries"], c["current"], c["late"], c["groups"], c["unmapped"], c["series_read"], doc["source"]["series_in_file"], c["skipped"], t2 - t1, len(body), len(gzip.compress(body, 6)), peak))
        check(not doc["unmapped"], "every name that is not a group is a country the map knows (unmapped: %s)" % [u["name"] for u in doc["unmapped"]])
        check(not doc["double"], "no country has two rows (%s)" % doc["double"])
        say("groups kept apart: %s" % sorted(g["name"] for g in doc["groups"]), 2300)
        say("late: %s" % [(x["name"], x["last"]) for x in doc["late"]], 1500)
        say("countries: %s" % ", ".join("%s=%s" % (x["iso3"], x["name"]) for x in doc["countries"]), 4200)

        r.section("3. What it says")
        cur = [x for x in doc["countries"] if not x.get("late")]

        def top(kind, key, field, n=8, rev=True):
            rows = [(x["name"], ((x[kind].get(key) or {}).get(field))) for x in cur]
            rows = sorted([q for q in rows if isinstance(q[1], (int, float))], key=lambda q: q[1], reverse=rev)[:n]
            return ", ".join("%s %+.0f" % q for q in rows)
        say("net buyers of all US long-term securities over twelve months ($m): %s" % top("flows", "total", "m12"))
        say("net sellers over twelve months: %s" % top("flows", "total", "m12", rev=False))
        say("Treasury bonds and notes, twelve months: buyers %s | sellers %s" % (top("flows", "treas", "m12", 5), top("flows", "treas", "m12", 5, False)))
        say("US stocks, twelve months: buyers %s | sellers %s" % (top("flows", "eqty", "m12", 5), top("flows", "eqty", "m12", 5, False)))
        say("largest holders of all Treasuries ($m): %s" % top("holdings", "all_treas", "last", 10))
        say("largest holders of all US long-term securities: %s" % top("holdings", "total", "last", 8))
        say("where US investors bought most abroad, twelve months: %s" % top("flows", "us_total", "m12", 6))
        have = {k: sum(1 for x in cur if isinstance(((x["flows"].get(k) or {}).get("m12")), (int, float))) for k in B.FLOWS}
        hold = {k: sum(1 for x in cur if isinstance(((x["holdings"].get(k) or {}).get("last")), (int, float))) for k in B.HOLDINGS}
        say("countries with a twelve-month figure, by flow: %s" % have)
        say("countries with a holding, by class: %s; with a twelve-month change: %s" % (hold, {k: sum(1 for x in cur if isinstance(((x["holdings"].get(k) or {}).get("chg12")), (int, float))) for k in B.HOLDINGS}))
        jp = next((x for x in doc["countries"] if x["iso3"] == "JPN"), None)
        if jp:
            say("Japan whole: flows %s" % json.dumps(jp["flows"])[:1500], 1700)
            say("Japan holdings %s" % json.dumps(jp["holdings"])[:1400], 1600)
        grand = next((g for g in doc["groups"] if g["code"] == B.GRAND), None)
        if grand:
            tot = sum(((x["flows"].get("total") or {}).get("last") or 0) for x in cur)
            say("the countries' last month adds to %.0f; the Treasury's grand total is %.0f (the difference is the groups: other countries and international organisations)" % (tot, grand["flows"]["total"]["last"]))
        check(ro.reads and all(k in (L.RESEARCH_KEY, pointer["key"]) for k in ro.reads), "it read two objects and nothing else: %s" % [k[:60] for k in ro.reads])
        text2 = body.decode()
        check("\x40" not in text2 and not re.search(r'"(isin|cusip|figi|sedol)', text2, re.I), "nothing in it that should not be published")

        packed = gzip.compress(json.dumps(doc, separators=(",", ":"), sort_keys=True).encode(), 9)
        b64 = base64.b64encode(packed).decode()
        r.lines.append("<!-- FIXTURE capital-inflows-countries %d bytes" % len(packed))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("FIXTURE-END -->")
        r.kv(failed_checks=len(fails), countries=c["countries"], current=c["current"], groups=c["groups"], as_of=doc["as_of"], peak_mb=int(peak), build_seconds=round(t2 - t0, 1))
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("DRY RUN: nothing was deployed, invoked or written")


if __name__ == "__main__":
    main()
