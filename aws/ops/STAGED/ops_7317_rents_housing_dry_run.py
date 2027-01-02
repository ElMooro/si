#!/usr/bin/env python3
"""ops 7317 - read only, re-runnable: the rents and housing engine run dry on the real series and the real workbook.

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 4. rents and housing.

Runs justhodl-rents-housing's own code from the repository with dry_run: eighteen series from the system's series
store, ONE request to the Bureau of Labor Statistics for its research workbook (as an honest client). Nothing is
written. Zillow's, Redfin's and Apartment List's sites are not asked (their terms do not let an engine fetch them).

  1. the run: every series read, no problem, the workbook read
  2. the reading: rent in the price index, the research indexes, vacancy, the for-sale market, home values, the
     mortgage rate - with the largest and smallest of every column of its history, to catch a wrong unit
  3. the reading handed back whole (a FILE block) so the page can be built and tested on the real document

No function is run in AWS; no key is read.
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
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-rents-housing" / "source"))
NAME = "ops_7317_rents_housing_dry_run"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def small(value, most=700):
    return clean(json.dumps(value, ensure_ascii=False, default=str))[:most]


def main():
    import boto3
    from ops_report import report
    import lambda_function as L
    import rents_housing as R
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7317 - rents and housing, dry run on the real sources (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        r.section("1. the run")
        out = L.run(s3, now=now, dry=True, log=lambda *a: None)
        doc = out.pop("document")
        check(out["ok"] and out["series_read"] == out["series_wanted"], "ok %s; series read %d of %d; document %s bytes; objects written %d" % (
            out["ok"], out["series_read"], out["series_wanted"], format(out["document_bytes"], ","), out["objects_written"]))
        check(not out["problems"], "problems: %s" % (small(out["problems"]) if out["problems"] else "none"))
        r.log("headline: %s" % clean(out.get("headline")))
        if not doc.get("ok"):
            check(False, "no reading: %s" % doc.get("why"))
            raise SystemExit(1)

        r.section("2. the reading")
        cpi = doc["rents"]["price_index"]
        for key in ("rent", "oer", "shelter"):
            b = cpi[key]
            check(b["yoy_pct"] is not None and -5 < b["yoy_pct"] < 15 and b["months_behind"] <= 3,
                  "%s: %s, level %s, on the year %s%% (3 months ago %s, a year ago %s), 3-month pace %s%%, 6-month %s%%, %s; stands at %s%% of its history since %s; bridged %s %s" % (
                      key, b["month"], b["level"], b["yoy_pct"], b["yoy_pct_3m_ago"], b["yoy_pct_12m_ago"], b["pace_3m_pct"], b["pace_6m_pct"], b["trend"], b["standing_pct"], b["standing_since"], b["bridged"], b["bridged_months"]))
        r.log("all items %s; all items less shelter %s; shelter less all items %s pts" % (small(cpi.get("all_items")), small(cpi.get("less_shelter")), doc["rents"]["shelter_less_all_items_pp"]))
        check(doc["bridged_months"] in ([], ["2025-10"]), "months the bureau did not publish, bridged: %s" % doc["bridged_months"])
        research = doc["rents"]["research"]
        check(bool(research) and research["new_tenant"]["quarters_held"] >= 80, "research indexes: %s" % small(research, 900))
        r.log("vacancy: %s" % small(doc["rents"]["vacancy"]))
        for key, b in doc["housing"]["values"].items():
            check(b["yoy_pct"] is not None and -25 < b["yoy_pct"] < 30, "home values, %s: %s, level %s, on the year %s%% (a year ago %s), 3-month pace %s%%, %s" % (
                key, b["month"], b["level"], b["yoy_pct"], b["yoy_pct_12m_ago"], b["pace_3m_pct"], b["trend"]))
        listings = doc["housing"]["listings"]
        check(set(listings) == {"active", "new", "pending", "price_cuts", "days_on_market", "asking_price"}, "the for-sale market: %s" % sorted(listings))
        for key, b in listings.items():
            r.log("   %s: %s" % (key, small(b)))
        cuts = listings.get("price_cuts") or {}
        check(cuts.get("share_pct") is not None and 5 < cuts["share_pct"] < 70, "price cuts are a share between 5%% and 70%%: %s%%" % cuts.get("share_pct"))
        r.log("mortgage rate: %s" % small(doc["housing"]["mortgage_rate"]))
        r.log("months' supply of new homes: %s" % small(doc["housing"]["months_supply_new_homes"]))
        r.log("stale series: %s; held %s" % (doc["stale_series"], small(doc["held"])))
        columns = {}
        for row in doc["history"]:
            for k, v in row.items():
                if k not in ("m", "b"):
                    lo, hi, n, first = columns.get(k, (v, v, 0, row["m"]))
                    columns[k] = (min(lo, v), max(hi, v), n + 1, first)
        for k, (lo, hi, n, first) in sorted(columns.items()):
            r.log("   history %-8s %4d months from %s: smallest %s, largest %s" % (k, n, first, lo, hi))
        marked = [row["m"] for row in doc["history"] if row.get("b")]
        r.log("history rows marked bridged: %s" % marked)
        r.log("last three months: %s" % small(doc["history"][-3:], 1100))
        r.log("last three quarters: %s" % small(doc["quarters"][-3:], 500))
        for s in doc["sources"]:
            r.log("   source %s: credit '%s', %s, series %s" % (s["key"], clean(s["credit"]), s["link"], s["series"]))
        check({s["key"] for s in doc["sources"]} >= {"bls", "census", "realtor", "zillow", "fhfa", "case_shiller", "freddie"}, "every publisher is named beside its series (%d)" % len(doc["sources"]))
        for note in doc["notes"]:
            r.log("   note: %s" % clean(note)[:400])

        r.section("3. the reading, whole")
        text = json.dumps(doc, ensure_ascii=False, separators=(",", ":"))
        packed = base64.b64encode(gzip.compress(text.encode("utf-8"), 9)).decode()
        r.lines.append("<!-- FILE rents-housing.json %d bytes" % len(text.encode("utf-8")))
        for i in range(0, len(packed), 3000):
            r.lines.append(packed[i:i + 3000])
        r.lines.append("FILE-END -->")
        r.log("the reading is attached (%s bytes; %s packed)" % (format(len(text.encode("utf-8")), ","), format(len(packed), ",")))

        r.section("Verdict")
        r.kv(status="GREEN" if not fails else "RED", failures=len(fails))
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
