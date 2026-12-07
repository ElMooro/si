#!/usr/bin/env python3
"""ops 7335 - APPLY, safe to run again: the system's own free banks join the catalog behind data.html.

Khalid, 2026-12-07 12:56 CT: "Everything should read the new bank. We are moving away from all paid sources so we
should rely on our bank and data.html to feed all engines. Make sure you add the bank to data.html"

data.html draws one card a provider from data/provider-catalog.json, which justhodl-provider-catalog writes once a
day (22:13 UTC) from its registry. The registry takes more providers from one file in the bucket,
data/providers/extra-providers.json, without a change of code (its own ops 1129). This op adds to that file:

  fundamentals-history   every US filer's statements as first filed and as they stand (justhodl-fundamentals-history)
  taiwan-revenue         Taiwan's monthly company sales (justhodl-taiwan-revenue)
  china-money            the People's Bank of China's money and credit tables (justhodl-china-money)
  korea-trade            Korea's monthly exports by product (justhodl-korea-trade)
  rents-housing          rents and the housing market (justhodl-rents-housing)
  borrow-cost            what it costs to borrow a stock (justhodl-borrow-bank / justhodl-borrow-desk): the published
                         excerpt only - the closed table's folder is not listed

An entry already in the file under the same name is left as it is; nothing is taken out; the file as it was is
backed up privately first. The cards appear at the catalog engine's own next run: the engine is not run here.
No key is read.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7335_own_banks_join_the_data_catalog"
ACCOUNT = "857687956942"
BUCKET, PRIVATE = "justhodl-dashboard-live", "justhodl-ops-private-%s" % ACCOUNT
KEY, HUB = "data/providers/extra-providers.json", "data/provider-catalog.json"
BANKS = {
    "fundamentals-history": {
        "name": "Fundamentals history - companies' own SEC filings (our bank)",
        "api": "our bank, built from the SEC's company facts (no provider is asked)",
        "engines": ["justhodl-fundamentals-history"],
        "prefixes": ["data/warm/fundamentals-history/"], "hot": ["data/fundamentals-history.json"],
        "series_from": ["data/fundamentals-history.json", "series_count"],
        "cadence": "FILING", "label": "statements by fiscal year and quarter, as first filed and as they stand", "page": "/fundamentals-history.html"},
    "taiwan-revenue": {
        "name": "Taiwan - monthly company sales (Market Observation Post System)",
        "api": "mopsov.twse.com.tw (open government data)", "engines": ["justhodl-taiwan-revenue"],
        "prefixes": ["data/warm/taiwan-revenue/"], "hot": ["data/taiwan-revenue.json"], "cadence": "MONTHLY", "page": "/taiwan-revenue.html"},
    "china-money": {
        "name": "People's Bank of China - money and credit",
        "api": "pbc.gov.cn (the bank's own monthly tables)", "engines": ["justhodl-china-money"],
        "prefixes": ["data/warm/china-money/"], "hot": ["data/china-money.json"], "cadence": "MONTHLY", "page": "/china-money.html"},
    "korea-trade": {
        "name": "Korea - monthly exports by product (trade ministry)",
        "api": "motir.go.kr (the ministry's monthly release)", "engines": ["justhodl-korea-trade"],
        "prefixes": ["data/warm/korea-trade/"], "hot": ["data/korea-trade.json"], "cadence": "MONTHLY", "page": "/korea-trade.html"},
    "rents-housing": {
        "name": "Rents and housing - BLS research rents and the system's own series",
        "api": "bls.gov research workbook + the system's series store", "engines": ["justhodl-rents-housing"],
        "prefixes": ["data/warm/rents-housing/"], "hot": ["data/rents-housing.json"], "cadence": "MONTHLY", "page": "/rents-housing.html"},
    "borrow-cost": {
        "name": "Borrow cost - shortable stocks (published excerpt)",
        "api": "the broker's public file of shortable stocks; the whole table stays closed", "engines": ["justhodl-borrow-bank", "justhodl-borrow-desk"],
        "prefixes": [], "hot": ["data/borrow-desk.json"], "cadence": "DAILY", "page": "/borrow-cost.html"},
}


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def stranger(key):
    try:
        with urllib.request.urlopen(urllib.request.Request("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7335 - the system's own banks join the catalog behind data.html (apply, safe to run again)")
        r.section("1. the file as it is")
        old_raw, old = None, {}
        try:
            old_raw = s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read()
            got = json.loads(old_raw)
            old = got if isinstance(got, dict) else {p.get("slug", p.get("id")): p for p in got if isinstance(p, dict)}
            r.log("%s: %d bytes, %s providers: %s" % (KEY, len(old_raw), len(old), sorted(old)[:60]))
            if not isinstance(got, dict):
                r.log("it is a list: it is written back as one object by name (the engine reads both)")
        except s3.exceptions.NoSuchKey:
            r.log("%s is not there yet: it is created" % KEY)
        except Exception as e:  # noqa: BLE001
            check(False, "the file could not be read (%s): nothing is written" % type(e).__name__)
        try:
            hub = json.loads(s3.get_object(Bucket=BUCKET, Key=HUB)["Body"].read())
            slugs = [p.get("slug") for p in hub.get("providers") or []]
            r.log("the catalog now: %d providers, made %s; of the six, already carded: %s" % (len(slugs), hub.get("as_of"), sorted(set(slugs) & set(BANKS))))
            clash = sorted(s for s in BANKS if s in slugs and s not in old)
            check(not clash, "none of the six names is a provider of the engine's own registry (%s)" % (clash or "none"))
        except Exception as e:  # noqa: BLE001
            r.log("the catalog could not be read (%s)" % type(e).__name__)
        if fails:
            r.fail("nothing was written")
            raise SystemExit(1)

        r.section("2. what each bank holds")
        for slug, b in BANKS.items():
            n = size = 0
            for pref in b["prefixes"]:
                token = None
                while True:
                    kw = {"Bucket": BUCKET, "Prefix": pref, "MaxKeys": 1000}
                    if token:
                        kw["ContinuationToken"] = token
                    page = s3.list_objects_v2(**kw)
                    for o in page.get("Contents", []):
                        n, size = n + 1, size + o["Size"]
                    token = page.get("NextContinuationToken")
                    if not token:
                        break
            hot = {k: stranger(k) for k in b["hot"]}
            check(all(v == 200 for v in hot.values()) and (n > 0 or not b["prefixes"]), "%s: %d objects, %.1f MB under %s; its reading %s" % (slug, n, size / 1e6, b["prefixes"] or "(no folder listed)", hot))

        r.section("3. the file with the six")
        new = dict(old)
        added = [s for s in BANKS if s not in new]
        for s in added:
            new[s] = BANKS[s]
        body = json.dumps(new, indent=1, ensure_ascii=False).encode("utf-8")
        if not added:
            r.log("all six are already in the file: nothing is written")
        else:
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            if old_raw is not None:
                s3.put_object(Bucket=PRIVATE, Key="backups/extra-providers/%s/extra-providers.before.json" % stamp, Body=old_raw, ContentType="application/json")
            s3.put_object(Bucket=BUCKET, Key=KEY, Body=body, ContentType="application/json", CacheControl="max-age=300")
            back = json.loads(s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read())
            check(all(back.get(s) == BANKS[s] for s in added) and all(back.get(k) == v for k, v in old.items()),
                  "written: %d providers in the file, added %s; every entry that was there is unchanged%s" % (len(back), added, "; the file as it was is backed up privately under %s" % stamp if old_raw is not None else ""))
        r.log("the cards appear on data.html after the catalog engine's own run (22:13 UTC); it is not run here")

        r.section("Verdict")
        r.kv(status="GREEN" if not fails else "RED", failures=len(fails))
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
