"""justhodl-indicator-bus v1.0 ops4215 — THE canonical indicator bus.
Union of vault LIVE + all feed dicts, one artifact, every engine's input."""
import json
import time
from datetime import datetime, timezone

import boto3
from indicator_age import EURO, aged, policy_rate
from macro_observations import CURATED_YOY, YOY_CONTRACT, finite, valid_yoy_row

MARKER = "indicator-bus v1.2 aged-out source-definition-preserving macro contract"
S3 = boto3.client("s3")
BUCKET = "justhodl-dashboard-live"


def load(key):
    try:
        return json.loads(S3.get_object(
            Bucket=BUCKET, Key=key)["Body"].read())
    except Exception:
        return {}


def lambda_handler(event, context):
    t0 = time.time()
    bus = {}
    origin = {}
    gaps = {}
    now = datetime.now(timezone.utc)

    v = load("data/tradingview.json")
    for r in v.get("symbols") or []:
        sy = str(r.get("symbol"))
        if sy in CURATED_YOY:
            if valid_yoy_row(r, sy, now):
                bus[sy] = {k: val for k, val in r.items() if k in (
                    "asof", "unit", "source_unit", "frequency", "seasonal_adjustment", "series_id",
                    "definition", "source_url", "observation_date", "comparison_date", "published_at",
                    "provider_updated_at", "vintage", "calculated_at", "contract_version", "calculation",
                    "quality", "evidence", "received_at", "fetched_at", "sizing_eligible")}
                bus[sy].update(v=r["value"], src=r.get("source"), value=r["value"])
            else:
                gaps[sy] = {"reason": "curated_yoy_contract_or_freshness_unavailable",
                            "series_id": CURATED_YOY[sy], "observation_date": r.get("observation_date"),
                            "quality": r.get("quality"), "last_observed_value": finite(r.get("value"))}
            continue
        if r.get("status") == "LIVE":
            bus[sy] = {"v": r.get("value"), "asof": r.get("asof"),
                       "src": str(r.get("source")), "unit": r.get("unit"),
                       "observation_date": r.get("observation_date"), "evidence": r.get("evidence"),
                       "quality": r.get("quality") or {"status": "unverified", "reason": "legacy_definition"},
                       "sizing_eligible": False}
    for sy in CURATED_YOY:
        if sy not in bus and sy not in gaps:
            gaps[sy] = {"reason": "curated_source_row_missing", "series_id": CURATED_YOY[sy]}
    origin["vault"] = len(bus)

    # A policy rate comes from the BIS, which follows every central bank daily:
    # the vault had bond yields for GB, DE, IT and July readings for twenty more.
    fams = load("data/families.json").get("families") or {}
    for cc in set(fams.get("INTR") or {}) | EURO | {k[:-4] for k in bus if k.endswith("INTR")}:
        k = str(cc) + "INTR"
        hit = policy_rate(k, fams.get("INTR"), now.date())
        if hit:
            bus[k] = {"v": hit[0], "asof": str(hit[1]).split(":")[-1], "src": hit[2], "unit": "Percent"}
    old = {}

    def age_out():
        """Readings too old for their kind leave the bus, kept with their date."""
        for k in list(bus):
            gone, day = aged(k, bus[k].get("src"), bus[k].get("asof"), now.date())
            if gone and k not in CURATED_YOY:
                old[k] = bus.pop(k)
    age_out()

    # FRED series by their own ids, from the cache every day's report refills.
    n0 = len(bus)
    for sid, obs in (load("data/fred-cache.json") or {}).items():
        if sid in bus or sid in CURATED_YOY or not isinstance(obs, list):
            continue
        rows = [o for o in obs if isinstance(o, dict) and finite(o.get("value")) is not None and o.get("date")]
        if rows:
            last = max(rows, key=lambda o: o["date"])
            bus[sid] = {"v": last["value"], "asof": last["date"], "src": "fred:" + sid}
    origin["fred_cache"] = len(bus) - n0

    te = load("data/te-feed.json").get("prices") or {}
    n0 = len(bus)
    for k, r in te.items():
        if k not in CURATED_YOY and k not in bus and isinstance(r, dict) and "value" in r:
            bus[k] = {"v": r["value"], "asof": r.get("asof"),
                      "src": "te:" + str(r.get("cat", ""))[:30]}
    origin["te_extra"] = len(bus) - n0
    age_out()

    n0 = len(bus)
    for fam, d2 in fams.items():
        if not isinstance(d2, dict) or fam == "MPRYY":    # 2026-12-28: that family is producer prices; MPRYY means manufacturing production
            continue
        for cc, pair in d2.items():
            k = str(cc) + str(fam)
            if k not in CURATED_YOY and k not in bus and isinstance(pair, list) and pair:
                bus[k] = {"v": pair[0],
                          "asof": str(pair[1])[-10:]
                          if len(pair) > 1 else None,
                          "src": "family:" + fam}
    origin["family_extra"] = len(bus) - n0

    for key, tag in (("data/symbol-feed.json", "yahoo"),
                     ("data/cot-feed.json", "cftc"),
                     ("data/cq-feed.json", "cryptoquant"),
                     ("data/fleet-inventory.json", "fleet")):
        p = load(key).get("prices") or {}
        n0 = len(bus)
        for k, r in p.items():
            if k in CURATED_YOY or k in bus or not isinstance(r, dict):
                continue
            val = r.get("value")
            if val is None:
                continue
            bus[k] = {"v": val, "asof": r.get("asof"),
                      "src": tag + ":" + str(r.get("ysym")
                                             or r.get("src")
                                             or r.get("src_key")
                                             or "")[:32]}
        origin[tag + "_extra"] = len(bus) - n0
    age_out()

    doc = {"generated_at": datetime.now(timezone.utc).isoformat(),
           "marker": MARKER, "schema_version": "1.2", "n": len(bus), "origin": origin,
           "gaps": gaps, "aged_out": {"n": len(old), "rule": "price 14 days, positioning 35, policy rate 150, "
                                      "monthly 215, yearly 760, Trading Economics 100 (165 at a quarter's end); undated copies of other files never count",
                                      "newest": sorted(((str(r.get("asof"))[:10], k) for k, r in old.items()
                                                        if str(r.get("src")).startswith("te")), reverse=True)[:40]}, "macro_contract": YOY_CONTRACT,
           "source_generated_at": v.get("generated_at"),
           "indicators": bus,
           "elapsed_s": round(time.time() - t0, 1)}
    S3.put_object(Bucket=BUCKET, Key="data/indicator-bus.json",
                  Body=json.dumps(doc).encode(),
                  ContentType="application/json",
                  CacheControl="max-age=300")
    print("[bus] n=%d origin=%s %.0fs"
          % (len(bus), json.dumps(origin), doc["elapsed_s"]))
    return {"n": len(bus)}
