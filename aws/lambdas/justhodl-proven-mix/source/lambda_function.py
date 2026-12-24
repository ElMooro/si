"""justhodl-proven-mix - what JustHodl's proven tools make held together, against a plain 60/40.

Khalid, 2026-12-23 17:39 UTC: "Get creative and think of features and tools that would enhance my system even further".
Reads only documents the system already publishes (no outside service):
  data/pick-models/record.json   monthly curves of the value + momentum + quality picks and bond momentum since 1996, each with
                                 its whole field beside it (every S&P 500 member, every bond market)
  data/pick-models.json          each model's strict test (its trading cost a year)
  data/quant-tools/history.json  the currency carry basket's monthly returns since 1996
  data/quant-tools/market.json   the Baa credit spread against its own past year, daily since 1996 (the credit guard)
Writes data/proven-mix.json (the mixes, their record before and after 2011, years, curves). Daily, after the picking models.
"""
from __future__ import annotations

from datetime import datetime, timezone
import gzip
import json
import os
import time

import px_build as B
import strict_test as S

ENGINE = "justhodl-proven-mix"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/proven-mix.json"
RECORD, MODELS, QUANT = "data/pick-models/record.json", "data/pick-models.json", "data/quant-tools/history.json"
MARKET = "data/quant-tools/market.json"


def client():
    import boto3
    return boto3.client("s3")


def load(c, key):
    try:
        body = c.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
    except Exception as e:  # noqa: BLE001
        print("not read: %s (%s)" % (key, type(e).__name__))
        return None


def cost_of(models, mid):
    for m in (models or {}).get("models") or []:
        if m.get("id") == mid:
            return (((m.get("record") or {}).get("strict") or {}).get("late") or {}).get("cost_ann") or 0.0
    return 0.0


def lambda_handler(event=None, context=None):
    t0 = time.time()
    c = client()
    rec, models, quant, market = load(c, RECORD), load(c, MODELS), load(c, QUANT), load(c, MARKET)
    curves = (rec or {}).get("curves") or {}
    if not ("vmq" in curves and "bond_mom" in curves and (quant or {}).get("carry_basket")):
        raise RuntimeError("the picking models' curves or the carry basket could not be read; the last mix stays")
    costs = {"picks": cost_of(models, "vmq"), "bondmom": cost_of(models, "bond_mom")}
    s = B.sleeves(curves, quant["carry_basket"], costs)
    months = sorted(set.intersection(*[set(v) for v in s.values()]))
    wide = B.credit_wide((market or {}).get("d") or [], (market or {}).get("spread_vs_1y") or [])
    rows = B.mix_rows(s, months, wide)
    base = rows["index"]
    mixes = []
    for mix in B.MIXES:
        rr = rows[mix["id"]]
        row = {"id": mix["id"], "name": mix["name"], "what": mix["what"], "weights": mix["w"] or (rr[-1][1] if rr else None),
               "periods": B.periods(rr), "years": B.years(rr), "curve": B.curve([x for x in rr if x[0] >= "1997-01"])}
        if mix["id"] != "index" and len(rr) >= 60:
            st = S.strict_record(B.strict_rows([x for x in rr if x[0] >= "1997-01"], base), kind="funds", survivor="partly", set_from="1997-01",
                                 note="%s against the index 60/40, sleeve costs taken off" % mix["name"])
            st["label"] = S.LABEL.get(st["verdict"])
            row["strict"] = st
        mixes.append(row)
    best = max((m for m in mixes if m["id"] != "index" and (m["periods"]["late"] or {}).get("ratio") is not None),
               key=lambda m: m["periods"]["late"]["ratio"], default=None)
    sl = {k: B.periods([(m, None, r) for m, r in sorted(v.items())]) for k, v in s.items()}
    now = datetime.now(timezone.utc)
    doc = {"schema": "proven-mix.v1", "engine": ENGINE, "version": B.VERSION, "generated_at": now.isoformat(timespec="seconds"),
           "as_of": months[-1] if months else None, "credit_wide_now": wide.get(max(wide)) if wide else None, "rule": B.RULE, "mixes": mixes, "best_late": best and best["id"],
           "sleeves": [{"id": k, "name": B.SLEEVES[k], "periods": sl[k], "cost_ann": (costs.get(k) if k in costs else (B.CARRY_COST if k == "carry" else 0.0))}
                       for k in ("picks", "bondmom", "carry", "sp", "bonds")],
           "source": [{"name": "Picking models (justhodl-pick-models): curves and strict tests", "doc": RECORD},
                      {"name": "Quant tools (justhodl-quant-tools): currency carry basket", "doc": QUANT},
                      {"name": "Quant tools (justhodl-quant-tools): Baa credit spread against its past year", "doc": MARKET}],
           "notes": ["Weights were set before the test; nothing was fitted to the record.",
                     "The picks' early years leave out some companies that later disappeared, so 1997-2010 flatters them a little.",
                     "The carry basket has no strict test of its own; %.1f%% a year is taken off for its switching." % (B.CARRY_COST * 100)],
           "seconds": round(time.time() - t0, 1)}
    doc["ok"] = bool(mixes and mixes[0]["periods"]["late"])
    c.put_object(Bucket=BUCKET, Key=DOC, Body=json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(),
                 ContentType="application/json", CacheControl="max-age=600")
    return {"statusCode": 200, "body": json.dumps({"ok": doc["ok"], "months": len(months), "best_late": doc["best_late"], "seconds": doc["seconds"]})}
