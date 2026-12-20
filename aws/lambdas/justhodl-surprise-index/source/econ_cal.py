"""Watchlist economic rows served from the banked FMP economic calendar (v1.1.0 of justhodl-surprise-index).

The surprise bank keeps every release FMP's calendar lists since 2014 (all countries). econ_cal_map.json names the
TradingView ECONOMICS rows whose figures match one country + event series of that bank (ops 10397, reviewed). Each
run writes one file per row, data/warm/free-lanes/econ-calendar/<ID with ":" as "__">.json, holding the release
dates and actual figures (times the row's unit scale), plus the summary data/warm/free-lanes/econ-calendar.json that
justhodl-symdir reads to know which rows it may serve. Pure functions here; the writer takes an S3 client."""
from __future__ import annotations

import json
import os
import re

ROOT = "data/warm/free-lanes/econ-calendar/"
SUMMARY = "data/warm/free-lanes/econ-calendar.json"
SOURCE = "Financial Modeling Prep economic calendar, banked by JustHodl (surprise-bank) since 2014; dates are release dates"
_TAG_END = re.compile(r"\s*\((?:[A-Z][a-z]{2}|Q[1-4]|[A-Z][a-z]{2}/[A-Z][a-z]{2}|\d{4})\)\s*$")
_TAG_MID = re.compile(r"\s*\((?:[A-Z][a-z]{2}|Q[1-4])\)\s*")


def event_key(event):
    """FMP event name without its month / quarter tag ("Retail Sales YoY (Oct)" -> "Retail Sales YoY")."""
    ev = _TAG_END.sub("", str(event or "")).strip()
    return _TAG_MID.sub(" ", ev).strip()


def num(v):
    try:
        return None if v is None or v == "" else float(v)
    except (TypeError, ValueError):
        return None


def load_map(path=None):
    path = path or os.path.join(os.path.dirname(os.path.abspath(__file__)), "econ_cal_map.json")
    with open(path) as f:
        return json.load(f).get("rows") or {}


def series_for(rows, wanted):
    """{(cc, event_key): [(date, actual)...] oldest first} for the wanted pairs only; one figure per release date."""
    want = set(wanted)
    acc = {}
    for x in rows:
        cc = str(x.get("country") or "").upper()
        if not cc:
            continue
        k = (cc, event_key(x.get("event")))
        if k not in want:
            continue
        a = num(x.get("actual"))
        d = str(x.get("date") or "")[:10]
        if a is None or len(d) != 10:
            continue
        acc.setdefault(k, {})[d] = a
    return {k: sorted(v.items()) for k, v in acc.items()}


def build_files(rows, mapping, names=None, as_of=None):
    """[(key, doc)] per mapped row plus the summary doc. Rows with fewer than 4 releases are left out."""
    names = names or {}
    ser = series_for(rows, [(m["cc"].upper(), m["event"]) for m in mapping.values()])
    files, ids = [], {}
    for tv_id, m in sorted(mapping.items()):
        pts = ser.get((m["cc"].upper(), m["event"])) or []
        if len(pts) < 4:
            continue
        sc = float(m.get("scale") or 1)
        obs = [[d, round(v * sc, 6)] for d, v in pts]
        name = m.get("name") or "%s %s" % (names.get(m["cc"].upper(), m["cc"].upper()), m["event"])
        doc = {"id": tv_id, "name": name, "source": SOURCE, "event": "%s: %s" % (m["cc"].upper(), m["event"]),
               "why": m.get("why"), "scale": sc, "obs": obs}
        files.append((ROOT + tv_id.replace(":", "__") + ".json", doc))
        ids[tv_id] = {"name": name, "n": len(obs), "first": obs[0][0], "last": obs[-1][0], "last_value": obs[-1][1]}
    summary = {"as_of": as_of, "source": SOURCE, "ids": ids, "mapped": len(mapping), "written": len(ids)}
    return files, summary


def write(s3, bucket, rows, names=None, as_of=None, log=print):
    mapping = load_map()
    files, summary = build_files(rows, mapping, names=names, as_of=as_of)
    for key, doc in files:
        s3.put_object(Bucket=bucket, Key=key, Body=json.dumps(doc, separators=(",", ":")).encode("utf-8"),
                      ContentType="application/json", CacheControl="public, max-age=3600")
    s3.put_object(Bucket=bucket, Key=SUMMARY, Body=json.dumps(summary, separators=(",", ":")).encode("utf-8"),
                  ContentType="application/json", CacheControl="public, max-age=600")
    log("[econ-cal] wrote %d of %d watchlist rows" % (summary["written"], summary["mapped"]))
    return summary
