#!/usr/bin/env python3
"""CUSIP -> ticker table for the standard-name lookup (aws/lambdas/justhodl-symdir/source/std-ids.json).

Khalid, 2026-12-18: "Use bloomberg and top institutional and hedge fund mapping methods to cover most the data and make
finding it easier."  Funds and banks key securities by CUSIP / ISIN / FIGI; this table lets a pasted CUSIP or US ISIN
(US0378331005, 037833100) open the stock it names.  Source: the 13F engine's own CUSIP map (data/13f-cusip-map.json,
public read, built from SEC filings and OpenFIGI), so nothing new is bought or signed up for.

Run:  python3 scripts/build_std_ids.py [path-to-13f-cusip-map.json]   (no argument: reads it from the public bucket)
"""
import json
import re
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "aws/lambdas/justhodl-symdir/source/std-ids.json"
SRC = "https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com/data/13f-cusip-map.json"
_TICK = re.compile(r"^[A-Z][A-Z0-9.\-]{0,9}$")


def cusip_ok(c):
    """CUSIP check digit (the ninth character)."""
    c = str(c or "").upper()
    if not re.match(r"^[0-9A-Z*@#]{8}[0-9]$", c):
        return False
    tot = 0
    for i, ch in enumerate(c[:8]):
        if ch.isdigit():
            v = int(ch)
        elif ch.isalpha():
            v = ord(ch) - 55
        else:
            v = {"*": 36, "@": 37, "#": 38}[ch]
        if i % 2:
            v *= 2
        tot += v // 10 + v % 10
    return (10 - tot % 10) % 10 == int(c[8])


def main():
    if len(sys.argv) > 1:
        raw = json.load(open(sys.argv[1], encoding="utf-8"))
    else:
        with urllib.request.urlopen(SRC, timeout=60) as r:
            raw = json.load(r)
    out = {}
    for cusip, v in sorted(raw.items()):
        t = str((v or {}).get("ticker") or "").strip().upper().replace("/", ".")
        if not t or not _TICK.match(t) or not cusip_ok(cusip):
            continue
        out[cusip.upper()] = [t, str(v.get("name") or "").strip()[:48]]
    doc = {"version": "std-ids.v1", "source": "data/13f-cusip-map.json (JustHodl 13F engine: SEC filings + OpenFIGI)",
           "n": len(out), "cusip": out}
    OUT.write_text(json.dumps(doc, separators=(",", ":"), sort_keys=True) + "\n", encoding="utf-8")
    print("cusips", len(out), "bytes", OUT.stat().st_size)


if __name__ == "__main__":
    main()
