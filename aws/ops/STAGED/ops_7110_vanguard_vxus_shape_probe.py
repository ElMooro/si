#!/usr/bin/env python3
"""ops 7110 - why Vanguard's holdings service gives the bank only a part of VXUS (READ-ONLY probe, nothing written).

The issuers bank's dry runs read seven of Vanguard's eight largest funds; VXUS comes back as "a part of the fund only".
This op asks the same three addresses the engine asks, for VXUS and for two funds that read whole (VEA, BND), and
prints the SHAPE of each answer: status, size, the names of its fields, where a date stands, how many lines, what the
weights add to. It prints no line of any fund beyond a name, and no identifier.
"""
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-etf-issuers" / "source"))
NAME = "ops_7110_vanguard_vxus_shape_probe"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"), (re.compile(r"\b[A-Z0-9]{9}\b|\b[A-Z]{2}[A-Z0-9]{10}\b"), "[id]")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    from ops_report import report
    import lambda_function as L
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1500])
        r.heading("7110 - the shape of Vanguard's answers for VXUS, VEA and BND (read-only)")
        jar = L.session()
        ref = {"Referer": "https://investor.vanguard.com/"}
        for t in ("VXUS", "VEA", "BND", "VT", "VWO"):
            r.section(t)
            for kind in ("stock", "bond", "short-term-reserve"):
                for start in (1, 501):
                    st, raw = L.http_get(L.VANGUARD % (t, kind, start), opener=jar, headers=ref, timeout=40)
                    try:
                        d = json.loads(L.text_of(raw))
                    except ValueError:
                        say("%-18s start %-4d status %s, %d bytes, not a document: %r" % (kind, start, st, len(raw), L.text_of(raw)[:80]))
                        break
                    fund = d.get("fund") if isinstance(d, dict) else None
                    ents = (fund or {}).get("entity") if isinstance(fund, dict) else None
                    ents = ents if isinstance(ents, list) else []
                    dates = {k: v for k, v in (d.items() if isinstance(d, dict) else []) if "date" in k.lower()}
                    fdates = {k: v for k, v in (fund.items() if isinstance(fund, dict) else []) if "date" in k.lower()}
                    edates = sorted({k for e in ents[:5] if isinstance(e, dict) for k in e if "date" in k.lower()})
                    weights = sum(float(e.get("percentWeight") or 0) for e in ents if isinstance(e, dict) and str(e.get("percentWeight") or "").replace(".", "", 1).replace("-", "", 1).isdigit())
                    say("%-18s start %-4d status %s, %d bytes; fields %s; size %s; dates on the answer %s, on the fund %s, on a line %s; %d lines here, weights here add to %.2f; a line's fields %s" % (
                        kind, start, st, len(raw), sorted(d)[:12] if isinstance(d, dict) else type(d).__name__, d.get("size") if isinstance(d, dict) else None, dates, fdates, edates, len(ents), weights,
                        sorted(k for k in (ents[0] if ents and isinstance(ents[0], dict) else {}) if not re.search(r"cusip|isin|sedol|figi", k, re.I))[:16]))
                    if not ents:
                        break
            try:
                got = {}
                for kind in ("stock", "bond", "short-term-reserve"):
                    st, raw = L.http_get(L.VANGUARD % (t, kind, 1), opener=jar, headers=ref, timeout=40)
                    try:
                        day, part, total = L.E.vanguard_json(L.text_of(raw), kind)
                        got[kind] = (day, len(part), total)
                    except L.E.NotHandled as exc:
                        got[kind] = "not read: %s" % exc
                say("the engine's own reader, first page of each kind (date, lines, total): %s" % got)
            except Exception as exc:                # noqa: BLE001
                say("the engine's reader raised %s" % type(exc).__name__)
        r.kv(read_only=True)


if __name__ == "__main__":
    main()
