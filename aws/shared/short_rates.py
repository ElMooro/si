"""Annual % short rate by month per currency from justhodl-carry-trade's private input cache ("r3:EUR", "rc:EUR", "ecb:dfr" ...).

The 3-month interbank rate, the overnight call rate where a month has no 3-month rate. The euro's OECD series ended in January
2026: Germany's own (the same euro market) fills any month it lacks, before 1999 and after, and the ECB's deposit rate the rest.
Two engines had their own copy that stopped at January, so the euro was scored on an eleven-month-old rate."""
from __future__ import annotations

MAX_AGE = 3          # months a rate may be carried forward; an older one is no reading


def _pts(x):
    for p in x if isinstance(x, list) else []:
        if isinstance(p, (list, tuple)) and len(p) >= 2 and isinstance(p[1], (int, float)) and not isinstance(p[1], bool):
            yield str(p[0])[:7], float(p[1])


def monthly_rates(inputs):
    out = {}
    for prefix in ("rc:", "r3:"):
        for k, pts in (inputs or {}).items():
            if k.startswith(prefix):
                out.setdefault(k[3:], {}).update(_pts(pts))
    out = {k: v for k, v in out.items() if v}
    eur = out.get("EUR", {})
    for m, v in out.get("DEM", {}).items():
        eur.setdefault(m, v)
    if eur:
        by, last = {}, max(eur)
        for m, v in _pts((inputs or {}).get("ecb:dfr")):
            if m > last:
                by.setdefault(m, []).append(v)
        eur.update({m: sum(v) / len(v) for m, v in by.items()})
        out["EUR"] = eur
    return out


def carry_forward(series, months, max_age=MAX_AGE):
    """{month: value} on every month of `months`, each value carried at most max_age months."""
    out, cur, age = {}, None, 0
    for m in months:
        v = series.get(m)
        if isinstance(v, (int, float)) and v == v:
            cur, age = v, 0
        elif cur is not None:
            age += 1
            if age > max_age:
                cur = None
        if cur is not None:
            out[m] = cur
    return out
