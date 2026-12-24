"""series - every dated reading the market AI may learn from, each stamped with the day it was KNOWN.

A Series is a step function: on any day it holds the last value that had been published by then. Market prices and yields are
known the same evening; weekly Fed figures on their release day; monthly economic figures are taken from the St. Louis Fed's
archive of vintages, so a row for March 2009 holds what had been printed by then, before any revision. Series that are
re-estimated over their whole past each week (Chicago Fed conditions, St. Louis and Kansas City stress indexes) are left out:
their old values carry hindsight."""
from __future__ import annotations

from datetime import date, timedelta
import re

import numpy as np

DAY = re.compile(r"^(19|20)\d\d-\d\d(-\d\d)?$")
EPOCH = date(1970, 1, 1).toordinal()
HINDSIGHT = re.compile(r"(^|[^a-z])(nfci|anfci|stlfsi4?|kcfsi|truth|spx_after|fwd|next|outcome|as_built|frag_pct|yoy_pct_next|sar|smooth)", re.I)


def dn(s):
    """'YYYY-MM-DD' (or 'YYYY-MM' = that month's last day) -> days since 1970."""
    if len(s) == 7:
        y, m = int(s[:4]), int(s[5:7])
        return (date(y + (m == 12), m % 12 + 1, 1) - timedelta(days=1)).toordinal() - EPOCH
    return date(int(s[:4]), int(s[5:7]), int(s[8:10])).toordinal() - EPOCH


def ds(n):
    return date.fromordinal(int(n) + EPOCH).isoformat()


class Series:
    __slots__ = ("id", "group", "name", "source", "kind", "t", "v")

    def __init__(self, sid, group, name, source, pts, lag=0, kind="level"):
        """pts: [(day the value belongs to, value)]; lag: days until it was public; kind level | price | flag."""
        d = {}
        for a, b in pts:
            try:
                x = float(b)
            except (TypeError, ValueError):
                continue
            if np.isfinite(x):
                d[(a if isinstance(a, (int, np.integer)) else dn(str(a)[:10])) + lag] = x
        ks = sorted(d)
        self.id, self.group, self.name, self.source, self.kind = sid, group, name, source, kind
        self.t = np.array(ks, dtype=np.int64)
        self.v = np.array([d[k] for k in ks], dtype=np.float64)

    def at(self, days, stale=None):
        """the value known on each day; nan before the first and once it is older than `stale` days."""
        days = np.asarray(days, dtype=np.int64)
        if not len(self.t):
            return np.full(days.shape, np.nan)
        i = np.searchsorted(self.t, days, side="right") - 1
        out = np.where(i >= 0, self.v[np.maximum(i, 0)], np.nan)
        if stale:
            out = np.where((i >= 0) & (days - self.t[np.maximum(i, 0)] > stale), np.nan, out)
        return out


def vintage_growth(rows, months, log=True):
    """rows: [(observation day, first day valid, last day valid, value)] of every vintage -> [(day known, change over `months`)],
    each worked out inside one vintage (so a change of base year never shows as a jump)."""
    ev = sorted({r[1] for r in rows})
    by = {}
    for o, a, b, v in rows:
        by.setdefault(o, []).append((a, b, v))
    obs = sorted(by)

    def known(o, day):
        for a, b, v in by.get(o, ()):
            if a <= day <= b:
                return v
        return None
    out, last = [], None
    for day in ev:
        cur = None
        for o in reversed(obs):
            if o < day:
                v = known(o, day)
                if v is not None:
                    cur = (o, v)
                    break
        if not cur:
            continue
        y, m = int(cur[0][:4]), int(cur[0][5:7]) - months
        while m < 1:
            y, m = y - 1, m + 12
        p = known("%04d-%02d-01" % (y, m), day)
        if p in (None, 0):
            continue
        g = (cur[1] / p - 1) * 100 if log else cur[1] - p
        if g != last:
            out.append((day, g))
            last = g
    return out


def _num(x):
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def harvest(doc, path=(), depth=0):
    """every dated numeric column inside an engine's history document -> [(path, [(day, value)])]."""
    out = []
    if depth > 6:
        return out
    if isinstance(doc, dict):
        ks = list(doc)
        dated = [k for k in ks if isinstance(k, str) and DAY.match(k)]
        if len(dated) > 60 and len(dated) > 0.8 * len(ks):
            v0 = doc[dated[-1]]
            if _num(v0) or v0 is None:
                return [(path, [(k, doc[k]) for k in dated if _num(doc[k])])]
            if isinstance(v0, dict):
                cols = {c for k in dated[-40:] if isinstance(doc[k], dict) for c, x in doc[k].items() if _num(x)}
                return [(path + (c,), [(k, doc[k][c]) for k in dated if isinstance(doc[k], dict) and _num(doc[k].get(c))]) for c in sorted(cols)]
            return out
        axis = [k for k in ks if isinstance(doc[k], list) and len(doc[k]) > 60 and isinstance(doc[k][0], str) and DAY.match(doc[k][0][:10])]
        if axis:
            days = [str(x)[:10] for x in doc[axis[0]]]

            def walk(x, p, k):
                if isinstance(x, list) and len(x) == len(days):
                    if any(_num(z) for z in x[-300:]) and not any(isinstance(z, (list, dict, str)) for z in x[-20:]):
                        out.append((p, [(d, z) for d, z in zip(days, x) if _num(z)]))
                elif isinstance(x, dict) and k < 5:
                    for c, y in x.items():
                        walk(y, p + (str(c),), k + 1)
                elif isinstance(x, (dict, list)) and k < 5:
                    out.extend(harvest(x, p, depth + k + 1))
            for k in ks:
                if k not in axis:
                    walk(doc[k], path + (k,), 0)
            return out
        for k in ks:
            if isinstance(doc[k], (dict, list)):
                out += harvest(doc[k], path + (str(k),), depth + 1)
        return out
    if isinstance(doc, list) and len(doc) > 60:
        r = doc[-1]
        if isinstance(r, (list, tuple)) and r and isinstance(r[0], str) and DAY.match(r[0][:10]):
            for i in range(1, len(r)):
                if any(isinstance(z, (list, tuple)) and len(z) > i and _num(z[i]) for z in doc[-60:]):
                    out.append((path + (str(i),), [(z[0][:10], z[i]) for z in doc if len(z) > i and _num(z[i])]))
        elif isinstance(r, dict):
            dk = next((k for k in ("date", "d", "week", "day", "month", "ts") if isinstance(r.get(k), str) and DAY.match(r[k][:10])), None)
            if dk:
                for c in r:
                    if c != dk and any(_num(z.get(c)) for z in doc[-60:] if isinstance(z, dict)):
                        out.append((path + (c,), [(z[dk][:10], z[c]) for z in doc if isinstance(z, dict) and z.get(dk) and _num(z.get(c))]))
            elif isinstance(r.get("obs"), list):
                for z in doc:
                    if isinstance(z, dict) and isinstance(z.get("obs"), list):
                        out += harvest(z["obs"], path + (str(z.get("id") or z.get("name")),), depth + 1)
    elif isinstance(doc, list):
        for z in doc:
            if isinstance(z, dict) and isinstance(z.get("obs"), list):
                out += harvest(z["obs"], path + (str(z.get("id") or z.get("name")),), depth + 1)
    return out
