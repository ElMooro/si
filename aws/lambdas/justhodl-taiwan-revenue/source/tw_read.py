"""The reading of the bank's panel that is published: the whole market, each industry, and the hardware chain.

Everything here is arithmetic on revenue as filed: a year-on-year change is a month against the same month a year
before for the companies that filed both; three months are the last three against the same three a year before;
"quickening" is that three-month change less the same measure three months earlier. No score and no advice.
"""
from statistics import median

import tw_chain as C

SERIES_MONTHS = 36
MARKET_MONTHS = 60
HISTORY_GROUPS = (("semiconductors", "半導體業"), ("computers", "電腦及週邊設備業"))   # the two industries the history follows, by the exchanges' own names
MOVER_FLOOR = 1_000_000          # NT$1bn a month now (and a fifth of that a year before), in thousands
MOVERS = 25


def pct(a, b):
    return round(100.0 * (a / b - 1), 2) if a is not None and b is not None and b > 0 else None


def next_month(month):
    y, m = int(month[:4]), int(month[5:7])
    return "%04d-%02d" % ((y + 1, 1) if m == 12 else (y, m + 1))


def which_months(counts, today):
    """(the newest month whose filing window is over, the month still being filed or None). counts: {month: companies filed}."""
    have = sorted(m for m, n in counts.items() if n)
    done = None
    for m in have:
        before = [counts[x] for x in have if x < m][-3:]
        expected = max(before) if before else 0
        if today >= next_month(m) + "-11" or (expected and counts[m] >= 0.97 * expected):
            done = m
    later = [m for m in have if done is None or m > done]
    return done, (later[-1] if later else None)


def _at(row, i):
    return row[i] if row is not None and 0 <= i < len(row) else None


def matched(revenue, codes, i, span=1):
    """Sum over `span` months ending at index i against the same months a year before, for the companies with every figure."""
    now = ago = n = up = 0
    for c in codes:
        row = revenue.get(c)
        a = [_at(row, i - k) for k in range(span)]
        b = [_at(row, i - 12 - k) for k in range(span)]
        if None in a or None in b or sum(b) <= 0:
            continue
        sa, sb = sum(a), sum(b)
        now, ago, n, up = now + sa, ago + sb, n + 1, up + (1 if sa > sb else 0)
    return {"companies": n, "revenue": now if n else None, "yoy": pct(now, ago) if n else None, "growing_pct": round(100.0 * up / n, 1) if n else None}


def group(revenue, codes, i):
    one, three, earlier = matched(revenue, codes, i), matched(revenue, codes, i, 3), matched(revenue, codes, i - 3, 3)
    quick = round(three["yoy"] - earlier["yoy"], 2) if three["yoy"] is not None and earlier["yoy"] is not None else None
    return {"companies": one["companies"], "revenue": one["revenue"], "yoy": one["yoy"], "yoy_3m": three["yoy"], "quickening": quick, "growing_pct": one["growing_pct"]}


def company(code, months, revenue, newest):
    row = revenue.get(code)
    if not row:
        return None
    j = max((k for k, v in enumerate(row) if v is not None), default=None)
    if j is None:
        return None
    held = newest.get(months[j]) or {}
    rev, filed, seen = row[j], (held.get("rows") or {}).get(code), (held.get("seen") or {}).get(code)
    own_year_ago = filed[2] if filed and filed[2] else None
    have = [v for v in row if v is not None]
    three, earlier = matched(revenue, [code], j, 3)["yoy"], matched(revenue, [code], j - 3, 3)["yoy"]
    start = max(0, j - SERIES_MONTHS + 1)
    return {"month": months[j], "revenue": rev, "yoy": pct(rev, own_year_ago if own_year_ago else _at(row, j - 12)), "mom": pct(rev, _at(row, j - 1)), "yoy_3m": three,
            "quickening": round(three - earlier, 2) if three is not None and earlier is not None else None, "record": bool(len(have) >= 24 and rev >= max(have)),
            "first_seen": seen, "seen_on_or_before": bool(seen and seen == held.get("seen_since")), "series_from": months[start], "series": row[start:j + 1]}


def history(revenue, months, i, codes, by_industry, chain_codes):
    """Every month the bank can compare with a year before, up to the newest whole month: for the whole market, the
    semiconductor industry, the computer industry and the hardware chain, the month's revenue of the companies that
    filed it and the same month a year before, its change on the year, and the last three months on the same three a
    year before, and the share of its companies above a year before. The chain is its companies as they are today,
    carried back."""
    first = 12
    if i < first:
        return None
    groups = [("market", codes)] + [(key, by_industry.get(zh) or []) for key, zh in HISTORY_GROUPS] + [("chain", chain_codes)]
    out = {"months": months[first:i + 1], "from": months[first], "groups": {}}
    for key, members in groups:
        one = [matched(revenue, members, k) for k in range(first, i + 1)]
        three = [matched(revenue, members, k, 3)["yoy"] if k >= first + 2 else None for k in range(first, i + 1)]
        out["groups"][key] = {"companies": [r["companies"] for r in one], "revenue": [r["revenue"] for r in one], "yoy": [r["yoy"] for r in one], "yoy_3m": three,
                              "growing_pct": [r["growing_pct"] for r in one]}
    return out


def build(panel, companies, counts, today, newest, stamp, version):
    """The published document. newest: {month: that month's file} for the two newest months (rows, and for a month still
    being filed the day the bank first saw each company: `first_seen`; `seen_on_or_before` when it was already there the
    first time the bank looked)."""
    months, revenue = list(panel.get("months") or []), panel.get("revenue") or {}
    done, filing = which_months(counts, today)
    doc = {"schema": "taiwan-revenue.v1", "engine": "justhodl-taiwan-revenue", "version": version, "generated_at": stamp, "unit": "thousand New Taiwan dollars",
           "source": {"name": "Taiwan Stock Exchange and Taipei Exchange, Market Observation Post System: monthly operating revenue of listed and over-the-counter companies",
                      "licence": "Open Government Data License, version 1.0 (Taiwan)", "note": "revenue as each company filed it; companies file by the 10th of the following month"},
           "month": done, "history_from": months[0] if months else None, "companies_held": len(revenue)}
    if done is None or done not in months:
        doc["ok"] = False
        doc["why"] = "no month is whole yet"
        return doc
    i = months.index(done)
    codes = list(revenue)
    first = max(12, i - MARKET_MONTHS + 1)
    rows = [matched(revenue, codes, k) for k in range(first, i + 1)]
    doc["market"] = {"months": months[first:i + 1], "revenue": [r["revenue"] for r in rows], "yoy": [r["yoy"] for r in rows],
                     "growing_pct": [r["growing_pct"] for r in rows], "companies": [r["companies"] for r in rows], "now": group(revenue, codes, i)}
    by_industry = {}
    for c in codes:
        by_industry.setdefault((companies.get(c) or {}).get("industry") or "?", []).append(c)
    inds = []
    for zh, members in by_industry.items():
        g = group(revenue, members, i)
        if g["companies"]:
            inds.append(dict(g, industry=C.INDUSTRY_EN.get(zh, zh), industry_zh=zh))
    doc["industries"] = sorted(inds, key=lambda g: -(g["revenue"] or 0))
    differs, absent, members, by_role = [], [], [], {}
    for code, zh, en, role in C.CHAIN:
        filed_name = (companies.get(code) or {}).get("name")
        if filed_name is None:
            absent.append(code)
            continue
        if filed_name != zh:
            differs.append({"code": code, "expected": zh, "filed": filed_name})
            continue
        row = company(code, months, revenue, newest)
        if row is None:
            absent.append(code)
            continue
        members.append(dict(row, code=code, name=en, name_zh=zh, role=role, market=(companies.get(code) or {}).get("market"), us_listed=C.LISTED_IN_US.get(code)))
        by_role.setdefault(role, []).append(code)
    chain_codes = [m["code"] for m in members]
    at_done = [(pct(_at(revenue[c], i), _at(revenue[c], i - 12)), pct(_at(revenue[c], i - 3), _at(revenue[c], i - 15))) for c in chain_codes]
    now_y, then_y = [a for a, _ in at_done if a is not None], [b for _, b in at_done if b is not None]
    doc["chain"] = {"roles": [r for r in C.ROLES if r in by_role],
                    "pulse": {"companies": len(now_y), "median_yoy": round(median(now_y), 2) if now_y else None, "median_yoy_3_months_ago": round(median(then_y), 2) if then_y else None,
                              "growing": sum(1 for y in now_y if y > 0), "at_record": sum(1 for m in members if m["record"] and m["month"] >= done)},
                    "all": group(revenue, chain_codes, i),
                    "groups": [dict(group(revenue, by_role[r], i), role=r) for r in C.ROLES if r in by_role],
                    "companies": members}
    if filing and filing in months:
        f = months.index(filing)
        before = [counts[m] for m in sorted(counts) if m < filing and counts[m]][-3:]
        early = [{"code": m["code"], "name": m["name"], "role": m["role"], "revenue": m["revenue"], "yoy": m["yoy"], "first_seen": m["first_seen"], "seen_on_or_before": m["seen_on_or_before"]} for m in members if m["month"] == filing]
        doc["in_progress"] = {"month": filing, "filed": counts.get(filing, 0), "expected": max(before) if before else None,
                              "chain_filed": len(early), "chain": sorted(early, key=lambda r: -(r["revenue"] or 0)), "all_filed_so_far": matched(revenue, codes, f)}
    else:
        doc["in_progress"] = None
    big = []
    for c in codes:
        a, b = _at(revenue[c], i), _at(revenue[c], i - 12)
        y = pct(a, b)
        if y is not None and a >= MOVER_FLOOR and b >= MOVER_FLOOR / 5:           # a year-ago base too small makes the change meaningless
            info = companies.get(c) or {}
            big.append({"code": c, "name_zh": info.get("name"), "industry": C.INDUSTRY_EN.get(info.get("industry"), info.get("industry")), "revenue": a, "yoy": y})
    big.sort(key=lambda r: -r["yoy"])
    doc["movers"] = {"floor": MOVER_FLOOR, "companies": len(big), "up": big[:MOVERS], "down": big[::-1][:MOVERS]}
    doc["history"] = history(revenue, months, i, codes, by_industry, chain_codes)
    doc["checks"] = {"name_differs": differs, "not_in_the_files": absent}
    doc["ok"] = True
    return doc
