"""Korea's monthly trade reading, built from the trade ministry's releases as korea_release read them.

One document: the newest month's exports, imports and balance; semiconductor exports and their share; exports by
major product and by region; the memory contract prices the ministry quotes; and a month-by-month record made of each
month's own release where there is one, and of the year's month-by-month line of a later release where there is not
(those figures are whole numbers of 억 달러, and are marked). No score, no advice: what was published, with its source.
"""
VERSION = "1.0.0"
SCHEMA = "korea-trade.v1"
STALE_MONTHS = 2          # a month's release comes out on the 1st of the next month: one month behind is current
STEADY_PP = 2.0
PUBLISHER = {"name": "Ministry of Trade, Industry and Resources (산업통상부), Republic of Korea",
             "what": "Monthly exports and imports release (수출입 동향), customs-cleared provisional figures",
             "licence": "Korea Open Government License type 1: free use with the source named (공공누리 1유형, 출처표시)",
             "link": "https://www.motir.go.kr/kor/article/ATCL3f49a5a8c"}


def plain(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def months_between(a, b):
    return (int(b[:4]) - int(a[:4])) * 12 + int(b[5:7]) - int(a[5:7])


def month_add(month, n):
    total = int(month[:4]) * 12 + int(month[5:7]) - 1 + n
    return "%04d-%02d" % (total // 12, total % 12 + 1)


def word(now, before):
    if not plain(now) or not plain(before):
        return None
    return "quickening" if now - before > STEADY_PP else "slowing" if before - now > STEADY_PP else "steady"


def before(amount, change):
    """The same month a year earlier, from an amount and its change on the year."""
    return amount / (1 + change / 100.0) if plain(amount) and plain(change) and change > -100 else None


def record(releases):
    """[{m, exports, exports_yoy, imports, balance, chips, chips_yoy, share, exact, from}] oldest first."""
    rows = {}
    for month in sorted(releases):
        rel = releases[month]
        for what in ("exports", "chips"):
            for m, pair in ((rel.get("year_lines") or {}).get(what) or {}).items():
                if m == month or not isinstance(pair, (list, tuple)) or len(pair) != 2:
                    continue
                row = rows.setdefault(m, {"m": m, "exact": False, "from": "the year's line in the release for %s" % month})
                if row.get("exact"):
                    continue
                row.update({what: pair[0], what + "_yoy": pair[1]}, **{"from": "the year's line in the release for %s" % month})
    for month in sorted(releases):
        rel = releases[month]
        chips = rel.get("chips") or {}
        rows[month] = {"m": month, "exports": rel.get("exports_usd_bn"), "exports_yoy": rel.get("exports_yoy_pct"), "imports": rel.get("imports_usd_bn"),
                       "imports_yoy": rel.get("imports_yoy_pct"), "balance": rel.get("balance_usd_bn"), "chips": chips.get("usd_bn"), "chips_yoy": chips.get("yoy_pct"),
                       "exact": not chips.get("rounded"), "from": "its own release"}
    out = []
    for m in sorted(rows):
        row = rows[m]
        if plain(row.get("chips")) and plain(row.get("exports")) and row["exports"] > 0:
            row["share"] = round(100 * row["chips"] / row["exports"], 2)
        out.append(row)
    return out


def headline(doc):
    if not doc.get("ok"):
        return "Korea's trade: %s" % doc.get("why")
    e, c = doc["exports"], doc["chips"]
    return "Korea exported $%.1fbn in %s, %+.1f%% on the year; semiconductors $%.1fbn, %+.1f%%, %.1f%% of the total" % (
        e["usd_bn"], doc["month"], e["yoy_pct"], c["usd_bn"], c["yoy_pct"], c["share_pct"])


def build(releases, today, stamp, problems=None, listing=None):
    """The reading from {month: release}; `today` a date, `stamp` the time it is made, `listing` what the board lists."""
    releases = {m: r for m, r in (releases or {}).items() if isinstance(r, dict) and isinstance(r.get("chips"), dict) and plain(r.get("exports_usd_bn"))}
    doc = {"schema": SCHEMA, "engine": "justhodl-korea-trade", "version": VERSION, "generated_at": stamp, "ok": False, "why": None,
           "publisher": dict(PUBLISHER), "problems": list(problems or []),
           "notes": ["Amounts are billions of US dollars (the release's 억 달러 divided by ten); changes are on the same month a year earlier.",
                     "Figures are the ministry's provisional customs-cleared figures as first released; it revises them until the yearly close.",
                     "A month marked not exact comes from a later release's month-by-month line, which gives whole numbers of 억 달러."]}
    if not releases:
        doc["why"] = "no monthly release has been read"
        doc["headline"] = headline(doc)
        return doc
    month = max(releases)
    rel = releases[month]
    behind = months_between(month, "%04d-%02d" % (today.year, today.month))
    rows = record(releases)
    by = {r["m"]: r for r in rows}
    chips = dict(rel["chips"])
    ago3, ago12 = by.get(month_add(month, -3)) or {}, by.get(month_add(month, -12)) or {}
    chips_before, exports_before = before(chips.get("usd_bn"), chips.get("yoy_pct")), before(rel.get("exports_usd_bn"), rel.get("exports_yoy_pct"))
    chips.update(month=month, yoy_3m_ago_pct=ago3.get("chips_yoy"), trend=word(chips.get("yoy_pct"), ago3.get("chips_yoy")),
                 share_year_ago_pct=round(100 * chips_before / exports_before, 2) if chips_before and exports_before else None,
                 usd_bn_year_ago=round(chips_before, 2) if chips_before else None,
                 less_chips_yoy_pct=(round(100 * ((rel["exports_usd_bn"] - chips["usd_bn"]) / (exports_before - chips_before) - 1), 2)
                                     if chips_before and exports_before and exports_before > chips_before else None))
    doc.update(ok=True, month=month, months_behind=behind, stale=behind > STALE_MONTHS or behind < 0,
               exports={"usd_bn": rel["exports_usd_bn"], "yoy_pct": rel.get("exports_yoy_pct"), "yoy_3m_ago_pct": ago3.get("exports_yoy"),
                        "trend": word(rel.get("exports_yoy_pct"), ago3.get("exports_yoy"))},
               imports={"usd_bn": rel.get("imports_usd_bn"), "yoy_pct": rel.get("imports_yoy_pct")},
               balance={"usd_bn": rel.get("balance_usd_bn")},
               chips=chips, items=rel.get("items") or [], items_listed_only=bool(rel.get("items_listed_only")), regions=rel.get("regions") or [],
               memory=rel.get("memory") or {}, history=rows,
               release={"month": month, "title": rel.get("title"), "article": rel.get("article"), "registered": rel.get("registered"), "read_from": rel.get("read_from"),
                        "link": (PUBLISHER["link"] + "/%s/view" % rel["article"]) if rel.get("article") else PUBLISHER["link"]},
               months_read=sorted(releases), months_listed_not_read=sorted(m for m in (listing or {}) if m not in releases))
    doc["headline"] = headline(doc)
    return doc
