"""Ownership feed: stake filings (Schedule 13D / 13G) and insiders' open-market trades (Form 4) as one feed. Pure - no I/O.

A stake filing says who owns how much of a company on a day: a 13D is filed by a holder who may seek to influence it
(an activist, a founder, a parent), a 13G by a passive one. An amendment is held against the same filer's filing before
it on the same company: raised, cut, or below five percent. An insider's Form 4 is a purchase or a sale by an officer,
a director or a ten-percent owner. No filing here carries a CUSIP.
"""
from collections import Counter
from datetime import date, timedelta
import math
import re

SCHEMA = "ownership-feed.v1"
VERSION = "1.0.0"
FEED_DAYS = 45                 # the feed and the per-day counts run this far back
STAKE_DAYS = 200               # stake filings are held against earlier ones this far back
BOARD = 100
MOVE_PT = 0.1                  # a stake that moved less than a tenth of a point is unchanged
CLUSTER = 3                    # insiders buying the same stock within the window that make a cluster
STAKE_COLS = ["filed", "form", "what", "t", "company", "filer", "filer_type", "pct", "pct_prev", "chg_pt", "shares", "chg_shares", "usd", "chg_usd", "event", "amendment", "group", "purpose", "accession", "fund"]
FUND_ISSUER = re.compile(r"\bETFS?\b|\bFUNDS?\b|\bISHARES\b|\bSPDR\b|\bPORTFOLIOS?\b|\bINCOME TRUST\b|\bMUNICIPAL\b|\bBDC\b|CAPITAL CORP(ORATION)?\b.*\b(LENDING|CREDIT)\b|\b(LENDING|CREDIT) (FUND|CORP)", re.I)
INSIDER_COLS = ["filed", "side", "t", "company", "insider", "role", "shares", "price", "usd", "txn_date", "sector", "accession", "filers", "fund"]
FILER_TYPES = {"IN": "individual", "CO": "company", "IA": "investment adviser", "PN": "partnership", "HC": "holding company", "BD": "broker-dealer", "OO": "other", "IV": "investment company",
               "BK": "bank", "IC": "insurer", "EP": "pension plan", "FI": "foreign institution"}


def fnum(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def day(text):
    t = str(text or "")[:10]
    return t if re.match(r"^\d{4}-\d{2}-\d{2}$", t) else None


def days_before(iso, n):
    return (date.fromisoformat(iso) - timedelta(days=n)).isoformat()


def who(row):
    """The key a filer is followed by: its SEC number when it gives one, else its name."""
    cik = str(row.get("filer_cik") or "").strip().lstrip("0")
    return ("c", cik) if cik else ("n", re.sub(r"[^A-Z0-9]+", "", str(row.get("filer") or "").upper()))


def stakes(rows, cik_ticker, meta, since=None):
    """Stake filings, oldest first, each held against the same filer's filing before it on the same company.

    rows: the bank's rows (dicts). cik_ticker: {company's SEC number: ticker}. meta: {ticker: {"name", "price", "sector"}}.
    -> [dict] with what happened: 'new activist stake', 'new passive stake', 'raised', 'cut', 'unchanged', 'below 5%',
    'amended' (an amendment whose filing before it is not on file)."""
    seen, last, out = set(), {}, []
    for r in sorted(rows, key=lambda r: (str(r.get("filed") or ""), str(r.get("accession") or ""))):
        acc, filed = r.get("accession"), day(r.get("filed"))
        if not acc or acc in seen or not filed:
            continue
        seen.add(acc)
        try:
            cik = int(str(r.get("issuer_cik") or "").strip())
        except ValueError:
            continue
        form = str(r.get("form") or "").replace("SCHEDULE ", "")
        pct, shares = fnum(r.get("pct")), fnum(r.get("shares"))
        key = (cik, who(r))
        prev = last.get(key)
        t = cik_ticker.get(cik)
        m = meta.get(t) or {}
        price, cap = m.get("price"), m.get("cap")
        company = m.get("name") or str(r.get("issuer") or "")[:70]
        # what a stake is worth: its share of the company's market value where both are known (a foreign company's
        # ordinary shares are not its US receipts: shares at the receipt's price is five Taiwan Semiconductors), else shares at the price
        worth = (lambda pc, sh: round(pc / 100.0 * cap) if pc is not None and cap else round(sh * price) if sh and price else None)
        chg_pt = round(pct - prev["pct"], 2) if prev and pct is not None and prev["pct"] is not None else None
        chg_sh = (shares - prev["shares"]) if prev and shares is not None and prev["shares"] is not None else None
        amended = form.endswith("/A")
        if r.get("below_5") or (pct is not None and pct < 5 and (amended or prev)):
            what = "below 5%"
        elif not amended:
            what = "new activist stake" if form == "13D" else "new passive stake"
        elif chg_pt is None:
            what = "amended"
        elif chg_pt >= MOVE_PT:
            what = "raised"
        elif chg_pt <= -MOVE_PT:
            what = "cut"
        else:
            what = "unchanged"
        row = {"filed": filed, "form": form, "what": what, "t": t, "company": company, "cik": cik, "filer": str(r.get("filer") or "")[:70],
               "filer_type": FILER_TYPES.get(str(r.get("filer_type") or "").split(",")[0].strip().upper(), str(r.get("filer_type") or "") or None), "pct": pct,
               "pct_prev": prev["pct"] if prev else None, "chg_pt": chg_pt, "shares": round(shares) if shares is not None else None,
               "chg_shares": round(chg_sh) if chg_sh is not None else None, "usd": worth(pct, shares),
               "chg_usd": worth(chg_pt, chg_sh) if (chg_pt or chg_sh) else None, "event": day(r.get("event")), "amendment": r.get("amendment"), "group": bool(r.get("group")),
               "purpose": (str(r.get("purpose"))[:400] if r.get("purpose") else None), "accession": acc, "sector": m.get("sector"), "fk": "%s:%s" % key[1],
               "fund": bool(m.get("fund") or (not t and FUND_ISSUER.search(str(r.get("issuer") or ""))))}
        last[key] = {"pct": pct, "shares": shares}
        if since is None or filed >= since:
            out.append(row)
    return out


def insiders(transactions, meta, since=None):
    """Insiders' open-market buys and sells as the insider engine keeps them, oldest first. A trade reported by several
    related filers (a fund, its general partner, the partner's owner - each files the same shares) is counted once."""
    out, seen = [], {}
    for x in transactions or []:
        filed = day(x.get("filed_at")) or day(x.get("txn_date"))
        t = str(x.get("ticker") or "").strip().upper()
        side, code = str(x.get("side") or "").strip().lower(), str(x.get("code") or "").strip().upper()
        side = "buy" if side.startswith("b") or (not side and code == "P") else "sell" if side.startswith("s") or (not side and code == "S") else None
        shares, price, usd = fnum(x.get("shares")), fnum(x.get("price")), fnum(x.get("value"))
        if not filed or not t or not side or (since and filed < since):
            continue
        if usd is None and shares and price:
            usd = shares * price
        key = (t, side, day(x.get("txn_date")), round(abs(shares), 2) if shares else None, round(price, 4) if price else None)
        name = str(x.get("insider") or "")[:60]
        if key in seen and key[3]:
            row = seen[key]
            if name and name not in row["_names"]:
                row["_names"].append(name)
            continue
        m = meta.get(t) or {}
        row = {"filed": filed, "side": side, "t": t, "company": str(x.get("company") or m.get("name") or "")[:70], "insider": name, "role": str(x.get("role") or "")[:60] or None,
               "shares": round(abs(shares)) if shares else None, "price": round(price, 4) if price else None, "usd": round(abs(usd)) if usd else None, "txn_date": day(x.get("txn_date")),
               "sector": x.get("sector") or m.get("sector"), "accession": x.get("accession"), "_names": [name],
               # a large holder adding to a listed fund (an interval fund, an ETF's seed investor) is a trade in a fund, not a company's insider buying
               "fund": bool(m.get("fund") or FUND_ISSUER.search(str(x.get("company") or m.get("name") or "")))}
        seen[key] = row
        out.append(row)
    for row in out:
        names = row.pop("_names")
        if len(names) > 1:
            row["insider"] = ("%s and %d more" % (names[0], len(names) - 1))[:70]
        row["filers"] = len(names)
    return sorted(out, key=lambda r: (r["filed"], str(r["accession"])))


def per_ticker(stake_rows, insider_rows):
    """{ticker: {"stakes": [...], "insiders": [...], summary figures}} for every ticker in either."""
    out = {}
    for r in stake_rows:
        if r["t"]:
            out.setdefault(r["t"], {"stakes": [], "insiders": []})["stakes"].append(r)
    for r in insider_rows:
        out.setdefault(r["t"], {"stakes": [], "insiders": []})["insiders"].append(r)
    for t, d in out.items():
        buys = [r for r in d["insiders"] if r["side"] == "buy"]
        sells = [r for r in d["insiders"] if r["side"] == "sell"]
        newest = {}
        for r in d["stakes"]:                                             # each filer's newest word
            newest[r["fk"]] = r
        holders = sorted((r for r in newest.values() if r["what"] != "below 5%" and r["pct"] is not None), key=lambda r: -r["pct"])
        d["summary"] = {"t": t, "company": (d["stakes"] or d["insiders"])[-1]["company"], "sector": next((r.get("sector") for r in d["stakes"] + d["insiders"] if r.get("sector")), None),
                        "stake_filings": len(d["stakes"]), "activist": sum(1 for r in d["stakes"] if r["form"].startswith("13D")),
                        "new_stakes": sum(1 for r in d["stakes"] if r["what"].startswith("new")), "raised": sum(1 for r in d["stakes"] if r["what"] == "raised"),
                        "cut": sum(1 for r in d["stakes"] if r["what"] in ("cut", "below 5%")), "holders": len(holders), "held_pct": round(sum(r["pct"] for r in holders), 2) if holders else None,
                        "buyers": len({r["insider"] for r in buys}), "sellers": len({r["insider"] for r in sells}), "bought": sum(r["usd"] or 0 for r in buys), "sold": sum(r["usd"] or 0 for r in sells),
                        "net": sum(r["usd"] or 0 for r in buys) - sum(r["usd"] or 0 for r in sells),
                        "newest": max([r["filed"] for r in d["stakes"]] + [r["filed"] for r in d["insiders"]])}
        d["holders"] = holders
    return out


def by_day(stake_rows, insider_rows, since):
    """[{day, d13 (new 13D), d13a, g13, g13a, buys, sells, bought, sold}] for each day with a filing since `since`."""
    days = {}

    def slot(d):
        return days.setdefault(d, {"day": d, "d13": 0, "d13a": 0, "g13": 0, "g13a": 0, "buys": 0, "sells": 0, "bought": 0, "sold": 0})
    for r in stake_rows:
        if r["filed"] >= since:
            slot(r["filed"])[{"13D": "d13", "13D/A": "d13a", "13G": "g13", "13G/A": "g13a"}.get(r["form"], "g13a")] += 1
    for r in insider_rows:
        if r["filed"] >= since:
            s = slot(r["filed"])
            if r["side"] == "buy":
                s["buys"] += 1
                s["bought"] += r["usd"] or 0
            else:
                s["sells"] += 1
                s["sold"] += r["usd"] or 0
    return [days[d] for d in sorted(days)]


def top(rows, key, n=BOARD, reverse=True, keep=None):
    pool = [r for r in rows if r.get(key) is not None and (keep is None or keep(r))]
    return sorted(pool, key=lambda r: r[key], reverse=reverse)[:n]


def boards(stake_rows, insider_rows, tickers, since):
    """The lists a page opens: stake filings by what happened, insiders' largest trades, clusters, both together."""
    recent = [r for r in stake_rows if r["filed"] >= since and not r["fund"]]       # a stake in a fund (a manager's own funds of funds) is in the feed, not on the boards
    newest_first = lambda rows: sorted(rows, key=lambda r: (r["filed"], r["accession"]), reverse=True)[:BOARD]      # noqa: E731
    ins = [r for r in insider_rows if r["filed"] >= since and not r.get("fund")]
    funds = {r["t"] for r in insider_rows if r.get("fund")} | {r["t"] for r in stake_rows if r["fund"] and r["t"]}
    companies = [d["summary"] for t, d in tickers.items() if t not in funds]
    clusters = sorted((s for s in companies if s["buyers"] >= CLUSTER), key=lambda s: (-s["buyers"], -s["bought"]))[:BOARD]
    both = sorted((s for s in companies if s["buyers"] >= 1 and (s["new_stakes"] or s["raised"])), key=lambda s: -s["bought"])[:BOARD]
    sectors = {}
    for r in ins:
        s = sectors.setdefault(r["sector"] or "Not stated", {"name": r["sector"] or "Not stated", "bought": 0, "sold": 0, "buys": 0, "sells": 0})
        s["bought" if r["side"] == "buy" else "sold"] += r["usd"] or 0
        s["buys" if r["side"] == "buy" else "sells"] += 1
    for s in sectors.values():
        s["net"] = s["bought"] - s["sold"]
    return {"new_activist": newest_first([r for r in recent if r["what"] == "new activist stake"]),
            "new_passive": top([r for r in recent if r["what"] == "new passive stake"], "usd"),
            "raised": top([r for r in recent if r["what"] == "raised"], "chg_pt"), "cut": top([r for r in recent if r["what"] == "cut"], "chg_pt", reverse=False),
            "below_5": newest_first([r for r in recent if r["what"] == "below 5%"]),
            "largest_stakes": top([r for r in recent if r["what"].startswith("new")], "usd"),
            "insider_buys": top([r for r in ins if r["side"] == "buy"], "usd"), "insider_sells": top([r for r in ins if r["side"] == "sell"], "usd"),
            "clusters": clusters, "both": both, "sectors": sorted(sectors.values(), key=lambda s: -s["net"])}


def counts(stake_rows, insider_rows, since):
    recent = [r for r in stake_rows if r["filed"] >= since]
    ins = [r for r in insider_rows if r["filed"] >= since]
    what = Counter(r["what"] for r in recent)
    return {"stake_filings": len(recent), "by_form": dict(Counter(r["form"] for r in recent)), "by_what": dict(what), "named": sum(1 for r in recent if r["t"]),
            "on_funds": sum(1 for r in recent if r["fund"]), "by_what_companies": dict(Counter(r["what"] for r in recent if not r["fund"])),
            "insider_buys": sum(1 for r in ins if r["side"] == "buy"), "insider_sells": sum(1 for r in ins if r["side"] == "sell"),
            "insider_on_funds": sum(1 for r in ins if r.get("fund")),            # trades in listed funds: in the feed, off the boards
            "insider_bought": sum(r["usd"] or 0 for r in ins if r["side"] == "buy"), "insider_sold": sum(r["usd"] or 0 for r in ins if r["side"] == "sell")}
