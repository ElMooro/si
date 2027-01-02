"""sf_build - pure arithmetic of the Share Flows desk. No clock, no network, no storage.

Share Flows answers two questions about a company: is the share count shrinking or growing, and where does the cash
go - buying stock back, selling new stock, paying people in stock, paying dividends. The desk Khalid had read FMP's
statements; this one reads the company's own filings as the SEC publishes them (company facts, free), which the
warehouse already keeps.

What is measured, and from what:

  share count   the weighted average shares outstanding (basic) of the newest period against the same period a year
                before, BOTH taken from ONE filing. A filing restates its comparative periods for every split, so the
                two numbers stand on the same share basis by construction (measured on 400 filers, ops 7230: where a
                company reports the count at all, the newest filing always carries its own year-ago figure). The
                diluted count is given beside it: it also moves when a company swings between profit and loss
                (potential shares count only in a profit), which the first dry run showed as false swings (ops 7231).
  three years   the chain of three yearly changes, each from a filing that carries both of its years.
  cash          the last twelve months of each cash-flow line: the newest full year, plus the year so far, less the same
                stretch a year before (the SEC ratios bank's arithmetic, laid beside FMP's on ops 7164-7168).
  against size  each cash figure as a share of the market value: the newest close times shares outstanding (the
                reference shelf's count, else the count on the cover of the newest filing).

Nothing is imputed: a line the company does not report is "not reported", never zero. A line whose filed figures contradict
each other (stock sold filed with a minus sign, or a year smaller than its own nine months) gives no figure either: it is named under "suspect", and no yield is worked from it.
"""
from datetime import date

VERSION = "1.0.1"
DOMESTIC = ("10-K", "10-Q", "10-K/A", "10-Q/A", "10-KT", "10-QT")     # a foreign filer's 20-F is in another money or period
LOOK_BACK = 800                 # days: a cash-flow period that ended longer before the newest one is not read
OLD_AFTER = 200                 # days since the twelve months ended: the row is marked old and kept off the boards
MAX_AGE = 460                   # ... and after this many days there is no row
STALE_LINE = 460                # a cash-flow line whose own twelve months ended this long before the company's: not reported
SLACK = 0.9                     # a year may be up to a tenth smaller than the stretch another report gives inside it (small reclassifications)
BOARD = 60
MIN_CAP = 250e6                 # the boards of yields list companies of at least this market value ...
MIN_CASH = 10e6                 # ... and a buyback of at least this many dollars
ANCHOR = ("NetCashProvidedByUsedInOperatingActivities", "NetCashProvidedByUsedInOperatingActivitiesContinuingOperations", "NetIncomeLoss", "ProfitLoss")
BUYBACKS = ("PaymentsForRepurchaseOfCommonStock", "PaymentsForRepurchaseOfEquity")
ISSUANCE_PARTS = ("ProceedsFromIssuanceOfCommonStock", "ProceedsFromStockOptionsExercised", "ProceedsFromStockPlans",
                  "ProceedsFromIssuanceOfSharesUnderIncentiveAndShareBasedCompensationPlansIncludingStockOptions",
                  "ProceedsFromIssuanceInitialPublicOffering", "ProceedsFromIssuanceOfPrivatePlacement", "ProceedsFromSaleOfTreasuryStock")
ISSUANCE_TOTAL = ("ProceedsFromIssuanceOrSaleOfEquity",)             # a total of the parts: used only where no part is reported
STOCK_COMP = ("ShareBasedCompensation", "AllocatedShareBasedCompensationExpense")
TAX_WITHHELD = ("PaymentsRelatedToTaxWithholdingForShareBasedCompensation",)
DIVIDENDS = ("PaymentsOfDividendsCommonStock", "PaymentsOfDividends")
PAYMENTS = BUYBACKS + TAX_WITHHELD + DIVIDENDS     # lines that are payments by name: some filers write them with a minus sign in one report and without in the next
SHARE_TAGS = (("basic", "WeightedAverageNumberOfSharesOutstandingBasic"), ("diluted", "WeightedAverageNumberOfDilutedSharesOutstanding"))
OPERATING = ANCHOR[:2]
COMMON = ("CS", "OS", "ADRC")   # listing types that are a company's own shares; a fund, a note, a preferred, a warrant or a unit is not a row
MANY_TICKERS = 4                # a filer with more tickers than this that are not on the list is a fund trust

# the read of a company: its share count against a year before, in per cent
EXTREME = 80.0
HEAVY = 10.0
DILUTING = 2.0
SHRINKING = -1.0
BUYBACK_HEAVY = -3.0
READS = ("BUYBACK_HEAVY", "SHRINKING", "NEUTRAL", "DILUTING", "HEAVY_DILUTION", "EXTREME_DILUTION")
# flags
WASH_BUYBACK_YIELD = 1.0        # SBC_WASH: a buyback of at least 1% of the market value ...
WASH_SHARE = 0.6                # ... of which stock pay and stock sold for cash make up at least 60% ...
WASH_FLAT = -0.5                # ... while the share count is not falling (down less than half a per cent)
BLUFF_RISE = 1.0                # BUYBACK_BLUFF: that buyback while the share count ROSE at least 1% ...
                                # ... and, for both, less than HEAVY: a count up 10% or more is a merger paid in stock or an
                                # offering, not stock pay outrunning a buyback (ops 7231: OMC +41%, DVN +82% after their mergers)
SELLING_BUYBACK_YIELD = 1.5     # MGMT_SELLING_INTO_BUYBACK: a buyback of at least 1.5% of the market value ...
SELLING_NET_USD = 2e6           # ... while insiders sold, net of their buys, at least $2M on the open market ...
SELLING_NET_SHARE = 0.0002      # ... and at least 0.02% of the market value (ops 7231: $52.7M of planned sales flagged Apple)
CONVICTION_USD = 1e5            # INSIDER_CONVICTION: a shrinking count and open-market insider buys of $100K, or two buyers
SPIRAL_ISSUED = 20.0            # DEATH_SPIRAL: extreme dilution, stock sold for cash of at least 20% of the market value,
                                # cash from operations negative, and three years of filings behind it: printing shares to
                                # cover the burn (a listing, a merger or a company formed this year is not this)
QOQ_BAND = 40.0                 # a quarter-on-quarter change beyond this is two filings on two share bases: not given


def number(v):
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return None
    f = float(v)
    return f if f == f and f not in (float("inf"), float("-inf")) else None


def days(a, b):
    return (date.fromisoformat(b) - date.fromisoformat(a)).days


def observations(facts, tag, unit="USD", family="us-gaap"):
    """Every figure a filer reported under one tag in a 10-K or 10-Q: [{start, end, val, filed, accn, form}]."""
    node = (((facts or {}).get("facts") or {}).get(family) or {}).get(tag) or {}
    rows = (node.get("units") or {}).get(unit)
    out = []
    for o in rows if isinstance(rows, list) else ():
        if not isinstance(o, dict) or o.get("form") not in DOMESTIC:
            continue
        v, e = number(o.get("val")), o.get("end")
        if v is None or not isinstance(e, str) or len(e) != 10:
            continue
        s = o.get("start") if isinstance(o.get("start"), str) and len(o.get("start")) == 10 else None
        out.append({"start": s, "end": e, "val": v, "filed": str(o.get("filed") or ""), "accn": str(o.get("accn") or ""), "form": str(o.get("form"))})
    return out


def by_period(obs):
    """{(start, end): (value, filed, form)} - a period two filings give keeps the later filing's word."""
    got = {}
    for o in obs:
        if not o["start"]:
            continue
        k = (o["start"], o["end"])
        if k not in got or o["filed"] > got[k][1]:
            got[k] = (o["val"], o["filed"], o["form"])
    if got:
        floor = date.fromisoformat(max(e for _, e in got)).toordinal() - LOOK_BACK
        got = {k: v for k, v in got.items() if date.fromisoformat(k[1]).toordinal() >= floor}
    return got


def ttm(per):
    """The last twelve months of a figure reported by period: (value, the day they end, the newest filing used) or
    (None, None, None). The newest full year, plus the year so far, less the same stretch a year before - or, where a
    company reports only single quarters, the newest full year plus each later quarter less the same quarter a year
    before; a missing quarter makes no figure. (justhodl-sec-ratios' own arithmetic.)"""
    return twelve_months(per)[:3]


def twelve_months(per):
    """ttm() and whether the filed figures behind it can be believed. Stock sold or paid out cannot be negative, and a year cannot be smaller than a stretch inside it (more than SLACK): either way a report has the wrong sign or scale."""
    def told(year, now, before, end, filed):
        clash = min([year] + now + before) < 0 or sum(before) * SLACK > year
        return year + sum(now) - sum(before), end, filed, clash
    years = [k for k in per if 350 <= days(*k) <= 380]
    if not years:
        return None, None, None, False
    fy = max(years, key=lambda k: k[1])
    later = [k for k in per if k[1] > fy[1] and abs(days(fy[1], k[0]) - 1) <= 7 and days(*k) <= 290]
    if not later:
        return told(per[fy][0], [], [], fy[1], per[fy][1])
    cur = max(later, key=lambda k: (k[1], days(*k)))
    same = [k for k in per if abs(days(k[0], cur[0]) - 365) <= 10 and abs(days(k[1], cur[1]) - 365) <= 10]
    if same:
        return told(per[fy][0], [per[cur][0]], [per[same[0]][0]], cur[1], max(per[cur][1], per[fy][1]))
    now, then, last, filed = [], [], None, per[fy][1]
    for q in sorted((k for k in per if 80 <= days(*k) <= 100 and k[1] > fy[1]), key=lambda k: k[1]):
        before = [k for k in per if 80 <= days(*k) <= 100 and abs(days(k[1], q[1]) - 365) <= 10]
        if not before or abs(days(last or fy[1], q[0]) - 1) > 7:
            return None, None, None, False
        now, then, last, filed = now + [per[q][0]], then + [per[before[0]][0]], q[1], max(filed, per[q][1])
    return told(per[fy][0], now, then, last, filed) if last else (None, None, None, False)


def line(facts, tags):
    """The last twelve months of a cash-flow line the company may report under one of several tags: the tag whose
    twelve months end latest. -> (value, end, filed, tag) or (None, None, None, None)."""
    return told_line(facts, tags)[:4]


def told_line(facts, tags):
    """line() and whether the figures behind it contradict each other. A tag that holds together is taken before one
    that does not and ends within ten days of it."""
    best = (None, None, None, None, False)
    for tag in tags:
        per = by_period(observations(facts, tag))
        if tag in PAYMENTS:                                                      # money paid out is money paid out, whichever sign a report writes it with
            per = {k: (abs(x[0]),) + tuple(x[1:]) for k, x in per.items()}
        v, e, f, clash = twelve_months(per)
        if v is None:
            continue
        near = best[1] is not None and abs(days(best[1], e)) <= 10
        if best[1] is None or (best[4] and not clash and near) or (e > best[1] and not (clash and not best[4] and near)):
            best = (v, e, f, tag, clash)
    return best


def issuance(facts):
    """Stock sold for cash over the last twelve months: the sum of the separate lines a company reports (common stock
    issued, options exercised, purchase plans, an offering, a private placement, treasury stock sold) that end on the
    newest day any of them ends; where it reports none of those, the one total line.
    -> (value, end, filed, n lines, whether any of them contradicts itself)."""
    parts = [told_line(facts, (t,)) for t in ISSUANCE_PARTS]
    parts = [p for p in parts if p[0] is not None]
    if not parts:
        v, e, f, _, clash = told_line(facts, ISSUANCE_TOTAL)
        return (v, e, f, 1 if v is not None else 0, clash)
    end = max(p[1] for p in parts)
    now = [p for p in parts if abs(days(p[1], end)) <= 10]
    return sum(p[0] for p in now), end, max(p[2] for p in now), len(now), any(p[4] for p in now)


def share_change(facts):
    """The share count against a year before, from ONE filing: the basic count, with the diluted one beside it.
    -> None, or {"basis", "end", "span_days", "shares", "yoy_pct", "one_filing", "qoq_pct", "cagr3_pct", "diluted_yoy_pct"}."""
    got = {}
    for basis, tag in SHARE_TAGS:
        one = _change([o for o in observations(facts, tag, "shares") if o["start"] and o["val"] > 0])
        if one:
            got[basis] = one
    if not got:
        return None
    basis = "basic" if "basic" in got else "diluted"
    out = dict(got[basis], basis=basis, diluted_yoy_pct=None)
    if basis == "basic" and "diluted" in got and got["diluted"]["end"] == out["end"] and got["diluted"]["one_filing"]:
        out["diluted_yoy_pct"] = got["diluted"]["yoy_pct"]
    return out


def _change(obs):
    if not obs:
        return None
    end = max(o["end"] for o in obs)
    at_end = [o for o in obs if o["end"] == end]
    span = min(days(o["start"], o["end"]) for o in at_end)                       # the quarter where one is given, else the year
    cur = max((o for o in at_end if days(o["start"], o["end"]) - span <= 3), key=lambda o: (o["filed"], o["accn"]))
    prior = [o for o in obs if abs(days(o["end"], end) - 365) <= 10 and abs(days(o["start"], o["end"]) - span) <= 10]
    if not prior:
        return None
    same = [o for o in prior if o["accn"] and o["accn"] == cur["accn"]]
    before = max(same or prior, key=lambda o: o["filed"])
    out = {"end": end, "span_days": span, "shares": cur["val"], "yoy_pct": round(100.0 * (cur["val"] / before["val"] - 1), 3),
           "one_filing": bool(same), "qoq_pct": None, "cagr3_pct": None}
    if 80 <= span <= 100:                                                        # the quarter before: another filing, so only a small change is believed
        prev = [o for o in obs if 80 <= days(o["start"], o["end"]) <= 100 and 80 <= days(o["end"], end) <= 100]
        if prev:
            q = 100.0 * (cur["val"] / max(prev, key=lambda o: o["filed"])["val"] - 1)
            out["qoq_pct"] = round(q, 3) if abs(q) <= QOQ_BAND else None
    out["cagr3_pct"] = cagr3(obs)
    return out


def cagr3(obs):
    """Three yearly changes chained, each from the newest filing that carries both of its years. None when a link is missing."""
    years = [o for o in obs if 350 <= days(o["start"], o["end"]) <= 380 and o["accn"]]
    if not years:
        return None
    ends = sorted({o["end"] for o in years}, reverse=True)
    chain = [ends[0]]
    for _ in range(3):
        nxt = [e for e in ends if abs(days(e, chain[-1]) - 365) <= 10]
        if not nxt:
            return None
        chain.append(nxt[0])
    growth = 1.0
    for newer, older in zip(chain, chain[1:]):
        filings = {}
        for o in years:
            if o["end"] in (newer, older):
                filings.setdefault(o["accn"], {"filed": o["filed"]})[o["end"]] = o["val"]
        both = [f for f in filings.values() if newer in f and older in f and f[older] > 0]
        if not both:
            return None
        f = max(both, key=lambda f: f["filed"])
        growth *= f[newer] / f[older]
    return round(100.0 * (growth ** (1.0 / 3) - 1), 3)


def company(facts):
    """One filer's worked figures, or None when it reports no twelve months of cash flow in US dollars.

    {"name", "through", "filed", "operating_cash_flow", "buybacks", "issuance", "issuance_lines", "stock_comp",
     "tax_withheld", "dividends", "late": [lines whose own twelve months end earlier than the company's],
     "suspect": [lines whose filed figures contradict each other: no figure is given],
     "shares": share_change() or None}"""
    anchor = line(facts, ANCHOR)
    if anchor[0] is None:
        return None
    through, filed = anchor[1], anchor[2]
    out = {"name": str((facts or {}).get("entityName") or "")[:80], "through": through, "late": [], "suspect": [],
           "operating_cash_flow": anchor[0] if anchor[3] in OPERATING else None}
    for name, got in (("buybacks", told_line(facts, BUYBACKS)), ("issuance", issuance(facts)), ("stock_comp", told_line(facts, STOCK_COMP)),
                      ("tax_withheld", told_line(facts, TAX_WITHHELD)), ("dividends", told_line(facts, DIVIDENDS))):
        v, e, f = got[0], got[1], got[2]
        if v is None or days(e, through) > STALE_LINE:
            out[name] = None                                                     # not reported: never a zero
            continue
        if got[4]:
            out[name] = None                                                     # the filings contradict each other: no figure, and it says so
            out["suspect"].append(name)
            continue
        out[name] = v
        if abs(days(e, through)) > 10:
            out["late"].append(name)
        elif f and f > filed:
            filed = f
        if name == "issuance":
            out["issuance_lines"] = got[3]
    out["filed"] = filed
    out["shares"] = share_change(facts)
    cover = [o for o in observations(facts, "EntityCommonStockSharesOutstanding", "shares", "dei") if not o["start"] and o["val"] > 0]
    newest = max(cover, key=lambda o: (o["end"], o["filed"])) if cover else None
    out["cover_shares"] = newest["val"] if newest and days(newest["end"], through) <= STALE_LINE else None        # the count on the newest filing's cover
    return out


def read_of(yoy):
    if yoy is None:
        return None
    return ("EXTREME_DILUTION" if yoy >= EXTREME else "HEAVY_DILUTION" if yoy >= HEAVY else "DILUTING" if yoy >= DILUTING else
            "BUYBACK_HEAVY" if yoy <= BUYBACK_HEAVY else "SHRINKING" if yoy <= SHRINKING else "NEUTRAL")


def pct(part, whole):
    return None if part is None or not whole or whole <= 0 else round(100.0 * part / whole, 3)


def row(ticker, c, today, price=None, shares_out=None, insider=None):
    """One ticker's row of the table from its filer's figures, or None when the figures are older than MAX_AGE.
    The market value is the close times shares outstanding: the shelf's count, else the cover of the newest filing."""
    age = days(c["through"], today)
    if age > MAX_AGE:
        return None
    sh = c.get("shares") or {}
    yoy = sh.get("yoy_pct")
    shares_out = shares_out if shares_out and shares_out > 0 else c.get("cover_shares")
    market_cap = price * shares_out if price and shares_out else None
    cap = market_cap if market_cap and market_cap >= 1e6 else None
    bb, iss, sbc, div = c.get("buybacks"), c.get("issuance"), c.get("stock_comp"), c.get("dividends")
    doubt = c.get("suspect") or []
    net = None if (bb is None and iss is None) or "buybacks" in doubt or "issuance" in doubt else (bb or 0.0) - (iss or 0.0)
    total = None if (net is None and div is None) or {"buybacks", "issuance", "dividends"} & set(doubt) else (net or 0.0) + (div or 0.0)
    ins = insider or {}
    bought, sold = number(ins.get("bought")), number(ins.get("sold"))
    out = {"ticker": ticker, "name": c.get("name") or "", "read": read_of(yoy), "flags": [],
           "sh_yoy_pct": yoy, "sh_qoq_pct": sh.get("qoq_pct"), "sh_3y_cagr_pct": sh.get("cagr3_pct"), "sh_dil_yoy_pct": sh.get("diluted_yoy_pct"),
           "sh_basis": sh.get("basis"), "sh_end": sh.get("end"), "ocf_ttm_usd": c.get("operating_cash_flow"),
           "shares_weighted": None if sh.get("shares") is None else int(sh["shares"]),
           "buyback_ttm_usd": bb, "issuance_ttm_usd": iss, "sbc_ttm_usd": sbc, "tax_withheld_ttm_usd": c.get("tax_withheld"), "div_ttm_usd": div,
           "buyback_yield_pct": pct(bb, cap), "issuance_pct_mcap": pct(iss, cap), "buyback_net_yield_pct": pct(net, cap), "sbc_pct_mcap": pct(sbc, cap),
           "div_yield_pct": pct(div, cap), "total_shareholder_yield_pct": pct(total, cap),
           "price": price, "market_cap": None if cap is None else round(cap, 2), "shares_outstanding": None if not shares_out else int(shares_out),
           "insider_buy_usd": bought or None, "insider_n_buyers": ins.get("buyers") or None, "insider_sell_usd": sold or None, "insider_n_sellers": ins.get("sellers") or None,
           "through": c["through"], "filed": c.get("filed"), "late": c.get("late") or [],
           "extreme": bool(yoy is not None and yoy >= EXTREME), "data_suspect": bool(sh and not sh.get("one_filing")), "old": age > OLD_AFTER, "cash_suspect": doubt}
    out["flags"] = flags_of(out)
    return out


def flags_of(r):
    out, yoy, by = [], r.get("sh_yoy_pct"), r.get("buyback_yield_pct")
    meaningful = by is not None and by >= WASH_BUYBACK_YIELD
    if meaningful and yoy is not None and BLUFF_RISE <= yoy < HEAVY:
        out.append("BUYBACK_BLUFF")
    if meaningful and yoy is not None and WASH_FLAT <= yoy < HEAVY and (r.get("issuance_ttm_usd") or 0.0) + (r.get("sbc_ttm_usd") or 0.0) >= WASH_SHARE * r["buyback_ttm_usd"]:
        out.append("SBC_WASH")
    net_sold = (r.get("insider_sell_usd") or 0.0) - (r.get("insider_buy_usd") or 0.0)
    if by is not None and by >= SELLING_BUYBACK_YIELD and net_sold >= max(SELLING_NET_USD, SELLING_NET_SHARE * (r.get("market_cap") or 0.0)):
        out.append("MGMT_SELLING_INTO_BUYBACK")
    if r.get("read") in ("BUYBACK_HEAVY", "SHRINKING") and ((r.get("insider_buy_usd") or 0.0) >= CONVICTION_USD or (r.get("insider_n_buyers") or 0) >= 2):
        out.append("INSIDER_CONVICTION")
    if r.get("extreme") and (r.get("issuance_pct_mcap") or 0.0) >= SPIRAL_ISSUED and (r.get("ocf_ttm_usd") or 0.0) < 0 and r.get("sh_3y_cagr_pct") is not None:
        out.append("DEATH_SPIRAL")
    return out


def boards(rows):
    """The desk's lists, each sorted, each at most BOARD rows; the whole table is published beside them."""
    fresh = [r for r in rows if not r["old"]]
    sized = [r for r in fresh if (r["market_cap"] or 0) >= MIN_CAP]

    def top(items, key):
        return sorted(items, key=key)[:BOARD]
    return {
        "top_buybacks": top([r for r in sized if r["buyback_yield_pct"] is not None and (r["buyback_ttm_usd"] or 0) >= MIN_CASH], lambda r: (-r["buyback_yield_pct"], r["ticker"])),
        "largest_buybacks_usd": top([r for r in fresh if (r["buyback_ttm_usd"] or 0) > 0], lambda r: (-r["buyback_ttm_usd"], r["ticker"])),
        "shrinking_fastest": top([r for r in sized if r["sh_yoy_pct"] is not None and r["sh_yoy_pct"] <= SHRINKING and not r["data_suspect"]], lambda r: (r["sh_yoy_pct"], r["ticker"])),
        "insider_conviction": top([r for r in fresh if "INSIDER_CONVICTION" in r["flags"]], lambda r: (-(r["insider_buy_usd"] or 0), r["ticker"])),
        "mgmt_selling_into_buyback": top([r for r in fresh if "MGMT_SELLING_INTO_BUYBACK" in r["flags"]], lambda r: (-((r["insider_sell_usd"] or 0) - (r["insider_buy_usd"] or 0)), r["ticker"])),
        "sbc_washers": top([r for r in sized if "SBC_WASH" in r["flags"]], lambda r: (-(r["buyback_ttm_usd"] or 0), r["ticker"])),
        "top_diluters": top([r for r in sized if r["sh_yoy_pct"] is not None and DILUTING <= r["sh_yoy_pct"] < EXTREME and not r["data_suspect"]], lambda r: (-r["sh_yoy_pct"], r["ticker"])),
        "extreme_diluters": top([r for r in fresh if r["extreme"]], lambda r: (-(r["market_cap"] or 0), -r["sh_yoy_pct"], r["ticker"])),      # the largest first: the multiples run to millions
    }


def headline(rows):
    fresh = [r for r in rows if not r["old"]]
    reads = {k: sum(1 for r in fresh if r["read"] == k) for k in READS}
    counted = sorted(r["sh_yoy_pct"] for r in fresh if r["sh_yoy_pct"] is not None)

    def total(k):
        return round(sum(r[k] for r in fresh if r[k] is not None and r["first_of_filer"]), 2)
    return {"companies": len(fresh), "old": len(rows) - len(fresh), "with_share_count": len(counted), "reads": reads,
            "median_sh_yoy_pct": counted[len(counted) // 2] if counted else None,
            "buybacks_ttm_usd": total("buyback_ttm_usd"), "issuance_ttm_usd": total("issuance_ttm_usd"), "sbc_ttm_usd": total("sbc_ttm_usd"), "div_ttm_usd": total("div_ttm_usd"),
            "flags": {f: sum(1 for r in fresh if f in r["flags"]) for f in ("SBC_WASH", "BUYBACK_BLUFF", "MGMT_SELLING_INTO_BUYBACK", "INSIDER_CONVICTION", "DEATH_SPIRAL")},
            "with_market_value": sum(1 for r in fresh if r["market_cap"]), "with_insider_trades": sum(1 for r in fresh if r["insider_buy_usd"] or r["insider_sell_usd"])}


COLS = ("ticker", "name", "read", "flags", "sh_yoy_pct", "sh_qoq_pct", "sh_3y_cagr_pct", "sh_dil_yoy_pct", "sh_basis", "shares_weighted",
        "buyback_ttm_usd", "issuance_ttm_usd", "sbc_ttm_usd", "tax_withheld_ttm_usd", "div_ttm_usd",
        "buyback_yield_pct", "issuance_pct_mcap", "buyback_net_yield_pct", "sbc_pct_mcap", "div_yield_pct", "total_shareholder_yield_pct",
        "price", "market_cap", "shares_outstanding", "insider_buy_usd", "insider_n_buyers", "insider_sell_usd", "insider_n_sellers",
        "ocf_ttm_usd", "through", "filed", "late", "extreme", "data_suspect", "old", "cash_suspect")


def table(rows):
    """The whole table as columns and rows, the largest market value first."""
    ordered = sorted(rows, key=lambda r: (-(r["market_cap"] or 0), r["ticker"]))
    return {"cols": list(COLS), "rows": [[r.get(c) for c in COLS] for r in ordered]}


def listed(tickers, kinds):
    """The tickers of one filer that are a company's own shares. `kinds` is {ticker: listing type}, or None when the
    list could not be read. A filer none of whose tickers is on the list (an unlisted company) keeps them, unless it
    has more than MANY_TICKERS: that is a fund trust."""
    kinds = kinds or {}
    on = sorted(t for t in tickers if kinds.get(t) in COMMON)
    if on or any(t in kinds for t in tickers):
        return on
    return sorted(tickers) if len(tickers) <= MANY_TICKERS else []
