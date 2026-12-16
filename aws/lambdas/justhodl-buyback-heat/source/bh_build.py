"""bh_build - pure arithmetic for justhodl-buyback-heat (data/buyback-heat.json).

Khalid, 2026-12-16: "Buyback accounting research needs a heatmap".

Everything here is plain arithmetic over inputs the Lambda hands in; it reads and writes nothing itself.

Measures
  share count change  the company's weighted basic share count (on today's shares, so a split cannot show as dilution)
                      against the year before. Below zero = fewer shares = the buybacks outran the stock it issued.
  buybacks / issued / stock pay / net income   dollars from the cash flow and income statements, fiscal year
  payout              buybacks as a share of net income (only when net income is above zero)
  today               from the share flows desk (last twelve months from SEC filings, market value at the last close)

Sources by year
  SEC filings bank (read through fundamentals_read) first; Financial Modeling Prep's yearly statements only for years
  the SEC bank does not hold (before a company's first tagged filing, usually 2007-2009). An FMP share count is used
  only when it meets the SEC bank's counts in the years both hold (within 15%; FMP serves counts already on today's
  shares), or for a company the SEC bank does not hold. Otherwise that company's early share counts are left out.
"""
from __future__ import annotations

import math
from statistics import median

VERSION = "1.0.1"
FIRST_YEAR = 1996
BIG_MOVE = 40.0          # a share count change beyond +-40% in a year is a merger, spin-off or unadjusted split
FMP_JUMP = 25.0          # FMP-only years: a jump beyond +-25% is mostly a record from before listing or a merger (ops 8522)
WHIPSAW = 10.0           # FMP-only years: +-10% one year and the other way the next is a broken record, not a buyback
MATCH_TOL = math.log(1.15)
SHRINK, DILUTE = -1.0, 2.0
SECTORS_ORDER = ["Technology", "Information Technology", "Communication Services", "Consumer Discretionary", "Financials",
                 "Health Care", "Industrials", "Consumer Staples", "Energy", "Utilities", "Real Estate", "Materials"]


def num(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) else None


def norm(t):
    return str(t or "").strip().upper().replace(".", "-")


def r2(v, d=2):
    return None if v is None else round(v, d)


def cell(c):
    """A fundamentals-history cell: [first, day] or [first, day, newest, day] -> newest value."""
    if c is None:
        return None
    if isinstance(c, list):
        if len(c) >= 4:
            return num(c[2])
        return num(c[0]) if c else None
    return num(c)


# ------------------------------------------------------------------------------------------------ SEC bank document
def sec_rows(doc):
    """Company document of the SEC filings bank -> {fy: {end, sh, bb, iss, sbc, ni, div}}."""
    if not isinstance(doc, dict):
        return {}
    years = doc.get("years") or []
    items = doc.get("items") or {}

    def line(key, adj=False):
        it = items.get(key) or {}
        arr = it.get("ya") if adj else it.get("y")
        return arr or []

    shb = line("shares_basic", True) or [cell(c) for c in line("shares_basic")]
    shd = line("shares_diluted", True) or [cell(c) for c in line("shares_diluted")]
    out = {}
    for i, y in enumerate(years):
        fy = y.get("fy")
        if not isinstance(fy, int):
            continue

        def at(arr, adj=False):
            if i >= len(arr):
                return None
            return num(arr[i]) if adj else cell(arr[i])
        sh = at(shb, True)
        if sh is None or sh <= 0:
            sh = at(shd, True)
        row = {"end": y.get("end"), "sh": sh if sh and sh > 0 else None,
               "bb": at(line("buybacks")), "iss": at(line("stock_issued")), "sbc": at(line("stock_compensation")),
               "ni": at(line("net_income")), "div": at(line("dividends_paid"))}
        for k in ("bb", "iss", "div"):
            if row[k] is not None:
                row[k] = abs(row[k])
        out[fy] = row
    return repair_units(out)


def repair_units(rows):
    """Some early XBRL filings tag share counts in thousands (NVIDIA's 2008: 22,004,320 for 22.0 billion). A count
    about a thousandth of the company's usual count is put back in shares."""
    vals = sorted(r["sh"] for r in rows.values() if r.get("sh"))
    if len(vals) < 3:
        return rows
    mid = vals[len(vals) // 2]
    for r in rows.values():
        v = r.get("sh")
        if v and 0.0002 < v / mid < 0.005:
            r["sh"] = v * 1000
            r["unit_fix"] = True
    return rows


# ------------------------------------------------------------------------------------------------ FMP yearly rows
def _days(a, b):
    from datetime import date
    try:
        return abs((date.fromisoformat(a[:10]) - date.fromisoformat(b[:10])).days)
    except Exception:  # noqa: BLE001
        return 9999


def fmp_rows(cf, inc, sec):
    """FMP yearly cash flow + income statements -> {fy: {...}} on the SEC bank's fiscal year names. Returns (rows, note)."""
    by_date = {}
    for r in cf or []:
        if isinstance(r, dict) and r.get("date"):
            d = by_date.setdefault(r["date"][:10], {})
            rep = num(r.get("commonStockRepurchased"))
            d["bb"] = abs(rep) if rep is not None else None
            iss = num(r.get("commonStockIssuance"))
            d["iss"] = abs(iss) if iss is not None else None
            d["sbc"] = num(r.get("stockBasedCompensation"))
            div = num(r.get("commonDividendsPaid"))
            if div is None:
                div = num(r.get("dividendsPaid"))
            d["div"] = abs(div) if div is not None else None
            d["fyl"] = r.get("fiscalYear")
            if num(r.get("netIncome")) is not None:
                d.setdefault("ni", num(r.get("netIncome")))
    for r in inc or []:
        if isinstance(r, dict) and r.get("date"):
            d = by_date.setdefault(r["date"][:10], {})
            d["ni"] = num(r.get("netIncome")) if num(r.get("netIncome")) is not None else d.get("ni")
            sh = num(r.get("weightedAverageShsOut"))
            d["raw"] = sh if sh and sh > 0 else None
            d.setdefault("fyl", r.get("fiscalYear"))
    if not by_date:
        return {}, "no FMP rows"
    # fiscal year names: match FMP year-ends to the SEC bank's, then carry the offset back
    offsets = []
    named = {}
    for ds in by_date:
        hit = [fy for fy, s in sec.items() if s.get("end") and _days(ds, s["end"]) <= 25]
        if hit:
            named[ds] = hit[0]
            try:
                offsets.append(hit[0] - int(str(by_date[ds].get("fyl") or ds[:4])[:4]))
            except ValueError:
                pass
    off = max(set(offsets), key=offsets.count) if offsets else 0
    for ds in by_date:
        if ds not in named:
            try:
                named[ds] = int(str(by_date[ds].get("fyl") or ds[:4])[:4]) + off
            except ValueError:
                pass
    # FMP's weighted share counts are already on today's shares (checked Dec 16 2026 on AAPL, NVDA, WMT, MSFT, JPM):
    # used only where they meet the SEC bank's counts in the years both hold, or for a company the bank lacks.
    both = [(by_date[ds]["raw"], sec[named[ds]]["sh"]) for ds in by_date
            if by_date[ds].get("raw") and named.get(ds) in sec and sec[named[ds]].get("sh")]
    ok, note = True, "share counts checked against the SEC bank"
    if both:
        e = median(abs(math.log(raw / s_)) for raw, s_ in both)
        if e > MATCH_TOL:
            ok, note = False, "FMP share counts do not meet the SEC bank's (%.0f%% apart); early share counts left out" % (
                100 * (math.exp(e) - 1))
    elif sec:
        note = "no year held by both; FMP share counts used as served"
    else:
        note = "not in the SEC bank; FMP only"
    out = {}
    for ds, d in by_date.items():
        fy = named.get(ds)
        if not isinstance(fy, int):
            continue
        sh = d.get("raw") if ok else None
        out[fy] = {"end": ds, "sh": sh, "bb": d.get("bb"), "iss": d.get("iss"), "sbc": d.get("sbc"), "ni": d.get("ni"),
                   "div": d.get("div")}
    return out, note


def merge(sec, fmp):
    """SEC first; FMP fills a year the SEC bank does not hold, and a dollar line the SEC bank left blank. Both share
    counts are kept (sh from SEC, shf from FMP) and company_years picks between them. Each year carries its source."""
    out = {}
    for fy in sorted(set(sec) | set(fmp)):
        s, f = sec.get(fy), fmp.get(fy)
        if s:
            row = dict(s)
            row["src"] = "sec"
            if f:
                for k in ("bb", "iss", "sbc", "ni", "div"):
                    if row.get(k) is None and f.get(k) is not None:
                        row[k] = f[k]
                        row["src"] = "sec+fmp"
        else:
            row = dict(f)
            row["sh"] = None
            row["src"] = "fmp"
        row["shf"] = (f or {}).get("sh")
        out[fy] = row
    return out


AGREE = 3.0   # points: where SEC's and FMP's share count changes differ by more, FMP's (consistent, split-adjusted) wins


def share_change(r, p):
    """(change %, which) for a year from its row and the year before's."""
    sec = (r["sh"] / p["sh"] - 1) * 100 if r.get("sh") and p.get("sh") else None
    fmp = (r["shf"] / p["shf"] - 1) * 100 if r.get("shf") and p.get("shf") else None
    if sec is None:
        return fmp, ("f" if fmp is not None else None)
    if fmp is not None and abs(sec - fmp) > AGREE:
        return fmp, "f"
    return sec, "s"


def clean_fmp_changes(chg, whose):
    """Share count changes taken from FMP alone are left out when the record is plainly broken: the same count two
    years running (a placeholder before listing), a jump beyond FMP_JUMP, or a WHIPSAW move undone the next year.
    Checked on GOOGL, NFLX, META, ISRG, CRM records before they listed (ops 8522, Dec 16 2026)."""
    out = list(chg)
    f = [w[0] == "f" for w in whose]
    for i, c in enumerate(chg):
        if c is None or not f[i]:
            continue
        now, before = whose[i][1], whose[i][2]
        if now and before and now == before:
            out[i] = None
        elif abs(c) > FMP_JUMP:
            out[i] = None
    for i in range(1, len(chg)):
        a, b = chg[i - 1], chg[i]
        if a is not None and b is not None and f[i - 1] and f[i] and abs(a) > WHIPSAW and abs(b) > WHIPSAW and (a > 0) != (b > 0):
            out[i - 1] = out[i] = None
    return out


def company_years(rows, years):
    """{fy: row} -> arrays over `years`: chg (share count change %), bb, iss, sbc, ni, net, payout, src."""
    chg, bb, iss, sbc, ni, net, pay, src, whose = [], [], [], [], [], [], [], [], []
    for y in years:
        r, p = rows.get(y) or {}, rows.get(y - 1) or {}
        c, which = share_change(r, p)
        chg.append(r2(c))
        b, i_ = r.get("bb"), r.get("iss")
        bb.append(b)
        iss.append(i_)
        sbc.append(r.get("sbc"))
        ni.append(r.get("ni"))
        net.append(None if b is None else b - (i_ or 0))
        n_ = r.get("ni")
        pay.append(r2(b / n_ * 100, 1) if b is not None and n_ and n_ > 0 else None)
        dollars = {"sec": "s", "sec+fmp": "m", "fmp": "f"}.get(r.get("src"), ".")
        src.append(dollars if which in (None, "s") or dollars == "f" else "m")
        whose.append((which, r.get("shf"), p.get("shf")))
    chg = clean_fmp_changes(chg, whose)
    return {"chg": chg, "bb": bb, "iss": iss, "sbc": sbc, "ni": ni, "net": net, "payout": pay, "src": "".join(src)}


def aggregate(companies, years, weights):
    """Index or sector rows by year. companies: [{t, y: company_years}], weights: {t: today's market value}."""
    out = {k: [] for k in ("n", "median", "mcw", "shrinking_pct", "diluting_pct", "bb", "iss", "net", "sbc", "ni",
                           "payout", "n_cash")}
    for i, _ in enumerate(years):
        ch = [(c["t"], c["y"]["chg"][i]) for c in companies if c["y"]["chg"][i] is not None and abs(c["y"]["chg"][i]) <= BIG_MOVE]
        out["n"].append(len(ch))
        vals = [v for _, v in ch]
        out["median"].append(r2(median(vals)) if vals else None)
        w = [(weights.get(t) or 0, v) for t, v in ch if weights.get(t)]
        sw = sum(a for a, _ in w)
        out["mcw"].append(r2(sum(a * v for a, v in w) / sw) if sw else None)
        out["shrinking_pct"].append(r2(100 * sum(1 for v in vals if v <= SHRINK) / len(vals), 1) if vals else None)
        out["diluting_pct"].append(r2(100 * sum(1 for v in vals if v >= DILUTE) / len(vals), 1) if vals else None)
        cash = [c for c in companies if c["y"]["bb"][i] is not None]
        out["n_cash"].append(len(cash))

        def tot(k, pool=cash):
            xs = [c["y"][k][i] for c in pool if c["y"][k][i] is not None]
            return sum(xs) if xs else None
        b, s_, n_ = tot("bb"), tot("sbc"), tot("ni")
        isv = tot("iss")
        out["bb"].append(b)
        out["iss"].append(isv)
        out["net"].append(None if b is None else b - (isv or 0))
        out["sbc"].append(s_)
        out["ni"].append(n_)
        out["payout"].append(r2(b / n_ * 100, 1) if b is not None and n_ and n_ > 0 else None)
    return out


# ------------------------------------------------------------------------------------------------ today (share flows desk)
NOW_COLS = ["t", "name", "s", "mc", "sh_yoy", "sh_3y", "gross_yield", "net_yield", "sbc_yield", "iss_yield", "div_yield",
            "total_yield", "bb_usd", "iss_usd", "sbc_usd", "sbc_offset", "read", "flags", "through", "suspect"]


def table_rows(table):
    cols = (table or {}).get("cols") or []
    return {norm(r[cols.index("ticker")]): dict(zip(cols, r)) for r in (table or {}).get("rows") or [] if r}


def now_row(t, name, sector, mc, x):
    x = x or {}
    bb, sbc = num(x.get("buyback_ttm_usd")), num(x.get("sbc_ttm_usd"))
    mc = num(mc) or num(x.get("market_cap"))
    return [t, name or x.get("name"), sector, mc, r2(num(x.get("sh_yoy_pct"))), r2(num(x.get("sh_3y_cagr_pct"))),
            r2(num(x.get("buyback_yield_pct"))), r2(num(x.get("buyback_net_yield_pct"))), r2(num(x.get("sbc_pct_mcap"))),
            r2(num(x.get("issuance_pct_mcap"))), r2(num(x.get("div_yield_pct"))), r2(num(x.get("total_shareholder_yield_pct"))),
            bb, num(x.get("issuance_ttm_usd")), sbc,
            r2(sbc / bb * 100, 0) if bb and sbc is not None and bb > 0 else None,
            x.get("read"), list(x.get("flags") or []), x.get("through"), bool(x.get("data_suspect") or x.get("extreme"))]


def now_summary(rows):
    """Index or sector summary from now rows (cols NOW_COLS)."""
    ix = {c: i for i, c in enumerate(NOW_COLS)}
    ok = [r for r in rows if not r[ix["suspect"]]]
    ch = [r for r in ok if r[ix["sh_yoy"]] is not None and abs(r[ix["sh_yoy"]]) <= BIG_MOVE]
    vals = [r[ix["sh_yoy"]] for r in ch]
    w = [(r[ix["mc"]], r[ix["sh_yoy"]]) for r in ch if r[ix["mc"]]]
    sw = sum(a for a, _ in w)
    cash = [r for r in ok if r[ix["mc"]] and r[ix["bb_usd"]] is not None]
    mc_cash = sum(r[ix["mc"]] for r in cash)
    bb = sum(r[ix["bb_usd"]] for r in cash)
    iss = sum(r[ix["iss_usd"]] or 0 for r in cash)
    sbc = sum(r[ix["sbc_usd"]] or 0 for r in cash)
    return {"n": len(rows), "n_counted": len(vals),
            "mcw_sh_yoy": r2(sum(a * v for a, v in w) / sw) if sw else None,
            "median_sh_yoy": r2(median(vals)) if vals else None,
            "shrinking": sum(1 for v in vals if v <= SHRINK), "diluting": sum(1 for v in vals if v >= DILUTE),
            "shrinking_pct": r2(100 * sum(1 for v in vals if v <= SHRINK) / len(vals), 1) if vals else None,
            "diluting_pct": r2(100 * sum(1 for v in vals if v >= DILUTE) / len(vals), 1) if vals else None,
            "bb_usd": bb if cash else None, "iss_usd": iss if cash else None, "sbc_usd": sbc if cash else None,
            "net_usd": bb - iss if cash else None,
            "gross_yield": r2(bb / mc_cash * 100) if mc_cash else None,
            "net_yield": r2((bb - iss) / mc_cash * 100) if mc_cash else None,
            "sbc_offset": r2(sbc / bb * 100, 0) if bb else None,
            "flags": {f: sum(1 for r in rows if f in (r[ix["flags"]] or [])) for f in
                      ("SBC_WASH", "BUYBACK_BLUFF", "MGMT_SELLING_INTO_BUYBACK", "INSIDER_CONVICTION", "DEATH_SPIRAL")}}


# ------------------------------------------------------------------------------------------------ Fed Z.1
def z1_block(quarters):
    """FRED BOGZ1FU103164103Q, US nonfinancial companies' net issuance of corporate equities ($ millions, flow in the
    quarter, not at an annual rate) -> net buybacks in $ billions (issuance below zero = more shares retired than sold,
    shown above zero). Years are the sum of their four quarters; the latest year is a sum to date."""
    q = [[d[:10], r2(-v / 1000, 1)] for d, v in quarters if num(v) is not None and d >= "1980"]
    by = {}
    for d, v in q:
        by.setdefault(int(d[:4]), []).append(v)
    years = []
    for y in sorted(by):
        tot = sum(by[y])
        prev = by.get(y - 1)
        years.append([y, r2(tot, 1), len(by[y]),
                      r2(tot - sum(prev), 1) if prev is not None and len(prev) == 4 and len(by[y]) == 4 else None])
    last4 = [v for _, v in q[-4:]]
    prev4 = [v for _, v in q[-8:-4]]
    return {"series": "BOGZ1FU103164103Q", "quarters": q, "years": years,
            "last4": r2(sum(last4), 1) if len(last4) == 4 else None,
            "prev4": r2(sum(prev4), 1) if len(prev4) == 4 else None,
            "through": q[-1][0] if q else None}


def years_span(today_year, rows_by_company):
    last = max((fy for rows in rows_by_company.values() for fy in rows), default=today_year)
    return list(range(FIRST_YEAR, min(last, today_year) + 1))


def sort_sectors(names):
    return sorted(names, key=lambda s: (SECTORS_ORDER.index(s) if s in SECTORS_ORDER else 99, s or ""))


# ------------------------------------------------------------------------------------------------ the documents
def pct_rank(v, xs):
    xs = [x for x in xs if x is not None]
    if v is None or len(xs) < 5:
        return None
    return r2(100 * sum(1 for x in xs if x < v) / len(xs), 0)


def fmt_pct(v, sign=True):
    if v is None:
        return "n/a"
    return ("%+.1f%%" if sign else "%.1f%%") % v


def build(members, table, issuers, company_rows, z1q, today, stamps=None, notes=None, others_n=300):
    """members {t: {name, s, mc}} (S&P 500); table: share flows desk document; issuers: the buyback engine's research
    rows; company_rows {t: merged {fy: row}}; z1q [(date, value)] -> (doc, years_doc)."""
    tab = table_rows(table)
    sp = sorted(members, key=lambda t: -(num(members[t].get("mc")) or 0))
    now_sp = [now_row(t, members[t].get("name"), members[t].get("s"), members[t].get("mc"), tab.get(t)) for t in sp]
    ix = {c: i for i, c in enumerate(NOW_COLS)}

    # the page's own issuers (8-K buyback announcements), biggest first
    iss_rows, seen = [], set()
    for r in issuers or []:
        t = norm(r.get("ticker") or r.get("symbol"))
        if not t or t in seen:
            continue
        seen.add(t)
        x = tab.get(t)
        row = now_row(t, r.get("company_name") or r.get("name"), (members.get(t) or {}).get("s") or r.get("sector"),
                      (members.get(t) or {}).get("mc") or (x or {}).get("market_cap") or r.get("market_cap"), x)
        if row[ix["sh_yoy"]] is None and num(r.get("share_count_reduction_yoy")) is not None:
            row[ix["sh_yoy"]] = r2(-num(r["share_count_reduction_yoy"]))
        row.append(t in members)
        iss_rows.append(row)
    iss_rows.sort(key=lambda r: (not r[-1], -(r[ix["mc"]] or 0)))

    oth = [x for t, x in tab.items() if t not in members and num(x.get("market_cap")) and not x.get("data_suspect")]
    oth.sort(key=lambda x: -num(x.get("market_cap")))
    now_oth = [now_row(norm(x.get("ticker")), x.get("name"), None, x.get("market_cap"), x) for x in oth[:others_n]]

    sectors = sort_sectors({members[t].get("s") for t in sp if members[t].get("s")})
    sec_now = [dict(s=s_, **now_summary([r for r in now_sp if r[ix["s"]] == s_])) for s_ in sectors]
    sp_now = now_summary(now_sp)

    # ---------------------------------------------------------------- years
    yr = years_span(int(today[:4]), company_rows)
    cy = {t: company_years(rows, yr) for t, rows in company_rows.items()}
    mcap = {t: num(members[t].get("mc")) for t in members}
    for r in iss_rows:
        if r[ix["mc"]]:
            mcap.setdefault(r[0], r[ix["mc"]])
    sp_c = [{"t": t, "y": cy[t]} for t in sp if t in cy]
    sp_years = aggregate(sp_c, yr, mcap)
    full_n = max(sp_years["n"] or [0])
    partial = [n < 0.6 * full_n for n in sp_years["n"]]
    sec_years = []
    for s_ in sectors:
        cs = [c for c in sp_c if members[c["t"]].get("s") == s_]
        sec_years.append(dict(s=s_, **aggregate(cs, yr, mcap)))
    iss_c = [{"t": r[0], "y": cy[r[0]]} for r in iss_rows if r[0] in cy]
    iss_years = aggregate(iss_c, yr, mcap)

    comp_cols = ["t", "name", "s", "mc", "sp500", "src"]
    comp_rows, chg, bb, net, pay, sbc = [], [], [], [], [], []

    def mn(v):
        return None if v is None else round(v / 1e6)
    order = sp + [r[0] for r in iss_rows if r[0] not in members]
    for t in order:
        if t not in cy:
            continue
        y = cy[t]
        nm = (members.get(t) or {}).get("name") or (tab.get(t) or {}).get("name")
        comp_rows.append([t, nm, (members.get(t) or {}).get("s"), mcap.get(t), t in members, y["src"]])
        chg.append(y["chg"])
        bb.append([mn(v) for v in y["bb"]])
        net.append([mn(v) for v in y["net"]])
        pay.append(y["payout"])
        sbc.append([mn(v) for v in y["sbc"]])

    # ---------------------------------------------------------------- the read
    done = [i for i, p in enumerate(partial) if not p]
    li = done[-1] if done else None
    hist = {}
    if li is not None:
        prev = li - 1 if li >= 1 else None
        hist = {"year": yr[li], "mcw": sp_years["mcw"][li], "shrinking_pct": sp_years["shrinking_pct"][li],
                "diluting_pct": sp_years["diluting_pct"][li], "payout": sp_years["payout"][li],
                "net_bn": r2((sp_years["net"][li] or 0) / 1e9, 0) if sp_years["net"][li] is not None else None,
                "prev_year": yr[prev] if prev is not None else None,
                "prev_shrinking_pct": sp_years["shrinking_pct"][prev] if prev is not None else None,
                "prev_mcw": sp_years["mcw"][prev] if prev is not None else None,
                "rank_shrinking": pct_rank(sp_years["shrinking_pct"][li], sp_years["shrinking_pct"][:li]),
                "first_year": next((yr[i] for i, n in enumerate(sp_years["n"]) if n >= 50), None)}
        a, b = hist["shrinking_pct"], hist["prev_shrinking_pct"]
        hist["turn"] = None if a is None or b is None else ("MORE_SHRINKING" if a - b >= 5 else
                                                             "FEWER_SHRINKING" if b - a >= 5 else "STEADY")
    z1 = z1_block(z1q or [])
    mood = "NEUTRAL"
    w = sp_now.get("mcw_sh_yoy")
    if w is not None:
        mood = "SHRINKING" if w <= -1 else "DILUTING" if w >= 1 else "FLAT"
    parts = ["S&P 500 share count %s over the last year, weighted by market value (median company %s)." % (
        ("down %.1f%%" % -w) if (w or 0) < 0 else ("up %.1f%%" % w) if w is not None else "n/a",
        fmt_pct(sp_now.get("median_sh_yoy")))]
    if sp_now.get("shrinking_pct") is not None:
        parts.append("%.0f%% of members cut their share count by 1%% or more; %.0f%% added 2%% or more." % (
            sp_now["shrinking_pct"], sp_now["diluting_pct"]))
    if sp_now.get("net_yield") is not None:
        parts.append("Buybacks came to %.1f%% of market value, %.1f%% after new stock sold; stock pay was %s%% of buyback dollars." % (
            sp_now["gross_yield"], sp_now["net_yield"], "%.0f" % sp_now["sbc_offset"] if sp_now.get("sbc_offset") is not None else "n/a"))
    if z1.get("last4") is not None:
        parts.append("Fed: US companies retired a net $%.0fbn of stock in the last four quarters (to %s), against $%.0fbn the four before." % (
            z1["last4"], (z1.get("through") or "")[:7], z1["prev4"] or 0))
    doc = {
        "contract": "buyback-heat.v1", "engine": "justhodl-buyback-heat", "version": VERSION, "as_of": today,
        "headline": {"mood": mood, "text": " ".join(parts), "sp500": sp_now, "history": hist},
        "now": {"cols": NOW_COLS, "sp500": now_sp, "issuers": iss_rows, "issuers_extra_col": "sp500", "others": now_oth,
                "sectors": sec_now},
        "years": {"years": yr, "partial": partial, "sp500": sp_years, "sectors": sec_years, "issuers": iss_years},
        "z1": z1,
        "rules": {"shrinking": SHRINK, "diluting": DILUTE, "big_move": BIG_MOVE, "fmp_jump": FMP_JUMP, "whipsaw": WHIPSAW, "first_year": FIRST_YEAR},
        "stamps": stamps or {}, "notes": notes or [],
    }
    years_doc = {"contract": "buyback-heat-years.v1", "version": VERSION, "as_of": today, "years": yr, "partial": partial,
                 "cols": comp_cols, "rows": comp_rows, "chg": chg, "bb_musd": bb, "net_musd": net, "sbc_musd": sbc,
                 "payout": pay, "src_key": {"s": "SEC filings", "m": "SEC + FMP", "f": "FMP", ".": "none"}}
    return doc, years_doc
