"""Fund owners: the SEC's Form N-PORT data sets folded into who holds each stock. Pure arithmetic over two zips - no network.

Every registered fund (mutual funds, ETFs, closed-end funds) reports its whole portfolio for the last month of each
fiscal quarter; the SEC publishes a quarter's filings as one archive. From the two newest archives:
  * per US-listed stock: the funds that hold it, their shares and dollars, and what each did since its report three
    months before (bought, sold, new, closed)
  * per fund: its assets, what it holds by asset class, and its own dollar flow - shares sold to investors,
    dividends reinvested, shares redeemed - for each of the three months of its report
  * all funds together: dollars held by asset class, and dollars in and out by calendar month and by kind of fund

Rules:
  one filing a fund - its latest report date in the archive, then its latest filing (an amendment replaces);
  a holding worth more than one and a half times its whole fund is a units slip: set aside, counted;
  buying and selling are counted only for funds whose report in the newer archive is later than their report in the
  older one (a fund new to the data bought nothing);
  a split between the two reports is read from the holders themselves; funds report for different month-ends, so
  each fund's earlier shares are restated only where its own ratio says its two reports stand either side of it;
  a position opened or closed is worth what the fund itself reported for it;
  a stock no fund held before (a spin-off, an offering) or none holds now is listed apart from buying and selling;
  money in and out of a fund is shares sold less shares redeemed; reinvested distributions are given beside it;
  a stock is named by its CUSIP through the reference; a company whose CUSIP changed between the two archives is
  joined by the name funds write; the CUSIP is used inside the run and never written.
"""
from collections import Counter
import heapq
import io
import math
import os
import re
import sqlite3
import zipfile

SCHEMA = "fund-owners.v1"
VERSION = "1.0.1"              # 1.0.1: a flow is held against assets before or after it, whichever is larger
IMPOSSIBLE_SHARE = 1.5
TOP_HOLDERS, TOP_MOVERS = 100, 30
BOARD = 100
MIN_FUNDS = 5                  # a stock is ranked once this many funds hold it
FLAT = 0.0005
SPLIT_MIN_HOLDERS = 8          # continuing holders that must show the same ratio for a split to be read from the filings
SPLIT_AGREE = 0.15             # ... and their share of all continuing holders
SPLIT_ENOUGH = 30               # ... or this many of them, when the price a share is worth moved by the split's ratio too
SPLIT_BAND = 0.02              # an index fund's shares move with a split to the share
SPLIT_FAMILIES = 3             # ... from this many fund families (one family's funds of funds cut alike is a trade, not a split)
_UP = (1.5, 2, 2.5, 3, 3.5, 4, 5, 6, 7, 8, 10, 15, 20, 25, 30, 40, 50, 100)
PLAIN = tuple(sorted(set(_UP) | {1.0 / x for x in _UP}))      # the ratios a split or a reverse split takes; a quarter more shares is index funds buying an offering
LARGE_MOVE = 8e9               # a stock funds bought or sold this much of, net, in a quarter is named in the run's log with its holders' common ratio
EVERY_MIN, EVERY_RATIO, EVERY_SHARE = 20, 1.4, 0.6          # every holder's shares moving together with no split: see every_holder()
MORE_SHARES, FEWER_SHARES = "more shares to every holder", "fewer shares to every holder"
LIFE_MIN_FUNDS = 20            # a stock no fund held the quarter before and this many hold now is a new listing (a spin-off, an offering), not buying
LIFE_SHARE = 0.02
MONTHS = {m: i + 1 for i, m in enumerate("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split())}
ETF_WORDS = re.compile(r"\bETF\b|\bETFS\b|EXCHANGE[- ]TRADED|\bSPDR\b|\bISHARES\b|\bPROSHARES\b|\bDIREXION\b|\bVANECK\b|\bWISDOMTREE\b|\bXTRACKERS\b|\bGLOBAL X\b|\bINVESCO QQQ\b", re.I)
ID_LIKE = re.compile(r"\b(?:[A-Z]{2}[A-Z0-9]{9}\d|(?=[A-Z0-9]*\d[A-Z0-9]*\d[A-Z0-9]*\d)[A-Z0-9]{9})\b")

# what a line is, from N-PORT's asset category and issuer type
STOCK_GROUPS = ("US stocks", "Foreign stocks", "Preferred stock")
BOND_GROUPS = ("Treasuries", "Agency and GSE", "Municipal bonds", "Corporate bonds", "Foreign government bonds", "Mortgage and asset-backed", "Loans")
GROUPS = STOCK_GROUPS + BOND_GROUPS + ("Other funds", "Cash, repo and money funds", "Derivatives", "Commodities and real estate", "Other")
KINDS = ("Stock", "Bond", "Mixed", "Fund of funds", "Money and cash")
FLOW_COLS = ("s1", "s2", "s3", "v1", "v2", "v3", "d1", "d2", "d3")      # sold, reinvested, redeemed - months 1 to 3


class NotHandled(Exception):
    pass


def fnum(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def d_iso(text):
    t = str(text or "").strip()
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", t)
    if m:
        return m.group(0)
    m = re.match(r"^(\d{1,2})-([A-Za-z]{3})-(\d{4})$", t)
    if m and m.group(2).upper() in MONTHS:
        return "%s-%02d-%02d" % (m.group(3), MONTHS[m.group(2).upper()], int(m.group(1)))
    return None


def no_ids(text):
    return re.sub(r"\s+", " ", ID_LIKE.sub(" ", str(text or ""))).strip()


NAME_DROP = frozenset("INC INCORPORATED CORP CORPORATION CO COMPANY LTD LIMITED PLC SA NV AG THE NEW DEL DELAWARE COM COMMON STOCK SHS SHARES ORD ORDINARY CLASS CL HOLDINGS HLDGS "
                      "GROUP GRP TRUST REIT USD".split())


def namekey(name):
    """A company's name as a key: upper case, no punctuation, no legal-form or share-class words, joined."""
    words = [w for w in re.sub(r"[^A-Z0-9 ]+", " ", str(name or "").upper().replace("&", " AND ")).split() if w not in NAME_DROP and not (len(w) == 1 and w.isalpha())]
    return "".join(words)


def real_cusip(c):
    return len(c) == 9 and c.isalnum() and len(set(c)) > 2


def month_back(iso, n):
    """'YYYY-MM' n months before the month of an ISO day."""
    y, m = int(iso[:4]), int(iso[5:7])
    k = y * 12 + (m - 1) - n
    return "%04d-%02d" % (k // 12, k % 12 + 1)


def group_of(asset_cat, issuer_type, country):
    """One of GROUPS for a holding line."""
    a, i = str(asset_cat or "").strip().upper(), str(issuer_type or "").strip().upper()
    if i in ("RF", "PF"):
        return "Other funds"
    if a == "EC":
        return "US stocks" if str(country or "").strip().upper() in ("US", "") else "Foreign stocks"
    if a == "EP":
        return "Preferred stock"
    if a in ("STIV", "RA"):
        return "Cash, repo and money funds"
    if a.startswith("ABS"):
        return "Agency and GSE" if i in ("USGA", "USGSE") else "Mortgage and asset-backed"
    if a == "LON":
        return "Loans"
    if a in ("DBT", "SN"):
        return {"UST": "Treasuries", "USGA": "Agency and GSE", "USGSE": "Agency and GSE", "MUN": "Municipal bonds", "NUSS": "Foreign government bonds"}.get(i, "Corporate bonds")
    if a.startswith("D"):
        return "Derivatives"
    if a in ("COMM", "RE"):
        return "Commodities and real estate"
    return "Other"


def kind_of(mix, net=None):
    """What a fund is by what it holds: one of KINDS."""
    whole = sum(v for v in mix.values() if v > 0) or (net or 0)
    if whole <= 0:
        return "Mixed"
    share = lambda names: sum(max(mix.get(n, 0.0), 0.0) for n in names) / whole      # noqa: E731
    if share(STOCK_GROUPS) >= 0.7:
        return "Stock"
    if share(BOND_GROUPS) >= 0.7:
        return "Bond"
    if share(("Other funds",)) >= 0.7:
        return "Fund of funds"
    if share(("Cash, repo and money funds",)) >= 0.7:
        return "Money and cash"
    return "Mixed"


def price_band(ratio):
    """How far the price a share is worth may stand from the split's own ratio and still be the split: narrow for a small
    ratio (half more shares at four fifths of the price is an offering that fell, not a split), wide for a large one (a
    stock that splits ten for one has often risen by half in the months between two funds' reports)."""
    big = max(ratio, 1.0 / ratio)
    return min(2.2, 0.98 * math.sqrt(big))


def split_of(pairs, changed=False):
    """The split ratio (shares now / shares before) between two reports, read from continuing holders - else None.

    pairs = [(shares now, shares before, fund family, value now, value before)]. Funds report for different month-ends,
    so only some stand either side of a split: it is read when at least eight holders, fifteen in a hundred of them,
    from three families, show one plain ratio to within 2% - and either the price a share is worth moved the other way
    by about as much, or the security's identifier changed between the two archives (changed=True: a reverse split
    that comes with a spin-off does not move the price by its ratio, and it does change the identifier). Index funds
    all buying a fifth more of a company that sold new shares show one ratio too; its price does not fall by a fifth
    for it, its identifier stays, and that is buying."""
    xs = [(a / b, fam, (vb / b) / (va / a) if va and vb and va > 0 and vb > 0 else None) for a, b, fam, va, vb in pairs if a > 0 and b > 0]
    if len(xs) < SPLIT_MIN_HOLDERS:
        return None
    best = None
    for ratio in PLAIN:
        hit = [(fam, pr) for x, fam, pr in xs if abs(x / ratio - 1.0) <= SPLIT_BAND]
        if len(hit) < SPLIT_MIN_HOLDERS or len({fam for fam, _pr in hit}) < SPLIT_FAMILIES:
            continue
        prices = sorted(pr for _fam, pr in hit if pr)
        band = price_band(ratio)
        by_price = bool(prices) and ratio / band <= prices[len(prices) // 2] <= ratio * band
        # by its price, thirty holders are enough however many hold the stock (a split late in the window stands between
        # few funds' reports); by a changed identifier alone, fifteen in a hundred must agree
        need = min(SPLIT_AGREE * len(xs), SPLIT_ENOUGH) if by_price else SPLIT_AGREE * len(xs)
        if len(hit) < need or not (by_price or changed):
            continue
        if best is None or len(hit) > best[1]:
            best = (ratio, len(hit))
    return best[0] if best else None


def common_ratio(pairs):
    """[(ratio to one place, holders showing it), ...] the four ratios of shares now to shares before that most continuing
    holders share, and how many continue. A log line for a stock that moved by billions and no split explains."""
    xs = Counter(round(a / b, 1) for a, b, *_rest in pairs if a > 0 and b > 0)
    return (xs.most_common(4), sum(xs.values())) if xs else None


def every_holder(pairs):
    """The ratio every holder's shares moved by together when no split explains it - else None: a company that paid for
    another in its own shares (each holder of the one it bought now holds more of it), or shrank its share count for
    all. Read when at least twenty funds continue, their median holds four tenths more (or less), and six in ten moved
    that way by a quarter or more. Index funds buying an ordinary offering do not all hold four tenths more."""
    xs = sorted(a / b for a, b, *_rest in pairs if a > 0 and b > 0)
    if len(xs) < EVERY_MIN:
        return None
    med = xs[len(xs) // 2]
    if med >= EVERY_RATIO and sum(1 for x in xs if x >= 1.25) >= EVERY_SHARE * len(xs):
        return med
    if med <= 1.0 / EVERY_RATIO and sum(1 for x in xs if x <= 0.8) >= EVERY_SHARE * len(xs):
        return med
    return None


def restated(a, b, ratio):
    """A fund's earlier shares, restated by the split when its own two reports stand either side of it."""
    if not ratio or a <= 0 or b <= 0:
        return b
    return b * ratio if abs(math.log(a / (b * ratio))) < abs(math.log(a / b)) else b


def member(zf, stem):
    want = stem.upper()
    for info in zf.infolist():
        if info.filename.rsplit("/", 1)[-1].upper().rsplit(".", 1)[0] == want:
            return info
    return None


def rows_of(zf, stem):
    """(upper-case header, iterator of field lists) of one table; a row that is not the header's width is skipped."""
    info = member(zf, stem)
    if info is None:
        raise NotHandled("the archive has no %s table" % stem)
    stream = io.TextIOWrapper(zf.open(info), encoding="utf-8", errors="replace", newline="")
    header = [h.strip().upper() for h in stream.readline().rstrip("\r\n").split("\t")]
    width = len(header)

    def gen():
        for line in stream:
            parts = line.rstrip("\r\n").split("\t")
            if len(parts) == width:
                yield parts
    return header, gen()


def census(zip_paths):
    """{series number: {"etf", "classes", "index", "fof", "target"}} from Form N-CEN archives (the yearly census of
    registered funds), oldest first so that a fund's newest filing stands. A fund is an ETF there when it is one or
    offers a share class that is one; `classes` (share classes authorised) tells the two apart."""
    out = {}
    yes = lambda v: str(v).strip().upper() == "Y"                  # noqa: E731
    for path in zip_paths:
        zf = zipfile.ZipFile(path)
        try:
            hdr, rows = rows_of(zf, "FUND_REPORTED_INFO")
            if "SERIES_ID" not in hdr:
                continue
            at = {c: hdr.index(c) for c in ("SERIES_ID", "IS_ETF", "IS_ETMF", "IS_INDEX", "IS_FUND_OF_FUND", "IS_TARGET_DATE", "AUTHORIZED_SHARES_CNT") if c in hdr}
            for p in rows:
                sid = p[at["SERIES_ID"]].strip()
                if sid:
                    n = fnum(p[at["AUTHORIZED_SHARES_CNT"]]) if "AUTHORIZED_SHARES_CNT" in at else None
                    out[sid] = {"etf": any(yes(p[at[c]]) for c in ("IS_ETF", "IS_ETMF") if c in at), "classes": int(n) if n else None,
                                "index": yes(p[at["IS_INDEX"]]) if "IS_INDEX" in at else None, "fof": yes(p[at["IS_FUND_OF_FUND"]]) if "IS_FUND_OF_FUND" in at else None,
                                "target": yes(p[at["IS_TARGET_DATE"]]) if "IS_TARGET_DATE" in at else None}
        except NotHandled:
            pass
        finally:
            zf.close()
    return out


def wrapper_of(name, registrant, seen):
    """'ETF', 'Fund with an ETF share class' or 'Mutual and other funds': by the census where it knows the fund, else by its name."""
    if seen is None:
        return "ETF" if ETF_WORDS.search(name or "") or ETF_WORDS.search(registrant or "") else "Mutual and other funds"
    if seen["etf"]:
        return "Fund with an ETF share class" if (seen["classes"] or 1) > 1 else "ETF"
    return "Mutual and other funds"


def open_db(path):
    if os.path.exists(path):
        os.remove(path)
    db = sqlite3.connect(path)
    for pragma in ("journal_mode=OFF", "synchronous=OFF", "temp_store=FILE", "cache_size=-300000"):
        db.execute("PRAGMA " + pragma)
    db.executescript("""
        CREATE TABLE fund(q INTEGER, acc TEXT, sid TEXT, name TEXT, registrant TEXT, net REAL, rdate TEXT,
                          s1 REAL, s2 REAL, s3 REAL, v1 REAL, v2 REAL, v3 REAL, d1 REAL, d2 REAL, d3 REAL, PRIMARY KEY(q, sid));
        CREATE TABLE pos(q INTEGER, cusip TEXT, sid TEXT, sh REAL, val REAL, pct REAL);     -- scratch only: no CUSIP is written out
        CREATE TABLE mix(q INTEGER, sid TEXT, grp TEXT, val REAL);
    """)
    return db


def load_quarter(db, zip_path, q, names, progress=lambda msg: None):
    """One archive into the scratch tables as quarter q (0 = the newest, 1 = the one before). -> counts.
    names is filled {cusip: Counter of the name keys funds write for it} for the common-stock lines."""
    zf = zipfile.ZipFile(zip_path)
    try:
        hdr, rows = rows_of(zf, "SUBMISSION")
        ia, ir, ifd = hdr.index("ACCESSION_NUMBER"), hdr.index("REPORT_DATE"), hdr.index("FILING_DATE")
        sub = {p[ia]: (d_iso(p[ir]), d_iso(p[ifd])) for p in rows}
        reg = {}
        if member(zf, "REGISTRANT") is not None:
            hdr, rows = rows_of(zf, "REGISTRANT")
            if "REGISTRANT_NAME" in hdr:
                ia, inm = hdr.index("ACCESSION_NUMBER"), hdr.index("REGISTRANT_NAME")
                reg = {p[ia]: p[inm] for p in rows}
        hdr, rows = rows_of(zf, "FUND_REPORTED_INFO")
        col = {c: hdr.index(c) for c in ("ACCESSION_NUMBER", "SERIES_NAME", "SERIES_ID", "NET_ASSETS")}
        flow = [hdr.index("%s_FLOW_MON%d" % (k, m)) for k in ("SALES", "REINVESTMENT", "REDEMPTION") for m in (1, 2, 3)]
        best = {}
        for p in rows:
            acc = p[col["ACCESSION_NUMBER"]]
            rdate, fdate = sub.get(acc, (None, None))
            if not rdate:
                continue
            sid = p[col["SERIES_ID"]].strip() or ("N:" + p[col["SERIES_NAME"]].strip().upper())
            key = (rdate, fdate or "", acc)
            if sid not in best or key > best[sid][0]:
                best[sid] = (key, p)
        if not best:
            raise NotHandled("no filing with a readable report date")
        acc_sid, net_of, batch = {}, {}, []
        for sid, ((rdate, _f, acc), p) in best.items():
            net = fnum(p[col["NET_ASSETS"]])
            acc_sid[acc], net_of[acc] = sid, net
            batch.append([q, acc, sid, no_ids(p[col["SERIES_NAME"]])[:90], no_ids(reg.get(acc, ""))[:70], net, rdate] + [abs(fnum(p[i]) or 0.0) for i in flow])
        db.executemany("INSERT INTO fund VALUES (%s)" % ",".join("?" * 16), batch)
        progress("quarter %d: %d filings, %d funds kept" % (q, len(sub), len(best)))

        hdr, rows = rows_of(zf, "FUND_REPORTED_HOLDING")
        ia, ic, ib, iu, iv, ip, iy, ias, iit, ico = (hdr.index(c) for c in (
            "ACCESSION_NUMBER", "ISSUER_CUSIP", "BALANCE", "UNIT", "CURRENCY_VALUE", "PERCENTAGE", "PAYOFF_PROFILE", "ASSET_CAT", "ISSUER_TYPE", "INVESTMENT_COUNTRY"))
        iname = hdr.index("ISSUER_NAME")
        mix, pos, counts = {}, [], Counter()
        for p in rows:
            sid = acc_sid.get(p[ia])
            if sid is None:
                continue
            counts["rows"] += 1
            val = fnum(p[iv])
            if val is None:
                continue
            net = net_of.get(p[ia])
            if net and net > 0 and abs(val) > IMPOSSIBLE_SHARE * max(net, 1e6):
                counts["set_aside"] += 1
                continue
            grp = group_of(p[ias], p[iit], p[ico])
            m = mix.get(sid)
            if m is None:
                m = mix[sid] = {}
            m[grp] = m.get(grp, 0.0) + val
            if p[ias] == "EC" and p[iu] == "NS":
                cusip = p[ic].strip().upper()
                sh = fnum(p[ib])
                if not sh or not real_cusip(cusip):
                    counts["stock_lines_without_a_cusip"] += 1
                    continue
                c = names.get(cusip)
                if c is None:
                    c = names[cusip] = Counter()
                c[namekey(p[iname])] += 1
                sign = -1.0 if p[iy].strip().lower() == "short" else 1.0
                pos.append((q, cusip, sid, sign * abs(sh), sign * abs(val), fnum(p[ip])))
                if len(pos) >= 100000:
                    db.executemany("INSERT INTO pos VALUES (?,?,?,?,?,?)", pos)
                    counts["positions"] += len(pos)
                    pos = []
        if pos:
            db.executemany("INSERT INTO pos VALUES (?,?,?,?,?,?)", pos)
            counts["positions"] += len(pos)
        db.executemany("INSERT INTO mix VALUES (?,?,?,?)", [(q, sid, g, v) for sid, m in mix.items() for g, v in m.items()])
        db.commit()
        counts["funds"] = len(best)
        counts["filings"] = len(sub)
        progress("quarter %d: %d holding rows of kept funds, %d common-stock positions with a CUSIP, %d without, %d set aside" % (
            q, counts["rows"], counts["positions"], counts["stock_lines_without_a_cusip"], counts["set_aside"]))
        return dict(counts)
    finally:
        zf.close()


def join_names(holders, names, by_cusip, us, min_holders=20):
    """({cusip: ticker}, [(ticker, quarter, funds)] joined by name) for the common-stock CUSIPs of both archives.

    holders = {q: {cusip: funds holding}}, names = {q: {cusip: Counter of name keys}}. A CUSIP is named by the reference
    when its ticker is a US listing. A company that changed its CUSIP between the two archives (Exxon Mobil) would read
    as every fund buying it new: a CUSIP the reference cannot name for a US listing, held by min_holders funds, takes
    the ticker whose name funds write for it when that ticker is otherwise all but absent that quarter (its named
    CUSIPs held by no more than 5% as many funds, or two) and no second such CUSIP comes within a fifth of it."""
    cmap = {}
    for q in holders:
        for cusip in holders[q]:
            t = by_cusip.get(cusip)
            if t and t in us:
                cmap[cusip] = t
    votes = {}
    for q in names:
        for cusip, c in names[q].items():
            t = cmap.get(cusip)
            if t and c:
                key = c.most_common(1)[0][0]
                if key:
                    votes.setdefault(key, Counter())[t] += holders[q].get(cusip, 0)
    key_ticker = {key: next(iter(v)) for key, v in votes.items() if len(v) == 1}
    joined = []
    for q in holders:
        present = Counter()
        for cusip, n in holders[q].items():
            if cusip in cmap:
                present[cmap[cusip]] += n
        cand = {}
        for cusip, n in holders[q].items():
            if cusip in cmap or n < min_holders:
                continue
            c = names[q].get(cusip)
            t = key_ticker.get(c.most_common(1)[0][0]) if c else None
            if t:
                cand.setdefault(t, []).append((n, cusip))
        for t, found in cand.items():
            found.sort(reverse=True)
            n, cusip = found[0]
            if present[t] <= max(2, 0.05 * n) and (len(found) == 1 or found[1][0] * 5 <= n):
                cmap[cusip] = t
                joined.append((t, q, n))
    return cmap, sorted(joined)


def finish(db, cmap):
    """The positions by ticker and fund; the CUSIP stays behind in the scratch tables. -> common-stock lines left unnamed."""
    db.execute("CREATE TABLE cmap(cusip TEXT PRIMARY KEY, ticker TEXT)")
    db.executemany("INSERT INTO cmap VALUES (?,?)", list(cmap.items()))
    db.executescript("""
        CREATE TABLE agg AS SELECT p.q q, c.ticker ticker, p.sid sid, SUM(p.sh) sh, SUM(p.val) val, SUM(p.pct) pct
                            FROM pos p JOIN cmap c ON c.cusip = p.cusip GROUP BY p.q, c.ticker, p.sid;
        CREATE INDEX agg_t ON agg(ticker, sid, q);
    """)
    db.commit()
    return {q: (n, v) for q, n, v in db.execute("SELECT q, COUNT(*), SUM(val) FROM pos WHERE cusip NOT IN (SELECT cusip FROM cmap) GROUP BY q")}


def funds_of(db, known=None):
    """{sid: row} for the newest archive; 'both' when the fund also reports, for an earlier date, in the one before.
    known: the census (see census()), which says whether a fund is an ETF and whether it follows an index."""
    known = known or {}
    mix = {}
    for q, sid, grp, val in db.execute("SELECT q, sid, grp, val FROM mix"):
        mix.setdefault((q, sid), {})[grp] = val
    before = {sid: (net, rdate) for sid, net, rdate in db.execute("SELECT sid, net, rdate FROM fund WHERE q = 1")}
    out = {}
    for row in db.execute("SELECT sid, name, registrant, net, rdate, %s FROM fund WHERE q = 0" % ", ".join(FLOW_COLS)):
        sid, name, registrant, net, rdate = row[:5]
        s, v, d = row[5:8], row[8:11], row[11:14]
        m = mix.get((0, sid), {})
        sales, reinvest, redeem = sum(s), sum(v), sum(d)
        flow = sales - redeem                                       # new money: shares sold less shares redeemed
        # held against the fund's assets before the flow or after it, whichever is larger: a fund that began the
        # quarter with nothing took in its whole size, not a thousand times it
        base = max(net or 0.0, (net or 0.0) - flow)
        b_net, b_date = before.get(sid, (None, None))
        seen = known.get(sid)
        wrap = wrapper_of(name, registrant, seen)
        out[sid] = {"sid": sid, "name": name, "registrant": registrant, "etf": wrap == "ETF", "wrapper": wrap,
                    "index": None if seen is None or seen["index"] is None else ("Index funds" if seen["index"] else "Active funds"),
                    "net": net, "as_of": rdate, "kind": kind_of(m, net), "sales": sales, "reinvest": reinvest, "redeem": redeem, "flow": flow,
                    "flow_pct": round(100.0 * flow / base, 2) if base and base > 0 else None, "months": [s[i] - d[i] for i in range(3)],
                    "both": bool(b_date and rdate and b_date < rdate), "net_before": b_net if b_date and rdate and b_date < rdate else None,
                    "mix": {g: round(x) for g, x in m.items() if abs(x) >= 1}}
    return out


def kinds_of(db):
    """{sid: kind} for every fund in either archive, by its newest report."""
    mix = {}
    for q, sid, grp, val in db.execute("SELECT q, sid, grp, val FROM mix"):
        mix.setdefault((q, sid), {})[grp] = val
    out = {sid: kind_of(m) for (q, sid), m in mix.items() if q == 1}
    out.update({sid: kind_of(m) for (q, sid), m in mix.items() if q == 0})
    return out


def calendar_months(db, kinds):
    """Dollars in and out by calendar month over both archives: [{month, funds, sales, reinvest, redeem, flow, by_kind, full}].
    A fund's month 3 is the month of its report; a month both of its reports cover is counted once (the newer)."""
    seen, months = set(), {}
    for q, sid, rdate, *f in db.execute("SELECT q, sid, rdate, %s FROM fund ORDER BY q" % ", ".join(FLOW_COLS)):
        if not rdate:
            continue
        for i in range(3):
            month = month_back(rdate, 2 - i)
            if (sid, month) in seen:
                continue
            seen.add((sid, month))
            m = months.setdefault(month, {"month": month, "funds": 0, "sales": 0.0, "reinvest": 0.0, "redeem": 0.0, "by_kind": {}})
            m["funds"] += 1
            m["sales"] += f[i]
            m["reinvest"] += f[3 + i]
            m["redeem"] += f[6 + i]
            k = kinds.get(sid, "Mixed")
            m["by_kind"][k] = m["by_kind"].get(k, 0.0) + f[i] - f[6 + i]
    most = max((m["funds"] for m in months.values()), default=0)
    out = []
    for month in sorted(months):
        m = months[month]
        out.append({"month": month, "funds": m["funds"], "sales": round(m["sales"]), "reinvest": round(m["reinvest"]), "redeem": round(m["redeem"]),
                    "flow": round(m["sales"] - m["redeem"]), "by_kind": {k: round(v) for k, v in m["by_kind"].items()},
                    "full": bool(most and m["funds"] >= 0.9 * most)})
    return out


def security(ticker, rows, funds, shares_out=None, changed=False):
    """One stock from its {sid: [shares now, value now, pct of fund, shares before, value before]} rows.
    -> (summary row, largest holders, largest buyers, largest sellers). Buying and selling count funds that report in both.
    changed: its identifier is not the same in the two archives (a corporate action stands between them)."""
    both = {sid for sid in rows if funds.get(sid, {}).get("both")}
    pairs = [(rows[sid][0], rows[sid][3], funds[sid]["registrant"], rows[sid][1], rows[sid][4]) for sid in both]
    split = split_of(pairs, changed)
    every = None if split else every_holder(pairs)
    sh = sum(r[0] for r in rows.values())
    val = sum(r[1] for r in rows.values())
    sh_b = sum(r[3] for r in rows.values())
    val_b = sum(r[4] for r in rows.values())
    price = (val / sh) if sh > 0 and val > 0 else None
    n = sum(1 for r in rows.values() if r[0] > 0)
    n_b = sum(1 for r in rows.values() if r[3] > 0)
    life = None
    if n >= LIFE_MIN_FUNDS and n_b <= max(2, LIFE_SHARE * n):
        life = "new listing"
    elif n_b >= LIFE_MIN_FUNDS and n <= max(2, LIFE_SHARE * n_b):
        life = "gone"
    elif every:
        life = MORE_SHARES if every > 1 else FEWER_SHARES
    listing = life in ("new listing", "gone")
    new = closed = add = cut = 0
    buy = sell = 0.0
    held, moved = [], []
    for sid, (a, va, pct, b, vb) in rows.items():
        f = funds.get(sid)
        d = usd = what = None
        if sid in both:
            b2 = restated(a, b, split or every)
            d = a - b2
            if b <= 0 < a:
                what, new, usd = "new", new + 1, va                # worth what the fund reports for it
            elif a <= 0 < b:
                what, closed, usd = "closed", closed + 1, -vb       # worth what the fund last reported for it
            elif abs(d) <= FLAT * max(abs(a), abs(b2)):
                d, what = 0.0, "unchanged"
            else:
                what = "added" if d > 0 else "cut"
                add, cut = add + (d > 0), cut + (d < 0)
                usd = d * price if price else None
            if listing:
                what, usd = life if what in ("new", "closed") else what, (None if what in ("new", "closed") else usd)
            if usd:
                if usd > 0:
                    buy += usd
                else:
                    sell += -usd
        elif a > 0:
            what = "first report"
        if not f:
            continue
        line = [f["name"], f["registrant"], round(a), round(va), pct, None if d is None else round(d), None if usd is None else round(usd), what, f["as_of"], f["etf"], f["kind"]]
        if a > 0:
            held.append((va, line))
        if usd:
            moved.append((usd, line))
    row = {"t": ticker, "funds": n, "funds_b": n_b, "sh": round(sh), "val": round(val), "val_b": round(val_b), "px": round(price, 4) if price else None,
           "out": round(100.0 * sh / shares_out, 2) if shares_out and 0 < sh <= shares_out else None, "new": new, "closed": closed, "add": add, "cut": cut,
           "buy": round(buy), "sell": round(sell), "net": round(buy - sell), "split": round(split, 4) if split else None, "life": life}
    if every:
        row["every"] = round(every, 2)                            # shares now for one before, for every holder together
    if abs(buy - sell) >= LARGE_MOVE:
        row["_common"] = common_ratio(pairs)                      # for the run's log; never written out
    top = [x for _v, x in heapq.nlargest(TOP_HOLDERS, held, key=lambda x: x[0])]
    buyers = [x for _v, x in heapq.nlargest(TOP_MOVERS, (m for m in moved if m[0] > 0), key=lambda x: x[0])]
    sellers = [x for _v, x in heapq.nsmallest(TOP_MOVERS, (m for m in moved if m[0] < 0), key=lambda x: x[0])]
    return row, top, buyers, sellers


HOLDER_COLS = ["fund", "family", "shares", "value", "pct_of_fund", "chg_shares", "chg_usd", "what", "as_of", "etf", "kind"]


def board(rows, key, n=BOARD, reverse=True, keep=None):
    pool = [r for r in rows if r.get(key) is not None and (keep is None or keep(r))]
    return sorted(pool, key=lambda r: r[key], reverse=reverse)[:n]


def flows_by(funds, field, label=None):
    """Dollars in and out, the three months of each fund's report, grouped by a field of the fund."""
    out = {}
    for f in funds.values():
        name = label(f[field]) if label else f[field]
        if not name:
            continue
        g = out.setdefault(name, {"name": name, "funds": 0, "net": 0.0, "sales": 0.0, "reinvest": 0.0, "redeem": 0.0, "flow": 0.0})
        g["funds"] += 1
        g["net"] += f["net"] or 0
        for k in ("sales", "reinvest", "redeem", "flow"):
            g[k] += f[k] or 0
    for g in out.values():
        for k in ("net", "sales", "reinvest", "redeem", "flow"):
            g[k] = round(g[k])
        base = max(g["net"], g["net"] - g["flow"])
        g["flow_pct"] = round(100.0 * g["flow"] / base, 2) if base > 0 else None
    return sorted(out.values(), key=lambda g: -g["net"])


def holdings_by_group(db, both):
    """[{name, val, same, before, chg, chg_pct}] for all funds together; 'same' and 'before' are the funds in both archives."""
    now, same_now, same_before = Counter(), Counter(), Counter()
    for q, sid, grp, val in db.execute("SELECT q, sid, grp, val FROM mix"):
        if q == 0:
            now[grp] += val
            if sid in both:
                same_now[grp] += val
        elif sid in both:
            same_before[grp] += val
    return [{"name": g, "val": round(now[g]), "same": round(same_now[g]), "before": round(same_before[g]), "chg": round(same_now[g] - same_before[g]),
             "chg_pct": round(100.0 * (same_now[g] / same_before[g] - 1), 2) if same_before[g] > 0 else None} for g in GROUPS if now[g] or same_before[g]]
