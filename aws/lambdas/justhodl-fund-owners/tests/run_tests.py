"""Tests for justhodl-fund-owners: two made-up N-PORT archives through the engine's own code. No network."""
import io
import json
import os
import sys
import tempfile
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import fo_build as B          # noqa: E402

OLD, NEW, GOOG_A, GOOG_C, SPLIT, OTHER = "12345AB10", "12345AB28", "98765CD10", "98765CD28", "55555EF10", "77777GH10"   # made-up identifiers
FAMILIES = ("Alpha Trust", "Gamma Funds", "Delta Series Trust")
SUB = ["ACCESSION_NUMBER", "FILING_DATE", "REPORT_DATE"]
REG = ["ACCESSION_NUMBER", "REGISTRANT_NAME"]
INFO = ["ACCESSION_NUMBER", "SERIES_NAME", "SERIES_ID", "NET_ASSETS"] + ["%s_FLOW_MON%d" % (k, m) for k in ("SALES", "REINVESTMENT", "REDEMPTION") for m in (1, 2, 3)]
HOLD = ["ACCESSION_NUMBER", "ISSUER_NAME", "ISSUER_CUSIP", "BALANCE", "UNIT", "CURRENCY_VALUE", "PERCENTAGE", "PAYOFF_PROFILE", "ASSET_CAT", "ISSUER_TYPE", "INVESTMENT_COUNTRY"]


def archive(path, subs, regs, infos, holds):
    def table(header, rows):
        return "\n".join("\t".join(str(x) for x in r) for r in [header] + rows) + "\n"
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("SUBMISSION.tsv", table(SUB, subs))
        zf.writestr("REGISTRANT.tsv", table(REG, regs))
        zf.writestr("FUND_REPORTED_INFO.tsv", table(INFO, infos))
        zf.writestr("FUND_REPORTED_HOLDING.tsv", table(HOLD, holds))


def info(acc, name, sid, net, sales=(0, 0, 0), reinvest=(0, 0, 0), redeem=(0, 0, 0)):
    return [acc, name, sid, net] + list(sales) + list(reinvest) + list(redeem)


def stock(acc, name, cusip, shares, value, pct=1.0, payoff="Long", country="US"):
    return [acc, name, cusip, shares, "NS", value, pct, payoff, "EC", "CORP", country]


def other(acc, name, value, cat, issuer="CORP", unit="PA", country="US"):
    return [acc, name, "N/A", value, unit, value, 1.0, "Long", cat, issuer, country]


def make(tmp):
    """Thirty funds hold Exxon in both archives - under its new identifier in the newer one, the old one before."""
    new, old = os.path.join(tmp, "new.zip"), os.path.join(tmp, "old.zip")
    subs_n, regs_n, infos_n, holds_n, subs_o, regs_o, infos_o, holds_o = [], [], [], [], [], [], [], []
    for i in range(30):
        sid = "S%09d" % i
        a_new, a_old = "N-%03d" % i, "O-%03d" % i
        subs_n.append([a_new, "2026-08-25", "30-JUN-2026"])
        subs_o.append([a_old, "2026-05-25", "2026-03-31"])
        regs_n.append([a_new, FAMILIES[i % 3]])
        regs_o.append([a_old, FAMILIES[i % 3]])
        infos_n.append(info(a_new, "Alpha Fund %d" % i, sid, 1e9, sales=(10e6, 20e6, 30e6), reinvest=(1e6, 1e6, 1e6), redeem=(5e6, 5e6, 5e6)))
        infos_o.append(info(a_old, "Alpha Fund %d" % i, sid, 9e8, sales=(4e6, 4e6, 4e6), redeem=(8e6, 8e6, 8e6)))
        holds_n += [stock(a_new, "Exxon Mobil Corp", NEW, 1100, 110000), stock(a_new, "Alphabet Inc Class A", GOOG_A, 500, 100000), stock(a_new, "Splitco Inc", SPLIT, 400, 40000),
                    other(a_new, "US Treasury Note", 3e8, "DBT", "UST"), other(a_new, "Acme 5% 2030", 1e8, "DBT"), other(a_new, "Toyota Motor", 5e7, "EC", unit="NS", country="JP")]
        holds_o += [stock(a_old, "EXXON MOBIL CORPORATION", OLD, 1000, 90000), stock(a_old, "Alphabet Inc", GOOG_A, 500, 90000), stock(a_old, "Splitco Inc", SPLIT, 100, 38000),
                    stock(a_old, "Alphabet Inc", GOOG_C, 50, 9000), other(a_old, "US Treasury Note", 2e8, "DBT", "UST")]
    # an amendment of fund 0 (later filing, same report date) replaces what it amends
    subs_n.append(["N-000-A", "2026-09-01", "30-JUN-2026"])
    regs_n.append(["N-000-A", "Alpha Trust"])
    infos_n.append(info("N-000-A", "Alpha Fund 0", "S%09d" % 0, 1e9, sales=(10e6, 20e6, 30e6), reinvest=(1e6, 1e6, 1e6), redeem=(5e6, 5e6, 5e6)))
    holds_n += [stock("N-000-A", "Exxon Mobil Corp", NEW, 2100, 210000), stock("N-000-A", "Splitco Inc", SPLIT, 400, 40000)]
    # a fund new to the data: it bought nothing; and a line worth more than the whole fund is a slip
    subs_n.append(["N-NEW", "2026-08-20", "2026-05-31"])
    regs_n.append(["N-NEW", "Beta ETF Trust"])
    infos_n.append(info("N-NEW", "Beta Energy ETF", "S999", 5e8, sales=(0, 0, 9e7)))
    holds_n += [stock("N-NEW", "Exxon Mobil Corp", NEW, 5000, 500000), stock("N-NEW", "Otherco", OTHER, 10, 9e9)]
    archive(new, subs_n, regs_n, infos_n, holds_n)
    archive(old, subs_o, regs_o, infos_o, holds_o)
    return new, old


def loaded(tmp):
    new, old = make(tmp)
    db = B.open_db(os.path.join(tmp, "scratch.db"))
    names = {0: {}, 1: {}}
    counts = [B.load_quarter(db, new, 0, names[0]), B.load_quarter(db, old, 1, names[1])]
    holders = {0: {}, 1: {}}
    for q, cusip, n in db.execute("SELECT q, cusip, COUNT(DISTINCT sid) FROM pos GROUP BY q, cusip"):
        holders[q][cusip] = n
    by_cusip = {NEW: "XOM", GOOG_A: "GOOGL", GOOG_C: "GOOG", SPLIT: "SPLT", OLD: "XONA.DE"}      # the reference names the old identifier for a listing abroad
    us = {"XOM", "GOOGL", "GOOG", "SPLT"}
    cmap, joined = B.join_names(holders, names, by_cusip, us)
    unnamed = B.finish(db, cmap)
    return db, counts, cmap, joined, unnamed


def test_groups_and_kinds():
    assert B.group_of("EC", "CORP", "US") == "US stocks" and B.group_of("EC", "CORP", "JP") == "Foreign stocks" and B.group_of("EC", "RF", "US") == "Other funds"
    assert B.group_of("DBT", "UST", "US") == "Treasuries" and B.group_of("DBT", "MUN", "US") == "Municipal bonds" and B.group_of("DBT", "CORP", "US") == "Corporate bonds"
    assert B.group_of("ABS-MBS", "USGSE", "US") == "Agency and GSE" and B.group_of("ABS-O", "CORP", "US") == "Mortgage and asset-backed"
    assert B.group_of("DIR", "", "") == "Derivatives" and B.group_of("STIV", "", "") == "Cash, repo and money funds" and B.group_of("LON", "CORP", "US") == "Loans"
    assert B.kind_of({"US stocks": 80, "Treasuries": 20}) == "Stock" and B.kind_of({"Corporate bonds": 50, "Treasuries": 30, "US stocks": 20}) == "Bond"
    assert B.kind_of({"Other funds": 90, "US stocks": 10}) == "Fund of funds" and B.kind_of({"US stocks": 50, "Treasuries": 50}) == "Mixed"
    assert B.namekey("EXXON MOBIL CORPORATION") == B.namekey("Exxon Mobil Corp") == "EXXONMOBIL" and B.month_back("2026-01-31", 2) == "2025-11"
    assert B.real_cusip(NEW) and not B.real_cusip("000000000") and not B.real_cusip("N/A")


def test_one_filing_a_fund_and_a_slip_set_aside():
    with tempfile.TemporaryDirectory() as tmp:
        db, counts, _cmap, _joined, _unnamed = loaded(tmp)
        assert counts[0]["funds"] == 31 and counts[1]["funds"] == 30 and counts[0]["filings"] == 32
        assert counts[0]["set_aside"] == 1, counts[0]                                   # the line worth eighteen times its fund
        sh = db.execute("SELECT sh FROM pos WHERE q = 0 AND sid = ? AND cusip = ?", ("S%09d" % 0, NEW)).fetchall()
        assert sh == [(2100.0,)], sh                                                    # the amendment stands, what it amends does not
        db.close()


def test_a_changed_identifier_is_joined_by_name_and_two_classes_are_not():
    with tempfile.TemporaryDirectory() as tmp:
        db, _counts, cmap, joined, unnamed = loaded(tmp)
        assert cmap[OLD] == "XOM" and joined == [("XOM", 1, 30)], joined
        assert cmap[GOOG_A] == "GOOGL" and cmap[GOOG_C] == "GOOG"
        assert OTHER not in cmap and 0 not in unnamed                                   # the slip never became a position; nothing is left unnamed
        funds = B.funds_of(db)
        rows = {}
        for sid, q, sh, val, pct in db.execute("SELECT sid, q, sh, val, pct FROM agg WHERE ticker = 'XOM'"):
            r = rows.setdefault(sid, [0.0, 0.0, None, 0.0, 0.0])
            if q == 0:
                r[0], r[1], r[2] = sh, val, pct
            else:
                r[3], r[4] = sh, val
        row, top, buyers, sellers = B.security("XOM", rows, funds, shares_out=1e6)
        assert row["funds"] == 31 and row["funds_b"] == 30 and row["new"] == 0 and row["add"] == 30, row
        assert row["sh"] == 29 * 1100 + 2100 + 5000 and row["out"] == round(100.0 * row["sh"] / 1e6, 2)
        assert abs(row["buy"] - (29 * 100 + 1100) * row["px"]) < 30 and row["sell"] == 0, row     # the fund new to the data bought nothing
        assert top[0][0] == "Beta Energy ETF" and top[0][7] == "first report" and top[0][9] is True and buyers[0][0] == "Alpha Fund 0" and not sellers
        db.close()


def test_a_split_is_read_from_the_holders():
    with tempfile.TemporaryDirectory() as tmp:
        db, _c, _m, _j, _u = loaded(tmp)
        funds = B.funds_of(db)
        rows = {}
        for sid, q, sh, val, pct in db.execute("SELECT sid, q, sh, val, pct FROM agg WHERE ticker = 'SPLT'"):
            r = rows.setdefault(sid, [0.0, 0.0, None, 0.0, 0.0])
            if q == 0:
                r[0], r[1], r[2] = sh, val, pct
            else:
                r[3], r[4] = sh, val
        row, _top, buyers, sellers = B.security("SPLT", rows, funds)
        assert row["split"] == 4.0 and row["buy"] == 0 and row["sell"] == 0 and row["add"] == 0 and not buyers and not sellers, row
        # (shares now, shares before, family, value now, value before): a split leaves a holding worth what it was
        three = lambda a, b, n, va=40000.0, vb=38000.0: [(a, b, FAMILIES[i % 3], va, vb) for i in range(n)]      # noqa: E731
        assert B.split_of(three(100, 100, 20)) is None and B.split_of(three(1, 10, 12)) == 0.1
        assert B.split_of([(1, 10, "One family", 40000.0, 38000.0)] * 12) is None               # one family's funds cut alike: a trade, not a split
        some = three(400, 100, 9) + three(100, 100, 30)                                        # funds report for different month-ends: nine stand either side of it
        assert B.split_of(some) == 4.0 and B.restated(400, 100, 4.0) == 400 and B.restated(100, 100, 4.0) == 100 and B.restated(300, 100, 4.0) == 400
        assert B.split_of(three(400, 100, 5) + three(100, 100, 30)) is None and B.split_of(three(430, 100, 12)) is None
        assert B.split_of(three(150, 100, 20, va=15000.0, vb=10000.0)) is None                  # every index fund half as many shares again at the same price: an offering bought, not a split
        assert B.split_of(three(150, 100, 20, va=10500.0, vb=10000.0)) == 1.5                   # three for two: the share is worth two thirds of what it was
        assert B.split_of(three(125, 100, 20, va=10000.0, vb=10000.0)) is None                  # a quarter more shares is never read as a split
        # found in the third dry run: a stock that split ten for one had risen by half between two funds' reports (KLA), and
        # read as $125bn of buying; a reverse split with a spin-off (Honeywell) does not move the price by its ratio
        assert B.split_of(three(1000, 100, 20, va=15000.0, vb=10000.0)) == 10.0                # ten for one, the holding worth half as much again
        assert B.split_of(three(1000, 100, 20, va=40000.0, vb=10000.0)) is None                # ten times the shares at four times the worth is not a split
        assert B.split_of(three(200, 100, 20, va=15000.0, vb=10000.0)) is None                 # twice the shares, half as much again in worth: bought
        spun = three(50, 100, 20, va=6100.0, vb=10000.0)                                        # half the shares, each worth 1.22 times what it was
        assert B.split_of(spun) is None and B.split_of(spun, changed=True) == 0.5              # ... and a new identifier: a reverse split
        assert B.split_of(three(100, 100, 20), changed=True) is None, "a changed identifier alone is no split"
        assert 1.19 < B.price_band(1.5) < 1.21 and B.price_band(10) == 2.2 and B.price_band(0.5) == B.price_band(2)
        assert B.common_ratio(three(50, 100, 7) + three(100, 100, 3)) == ([(0.5, 7), (1.0, 3)], 10) and B.common_ratio([]) is None
        # a split late in the window stands between few funds' reports: thirty holders with the price to match are enough among a thousand
        late = three(300, 100, 33, va=10500.0, vb=10000.0) + three(100, 100, 900)
        assert B.split_of(late) == 3.0 and B.split_of(three(300, 100, 12, va=10500.0, vb=10000.0) + three(100, 100, 900)) is None
        assert B.split_of(three(50, 100, 33, va=6100.0, vb=10000.0) + three(100, 100, 900), changed=True) is None, "without the price, fifteen in a hundred"
        row2, _t, _b, _s = B.security("SPLT", rows, funds, changed=True)
        assert row2["split"] == 4.0 and "_common" not in row2, "a stock that did not move by billions carries no log line"
        db.close()


def test_a_merger_paid_in_shares_is_not_every_fund_buying():
    """Found in the fourth dry run: Devon paid for Coterra in its own shares, every fund that held both held 1.8 times the
    Devon it had, and Devon read as the seventh most bought stock of the quarter ($9.4bn)."""
    fam = lambda i: FAMILIES[i % 3]                                                             # noqa: E731
    merged = [(180 + i % 5, 100, fam(i), 9000.0, 5000.0) for i in range(40)] + [(100, 100, fam(i), 5000.0, 5000.0) for i in range(8)]
    got = B.every_holder(merged)
    assert got is not None and 1.8 <= got <= 1.84 and B.split_of(merged) is None, got
    assert B.every_holder([(110 + i % 20, 100, fam(i), 1.0, 1.0) for i in range(60)]) is None, "index funds a tenth to a third heavier: buying"
    assert B.every_holder(merged[:12]) is None, "too few holders to say"
    assert B.every_holder([(55, 100, fam(i), 1.0, 1.0) for i in range(30)]) == 0.55
    funds = {"f%d" % i: {"both": True, "registrant": fam(i), "name": "Fund %d" % i, "as_of": "2026-06-30", "etf": False, "kind": "Stock"} for i in range(48)}
    rows = {"f%d" % i: [a, a * 50.0, 1.0, b, b * 50.0] for i, (a, b, _f, _va, _vb) in enumerate(merged)}
    rows["f47"] = [400.0, 20000.0, 1.0, 100.0, 5000.0]                                         # one fund did buy: four times what it had
    row, _top, buyers, _sellers = B.security("DVNX", rows, funds)
    assert row["life"] == B.MORE_SHARES and row["split"] is None and 1.8 <= row["every"] <= 1.84, row
    assert row["buy"] < 0.2 * sum(r[0] - r[3] for r in rows.values()) * 50.0, "the shares every holder received are not bought"
    assert buyers and buyers[0][0] == "Fund 47", "what a fund did beyond that still is"


def test_a_new_listing_and_a_stock_that_is_gone_are_not_buying_or_selling():
    funds = {"S%d" % i: {"both": True, "registrant": FAMILIES[i % 3], "name": "Fund %d" % i, "as_of": "2026-06-30", "etf": False, "kind": "Stock"} for i in range(40)}
    spun = {"S%d" % i: [100.0, 5000.0, 0.5, 0.0, 0.0] for i in range(40)}
    row, top, buyers, sellers = B.security("SPUN", spun, funds)
    assert row["life"] == "new listing" and row["buy"] == 0 and row["new"] == 40 and not buyers and top[0][7] == "new listing" and top[0][6] is None, row
    gone = {"S%d" % i: [0.0, 0.0, None, 100.0, 5000.0] for i in range(40)}
    row, top, buyers, sellers = B.security("GONE", gone, funds)
    assert row["life"] == "gone" and row["sell"] == 0 and row["closed"] == 40 and row["val_b"] == 200000 and not sellers and not top, row
    few = {"S%d" % i: ([100.0, 5000.0, 0.5, 0.0, 0.0] if i < 30 else [100.0, 5000.0, 0.5, 100.0, 4000.0]) for i in range(40)}
    row, _t, buyers, _s = B.security("REAL", few, funds)
    assert row["life"] is None and row["new"] == 30 and row["buy"] == 30 * 5000 and len(buyers) == 30 and buyers[0][6] == 5000, row     # a position opened is worth what the fund reports
    out = {"S%d" % i: ([0.0, 0.0, None, 100.0, 4000.0] if i < 10 else [100.0, 5000.0, 0.5, 100.0, 4000.0]) for i in range(40)}
    row, _t, _b, sellers = B.security("OUT", out, funds)
    assert row["closed"] == 10 and row["sell"] == 10 * 4000 and sellers[0][6] == -4000 and sellers[0][7] == "closed", row


def test_the_census_says_what_is_an_etf_and_what_follows_an_index():
    cols = ["FUND_ID", "FUND_NAME", "SERIES_ID", "AUTHORIZED_SHARES_CNT", "IS_ETF", "IS_ETMF", "IS_INDEX", "IS_FUND_OF_FUND", "IS_TARGET_DATE"]
    with tempfile.TemporaryDirectory() as tmp:
        old, new = os.path.join(tmp, "2025q4_ncen.zip"), os.path.join(tmp, "2026q3_ncen.zip")
        for path, rows in ((old, [["1", "Alpha Fund 3", "S000000003", "5", "N", "N", "N", "N", "N"], ["2", "Beta Energy ETF", "S999", "1", "Y", "N", "Y", "N", "N"]]),
                           (new, [["3", "Alpha Fund 3", "S000000003", "5", "Y", "N", "Y", "N", "N"], ["4", "No series", "", "1", "Y", "N", "Y", "N", "N"]])):
            with zipfile.ZipFile(path, "w") as zf:
                zf.writestr("FUND_REPORTED_INFO.tsv", "\n".join("\t".join(r) for r in [cols] + rows) + "\n")
        known = B.census([old, new])
        assert sorted(known) == ["S000000003", "S999"] and known["S000000003"] == {"etf": True, "classes": 5, "index": True, "fof": False, "target": False}     # its newest filing stands
        assert B.wrapper_of("Alpha Fund 3", "Alpha Trust", known["S000000003"]) == "Fund with an ETF share class" and B.wrapper_of("Beta Energy ETF", "", known["S999"]) == "ETF"
        assert B.wrapper_of("Plain Fund", "Trust", {"etf": False, "classes": 3}) == "Mutual and other funds"
        assert B.wrapper_of("Some ETF", "Trust", None) == "ETF" and B.wrapper_of("Growth Fund", "Trust", None) == "Mutual and other funds"       # not in the census: told by its name
        db, _c, _m, _j, _u = loaded(tmp)
        funds = B.funds_of(db, known)
        assert funds["S000000003"]["wrapper"] == "Fund with an ETF share class" and funds["S000000003"]["index"] == "Index funds" and not funds["S000000003"]["etf"]
        assert funds["S999"]["etf"] and funds["S000000004"]["index"] is None and funds["S000000004"]["wrapper"] == "Mutual and other funds"
        by = {g["name"]: g["funds"] for g in B.flows_by(funds, "wrapper")}
        assert by == {"Mutual and other funds": 29, "Fund with an ETF share class": 1, "ETF": 1} and [g["name"] for g in B.flows_by(funds, "index")] == ["Index funds"]
        db.close()


def test_dollars_in_and_out():
    with tempfile.TemporaryDirectory() as tmp:
        db, _c, _m, _j, _u = loaded(tmp)
        funds = B.funds_of(db)
        f = funds["S%09d" % 3]
        assert f["sales"] == 60e6 and f["reinvest"] == 3e6 and f["redeem"] == 15e6 and f["flow"] == 45e6 and f["months"] == [5e6, 15e6, 25e6] and f["both"], f      # new money: sold less redeemed
        # found on the live page: a fund that began the quarter with almost nothing read "+144,886% of its assets". A flow is held
        # against assets before or after it, whichever is larger: an inflow against assets now, an outflow against assets before
        assert f["flow_pct"] == round(100 * 45e6 / 1e9, 2) and f["kind"] == "Bond" and not f["etf"] and funds["S999"]["etf"] and not funds["S999"]["both"]
        months = {m["month"]: m for m in B.calendar_months(db, B.kinds_of(db))}
        assert sorted(months) == ["2026-01", "2026-02", "2026-03", "2026-04", "2026-05", "2026-06"], sorted(months)
        assert months["2026-04"]["sales"] == 30 * 10e6 and months["2026-04"]["redeem"] == 30 * 5e6 and months["2026-04"]["funds"] == 31
        assert months["2026-05"]["sales"] == 30 * 20e6 + 9e7 and months["2026-05"]["funds"] == 31 and months["2026-02"]["flow"] == 30 * (4e6 - 8e6)
        assert months["2026-03"]["full"] and months["2026-06"]["by_kind"]["Bond"] == 29 * 25e6 and months["2026-06"]["by_kind"]["Stock"] == 25e6 and months["2026-06"]["reinvest"] == 30e6
        kinds = {g["name"]: g for g in B.flows_by(funds, "kind")}
        assert kinds["Bond"]["funds"] == 29 and kinds["Bond"]["flow"] == 29 * 45e6 and kinds["Stock"]["sales"] == 9e7 + 60e6     # fund 0's amendment lists stocks only
        wrap = {g["name"]: g for g in B.flows_by(funds, "wrapper")}
        assert wrap["ETF"]["funds"] == 1 and wrap["Mutual and other funds"]["funds"] == 30
        groups = {g["name"]: g for g in B.holdings_by_group(db, {sid for sid, x in funds.items() if x["both"]})}
        assert groups["Treasuries"]["val"] == 29 * 3e8 and groups["Treasuries"]["before"] == 30 * 2e8 and groups["Treasuries"]["chg_pct"] == 45.0
        assert groups["Foreign stocks"]["val"] == 29 * 5e7 and groups["Corporate bonds"]["val"] == 29 * 1e8
        db.close()


def test_the_documents_carry_no_identifier():
    import lambda_function as L
    with tempfile.TemporaryDirectory() as tmp:
        new, old = make(tmp)
        L.WORK = tmp
        ref = ({NEW: "XOM", GOOG_A: "GOOGL", GOOG_C: "GOOG", SPLIT: "SPLT", OLD: "XONA.DE"},
               {"XOM": {"name": "Exxon Mobil Corporation", "sector": "Energy", "industry": "Oil", "etf": False, "shares_out": 1e6}}, {"XOM", "GOOGL", "GOOG", "SPLT"})
        log = []
        docs, built = L.build([new, old], ref, ({"name": "2026q3_nport.zip"}, {"name": "2026q2_nport.zip"}), "2026-11-30T00:00:00+00:00", log)
        blob = json.dumps(docs)
        for ident in (OLD, NEW, GOOG_A, GOOG_C, SPLIT, OTHER):
            assert ident not in blob, ident
        assert not any(ident in " ".join(log) for ident in (OLD, NEW))
        assert set(docs) >= {L.HEAD_KEY, L.STOCKS_KEY, L.FUNDS_KEY, "data/fund-owners/t/XOM.json"} and built["tickers"] == 4
        head = docs[L.HEAD_KEY]
        assert head["totals"]["funds"] == 31 and head["totals"]["funds_in_both"] == 30 and head["quality"]["joined_by_name"] == ["XOM"]
        assert head["period"]["report_months"] == {"2026-05": 1, "2026-06": 30} and head["registrants"]["in"][0]["flow"] == 450e6 and head["registrants"]["in"][-1]["name"] == "Beta ETF Trust" and head["registrants"]["count"] == 4
        stocks = docs[L.STOCKS_KEY]
        xom = dict(zip(stocks["columns"], next(r for r in stocks["rows"] if r[0] == "XOM")))
        assert xom["n"] == "Exxon Mobil Corporation" and xom["funds"] == 31 and xom["add"] == 30 and xom["new"] == 0
        fund = dict(zip(docs[L.FUNDS_KEY]["columns"], next(r for r in docs[L.FUNDS_KEY]["rows"] if r[0] == "Alpha Fund 3")))
        assert fund["bonds"] == 4e8 and fund["stocks"] > 0 and fund["kind"] == "Bond" and fund["family"] == "Alpha Trust" and fund["flow"] == 45e6
        one = docs["data/fund-owners/t/XOM.json"]
        assert len(one["holders"]) == 31 and one["columns"] == B.HOLDER_COLS and one["summary"]["t"] == "XOM"
        goog = dict(zip(stocks["columns"], next(r for r in stocks["rows"] if r[0] == "GOOG")))
        assert goog["life"] == "gone" and goog["sell"] == 0 and goog["funds"] == 0 and goog["funds_b"] == 30 and [r["t"] for r in head["boards"]["gone"]] == ["GOOG"]
        assert not os.path.exists(os.path.join(tmp, "scratch.db"))


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
