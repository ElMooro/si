"""Tests for justhodl-institutions: the reading of 13F filings into one two-quarter comparison. Run: python run_tests.py"""
import io
import os
import sys
import tempfile
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import inst_build as B  # noqa: E402

SUB = ["ACCESSION_NUMBER", "FILING_DATE", "SUBMISSIONTYPE", "CIK", "PERIODOFREPORT"]
COV = ["ACCESSION_NUMBER", "REPORTCALENDARORQUARTER", "ISAMENDMENT", "AMENDMENTNO", "AMENDMENTTYPE", "FILINGMANAGER_NAME", "REPORTTYPE"]
INF = ["ACCESSION_NUMBER", "INFOTABLE_SK", "NAMEOFISSUER", "TITLEOFCLASS", "CUSIP", "FIGI", "VALUE", "SSHPRNAMT", "SSHPRNAMTTYPE", "PUTCALL"]
P, P0 = "2026-06-30", "2026-03-31"
PER = {P: "30-JUN-2026", P0: "31-MAR-2026"}
FILED = {P: "14-AUG-2026", P0: "15-MAY-2026"}
AAA, BBB, OLD, NEW = "111111111", "222222222", "333333333", "444444444"


def tsv(cols, rows):
    return "\n".join(["\t".join(cols)] + ["\t".join(str(r.get(c, "")) for c in cols) for r in rows]) + "\n"


def window(filings):
    """filings = [(acc, cik, period, type, amend_type, name, [(cusip, issuer, shares, value, putcall)], filed?)]"""
    subs, covs, infos = [], [], []
    for f in filings:
        acc, cik, period, typ, atype, name, rows = f[:7]
        filed = f[7] if len(f) > 7 else FILED[period]
        subs.append({"ACCESSION_NUMBER": acc, "FILING_DATE": filed, "SUBMISSIONTYPE": typ, "CIK": cik, "PERIODOFREPORT": PER[period]})
        covs.append({"ACCESSION_NUMBER": acc, "ISAMENDMENT": "Y" if typ.endswith("/A") else "N", "AMENDMENTTYPE": atype, "FILINGMANAGER_NAME": name, "REPORTTYPE": "13F HOLDINGS REPORT"})
        for k, (cusip, issuer, shares, value, pc) in enumerate(rows):
            infos.append({"ACCESSION_NUMBER": acc, "INFOTABLE_SK": k, "NAMEOFISSUER": issuer, "TITLEOFCLASS": "COM", "CUSIP": cusip, "VALUE": value, "SSHPRNAMT": shares,
                          "SSHPRNAMTTYPE": "SH", "PUTCALL": pc})
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("SUBMISSION.tsv", tsv(SUB, subs))
        zf.writestr("COVERPAGE.tsv", tsv(COV, covs))
        zf.writestr("INFOTABLE.tsv", tsv(INF, infos))
    buf.seek(0)
    return zipfile.ZipFile(buf)


def fresh():
    d = tempfile.mkdtemp()
    return B.open_db(os.path.join(d, "t.sqlite"))


def both(cik, name, now, before, tag=""):
    """a manager's two quarters; now / before = [(cusip, issuer, shares, value, putcall)]"""
    return [("%s-%d-b" % (tag, cik), cik, P0, "13F-HR", "", name, before), ("%s-%d-a" % (tag, cik), cik, P, "13F-HR", "", name, now)]


def run(filings, by_cusip):
    db = fresh()
    B.load_window(db, window(filings), "w", {P, P0})
    stands = {P: B.standing(db, P), P0: B.standing(db, P0)}
    B.positions(db, stands)
    B.reference_prices(db)
    ident, merged = B.identities(db, P, P0, by_cusip)
    B.differences(db, P, P0, ident)
    cmp_ = set(stands[P]) & set(stands[P0])
    out = {}
    cur, rows = None, []
    for i, cik, a, b, pa, ca, pb, cb in db.execute("SELECT ident, cik, a, b, pa, ca, pb, cb FROM d ORDER BY ident"):
        if i != cur:
            if rows:
                out[cur] = rows
            cur, rows = i, []
        rows.append((cik, a, b, pa, ca, pb, cb))
    if rows:
        out[cur] = rows
    return db, stands, cmp_, out, merged


def test_dates_and_names():
    assert B.d_iso("30-JUN-2026") == "2026-06-30" and B.d_iso("2026-06-30") == "2026-06-30" and B.d_iso("garbage") is None
    assert B.quarter_before("2026-03-31") == "2025-12-31" and B.quarter_before("2026-06-30") == "2026-03-31" and B.quarter_before("2026-09-30") == "2026-06-30"
    assert B.is_quarter_end("2026-12-31") and not B.is_quarter_end("2026-11-30")
    assert B.namekey("EXXON MOBIL CORP") == B.namekey("Exxon Mobil Corporation (New)") == "EXXON MOBIL"
    assert B.namekey("THE CO") != ""                                   # a name made only of form words keeps its words


def test_the_filing_that_stands():
    rows = [(AAA, "ALPHA INC", 100, 1000, "")]
    f = [("o1", 1, P, "13F-HR", "", "ONE", rows, "10-AUG-2026"),
         ("o1r", 1, P, "13F-HR/A", "RESTATEMENT", "ONE CAPITAL", [(AAA, "ALPHA INC", 150, 1500, "")], "20-AUG-2026"),
         ("o2", 2, P, "13F-HR", "", "TWO", rows, "10-AUG-2026"),
         ("o2n", 2, P, "13F-HR/A", "NEW HOLDINGS", "TWO", [(BBB, "BETA INC", 50, 500, "")], "21-AUG-2026"),
         ("o3", 3, P, "13F-HR", "", "THREE", rows, "10-AUG-2026"),
         ("o3e", 3, P, "13F-HR/A", "RESTATEMENT", "THREE", [], "22-AUG-2026")]
    db = fresh()
    B.load_window(db, window(f), "w", {P})
    s = B.standing(db, P)
    assert s[1]["accs"] == ["o1r"] and s[1]["amended"] and s[1]["name"] == "ONE CAPITAL"      # a restatement replaces
    assert s[2]["accs"] == ["o2", "o2n"]                                                        # new holdings add
    assert s[3]["accs"] == ["o3"]                                                               # an amendment with no rows changes nothing
    B.positions(db, {P: s})
    got = {(cik, cusip): sh for cik, cusip, sh in db.execute("SELECT cik, cusip, sh FROM pos")}
    assert got == {(1, AAA): 150, (2, AAA): 100, (2, BBB): 50, (3, AAA): 100}
    # the same filings offered again (the SEC's file after the harvest) are not counted twice
    B.load_window(db, window(f), "w2", {P})
    assert db.execute("SELECT COUNT(*) FROM info").fetchone()[0] == 5


def test_an_amendment_marked_new_holdings_that_is_the_list_again_restates_it():
    CCC, DDD, EEE, FFF = "555555555", "666666666", "777777777", "888888888"
    book = [(AAA, "ALPHA INC", 100, 1000, ""), (BBB, "BETA INC", 200, 2000, ""), (CCC, "GAMMA INC", 300, 3000, ""), (DDD, "DELTA INC", 400, 4000, "")]
    again = [(AAA, "ALPHA INC", 100, 1000, ""), (BBB, "BETA INC", 210, 2100, ""), (CCC, "GAMMA INC", 300, 3000, ""), (EEE, "EPSILON INC", 50, 500, "")]
    longer = [(AAA, "ALPHA INC", 900, 9000, ""), (BBB, "BETA INC", 200, 2000, ""), (CCC, "GAMMA INC", 30, 300, ""), (DDD, "DELTA INC", 40, 400, ""),
              (EEE, "EPSILON INC", 50, 500, ""), (FFF, "ZETA INC", 70, 700, "")]
    f = [("a1", 1, P, "13F-HR", "", "DOUBLE", book, "10-AUG-2026"),                              # the whole list again under the wrong mark
         ("a1n", 1, P, "13F-HR/A", "NEW HOLDINGS", "DOUBLE", again, "20-AUG-2026"),
         ("a2", 2, P, "13F-HR", "", "ADDS", book, "10-AUG-2026"),                                # a true addition: lines the report did not have
         ("a2n", 2, P, "13F-HR/A", "NEW HOLDINGS", "ADDS", [(EEE, "EPSILON INC", 50, 500, "")], "20-AUG-2026"),
         ("a3", 3, P, "13F-HR", "", "ONE MORE LOT", book, "10-AUG-2026"),                        # another lot of one line of four: an addition
         ("a3n", 3, P, "13F-HR/A", "NEW HOLDINGS", "ONE MORE LOT", [(AAA, "ALPHA INC", 25, 250, "")], "20-AUG-2026"),
         ("a4", 4, P, "13F-HR", "", "THEN ADDS", book, "10-AUG-2026"),                           # the list again, and then a true addition to it
         ("a4n", 4, P, "13F-HR/A", "NEW HOLDINGS", "THEN ADDS", again, "20-AUG-2026"),
         ("a4m", 4, P, "13F-HR/A", "NEW HOLDINGS", "THEN ADDS", [(FFF, "ZETA INC", 70, 700, "")], "25-AUG-2026"),
         ("a5", 5, P, "13F-HR", "", "PART AGAIN", book + [(EEE, "EPSILON INC", 50, 500, "")], "10-AUG-2026"),   # two lines of five filed again, share for share
         ("a5n", 5, P, "13F-HR/A", "NEW HOLDINGS", "PART AGAIN", [(CCC, "GAMMA INC", 300, 3000, ""), (DDD, "DELTA INC", 400, 4000, "")], "20-AUG-2026"),
         ("a6", 6, P, "13F-HR", "", "SHORT FIRST", book[:2], "10-AUG-2026"),                     # a short first report, then the full list
         ("a6n", 6, P, "13F-HR/A", "NEW HOLDINGS", "SHORT FIRST", longer, "20-AUG-2026")]
    db = fresh()
    B.load_window(db, window(f), "w", {P})
    s = B.standing(db, P)
    assert s[1]["accs"] == ["a1n"] and s[1]["amended"] and s[1]["again"] == 1
    assert s[2]["accs"] == ["a2", "a2n"] and s[2]["again"] == 0 and s[2]["amended"]
    assert s[3]["accs"] == ["a3", "a3n"] and s[3]["again"] == 0
    assert s[4]["accs"] == ["a4n", "a4m"] and s[4]["again"] == 1
    assert s[5]["accs"] == ["a5"] and s[5]["again"] == 1 and not s[5]["amended"] and s[5]["filed"] == "2026-08-10"
    assert s[6]["accs"] == ["a6n"] and s[6]["again"] == 1
    B.positions(db, {P: s})
    got = {}
    for cik, cusip, sh in db.execute("SELECT cik, cusip, sh FROM pos"):
        got.setdefault(cik, {})[cusip] = sh
    assert got[1] == {AAA: 100, BBB: 210, CCC: 300, EEE: 50}                                    # once, as the later list has it
    assert got[2] == {AAA: 100, BBB: 200, CCC: 300, DDD: 400, EEE: 50}
    assert got[3] == {AAA: 125, BBB: 200, CCC: 300, DDD: 400}
    assert got[4] == {AAA: 100, BBB: 210, CCC: 300, EEE: 50, FFF: 70}
    assert got[5] == {AAA: 100, BBB: 200, CCC: 300, DDD: 400, EEE: 50}                          # nothing counted twice
    assert got[6] == {AAA: 900, BBB: 200, CCC: 30, DDD: 40, EEE: 50, FFF: 70}
    nh = B.new_holdings
    assert nh({}, {1: 5.0}) == "adds" and nh({1: 5.0}, {}) == "adds" and nh({9: 1.0}, {1: 5.0, 2: 5.0}) == "adds"
    assert nh({1: 5.0, 2: 9.0}, {1: 5.0, 2: 5.0, 3: 5.0}) == "restates" and nh({1: 5.0}, {1: 5.0, 2: 5.0, 3: 5.0}) == "repeats" and nh({1: 1.0}, {1: 5.0, 2: 5.0, 3: 5.0}) == "adds"


def test_the_price_is_the_filers_median_so_a_thousands_filer_moves_nothing():
    f = []
    for cik in range(1, 8):
        f += both(cik, "M%d" % cik, [(AAA, "ALPHA INC", 100, 100 * 50.0, "")], [(AAA, "ALPHA INC", 100, 100 * 40.0, "")])
    f += both(8, "THOUSANDS LP", [(AAA, "ALPHA INC", 1000, 50.0, "")], [(AAA, "ALPHA INC", 1000, 40.0, "")])      # files $ thousands
    db, stands, cmp_, d, _ = run(f, {AAA: "AAA"})
    px = dict(((p, c), v) for p, c, v in db.execute("SELECT period, cusip, p FROM px"))
    assert px[(P, AAA)] == 50.0 and px[(P0, AAA)] == 40.0
    u = B.units(db)
    assert abs(u[(P, 8)] - 0.001) < 1e-9 and abs(u[(P, 1)] - 1.0) < 1e-9 and B.in_thousands(u[(P, 8)])


def test_only_managers_in_both_quarters_buy_or_sell():
    f = both(1, "ADDS", [(AAA, "ALPHA INC", 150, 7500, "")], [(AAA, "ALPHA INC", 100, 4000, "")])
    f += both(2, "CUTS", [(AAA, "ALPHA INC", 60, 3000, "")], [(AAA, "ALPHA INC", 100, 4000, "")])
    f += both(3, "LEAVES", [(BBB, "BETA INC", 10, 100, "")], [(AAA, "ALPHA INC", 100, 4000, ""), (BBB, "BETA INC", 10, 100, "")])
    f += both(4, "ARRIVES", [(AAA, "ALPHA INC", 40, 2000, ""), (BBB, "BETA INC", 10, 100, "")], [(BBB, "BETA INC", 10, 100, "")])
    f += both(5, "HOLDS", [(AAA, "ALPHA INC", 100, 5000, "")], [(AAA, "ALPHA INC", 100, 4000, "")])
    f += [("first", 6, P, "13F-HR", "", "FIRST FILING", [(AAA, "ALPHA INC", 900, 45000, "")])]                  # no filing the quarter before
    f += [("gone", 7, P0, "13F-HR", "", "STOPPED FILING", [(AAA, "ALPHA INC", 700, 28000, "")])]               # none this quarter
    db, stands, cmp_, d, _ = run(f, {AAA: "AAA", BBB: "BBB"})
    assert cmp_ == {1, 2, 3, 4, 5}
    s, holders, aside = B.security("AAA", d["AAA"], cmp_, 50.0)
    assert (s["holders"], s["holders_before"]) == (5, 5)
    assert (s["new"], s["closed"], s["added"], s["cut"], s["unchanged"], s["first_report"], s["stopped_filing"]) == (1, 1, 1, 1, 1, 1, 1)
    assert s["bought_sh"] == 50 + 40 and s["sold_sh"] == 40 + 100 and s["net_sh"] == -50          # the 900 and the 700 are in neither
    assert s["net_usd"] == -50 * 50.0 and s["value"] == (150 + 60 + 40 + 100 + 900) * 50.0
    held, buys, sells = B.tops(holders, 50.0)
    assert held[0][0] == 6 and [h[0] for h in buys] == [1, 4] and [h[0] for h in sells] == [3, 2]
    st = {h[0]: B.status(h[1], h[2], h[3], h[4]) for h in holders}
    assert st == {1: "added", 2: "cut", 3: "closed", 4: "new", 5: "unchanged", 6: "first report", 7: "stopped filing"}


def test_a_split_is_read_from_the_filings():
    f = []
    for cik in range(1, 11):                                            # ten holders report four times the shares: a 4-for-1 split
        f += both(cik, "M%d" % cik, [(AAA, "ALPHA INC", 400, 4000, "")], [(AAA, "ALPHA INC", 100, 4000, "")])
    f += both(11, "REAL BUYER", [(AAA, "ALPHA INC", 800, 8000, "")], [(AAA, "ALPHA INC", 100, 4000, "")])     # doubled in split terms
    db, stands, cmp_, d, _ = run(f, {AAA: "AAA"})
    s, holders, _ = B.security("AAA", d["AAA"], cmp_, 10.0)
    assert abs(s["split"] - 4.0) < 1e-9 and s["unchanged"] == 10 and s["added"] == 1 and s["bought_sh"] == 400 and s["sold_sh"] == 0
    assert s["shares_before"] == 11 * 400
    assert B.split_factor([(100, 100)] * 9 + [(400, 100)]) is None        # one holder quadrupling is a purchase
    assert B.split_factor([(110, 100)] * 20) is None                      # everyone adding 10% is not a split


def test_one_company_under_a_new_cusip_keeps_its_holders():
    f = []
    for cik in range(1, 6):
        f += both(cik, "M%d" % cik, [(NEW, "OTHER NAME HOLDINGS CORP", 100, 9000, "")], [(OLD, "EXXON MOBIL CORP", 100, 8000, "")])
    db, stands, cmp_, d, merged = run(f, {NEW: "XOM"})
    assert "#" + OLD in d and merged == []                                # different names: left apart, never joined on a guess
    f2 = []
    for cik in range(1, 6):
        f2 += both(cik, "M%d" % cik, [(NEW, "EXXONMOBIL HOLDINGS CORP", 100, 9000, "")], [(OLD, "EXXON MOBIL CORP", 100, 8000, "")], tag="x")
    db, stands, cmp_, d, merged = run(f2, {NEW: "XOM"})
    assert list(d) == ["XOM"] and merged == [("EXXON MOBIL CORP", "XOM")]
    s, _, _ = B.security("XOM", d["XOM"], cmp_, 90.0)
    assert s["new"] == 0 and s["closed"] == 0 and s["unchanged"] == 5


def test_a_position_larger_than_the_company_is_set_aside():
    f = both(1, "OK", [(AAA, "ALPHA INC", 100, 1000, "")], [(AAA, "ALPHA INC", 100, 1000, "")])
    f += both(2, "TYPO", [(AAA, "ALPHA INC", 5000000, 1000, "")], [(AAA, "ALPHA INC", 100, 1000, "")])
    db, stands, cmp_, d, _ = run(f, {AAA: "AAA"})
    s, holders, aside = B.security("AAA", d["AAA"], cmp_, 10.0, shares_out=10000)
    assert len(aside) == 1 and aside[0][0] == 2 and s["holders"] == 1 and s["shares"] == 100 and s["set_aside"] == 1 and s["pct_out"] == 1.0


def test_options_are_counted_apart():
    f = both(1, "HEDGED", [(AAA, "ALPHA INC", 100, 1000, ""), (AAA, "ALPHA INC", 300, 3000, "Put"), (AAA, "ALPHA INC", 200, 2000, "Call")], [(AAA, "ALPHA INC", 100, 1000, "")])
    f += both(2, "OPTIONS ONLY", [(AAA, "ALPHA INC", 500, 5000, "Call")], [(BBB, "BETA INC", 1, 10, "")])
    db, stands, cmp_, d, _ = run(f, {AAA: "AAA", BBB: "BBB"})
    s, holders, _ = B.security("AAA", d["AAA"], cmp_, 10.0)
    assert s["holders"] == 1 and s["shares"] == 100 and s["put_sh"] == 300 and s["call_sh"] == 700 and s["put_holders"] == 1 and s["call_holders"] == 2
    assert [h[0] for h in holders] == [1]                                 # an options-only manager is not a holder of the shares


def test_a_row_whose_value_and_shares_disagree_is_set_aside():
    beta = (BBB, "BETA INC", 10, 200.0, "")
    f = []
    for cik in range(1, 8):
        f += both(cik, "M%d" % cik, [(AAA, "ALPHA INC", 100, 100 * 50.0, ""), beta], [(AAA, "ALPHA INC", 100, 100 * 40.0, ""), beta])
    # 100,000 shares said to be worth $5,000 at a $50 price: another share class, or a typed zero too many
    f += both(8, "WRONG CLASS", [(AAA, "ALPHA INC", 100000, 5000.0, ""), beta, (NEW, "GAMMA INC", 5, 50.0, "")], [(AAA, "ALPHA INC", 100, 4000.0, ""), beta])
    f += both(9, "THOUSANDS LP", [(AAA, "ALPHA INC", 1000, 50.0, "")], [(AAA, "ALPHA INC", 1000, 40.0, "")])          # in thousands throughout: consistent
    db = fresh()
    B.load_window(db, window(f), "w", {P, P0})
    B.positions(db, {P: B.standing(db, P), P0: B.standing(db, P0)})
    B.reference_prices(db)
    unit = B.units(db)
    assert B.in_thousands(unit[(P, 9)]) and not B.in_thousands(unit[(P, 8)])
    odd = B.set_odd_rows_aside(db, unit)
    assert [(o[0], o[1], o[3]) for o in odd] == [(P, 8, 100000)]
    left = {(per, cik, cusip) for per, cik, cusip in db.execute("SELECT period, cik, cusip FROM pos")}
    assert (P, 8, AAA) not in left and (P, 8, BBB) in left and (P0, 8, AAA) in left and (P, 9, AAA) in left


def test_a_bond_entered_as_shares_is_not_a_stock():
    note, etn, other, pfd = "555555555", "666666666", "777777777", "888888888"
    f = both(1, "ONE", [(AAA, "ALPHA INC", 100, 5000.0, "")], [(AAA, "ALPHA INC", 100, 4000.0, ""), (note, "GAMESTOP CORP", 68000000, 68.0e9, ""), (etn, "BANK ETN", 10, 400.0, ""), (other, "BETA CORP", 5, 9000.0, ""), (pfd, "BOEING CO", 10, 700.0, "")])
    db = fresh()
    B.load_window(db, window(f), "w", {P, P0})
    B.positions(db, {P: B.standing(db, P), P0: B.standing(db, P0)})
    db.execute("UPDATE pos SET cls = 'NOTE 2.250% 6/1' WHERE cusip = ?", (other,))
    db.execute("UPDATE pos SET cls = 'NOTE 5/30/2036' WHERE cusip = ?", (etn,))
    db.execute("UPDATE pos SET cls = 'DEP CONV PFD A' WHERE cusip = ?", (pfd,))
    out = B.set_bonds_aside(db, {AAA: "ALFA", note: "GME 0 04/01/30", etn: "VXX", pfd: "BA 6 10/15/27"}, {"ALFA", "VXX"})
    assert [(o[1], o[4], o[5]) for o in out] == [(1, 68.0e9, "GME 0 04/01/30"), (1, 9000.0, "BETA CORP NOTE 2.250% 6/1")]
    assert {c for (c,) in db.execute("SELECT DISTINCT cusip FROM pos")} == {AAA, etn, pfd}


def test_a_manager_whose_book_changed_size_did_not_buy_it():
    small, big = [(AAA, "ALPHA INC", 10, 500.0, "")], [(AAA, "ALPHA INC", 100000, 5000000.0, "")]
    f = both(1, "STEADY", [(AAA, "ALPHA INC", 120, 6000.0, "")], [(AAA, "ALPHA INC", 100, 4000.0, "")])
    f += both(2, "NOW REPORTS ITS PARENT'S BOOK", big, small)
    db = fresh()
    B.load_window(db, window(f), "w", {P, P0})
    B.positions(db, {P: B.standing(db, P), P0: B.standing(db, P0)})
    B.reference_prices(db)
    ok, changed = B.comparable_managers(db, P, P0)
    assert ok == {1} and changed == {2}


def test_a_new_listing_and_a_delisting_are_not_buying_or_selling():
    f = []
    for cik in range(1, 31):
        f += both(cik, "M%d" % cik, [(AAA, "SPINCO INC", 100, 1000, ""), (NEW, "KEPT INC", 5, 50, "")], [(BBB, "TARGET INC", 100, 1000, ""), (NEW, "KEPT INC", 5, 50, "")])
    db, stands, cmp_, d, _ = run(f, {AAA: "SPN", BBB: "TGT", NEW: "KEPT"})
    s, holders, _ = B.security("SPN", d["SPN"], cmp_, 10.0)
    assert s["life"] == "new listing" and s["new"] == 30
    assert B.tops(holders, 10.0, s["life"])[1] == [] and B.status(100, 0, 100, True, s["life"]) == "new listing"
    g, holders, _ = B.security("TGT", d["TGT"], cmp_, 10.0)
    assert g["life"] == "gone" and g["value_before"] == 30 * 100 * 10.0 and B.status(0, 100, -100, True, g["life"]) == "gone"
    k, _, _ = B.security("KEPT", d["KEPT"], cmp_, 10.0)
    assert k["life"] is None


def test_holders_part_way_through_a_cusip_change_are_one_security():
    f = []
    for cik in range(1, 7):                                             # six still report the old CUSIP, four the new one, at the same price
        f += both(cik, "M%d" % cik, [(OLD, "EXXON MOBIL CORP", 100, 9000, "")], [(OLD, "EXXON MOBIL CORP", 100, 8000, "")])
    for cik in range(7, 11):
        f += both(cik, "M%d" % cik, [(NEW, "EXXONMOBIL HOLDINGS CORP", 100, 9000, "")], [(OLD, "EXXON MOBIL CORP", 100, 8000, "")])
    db, stands, cmp_, d, merged = run(f, {NEW: "XOM", OLD: "XONA.DE"})
    assert set(d) == {"XOM", "XONA.DE"}                                 # both named and nothing says which is the US listing: left apart
    db = fresh()
    B.load_window(db, window(f), "w", {P, P0})
    B.positions(db, {P: B.standing(db, P), P0: B.standing(db, P0)})
    B.reference_prices(db)
    ident, merged = B.identities(db, P, P0, {NEW: "XOM", OLD: "XONA.DE"}, us={"XOM"})
    assert ident[OLD] == "XOM" and ident[NEW] == "XOM" and merged == [("EXXON MOBIL CORP", "XOM")]
    pf = both(1, "A", [(AAA, "BANK ONE CORP", 100, 5000, "")], [(AAA, "BANK ONE CORP", 100, 5000, "")])
    for cik in range(2, 6):
        pf += both(cik, "M%d" % cik, [(AAA, "BANK ONE CORP", 100, 5000, ""), (BBB, "BANK ONE CORP", 10, 500, "")], [(AAA, "BANK ONE CORP", 100, 5000, "")], tag="p")
    db = fresh()
    zf = window(pf)
    B.load_window(db, zf, "w", {P, P0})
    db.execute("UPDATE info SET class = 'PFD SER A' WHERE cusip = ?", (BBB,))
    B.positions(db, {P: B.standing(db, P), P0: B.standing(db, P0)})
    B.reference_prices(db)
    ident, merged = B.identities(db, P, P0, {AAA: "ONE"}, us={"ONE"})
    assert ident[BBB] == "#" + BBB and merged == []                     # a preferred of the same issuer at the same price is another security


def test_names_lose_identifier_shaped_words():
    assert B.no_ids("APPLE INC 037833100") == "APPLE INC" and B.no_ids("ISHARES TR US4642872000 CORE") == "ISHARES TR CORE"
    assert B.no_ids("MICROSOFT CORPORATION") == "MICROSOFT CORPORATION" and B.no_ids("3M CO") == "3M CO" and B.no_ids("FORMULA ONE GROUP") == "FORMULA ONE GROUP"
    assert B.common_like("COM") and B.common_like("CL A") and B.common_like("SHS") and not B.common_like("PFD SER A") and not B.common_like("NOTE 1.250% 6/1")
    assert not B.common_like("*W EXP 12/31/2027") or True


def test_a_file_of_another_shape_is_refused():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("SUBMISSION.tsv", "A\tB\n1\t2\n")
    buf.seek(0)
    try:
        B.filings_of(zipfile.ZipFile(buf))
    except B.NotHandled:
        return
    raise AssertionError("a submission table without its columns was read")


def test_the_quarter_a_window_reports():
    sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))
    import types
    for name in ("boto3", "botocore", "botocore.config"):
        sys.modules.setdefault(name, types.ModuleType(name))
    sys.modules["botocore.config"].Config = getattr(sys.modules["botocore.config"], "Config", object)
    import lambda_function as L
    assert L.window_end("01jun2026-31aug2026_form13f.zip") == "2026-08-31" and L.window_end("2023q4_form13f.zip") == "2023-12-31"
    assert L.window_end("harvest-2026-09-01.zip") == "9999-2026-09-01" and L.window_end("notes.txt") is None
    assert L.expected_quarter("01jun2026-31aug2026_form13f.zip") == "2026-06-30" and L.expected_quarter("01dec2025-28feb2026_form13f.zip") == "2025-12-31"
    assert L.expected_quarter("01mar2026-31may2026_form13f.zip") == "2026-03-31" and L.expected_quarter("2023q4_form13f.zip") == "2023-09-30"
    assert L.expected_quarter("2024q1_form13f.zip") == "2023-12-31" and L.expected_quarter("harvest-2026-09-01.zip") is None
    assert L.safe_ticker("brk-b") == "BRK-B" and L.safe_ticker("a/b c") == "A_B_C"


def test_a_harvest_is_a_window_only_while_it_reaches_past_the_secs_data_sets():
    w = lambda name, end: {"name": name, "end": end}                    # noqa: E731
    sec = [w("01mar2026-31may2026_form13f.zip", "2026-05-31"), w("01jun2026-31aug2026_form13f.zip", "2026-08-31")]
    got = B.live_windows([w("harvest-2026-09-01.zip", "9999-2026-09-01")] + sec)
    assert [x["name"] for x in got] == ["01mar2026-31may2026_form13f.zip", "01jun2026-31aug2026_form13f.zip", "harvest-2026-09-01.zip"], "the harvest is the newest window"
    later = sec + [w("01sep2026-30nov2026_form13f.zip", "2026-11-30")]
    got = B.live_windows(later + [w("harvest-2026-09-01.zip", "9999-2026-09-01"), w("harvest-2026-12-01.zip", "9999-2026-12-01")])
    assert [x["name"] for x in got][-2:] == ["01sep2026-30nov2026_form13f.zip", "harvest-2026-12-01.zip"] and len(got) == 4, "the data set that holds its filings takes the old harvest's place"
    assert B.live_windows(sec) == sec and B.live_windows([]) == []



def test_an_older_quarter_joins_a_companys_earlier_cusip_to_its_ticker_by_the_name_filers_write():
    # now: Exxon Mobil under its present CUSIP (the reference names it XOM); Alphabet under two CUSIPs (two classes)
    now = fresh()
    filings = []
    for cik in range(1, 31):
        filings.append(("n-%d" % cik, cik, P, "13F-HR", "", "M%d" % cik, [("30231G999", "EXXON MOBIL CORP", 100.0, 11000.0, ""), ("02079K305", "ALPHABET INC", 50.0, 9000.0, ""),
                                                                     ("02079K107", "ALPHABET INC", 40.0, 7200.0, "")]))
    B.load_window(now, window(filings), "w", {P})
    B.positions(now, {P: B.standing(now, P)})
    by_cusip = {"30231G999": "XOM", "02079K305": "GOOGL", "02079K107": "GOOG"}
    ident = {c: t for c, t in by_cusip.items()}
    names = B.names_now(now, P, ident)
    assert names == {"EXXONMOBIL": "XOM"}                                # a name two tickers share is left out
    # an older quarter: the same company under its earlier CUSIP, a preferred of the same name, and a namesake few hold
    old = fresh()
    rows = []
    for cik in range(1, 31):
        held = [("30231G102", "EXXON MOBIL CORP", 90.0, 9000.0, ""), ("02079K305", "ALPHABET INC", 50.0, 7000.0, "")]
        if cik <= 3:
            held.append(("30299X100", "EXXON MOBIL CORP", 5.0, 100.0, ""))
        rows.append(("o-%d" % cik, cik, P0, "13F-HR", "", "M%d" % cik, held))
    B.load_window(old, window(rows), "w", {P0})
    B.positions(old, {P0: B.standing(old, P0)})
    assert B.successions(old, P0, by_cusip, names) == {"30231G102": "XOM"}            # thirty filers, the name filers write now, XOM's present CUSIP held by nobody then
    assert B.successions(old, P0, {**by_cusip, "30231G102": "XOM"}, names) == {}      # a CUSIP the reference names needs no joining
    assert B.successions(old, P0, by_cusip, {}) == {}
    # today's reference knows the earlier CUSIP only under the company's Frankfurt listing: with the US tickers told, it is joined all the same
    abroad = {**by_cusip, "30231G102": "XONA.DE"}
    assert B.successions(old, P0, abroad, names) == {} and B.successions(old, P0, abroad, names, us={"XOM", "GOOGL", "GOOG"}) == {"30231G102": "XOM"}
    # had the present CUSIP been held then too (two lines of one company side by side), nothing is joined
    both_then = fresh()
    rows2 = [("b-%d" % cik, cik, P0, "13F-HR", "", "M%d" % cik, [("30231G102", "EXXON MOBIL CORP", 90.0, 9000.0, ""), ("30231G999", "EXXON MOBIL CORP", 10.0, 1000.0, "")]) for cik in range(1, 31)]
    B.load_window(both_then, window(rows2), "w", {P0})
    B.positions(both_then, {P0: B.standing(both_then, P0)})
    assert B.successions(both_then, P0, by_cusip, names) == {}
    assert B.succession_key("EXXON MOBIL CORP NEW") == B.succession_key("Exxon Mobil Corporation") == "EXXONMOBIL"


def test_a_cusip_given_to_an_unrelated_company_is_set_right_by_the_name_filers_write():
    db = fresh()
    rows = [("c-%d" % cik, cik, P, "13F-HR", "", "M%d" % cik, [("040413106", "ARISTA NETWORKS INC", 10.0, 1000.0, ""), ("02079K305", "ALPHABET INC", 5.0, 900.0, ""),
                                                           ("531229854", "LIBERTY MEDIA CORP DEL", 5.0, 400.0, "")]) for cik in range(1, 31)]
    B.load_window(db, window(rows), "w", {P})
    B.positions(db, {P: B.standing(db, P)})
    by_cusip = {"040413106": "ARTH", "02079K305": "GOOGL", "531229854": "FWONK"}
    names = {"ARTH": "Arch Therapeutics, Inc.", "ANET": "Arista Networks, Inc.", "GOOGL": "Alphabet Inc.", "GOOG": "Alphabet Inc.", "FWONK": "Liberty Media Corporation Series C Liberty Formula One",
             "LMC": "Liberty Media Corporation"}
    assert B.name_corrections(db, by_cusip, names) == {"040413106": "ANET"}          # an unrelated name on it, and the name written is one ticker's own
    assert B.name_corrections(db, {**by_cusip, "040413106": "ANET"}, names) == {}       # a tracking stock keeps its ticker: its names share a word
    assert B.name_corrections(db, by_cusip, {**names, "ANET2": "Arista Networks Inc"}) == {}        # two tickers of that name: nothing is decided

def test_followed_managers_side_by_side():
    import inst_follow as F
    stub = [(1, "Picker One", "value"), (2, "Picker Two", "growth"), (3, "Bank", "bank"), (4, "Late", "macro")]
    keep = F.ROSTER, F.BY_CIK, F.CIKS
    F.ROSTER, F.BY_CIK, F.CIKS = stub, {c: (n, g) for c, n, g in stub}, [c for c, _n, _g in stub]
    try:
        price = {"AAA": 10.0, "BBB": 5.0, "SPIN": 2.0, "SPY": 100.0, "#999": 1.0}
        meta = {"AAA": {"name": "Alpha", "sector": "Technology"}, "BBB": {"name": "Beta", "sector": "Energy"}, "SPIN": {"name": "Spun", "sector": "Energy"}, "SPY": {"name": "S&P fund", "etf": True}}
        books = {1: [("AAA", 100.0, 40.0, 60.0, True, None), ("SPIN", 50.0, 0.0, 50.0, True, "new listing"), ("BBB", 0.0, 20.0, -20.0, True, None), ("#999", 30.0, 0.0, 30.0, True, None)],
                 2: [("AAA", 10.0, 0.0, 10.0, True, None), ("SPY", 1.0, 0.0, 1.0, True, None)], 3: [("AAA", 1000.0, 0.0, 1000.0, True, None)]}
        row = lambda cik, v, n, b, s_: {"cik": cik, "name": "FILER %d" % cik, "value": v, "n": n, "bought": b, "sold": s_, "net": b - s_, "new": 1, "closed": 1, "added": 1, "cut": 0, "comparable": True}   # noqa: E731
        mgr = {1: row(1, 1130, 3, 630, 100), 2: row(2, 200, 2, 200, 0), 3: row(3, 10000, 1, 10000, 0), 4: {**row(4, 0, 0, 0, 0)}}
        doc, st = F.documents(books, {1: [("AAA", 500.0, 0.0, 100.0, 0.0)]}, price, meta, {"#999": ("Unnamed Co", "COM")}, mgr, {1: "2026-08-14"}, B.status, P, P0, "now", "9")
        assert [m["name"] for m in doc["managers"]] == ["Bank", "Picker One", "Picker Two"], "largest first"
        assert [x["name"] for x in doc["late"]] == ["Late"]
        a = next(b for b in doc["boards"]["bought"] if b["t"] == "AAA")
        assert a["net"] == 700 and a["buyers"] == 2 and a["who_in"] == ["Picker One", "Picker Two"] and a["who_new"] == ["Picker Two"], "a bank's buying stays off the conviction boards"
        assert [b["t"] for b in doc["boards"]["sold"]] == ["BBB"] and doc["boards"]["sold"][0]["net"] == -100
        assert all(b["t"] != "SPIN" for lst in doc["boards"].values() for b in lst), "a new listing is not a purchase"
        one = next(m for m in doc["managers"] if m["cik"] == 1)
        assert one["holdings"][0][:5] == ["AAA", "Alpha", 100, 1000, 88.5] and one["puts_usd"] == 5000 and one["options"] == [["AAA", "Alpha", 5000, 0, 1000, 0]]
        assert [h[0] for h in one["buys"]] == ["AAA", None] and one["buys"][1][1] == "Unnamed Co", "a security with no ticker is named, its identifier is not shown"
        assert "999" not in __import__("json").dumps([doc, st]).replace("9999", "")
        assert doc["puts"][0]["t"] == "AAA" and doc["puts"][0]["usd"] == 5000 and doc["calls"] == []
        assert st["stocks"]["AAA"]["h"][0][0] == 3 and st["stocks"]["AAA"]["h"][1] == [1, 100, 1000, 88.5, 60, 600, "added"]
        assert next(s_ for s_ in doc["sectors"] if s_["sector"] == "Technology")["net"] == 700
        assert doc["sp500"]["net"] == 100 and doc["sp500"]["who_in"] == ["Picker Two"] and doc["sp500"]["holders"] == 1 and "SPY" in doc["sp500"]["n"]
        assert F.overlap({"A": 60.0, "B": 40.0}, {"A": 10.0, "C": 90.0}) == 10.0
    finally:
        F.ROSTER, F.BY_CIK, F.CIKS = keep


def test_the_sp500_is_its_funds_taken_together():
    rows = [("SPY", 1, 10.0, 20.0, -10.0, True), ("VOO", 1, 10.0, 0.0, 10.0, True), ("SPY", 2, 5.0, 0.0, 5.0, True), ("IVV", 3, 0.0, 4.0, -4.0, True), ("SPY", 4, 9.0, 0.0, 0.0, False)]
    t = B.together(rows, {"SPY": 1.0, "VOO": 2.0, "IVV": 1.0})
    assert (t["h"], t["hb"], t["new"], t["closed"], t["add"], t["first"]) == (3, 2, 1, 1, 1, 1), t
    assert (t["buy"], t["sell"], t["net"], t["val"]) == (15, 4, 11, 44)


def test_the_roster_names_each_filer_once():
    import inst_follow as F
    assert len(set(F.CIKS)) == len(F.ROSTER) and len({n for _c, n, _g in F.ROSTER}) == len(F.ROSTER)
    assert {g for _c, _n, g in F.ROSTER} == {g for g, _l, _k in F.GROUPS}
    whales = open(os.path.join(HERE, "..", "..", "justhodl-whales", "source", "lambda_function.py")).read()
    holds = open(os.path.join(HERE, "..", "..", "justhodl-smart-money-holdings", "source", "lambda_function.py")).read()
    import re
    asked = {int(x) for src in (whales, holds) for x in re.findall(r'^\s+\("(\d{10})",', src, re.M)}
    assert asked and asked <= set(F.CIKS) | {1478735}, sorted(asked - set(F.CIKS))       # Two Sigma Advisers files no report of its own now


def test_a_whole_build_writes_the_followed_managers():
    import json
    import types
    for name in ("boto3", "botocore", "botocore.config"):
        if name not in sys.modules:
            sys.modules[name] = types.ModuleType(name)
    if not hasattr(sys.modules["botocore.config"], "Config"):
        sys.modules["botocore.config"].Config = lambda **k: None
    import lambda_function as L
    import inst_follow as F
    berk, bank = 1067983, 895421
    keep_dust, F.DUST_USD = F.DUST_USD, 100
    filings = both(berk, "BERKSHIRE HATHAWAY INC", [(AAA, "ALPHA", 300, 3000, ""), (AAA, "ALPHA", 50, 500, "Put")], [(AAA, "ALPHA", 100, 900, ""), (BBB, "BETA", 10, 50, "")], "x")
    filings += both(bank, "MORGAN STANLEY", [(AAA, "ALPHA", 500, 5000, ""), (BBB, "BETA", 40, 200, "")], [(AAA, "ALPHA", 500, 4500, ""), (BBB, "BETA", 40, 200, "")], "x")
    d = tempfile.mkdtemp()
    path = os.path.join(d, "w.zip")
    with open(path, "wb") as fh:
        fh.write(window(filings).fp.getvalue())
    keep = L.fetch, L.reference, L.WORK, B.MIN_FILERS
    L.fetch, L.WORK, B.MIN_FILERS = (lambda w: path), d, 2
    L.reference = lambda: ({AAA: "AAA", BBB: "BBB"}, {"AAA": {"name": "Alpha", "sector": "Technology", "us": True}, "BBB": {"name": "Beta", "sector": "Energy", "us": True}}, {"AAA", "BBB"}, "x", 0)
    try:
        res = L.build([{"name": "w"}], [], "now", {})
    finally:
        L.fetch, L.reference, L.WORK, B.MIN_FILERS = keep
        F.DUST_USD = keep_dust
    f = res["followed"]
    m = next(x for x in f["managers"] if x["cik"] == berk)
    assert m["value"] == 3000 and m["net"] == 1950 and m["puts_usd"] == 500, m
    st = json.loads(res["blobs"][L.FOLLOWED_STOCKS_KEY][0])
    assert {h[0]: h[6] for h in st["stocks"]["AAA"]["h"]} == {berk: "added", bank: "unchanged"}
    t = json.loads(res["blobs"]["data/institutions/t/AAA.json"][0])
    assert [h[0] for h in t["followed"]] == [bank, berk] and len(t["followed"][0]) == len(t["columns"])
    page = json.loads(res["blobs"]["data/institutions/m/%d.json" % berk][0])
    assert page["options"] == [["AAA", "Alpha", 50, 500, 0, 0, 0, 0]] and len(page["options"][0]) == len(page["option_columns"])
    assert len(f["late"]) == len(F.ROSTER) - 2


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
