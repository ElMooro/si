import json

import ar_pay as P
import lambda_function as L

DAYS = ["2025-12-0%d" % d for d in range(1, 9)]
SPLIT = [("2025-12-05", 2.0)]


def test_a_payout_before_a_split_counts_once():
    # one dollar was paid on a 100 dollar share, which is 50 cents on today's 50 dollar share: the holder made 1%
    px = [(d, 50.0) for d in DAYS]
    pay = P.payouts("X", [("2025-12-03", .5)], [("2025-12-03", 1.0)], SPLIT, "2025-12-20")
    out = P.line(px, pay)
    assert pay == {"2025-12-03": .5} and out[-1] == ("2025-12-08", 50.0)
    assert abs(out[2][1] / out[1][1] - 1.01) < 1e-9 and out[1][1] == out[0][1] and out[3][1] == out[2][1]


def test_a_split_after_the_monthly_load_is_put_into_the_older_payouts():
    assert P.from_sharadar([("2025-12-03", 1.0), ("2025-12-08", .5)], SPLIT, "2025-11-24") == {"2025-12-03": .5, "2025-12-08": .5}
    # written twice, before and after the split, it is still one payout; two real payouts of one day both count
    assert P.from_sharadar([("2025-12-03", 1.0), ("2025-12-03", .5)], SPLIT, "2025-11-24") == {"2025-12-03": .5}
    assert P.from_sharadar([("2025-12-03", 1.0), ("2025-12-03", .3)], SPLIT, "2025-11-24") == {"2025-12-03": .65}
    assert P.from_sharadar([("2025-12-03", .5), ("2025-12-03", .15)], SPLIT, "2025-12-20") == {"2025-12-03": .65}
    assert abs(P.from_sharadar([("2025-12-03", .1), ("2025-12-03", .4)], [("2025-12-05", .25)], "2025-11-24")["2025-12-03"] - .4) < 1e-9      # four shares made into one


def test_the_other_list_fills_the_years_before_and_names_it_does_not_hold():
    fmp = [("1996-06-03", 2.0), ("2003-06-03", 2.0)]
    assert P.payouts("X", [("2003-06-03", .9)], fmp, SPLIT, "2025-12-20") == {"1996-06-03": 1.0, "2003-06-03": .9}
    assert P.payouts("X", [], fmp, SPLIT, "2025-12-20") == {"1996-06-03": 1.0, "2003-06-03": 1.0}


def test_settled_payouts_replace_what_the_list_says():
    got = P.payouts("VGK", [("2005-12-27", 2.72), ("2006-12-22", 1.809)], [], [], "2025-12-20")
    assert got == {"2005-12-27": 1.38, "2006-12-22": 1.809}
    assert all(len(d) == 10 and d >= P.FIRST and v >= 0 for x in P.SETTLED.values() for d, v in x.items()) and set(P.SETTLED) <= {a[0] for a in L.U.ASSETS}


def test_payout_days_that_are_not_trading_days():
    px = [("2025-12-01", 100.0), ("2025-12-02", 100.0), ("2025-12-05", 100.0)]
    assert [round(v, 4) for _, v in P.line(px, {"2025-12-04": 1.0})] == [99.0099, 99.0099, 100.0]
    assert P.line(px, {"2025-12-09": 1.0, "2025-11-01": 1.0}) == px and P.line([], {"2025-12-04": 1.0}) == []


def fund_run(monkeypatch, held, served, book, loaded="2025-12-20", dividends=(), splits=()):
    kept, asked = {}, []
    monkeypatch.setattr(L, "get_json", lambda c, k: held)
    monkeypatch.setattr(L, "put_json", lambda c, k, o, **kw: kept.update({k: json.loads(json.dumps(o))}))
    monkeypatch.setattr(L, "fmp_rows", lambda key, sym, since, to=None, adjusted=False: asked.append((since, adjusted)) or [x for x in served if x[0] >= since and (not to or x[0] <= to)])
    monkeypatch.setattr(L, "fmp_list", lambda key, path, sym: list(dividends if path == "dividends" else splits))
    return L.refresh_fund(None, "k", "XLU", "2025-12-09T00:00:00Z", book, loaded), kept, asked


def test_fund_is_filled_kept_up_and_asked_again_after_a_split(monkeypatch):
    new = [(d, 50.0 + i) for i, d in enumerate(DAYS)]
    book = {"XLU": {"pay": [("2025-12-03", .5)], "splits": SPLIT}}
    (_, rows, basis, note), kept, asked = fund_run(monkeypatch, None, new, book)
    doc = kept[L.bank_key("XLU")]
    assert basis == "total return" and rows[-1] == ("2025-12-08", 57.0) and "first fill" in note and not any(a for _, a in asked)
    assert doc["pay"] == [["2025-12-03", .5]] and doc["px"][0] == ["2025-12-01", 50.0] and doc["rows"][0][1] < 50.0
    (_, rows2, _, note2), _, asked = fund_run(monkeypatch, dict(doc, px=doc["px"][:-1]), new, book)
    assert note2 == "fmp" and rows2 == rows and len(asked) == 1
    (_, rows3, _, note3), _, asked = fund_run(monkeypatch, dict(doc, px=[[d, 2 * v] for d, v in doc["px"]]), new, book)
    assert "split" in note3 and rows3 == rows and len(asked) == 1 + len(L.WINDOWS)


def test_a_small_payout_leaves_no_step(monkeypatch):
    # the old bank re-read a fund only when the past moved by more than 0.2%: QQQ's payouts of 0.15% each left a false step
    px = [(d, 100.0) for d in DAYS]
    (_, rows, _, _), _, _ = fund_run(monkeypatch, {"px": px[:5], "rows": px[:5], "pay": [], "basis": "total return"}, px, {"XLU": {"pay": [("2025-12-06", .15)], "splits": []}})
    assert len({round(v, 6) for _, v in rows}) == 2 and abs(rows[-1][1] / rows[0][1] - 1.0015) < 1e-9


def test_nothing_is_lost_when_a_source_fails(monkeypatch):
    px = [[d, 100.0] for d in DAYS]
    held = {"px": px, "rows": px, "pay": [["2025-12-0%d" % k, .1] for k in range(2, 8)], "basis": "total return"}
    (_, rows, _, note), kept, _ = fund_run(monkeypatch, held, [tuple(x) for x in px], {})
    assert "kept from the last run" in note and len(kept[L.bank_key("XLU")]["pay"]) == 6 and rows[0][1] < 100
    monkeypatch.setattr(L, "fmp_rows", lambda *a, **k: (_ for _ in ()).throw(OSError()))
    out = L.refresh_fund(None, "k", "XLU", "2025-12-09T00:00:00Z", {}, "2025-12-20")
    assert out[1] == [tuple(x) for x in px] and "kept the bank" in out[3]


def test_book_reads_only_the_funds(monkeypatch):
    rows = [["2020-01-02", "dividend", "XLU", "n", .4], ["2020-01-02", "dividend", "KO", "n", .4], ["2025-12-05", "split", "XLU", "n", 2.0], ["2020-01-02", "listed", "XLU", "n", None]]
    docs = {"sharadar-bank/actions.json.gz": {"rows": rows}, "sharadar-bank/_state.json": {"history": {"actions": {"at": "2026-12-24T10:00:00"}}}}
    monkeypatch.setattr(L, "get_json", lambda c, k: docs.get(k))
    assert L.payout_book(None, {"XLU"}) == ({"XLU": {"pay": [("2020-01-02", .4)], "splits": [("2025-12-05", 2.0)]}}, "2026-12-24")
