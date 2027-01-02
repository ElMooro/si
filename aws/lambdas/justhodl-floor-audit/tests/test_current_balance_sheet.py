"""Floor legs come from the current balance sheet; a bank's deposits are owed.  No network, no AWS."""
import importlib.util
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))


def boot():
    sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))
    had = sys.modules.get("boto3")
    sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: types.SimpleNamespace())
    try:
        spec = importlib.util.spec_from_file_location("floor_under_test", os.path.join(HERE, "..", "source", "lambda_function.py"))
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
    finally:
        if had is None:
            sys.modules.pop("boto3", None)
        else:
            sys.modules["boto3"] = had
    return m


L = boot()
NOW = "2026-09-30"


def facts(**tags):
    return {"facts": {"us-gaap": {t: {"units": {"USD": [{"val": v, "end": e, "form": "10-Q", "filed": e}]}} for t, (v, e) in tags.items()}}}


def stack(**tags):
    tags.setdefault("Assets", (1000.0, NOW))
    return L.floor_stack(facts(**tags), 0.85, None, None)


def debt(fl):
    return [x for x in fl["legs"] if x["name"] == "debt"][0]


def leg(fl, name):
    return [x for x in fl["legs"] if x["name"] == name][0]


def test_an_old_asset_counts_for_nothing_and_a_tag_still_in_use_is_preferred():
    fl = stack(CashAndCashEquivalentsAtCarryingValue=(5.0, "2021-12-31"), CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents=(90.0, NOW),
               ShortTermInvestments=(404.0, "2021-12-31"), LongTermDebt=(10.0, NOW))
    assert leg(fl, "cash")["value"] == 90.0 and leg(fl, "st_investments")["value"] is None and leg(fl, "st_investments")["raw"] == 404.0
    assert fl["nlav"] == 80.0 and debt(fl)["bind"]["bound"] is True


def test_an_old_debt_figure_stays_in_the_sum_but_proves_nothing():
    fl = stack(CashAndCashEquivalentsAtCarryingValue=(100.0, NOW), LongTermDebt=(30.0, "2020-12-31"))
    assert fl["debt_total"] == 30.0 and debt(fl)["bind"]["bound"] is False and "current" in debt(fl)["bind"]["why_not_bound"]


def test_the_part_due_within_a_year_is_not_the_whole_debt():
    fl = stack(CashAndCashEquivalentsAtCarryingValue=(100.0, NOW), LongTermDebtCurrent=(2.0, NOW))
    assert fl["debt_total"] == 2.0 and debt(fl)["bind"]["bound"] is False
    whole = stack(CashAndCashEquivalentsAtCarryingValue=(100.0, NOW), LongTermDebtCurrent=(2.0, NOW), LongTermDebt=(40.0, NOW))
    assert whole["debt_total"] == 40.0 and debt(whole)["bind"]["bound"] is True
    split = stack(CashAndCashEquivalentsAtCarryingValue=(100.0, NOW), LongTermDebtCurrent=(2.0, NOW), LongTermDebtNoncurrent=(38.0, NOW))
    assert split["debt_total"] == 40.0 and debt(split)["bind"]["bound"] is True


def test_a_short_loan_no_longer_shown_beside_a_current_long_term_figure_is_dropped():
    fl = stack(CashAndCashEquivalentsAtCarryingValue=(100.0, NOW), LongTermDebt=(40.0, NOW), ShortTermBorrowings=(9.0, "2020-06-30"))
    assert fl["debt_total"] == 40.0 and debt(fl)["bind"]["no_longer_reported"]["usd"] == 9.0 and debt(fl)["bind"]["bound"] is True


def test_deposits_and_policy_money_are_taken_off():
    fl = stack(CashAndCashEquivalentsAtCarryingValue=(100.0, NOW), Deposits=(800.0, NOW), LongTermDebt=(5.0, NOW))
    assert fl["customer_money"] == 800.0 and fl["nlav"] == -705.0 and fl["debt_total"] == 5.0
    assert stack(CashAndCashEquivalentsAtCarryingValue=(100.0, NOW), Deposits=(20.0, NOW))["customer_money"] is None, "a small line of that name is not a bank"
    assert L.recommend({"verdict": "BROKER_BALANCE_SHEET", "coverage": -1.0, "crypto_coverage": 0, "durability": 90, "durability_flags": [], "asset_quality": 90, "worst_residual": 0,
                        "premium_to_nav": None}, L.DEFAULT_CONFIG["thresholds"])["action"] == "NO_CALL"
