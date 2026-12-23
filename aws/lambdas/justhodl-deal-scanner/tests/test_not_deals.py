"""Headlines of 2026-12-22 that were flagged as deals, or sized at a ceiling, or filed as a contract while they raise money."""
import ast
import re
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / 'source/lambda_function.py').read_text(encoding='utf-8')
WANT = {'DEAL_NEG', 'STRONG_DEAL', 'WEAK_DEAL', 'SIZE_RE', 'MULT', 'DEAL_CONTEXT', '_EV_PATTERNS', '_CEILING_RE', '_FINANCING_TITLE_RE',
        '_num', '_largest', 'parse_value', 'is_deal', 'classify_event'}
ns = {'re': re}
for node in ast.parse(SRC).body:
    name = getattr(node, 'name', None) or (node.targets[0].id if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name) else None)
    if name in WANT:
        exec(compile(ast.Module([node], []), 'deal', 'exec'), ns)
BMNR = 'Bitmine Immersion Technologies (BMNR) Announces ETH Holdings Reach 6.116 Million Tokens, and Total Crypto and Total Cash & Marketable Securities Holdings of $9.8 Billion'
CACC = "CACC Shareholder Notice: Credit Acceptance Board's Potential Breaches of Fiduciary Duties after $700 Million Settlement Trigger Investigation by BFA Law"
BW = 'Babcock & Wilcox Secures More Than $138 Million in Initial U.S. Utility Project Awards - with Potential Value of $300 Million - to Support Growing Power Demand'
ENRD = 'Einride Secures More Than $20 Million in Non-Dilutive Financing Backed by a Customer Contract'
AMTM = 'Amentum Awarded $630 Million National Geospatial-Intelligence Agency Contract'


def test_holdings_and_law_firm_notices_are_not_deals():
    for t in (BMNR, CACC):
        assert not ns['is_deal'](t, 'agreement supply new contract', 1e9), t
    for t in (BW, AMTM):
        assert ns['is_deal'](t, 'new contract', 1e8), t


def test_a_ceiling_is_not_the_size_where_a_firm_figure_stands_beside_it():
    assert ns['parse_value'](BW, '') == (138e6, '$138 Million')
    assert ns['parse_value']('Acme Awarded Contract Worth Up to $90 Million', '')[0] == 90e6
    assert ns['parse_value'](AMTM, '')[0] == 630e6


def test_money_raised_is_not_a_contract_won():
    assert ns['classify_event'](ENRD, '') == 'capital_structure'
    assert ns['classify_event'](AMTM, '') == 'contract_win'
