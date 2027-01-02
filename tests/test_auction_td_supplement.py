"""TreasuryDirect fills the auction-crisis gap after fiscaldata stopped (2026-10-22)."""
import ast
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / 'aws/lambdas/justhodl-auction-crisis-detector/source'
sys.path.insert(0, str(ROOT / 'aws/shared'))
sys.path.insert(0, str(SRC))
import td_supplement as T  # noqa: E402


def fd(day, cusip, btc='2.5'):
    return {'auction_date': day, 'cusip': cusip, 'security_type': 'Bill', 'security_term': '13-Week',
            'bid_to_cover_ratio': btc, 'inflation_index_security': 'No', 'floating_rate': 'No', 'total_accepted': '1'}


def td(day, cusip, btc='3.14'):
    # new late-2026 field names only
    return {'competitiveAuctionCloseDate': day + 'T00:00:00', 'cusip': cusip, 'securityType': 'Bill',
            'securityTerm': '17-Week', 'bidToCoverRatio': btc, 'highRate': '4.365', 'medianRate': '4.35',
            'lowRate': '4.265', 'allottedAtHighRatePercentage': '34.79', 'primaryDealersCompetitiveParAwarded': '22564457500',
            'directBiddersCompetitiveParAwarded': '3771899000', 'indirectBiddersCompetitiveParAwarded': '47212113200',
            'grandTotalParAwarded': '81163524400', 'inflationProtected': 'No', 'floatingRate': 'No', 'issueDate': '2026-12-22T00:00:00'}


def test_maps_new_treasurydirect_names_to_fiscaldata():
    rec = T.to_fiscal(td('2026-12-16', '912797XS1'))
    assert rec['auction_date'] == '2026-12-16' and rec['issue_date'] == '2026-12-22'
    assert rec['bid_to_cover_ratio'] == '3.14' and rec['high_discnt_rate'] == '4.365' and rec['median_discnt_rate'] == '4.35'
    assert rec['allocation_pctage'] == '34.79' and rec['total_accepted'] == '81163524400'
    assert rec['primary_dealer_accepted'] == '22564457500' and rec['inflation_index_security'] == 'No'
    assert T.to_fiscal(td('2026-12-16', 'X', btc='')) is None


def test_detector_scores_a_mapped_row():
    from test_auction_observations import detector
    scope = detector()
    m = scope['compute_record_metrics'](T.to_fiscal(td('2026-12-16', '912797XS1')))
    assert m['instrument_kind'] == 'BILL' and m['btc'] == 3.14 and m['high_rate'] == 4.365
    assert m['bidder_share_status'] == 'complete' and round(m['primary_dealer_pct'], 1) == 30.7


def test_supplement_adds_newer_and_replaces_empty_rows():
    raw = [fd('2026-10-22', 'A', btc='null'), fd('2026-10-15', 'B')]
    rows, info = T.supplement(raw, '2026-12-17', fetch=lambda days: [
        td('2026-10-22', 'A'), td('2026-12-16', 'C'), td('2026-12-16', 'C'), td('2026-10-14', 'OLD'), td('2026-12-18', 'FUTURE')])
    assert info['status'] == 'supplemented' and info['added'] == 1 and info['replaced'] == 1
    assert info['newest_added'] == '2026-12-16' and info['fiscaldata_newest_result'] == '2026-10-15'
    assert [r['cusip'] for r in rows] == ['C', 'A', 'B']


def test_announcement_without_results_is_dropped_when_treasurydirect_never_auctioned_it():
    raw = [fd('2026-10-20', 'GONE', btc='null') | {'total_accepted': 'null'}, fd('2026-10-15', 'B')]
    rows, info = T.supplement(raw, '2026-12-17', fetch=lambda days: [td('2026-12-16', 'C')])
    assert [r['cusip'] for r in rows] == ['C', 'B']
    assert info['dropped'] == [{'auction_date': '2026-10-20', 'cusip': 'GONE', 'security_term': '13-Week'}]


def test_fresh_fiscaldata_needs_nothing_and_failure_keeps_rows():
    raw = [fd('2026-12-15', 'A')]
    rows, info = T.supplement(raw, '2026-12-17', fetch=lambda d: 1 / 0)
    assert rows == raw and info['status'] == 'not_needed'
    rows, info = T.supplement([fd('2026-10-15', 'B')], '2026-12-17', fetch=lambda d: 1 / 0)
    assert len(rows) == 1 and info['status'] == 'failed'


def test_pairs_match_the_auction_desk():
    desk = ast.parse((ROOT / 'aws/lambdas/justhodl-auction-desk/source/lambda_function.py').read_text(encoding='utf-8'))
    fn = next(n for n in desk.body if isinstance(n, ast.FunctionDef) and n.name == 'td_legacy')
    pairs = next(n for n in ast.walk(fn) if isinstance(n, ast.Assign) and getattr(n.targets[0], 'id', '') == 'pairs')
    assert ast.literal_eval(pairs.value) == T.PAIRS


def test_handler_wires_the_supplement():
    s = (SRC / 'lambda_function.py').read_text(encoding='utf-8')
    assert 'raw, td_info = supplement_from_treasurydirect(raw, end.isoformat())' in s
    assert '"treasurydirect_supplement": td_info' in s
