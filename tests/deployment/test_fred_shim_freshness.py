"""_fred_shim 1.1 (2026-12-17): the S3 FRED cache is served only when it is fresh and holds the whole
window asked for, with FRED's own defaults (ascending, 100000). Before, a cache last refreshed on
2026-09-18 was served to every importer, and an ascending request read as its last point the oldest
cached observation (us-cycle showed SLOOS as of 1996)."""
import json
import os
import sys
import urllib.request
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'aws', 'shared'))
_real = urllib.request.urlopen
import _fred_shim as shim  # noqa: E402
urllib.request.urlopen = _real  # keep the test process unpatched

NOW = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)
U = 'https://api.stlouisfed.org/fred/series/observations?series_id=X&api_key=k&file_type=json'


def cache(hours_old=2, n=120):
    first = datetime(2026, 12, 16)
    obs = [{'date': (first - timedelta(days=i)).strftime('%Y-%m-%d'), 'value': float(n - i)} for i in range(n)]
    obs[0]['_meta'] = {'fetched_at': (NOW - timedelta(hours=hours_old)).isoformat()}
    return {'X': obs}


def ask(extra, c):
    shim._CACHE = c
    r = shim._intercept_fred(U + extra, now=NOW.timestamp())
    return None if r is None else json.loads(r.read())


def test_fresh_desc_window_served_newest_first():
    out = ask('&sort_order=desc&limit=10', cache())
    assert [o['date'] for o in out['observations']][:2] == ['2026-12-16', '2026-12-15']
    assert len(out['observations']) == 10 and out['sort_order'] == 'desc'


def test_stale_or_undated_cache_goes_live():
    assert ask('&sort_order=desc&limit=10', cache(hours_old=27)) is None
    c = cache(); del c['X'][0]['_meta']
    assert ask('&sort_order=desc&limit=10', c) is None


def test_fred_defaults_ascending_full_history_go_live():
    # no sort_order / limit: FRED answers the whole record oldest first; the cache holds 120 points
    assert ask('', cache()) is None
    assert ask('&observation_start=1990-01-01&limit=100000', cache()) is None
    assert ask('&sort_order=desc&limit=500', cache()) is None


def test_ascending_inside_the_cached_window_is_served_in_order():
    out = ask('&observation_start=2026-12-10', cache())
    dates = [o['date'] for o in out['observations']]
    assert dates[0] == '2026-12-10' and dates[-1] == '2026-12-16' and dates == sorted(dates)


def test_transforming_parameters_go_live():
    for extra in ('&units=pc1', '&frequency=m', '&observation_end=2026-12-01', '&realtime_start=2020-01-01'):
        assert ask('&sort_order=desc&limit=5' + extra, cache()) is None, extra


def test_gold_path_names_the_response_class():
    src = open(shim.__file__, encoding='utf-8').read()
    assert '_FakeResp(' not in src
