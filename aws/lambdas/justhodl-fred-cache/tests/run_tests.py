"""Tests for justhodl-fred-cache's pure part (fc_build)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'source'))
import fc_build as fc  # noqa: E402

T = '2026-12-17T22:15:00+00:00'


def test_parse_newest_first_drops_missing_and_stamps():
    body = {'observations': [{'date': '2026-12-01', 'value': '1.5'}, {'date': '2026-12-03', 'value': '.'},
                             {'date': '2026-12-02', 'value': '2'}, {'date': '2026-12-04', 'value': 'nan'}]}
    out = fc.parse(body, T)
    assert [o['date'] for o in out] == ['2026-12-02', '2026-12-01'], out
    assert out[0]['value'] == 2.0 and out[0]['_meta'] == {'fetched_at': T} and '_meta' not in out[1]


def test_parse_keeps_at_most_keep():
    body = {'observations': [{'date': '2026-%02d-%02d' % (1 + i // 28, 1 + i % 28), 'value': str(i)} for i in range(300)]}
    assert len(fc.parse(body, T)) == fc.KEEP
    assert fc.parse({}, T) == [] and fc.parse({'observations': None}, T) == []


def test_merge_fresh_wins_failed_keeps_old():
    old = {'A': [{'date': '2026-09-01', 'value': 1.0}], 'B': [{'date': '2026-09-01', 'value': 2.0}]}
    fresh = {'A': [{'date': '2026-12-01', 'value': 3.0, '_meta': {'fetched_at': T}}]}
    doc, c = fc.merge(old, fresh, ['A', 'B', 'C'])
    assert doc['A'][0]['value'] == 3.0 and doc['B'] == old['B'] and 'C' not in doc
    assert c == {'fresh': 1, 'kept_old': 1, 'missing': 1, 'series': 3}
    assert not fc.healthy(c) and fc.healthy({'fresh': 7, 'kept_old': 3, 'missing': 0, 'series': 10})


def test_series_list_is_the_cache_of_record():
    assert len(fc.SERIES) == 207 and len(set(fc.SERIES)) == 207
    for sid in ('WALCL', 'DRTSCILM', 'ICSA', 'JTSQUR', 'DFII10', 'T5YIFR', 'BAMLH0A0HYM2'):
        assert sid in fc.SERIES, sid


if __name__ == '__main__':
    n = 0
    for name, fn in sorted(globals().items()):
        if name.startswith('test_') and callable(fn):
            fn(); n += 1
    print('%d tests passed' % n)
