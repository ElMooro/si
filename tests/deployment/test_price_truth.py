"""Price truth (Khalid, 2026-12-31 21:13 UTC: "Fix the price error"): past returns were too high for a few dozen names because the provider's
ready-made adjusted history counts some payouts twice or not at all.  The repair (scripts/price_truth) and the helper that keeps it (steady_line)."""
import math
import os
import random
import re
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path[:0] = [os.path.join(ROOT, 'aws', 'shared'), os.path.join(ROOT, 'scripts', 'price_truth')]
import steady_line as SL  # noqa: E402

KEEPERS = ('risk-engine', 'sell-rules', 'stat-arb', 'portfolio-builder', 'risk-reward', 'quant-tools', 'asset-picker')


def days(n):
    from datetime import date, timedelta
    d, out = date(2010, 1, 4), []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def test_a_payout_moves_the_held_history_and_keeps_every_past_move():
    ds = days(300)
    rnd = random.Random(1)
    v = [100.0]
    for _ in ds[1:]:
        v.append(v[-1] * math.exp(rnd.gauss(0, .01)))
    held = [(d, x, 1000.0) for d, x in zip(ds[:290], v)]
    f = .985
    new = [(d, x * (f if i < 293 else 1), 1000.0) for i, (d, x) in enumerate(zip(ds, v)) if i >= 280]
    rows, k = SL.join(held, new)
    assert abs(k - f) < 1e-9 and len(rows) == 300 and rows[-1][1] == v[-1]
    for i in range(1, 280):
        assert abs(rows[i][1] / rows[i - 1][1] - v[i] / v[i - 1]) < 1e-7


def test_a_split_turns_earlier_volumes_too_and_a_spin_off_does_not():
    ds = days(30)
    held = [(d, 80.0, 500.0) for d in ds[:25]]
    rows, k = SL.join(held, [(d, 20.0, 2000.0) for d in ds[20:]])
    assert k == .25 and rows[0] == (ds[0], 20.0, 2000.0)
    rows, k = SL.join(held, [(d, 60.0, 500.0) for d in ds[20:]])
    assert k == .75 and rows[0] == (ds[0], 60.0, 500.0)


def test_no_join_without_a_common_day_or_with_days_that_disagree():
    ds = days(30)
    held = [(d, 80.0) for d in ds[:10]]
    assert SL.join(held, [(d, 80.0) for d in ds[15:]]) == (None, None)
    assert SL.join(held, [(ds[7], 80.0), (ds[8], 40.0), (ds[9], 80.0)]) == (None, None)
    assert SL.join(held, []) == (held, 1.0) and SL.join([], held) == (held, 1.0)


def line(fault, payout=.01, every=63, n=2600, seed=3):
    import truth as T
    ds, rnd = days(n), random.Random(seed)
    market, own, oth, ev, a, b = {}, [], {}, {}, 0.0, 0.0
    for i, d in enumerate(ds):
        m = rnd.gauss(0, .008) if i else 0.0
        x = m + rnd.gauss(0, .008) if i else 0.0
        market[d] = m
        a += x
        b += x
        if i and i % every == 0:
            ev[d] = {'dividend'}
            a += fault(i // every)
        own.append((d, math.exp(a)))
        oth[d] = math.exp(b)
    z = T.ratio(own, oth)
    return T, own, oth, ev, market, T.judge(z, T.steps(z, ev), ev, market)


def test_payouts_counted_too_large_are_found_and_taken_out():
    T, own, oth, ev, market, js = line(lambda q: .012)
    fix = T.worth(js)
    assert len(fix) == len(ev) and abs(sum(s for _, s in fix) + .012 * len(ev)) < .002
    new = T.put_right(own, fix)
    gap = [math.log(r[1] / oth[r[0]]) for r in new]
    assert max(gap) - min(gap) < .003 and new[-1] == [own[-1][0], own[-1][1]]


def test_a_spin_off_counted_twice_is_found_and_a_fault_of_the_second_source_is_left_alone():
    T, own, oth, ev, market, js = line(lambda q: .5 if q == 9 else 0.0)
    assert [round(s, 2) for _, s in T.worth(js)] == [-.5]
    z = T.ratio(sorted(oth.items()), dict(own))          # the same fault, now in the second source
    js = T.judge(z, T.steps(z, ev), ev, market)
    assert T.worth(js) == [] and any(r['say'] == 'other' for r in js)


def test_a_right_line_is_not_touched():
    T, own, oth, ev, market, js = line(lambda q: random.Random(q).gauss(0, .0004))
    assert T.worth(js) == []


def test_every_engine_with_a_store_keeps_past_days():
    for e in KEEPERS:
        src = open(os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-' + e, 'source', 'lambda_function.py'), encoding='utf-8').read()
        assert 'import steady_line as SL' in src and 'SL.join(' in src, e
    run = open(os.path.join(ROOT, 'scripts', 'price_truth', 'run.py'), encoding='utf-8').read()
    assert 'backups/price-truth-' in run and 'IfMatch' in run
    flow = open(os.path.join(ROOT, '.github', 'workflows', 'price-truth.yml'), encoding='utf-8').read()
    assert len(re.findall(r"cron:", flow)) == 1 and '|| ' in flow
