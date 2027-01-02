"""The Copp switch (Khalid, 2027-01-02: "Never ever should khalid engine or any engine suggest to buy any stock when sp500 index is in a decline in copp", the
same for the stock's sector fund and the stock itself, and "never suggest buying a stock or etf whdn Dxy rising in Coppock")."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
FN = 'justhodl-copp-gate'


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, 'aws', 'lambdas', FN, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and run.stdout.count('ok test_') == 6, run.stdout[-600:] + run.stderr[-600:]


def test_daily_schedule_and_manifest_agree():
    cfg = json.loads(text('aws', 'lambdas', FN, 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256 and sch['cron'] == 'cron(5 12 * * ? *)'
    row = next(x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name'])
    assert row['expr'] == sch['cron'] and row['state'] == 'ENABLED' and row['targets'][0]['arn'].endswith(':function:' + FN)


def test_it_starts_nothing_and_keeps_the_bank_private():
    src = text('aws', 'lambdas', FN, 'source', 'lambda_function.py') + text('aws', 'lambdas', FN, 'source', 'cg_build.py') + text('aws', 'shared', 'copp_gate.py')
    for word in ('.invoke(', 'put_events', 'sqs', 'sns.', 'anthropic', 'openai', 'place_order', 'financialmodelingprep'):
        assert word not in src.lower(), word
    assert 'put(BANK' in src and 'public=False' in src


# ---- no buy while any of the four readings says no, in any engine ------------------------------------------------------------------
sys.path.insert(0, os.path.join(ROOT, 'aws', 'shared'))
import copp_gate          # noqa: E402
import copp_gate_docs as docs          # noqa: E402

NOW = 1798900000          # Jan 2 2027


def gate(spx='r', sector='r', own='r', dxy='f', until='2027-01-10T23:59:00Z'):
    say = lambda s: {'s': s, 'since': '2026-10-16'}
    head = {'good_until': until, 'market': {'spx': say(spx), 'dxy': say(dxy)}, 'sectors': [dict(say(sector), t='XLK')]}
    row = lambda k, fund, s: [k, fund, s, '2026-10-16', 1.0, 0.5]
    return copp_gate.Gate(head, {'rows': {'AAA': row('s', 'XLK', own), 'LOST': row('s', None, 'r'), 'NEWCO': row('s', 'XLK', 'y'), 'SPY': row('f', None, own),
                                         'GLD': row('o', None, own), 'BIL': row('c', None, None)}}, NOW)


def asks(t='AAA'):
    """one document in every shape the engines use"""
    return {'data/combined-score.json': {'board': [{'t': t, 'read': 'buy'}], 'stocks': {'top': [{'t': t, 'read': 'lean buy'}]}},
            'data/breadth-divergence.json': {'trade_tickets': [{'ticker': t, 'side': 'LONG'}]},
            'data/stealth-accumulation.json': {'picks': [{'symbol': t, 'trade_ticket': {'strategy': 'Buy the breakout', 'position_size_pct': 2}}]},
            'data/best-ideas.json': {'stack': [{'symbol': t}], 'titans': [], 'high_conviction': [{'symbol': t}]}}


def bare(x):
    """the document without what the switch added"""
    return {k: bare(v) for k, v in x.items() if k != 'copp'} if isinstance(x, dict) else [bare(v) for v in x] if isinstance(x, list) else x


def says_buy(x):
    if isinstance(x, dict):
        return any(says_buy(v) for k, v in x.items() if k != 'copp')
    return any(says_buy(v) for v in x) if isinstance(x, list) else isinstance(x, str) and bool(docs.BUY.match(x) or x.lower().startswith('buy'))


def test_any_one_of_the_four_readings_closes_every_buy():
    for word, g in (('spx', gate(spx='f')), ('sector', gate(sector='f')), ('own', gate(own='f')), ('dxy', gate(dxy='r')), ('stale', gate(until='2027-01-01T00:00:00Z'))):
        assert g.of('AAA')['by'] == [word], word
        for key, doc in asks().items():
            out = docs.close(key, json.loads(json.dumps(doc)), g)
            assert not says_buy(out), (word, key, out)
            assert docs.slipped(key, out, g) == [] and out['copp']['open'] is (word not in ('spx', 'dxy', 'stale')) and out['copp']['closed'] >= 1
            assert bare(docs.before(out)) == doc, (word, key)
    assert gate().open('AAA') and says_buy(docs.close('data/combined-score.json', asks()['data/combined-score.json'], gate()))


def test_unknown_sector_short_history_and_missing_reading_are_closed():
    g = gate()
    assert not g.open('LOST') and 'sector is not known' in g.of('LOST')['why']
    assert not g.open('NEWCO') and 'too few' in g.of('NEWCO')['why']
    assert not g.open('NEVERSEEN') and not copp_gate.Gate(None, None, NOW).open('AAA')


def test_funds_follow_the_dollar_and_their_own_copp_and_cash_is_free():
    assert not gate(dxy='r').open('SPY') and not gate(dxy='r').open('GLD') and not gate(own='f').open('GLD')
    assert gate(spx='f').open('GLD') and not gate(spx='f').open('SPY')
    assert gate(spx='f', dxy='r').open('BIL') and gate(spx='f', dxy='r').open('BTC', 'outside')


def test_the_install_line_closes_what_an_engine_writes():
    import types
    seen = {}

    class Base:
        def _make_api_call(self, op, kw):
            seen.update(kw)
            return {}
    import botocore.client
    real, held = botocore.client.BaseClient, dict(copp_gate._held)
    try:
        botocore.client.BaseClient = Base
        copp_gate._held.update(at=9e12, gate=gate(spx='f'))
        docs.install()
        Base()._make_api_call('PutObject', {'Bucket': 'justhodl-dashboard-live', 'Key': 'data/combined-score.json', 'Body': json.dumps(asks()['data/combined-score.json']).encode()})
    finally:
        botocore.client.BaseClient = real
        copp_gate._held.clear()
        copp_gate._held.update(held)
    assert not says_buy(json.loads(seen['Body'])) and json.loads(seen['Body'])['copp']['open'] is False and types


def _engines():
    """every engine that runs, with its source"""
    off = text('config', 'retired-engines.json')
    base = os.path.join(ROOT, 'aws', 'lambdas')
    for fn in sorted(os.listdir(base)):
        src = os.path.join(base, fn, 'source')
        if fn.startswith('justhodl-') and '"%s"' % fn not in off and os.path.isdir(src) and os.path.exists(os.path.join(base, fn, 'config.json')):
            yield fn[9:], {n: text('aws', 'lambdas', fn, 'source', n) for n in os.listdir(src) if n.endswith('.py') and 'legacy' not in n}


WORDS = re.compile(r"""["'](STRONG[ _]BUY|BUY|BUY NOW|ACCUMULATE|lean buy|READY TO BUY|top_picks|top_buys|trade_tickets?|buy_list|top_setups|recommended_trade|LONG|long|buy|ACTIONABLE)["']""")


def test_no_engine_can_suggest_a_buy_outside_the_rule():
    """A new engine whose code says "buy" fails here until its document is in copp_gate_docs.DOCS and it carries the install line,
    or config/copp-gate-exempt.json says why it suggests nothing."""
    listed = {v[0] for v in docs.DOCS.values()}
    exempt = {e for group in json.loads(text('config', 'copp-gate-exempt.json'))['engines'].values() for e in group}
    loose, unwired, seen = [], [], set()
    for fn, files in _engines():
        seen.add(fn)
        if fn in listed:
            if 'copp_gate_docs.install()' not in files['lambda_function.py']:
                unwired.append(fn)
        elif fn not in exempt and any(WORDS.search(t) for t in files.values()):
            loose.append(fn)
    assert not loose, 'these say buy outside the Copp rule: %s' % loose
    assert not unwired, 'these publish a listed document without the install line: %s' % unwired
    for fn in listed - seen:
        if not fn.startswith(('scripts/', 'held/')):
            assert 'copp_gate_docs.install()' in text('aws', 'lambdas', 'justhodl-' + fn, 'source', 'lambda_function.py'), fn
    for path in ('scripts/market_ai/store.py', 'scripts/boom_signs/run.py'):
        assert 'copp_gate_docs.body(' in text(*path.split('/')), path


def test_the_khalid_engines_shortlist_is_held_too():
    """Khalid, 2027-01-02: "Never ever should khalid engine or any engine suggest to buy any stock when sp500 index is in a decline in copp"."""
    row = lambda t, c, a='READY_TO_SNIPE': {'ticker': t, 'asset_class': c, 'action': a, 'discovery_stage': 'ENTRY_READY' if a[0] == 'R' else 'EARLY_SIGNAL', 'entry_trigger': {'state': 'TRIGGERED' if a[0] == 'R' else 'WAIT'}}      # noqa: E731
    def made():
        return {'stance': 'SELECTIVE_BUY', 'selected': [row('AAA', 'STOCK')], 'building_bases': [row('MSFT', 'STOCK', 'TRACKING')], 'opportunity_radar': [row('AAA', 'STOCK'), row('SPY', 'ETF'), row('BTC-USD', 'CRYPTO')],
                'asset_views': [{'asset_class': 'Stocks', 'stance': 'SELECTIVE', 'ready': 1}, {'asset_class': 'ETFs / Sectors', 'stance': 'TRACKING', 'ready': 1}, {'asset_class': 'Crypto', 'stance': 'TRACKING', 'ready': 1}],
                'decision': {'headline': '1 setup cleared every gate', 'plain_english': 'x', 'selected_count': 1}, 'panels': {'overview': [{'ready': 1, 'stance': 'SELECTIVE_BUY'}]}, 'signal': {'state': 'green', 'why': 'y'}}
    for change in ({'spx': 'f'}, {'dxy': 'r'}, {'spx': 'f', 'dxy': 'r'}):
        doc = docs.close('data/khalid.json', made(), gate(**change))
        text_ = json.dumps({k: v for k, v in doc.items() if k != 'copp'})
        assert doc['selected'] == [] and doc['stance'] == 'WAIT_FOR_CONFIRMATION' and [r['ticker'] for r in doc['building_bases']] == ['AAA', 'MSFT'] and 'on watch, no buys now' in doc['decision']['headline']
        assert [r['action'] for r in doc['opportunity_radar']] == ['TRACKING', 'TRACKING', 'READY_TO_SNIPE'] and [a['ready'] for a in doc['asset_views']] == [0, 0, 1] and doc['panels']['overview'][0]['ready'] == 0, text_
        back = docs._bare(docs.before(json.loads(json.dumps(doc))))
        assert back == made(), back
    same = docs._bare(docs.close('data/khalid.json', made(), gate()))
    assert same == made()


def test_a_list_written_before_the_switch_turned_is_put_right_the_same_morning():
    import io

    class S3:
        def __init__(self, d): self.d, self.n = {k: json.dumps(v).encode() for k, v in d.items()}, 0
        def get_object(self, Bucket, Key):
            return {'Body': io.BytesIO(self.d[Key]), 'ETag': 'e', 'ContentType': 'application/json', 'CacheControl': 'public, max-age=60'}
        def put_object(self, Bucket, Key, Body, IfMatch, **kw):
            assert IfMatch == 'e' and kw == {'ContentType': 'application/json', 'CacheControl': 'public, max-age=60'}
            self.d[Key], self.n = Body, self.n + 1
    s3 = S3({k: docs.close(k, v, gate()) for k, v in asks().items()})
    assert says_buy(json.loads(s3.d['data/combined-score.json']))
    did = docs.refresh(s3, gate(spx='f'), 'b', keys=list(asks()))
    assert s3.n == 4 and all(w == 'put right' and not left for _, w, left in did) and not any(says_buy(json.loads(b)) for b in s3.d.values())
    assert [w for _, w, _ in docs.refresh(s3, gate(spx='f'), 'b', keys=list(asks()))] == ['as it was'] * 4 and s3.n == 4
    docs.refresh(s3, gate(), 'b', keys=list(asks()))
    assert all(bare(json.loads(s3.d[k])) == v for k, v in asks().items())
