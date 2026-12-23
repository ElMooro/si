"""A stock held at a takeover price is not a coil."""
import ast
import json
import sys
import types
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / 'aws/shared'))
from factory_core import session  # noqa: E402

SRC = (Path(__file__).resolve().parents[1] / 'source/lambda_function.py').read_text(encoding='utf-8')
ns = {}
for node in ast.parse(SRC).body:
    if getattr(node, 'name', '') == 'is_pinned' or (isinstance(node, ast.Assign) and getattr(node.targets[0], 'id', '') == 'PINNED'):
        exec(compile(ast.Module([node], []), 'fv', 'exec'), ns)


def test_pinned():
    for atr, vol in ((0.62, 0.53), (0.42, 0.40), (0.21, 0.17)):          # VRNS, PAYO, MKTX
        assert ns['is_pinned'](atr, vol)
    for atr, vol in ((0.87, 1.05), (1.4, 1.6), (0.5, 1.9), (None, 1.0)):  # VREX and ordinary quiet stocks
        assert not ns['is_pinned'](atr, vol)
    assert SRC.index('if is_pinned(') < SRC.index('coils.append(')


def handler(screens, history, universe=None):
    """The whole engine on made-up screens; returns the document it writes."""
    wrote = {}
    s3 = types.SimpleNamespace(put_object=lambda **k: wrote.update({k['Key']: json.loads(k['Body'])}))
    env = {'__name__': 'fv', '__file__': __file__}
    fv = types.ModuleType('finviz')
    fv.fetch_screen = lambda qs: [{'ticker': t} for t in screens.get(qs, [])]
    fv.load_universe = lambda: universe or {}
    old = {k: sys.modules.get(k) for k in ('finviz', 'boto3')}
    sys.modules['finviz'], sys.modules['boto3'] = fv, types.SimpleNamespace(client=lambda *a, **k: s3)
    try:
        exec(compile(SRC, 'fv', 'exec'), env)
    finally:
        for k, v in old.items():
            sys.modules.pop(k) if v is None else sys.modules.update({k: v})
    env['SLEEP_S'] = 0
    env['_get_json'] = lambda key: {'breadth': {'history': history}} if key == env['OUT_KEY'] else {}
    env['lambda_handler']({}, None)
    return wrote[env['OUT_KEY']]


def test_every_new_low_is_counted_and_a_record_high_is_a_yearly_high():
    lows = ['L%d' % i for i in range(350)]
    d = handler({'f=ta_highlow52w_nl': lows, 'f=ta_highlow52w_nh': ['A', 'B'], 'f=ta_alltime_nh': ['B', 'C', 'D'], 'f=ta_sma50_cross200b': ['X%d' % i for i in range(229)]}, [])
    c = d['breadth']['counts']
    assert c['nl52'] == 350 and c['nh52'] == 4 >= c['nh_ath'] and c['net_hl_52w'] == -346
    assert d['counts']['death_cross'] == 229 == len(d['boards']['ma_crosses']['death_cross'])
    assert d['breadth']['regime'] is None                          # no universe: not a "washout"


def test_history_keeps_sessions_and_blanks_capped_counts():
    rows = [{'date': '2026-12-18', 'nh52': 93, 'nl52': 200, 'net_hl_52w': -107}, {'date': '2026-12-19', 'nh52': 93, 'nl52': 158, 'net_hl_52w': -65},
            {'date': '2026-11-26', 'nh52': 1, 'nl52': 1, 'net_hl_52w': 0}, {'date': '2026-12-17', 'nh52': 93, 'nl52': 158, 'net_hl_52w': -65}]
    h = {r['date']: r for r in handler({}, rows)['breadth']['history']}
    today = datetime.now(timezone.utc).date()
    assert set(h) - {today.isoformat()} == {'2026-12-18', '2026-12-17'} and (today.isoformat() in h) == session(today)
    assert h['2026-12-18']['nl52'] is None and h['2026-12-18']['net_hl_52w'] is None and h['2026-12-18']['nl52_at_least'] == 200 and h['2026-12-18']['nh52'] == 93
    assert h['2026-12-17']['net_hl_52w'] == -65
