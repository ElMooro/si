"""Reverse only the exact recorded door edit before older release gates.

The door (source/massive_door.py) leaves an engine's own file alone and changes one line of its config.json. Where an
older lane's ledger holds that config.json byte for byte, the edit is recorded in tests/fixtures/massive-door/
transition.json and reversed here, both complete-file hashes checked. Unexpected edits fail; no older fixture or hash
is regenerated or weakened.
"""
from pathlib import Path
import hashlib
import json
ROOT = Path(__file__).resolve().parents[1]


def preceding_source(path, text=None):
    path = Path(path)
    if not path.is_absolute(): path = ROOT / path
    relative = path.relative_to(ROOT).as_posix()
    text = path.read_text(encoding='utf-8') if text is None else text
    plans = json.loads((ROOT/'tests/fixtures/massive-door/transition.json').read_text(encoding='utf-8'))['sources']
    if relative not in plans: return text
    plan = plans[relative]
    assert hashlib.sha256(text.encode()).hexdigest() == plan['after_sha256'], relative
    for old, new in reversed(plan['edits']):
        assert text.count(new) == 1, (relative, 'unexpected door edit')
        text = text.replace(new, old)
    assert hashlib.sha256(text.encode()).hexdigest() == plan['before_sha256'], relative
    return text
