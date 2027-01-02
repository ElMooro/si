"""Reverse the exact moving-average repair (2026-12-23) before older preservation gates.

The exponential average put its small weight on the old value instead of the new one, so a 200-day average sat on the
price. Both complete-source hashes are checked; unexpected edits fail.
"""
from pathlib import Path
import hashlib
import json
ROOT = Path(__file__).resolve().parents[1]


def preceding_source(path, text):
    path = Path(path)
    if not path.is_absolute():
        path = ROOT / path
    plans = json.loads((ROOT/'tests/fixtures/katlin-average/transition.json').read_text(encoding='utf-8'))['sources']
    relative = path.relative_to(ROOT).as_posix()
    if relative not in plans:
        return text
    from copp_gate_preservation import without
    text = without(text)          # the Copp switch's own block (2027-01-02) is the newest layer
    plan = plans[relative]
    assert hashlib.sha256(text.encode()).hexdigest() == plan['after_sha256'], relative
    for old, new in reversed(plan['edits']):
        assert text.count(new) == 1, (relative, 'unexpected average edit')
        text = text.replace(new, old)
    assert hashlib.sha256(text.encode()).hexdigest() == plan['before_sha256'], relative
    return text
