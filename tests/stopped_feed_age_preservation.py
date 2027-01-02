"""Reverse the exact stopped-feed age gate (Dec 30 2026: asymmetric scorer file in master-ranker) before older preservation gates.

Both complete-source hashes are checked; unexpected edits fail. Why each edit was made stands in its engine's own test.
"""
from pathlib import Path
import hashlib
import json
ROOT = Path(__file__).resolve().parents[1]


def preceding_source(path, text):
    path = Path(path)
    if not path.is_absolute():
        path = ROOT / path
    plans = json.loads((ROOT/'tests/fixtures/stopped-feed-age/transition.json').read_text(encoding='utf-8'))['sources']
    relative = path.relative_to(ROOT).as_posix()
    if relative not in plans:
        return text
    plan = plans[relative]
    assert hashlib.sha256(text.encode()).hexdigest() == plan['after_sha256'], relative
    for old, new in reversed(plan['edits']):
        assert text.count(new) == 1, (relative, 'unexpected stopped-feed edit')
        text = text.replace(new, old)
    assert hashlib.sha256(text.encode()).hexdigest() == plan['before_sha256'], relative
    return text
