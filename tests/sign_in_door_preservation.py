"""Reverse the exact sign-in door lines (2026-12-23, aws/shared/jh_pass) before older preservation gates.

Both complete-source hashes are checked; unexpected edits fail.
"""
from pathlib import Path
import hashlib
import json
ROOT = Path(__file__).resolve().parents[1]


def preceding_source(path, text):
    path = Path(path)
    if not path.is_absolute():
        path = ROOT / path
    plans = json.loads((ROOT/'tests/fixtures/sign-in-door-engines/transition.json').read_text(encoding='utf-8'))['sources']
    relative = path.relative_to(ROOT).as_posix()
    if relative not in plans:
        return text
    plan = plans[relative]
    assert hashlib.sha256(text.encode()).hexdigest() == plan['after_sha256'], relative
    for old, new in reversed(plan['edits']):
        assert text.count(new) == 1, (relative, 'unexpected sign-in-door-engines edit')
        text = text.replace(new, old)
    assert hashlib.sha256(text.encode()).hexdigest() == plan['before_sha256'], relative
    return text


def following_source(relative, text):
    """The recorded lines put back on top of an exact predecessor."""
    plan = json.loads((ROOT/'tests/fixtures/sign-in-door-engines/transition.json').read_text(encoding='utf-8'))['sources'].get(str(relative))
    if not plan or hashlib.sha256(text.encode()).hexdigest() != plan['before_sha256']:
        return text
    for old, new in plan['edits']:
        text = text.replace(old, new, 1) if old else text.replace(plan['before_line'], new + plan['before_line'], 1)
    assert hashlib.sha256(text.encode()).hexdigest() == plan['after_sha256'], relative
    return text
