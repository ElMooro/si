"""Replay the exact strategist repair of the page audit (2026-12-23) for older preservation gates.

It counted its own last verdict as a voice and read directions from words inside headlines and from numbers without a
good side. Both complete-source hashes are checked; unexpected edits fail. No older fixture is regenerated or weakened.
"""
from pathlib import Path
import hashlib
import json
ROOT = Path(__file__).resolve().parents[1]


def _plans():
    return json.loads((ROOT/'tests/fixtures/pages-audit/transition.json').read_text(encoding='utf-8'))['sources']


def preceding_source(path, text):
    path = Path(path)
    relative = path.relative_to(ROOT).as_posix() if path.is_absolute() else path.as_posix()
    plan = _plans().get(relative)
    if plan is None:
        return text
    assert hashlib.sha256(text.encode()).hexdigest() == plan['after_sha256'], relative
    for old, new in reversed(plan['edits']):
        assert text.count(new) == 1, (relative, 'unexpected strategist edit')
        text = text.replace(new, old)
    assert hashlib.sha256(text.encode()).hexdigest() == plan['before_sha256'], relative
    return text


def following_source(relative, text):
    plan = _plans().get(relative)
    if plan is None or hashlib.sha256(text.encode()).hexdigest() != plan['before_sha256']:
        return text
    for old, new in plan['edits']:
        assert text.count(old) == 1, (relative, 'strategist predecessor changed')
        text = text.replace(old, new)
    assert hashlib.sha256(text.encode()).hexdigest() == plan['after_sha256'], relative
    return text
