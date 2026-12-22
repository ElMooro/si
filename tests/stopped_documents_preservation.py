"""Reverse only the recorded 2026-12-22 change that keeps calls from being logged out of files nobody writes any more."""
from pathlib import Path
import hashlib
import json
ROOT = Path(__file__).resolve().parents[1]


def preceding_source(path, text):
    relative = Path(path).relative_to(ROOT).as_posix()
    plan = json.loads((ROOT/'tests/fixtures/stopped-documents/transition.json').read_text(encoding='utf-8'))['sources'].get(relative)
    if plan is None or hashlib.sha256(text.encode()).hexdigest() != plan['after_sha256']: return text
    for old, new in reversed(plan['edits']):
        assert text.count(new) == 1, (relative, 'unexpected edit')
        text = text.replace(new, old)
    assert hashlib.sha256(text.encode()).hexdigest() == plan['before_sha256'], relative
    return text
