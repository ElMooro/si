"""Reverse the exact sentiment-page Google Trends manifest edit (2026-12-11, ops 7401) before older preservation gates.

Commit 27bf9760 recorded the reviewed sentiment.html change in the website-research-status import manifest
without a layer of its own, so every older gate saw an unexpected manifest. Both complete-source hashes are
checked; unexpected edits fail.
"""
from pathlib import Path
import hashlib
import json
ROOT = Path(__file__).resolve().parents[1]


def preceding_source(path, text):
    path = Path(path)
    if not path.is_absolute():
        path = ROOT / path
    plans = json.loads((ROOT/'tests/fixtures/sentiment-google-trends/transition.json').read_text(encoding='utf-8'))['sources']
    relative = path.relative_to(ROOT).as_posix()
    if relative not in plans:
        return text
    plan = plans[relative]
    assert hashlib.sha256(text.encode()).hexdigest() == plan['after_sha256'], relative
    for old, new in reversed(plan['edits']):
        assert text.count(new) == 1, (relative, 'unexpected sentiment google-trends edit')
        text = text.replace(new, old)
    assert hashlib.sha256(text.encode()).hexdigest() == plan['before_sha256'], relative
    return text
