"""Reverse the exact made-up-numbers edits (2026-12-11, ops 7401) before older preservation gates.

sentiment.html no longer shows google-trends-agent's random search values; it reads the real Google Trends document
(data/google-trends.json, justhodl-google-trends). The website-research-status import manifest records that reviewed
page change and the new page hash. Both complete-source hashes are checked; unexpected edits fail.
"""
from pathlib import Path
import hashlib
import json
ROOT = Path(__file__).resolve().parents[1]


def preceding_source(path, text):
    path = Path(path)
    if not path.is_absolute():
        path = ROOT / path
    plans = json.loads((ROOT/'tests/fixtures/made-up-numbers/transition.json').read_text(encoding='utf-8'))['sources']
    relative = path.relative_to(ROOT).as_posix()
    if relative not in plans:
        return text
    plan = plans[relative]
    assert hashlib.sha256(text.encode()).hexdigest() == plan['after_sha256'], relative
    for old, new in reversed(plan['edits']):
        assert text.count(new) == 1, (relative, 'unexpected made-up-numbers edit')
        text = text.replace(new, old)
    assert hashlib.sha256(text.encode()).hexdigest() == plan['before_sha256'], relative
    return text
