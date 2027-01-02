"""Reverse only the exact recorded heat map accuracy edits (2026-12-14) before older release gates.

The edits are recorded in tests/fixtures/heatmap-accuracy/transition.json and reversed here, both complete-file hashes
checked. Unexpected edits fail; no older fixture or hash is regenerated or weakened.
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
    plans = json.loads((ROOT/'tests/fixtures/heatmap-accuracy/transition.json').read_text(encoding='utf-8'))['sources']
    if relative not in plans: return text
    plan = plans[relative]
    assert hashlib.sha256(text.encode()).hexdigest() == plan['after_sha256'], relative
    for old, new in reversed(plan['edits']):
        assert text.count(new) == 1, (relative, 'unexpected heat map accuracy edit')
        text = text.replace(new, old)
    assert hashlib.sha256(text.encode()).hexdigest() == plan['before_sha256'], relative
    return text


def _signed_in(relative, text):
    from sign_in_door_preservation import following_source as after_sign_in_door
    from pages_audit_preservation import following_source as after_pages_audit
    return after_pages_audit(relative, after_sign_in_door(relative, text))


def following_source(path, text):
    """Replay the recorded heat map accuracy edits forward on top of an exact predecessor (used by older gates that
    rebuild a file from its archived predecessor and compare with the live file)."""
    path = Path(path)
    relative = path.relative_to(ROOT).as_posix() if path.is_absolute() else path.as_posix()
    plans = json.loads((ROOT/'tests/fixtures/heatmap-accuracy/transition.json').read_text(encoding='utf-8'))['sources']
    if relative not in plans: return _signed_in(relative, text)
    plan = plans[relative]
    if hashlib.sha256(text.encode()).hexdigest() != plan['before_sha256']: return _signed_in(relative, text)
    for old, new in plan['edits']:
        assert text.count(old) == 1, (relative, 'heat map accuracy predecessor changed')
        text = text.replace(old, new)
    assert hashlib.sha256(text.encode()).hexdigest() == plan['after_sha256'], relative
    return _signed_in(relative, text)
