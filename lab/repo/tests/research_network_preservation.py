"""Reverse only the exact recorded network integration before older release gates.

Both complete-source hashes remain checked. Unexpected edits fail; historical
fixtures and their hashes are never regenerated or weakened.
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
    from copp_gate_preservation import without as before_copp_gate
    text = before_copp_gate(text)
    from stopped_feed_age_preservation import preceding_source as before_stopped_feed_age
    text = before_stopped_feed_age(path, text)
    from picks_audit_preservation import preceding_source as before_picks_audit
    text = before_picks_audit(path, text)
    from risk_pages_preservation import preceding_source as before_risk_pages
    text = before_risk_pages(path, text)
    from katlin_average_preservation import preceding_source as before_average
    text = before_average(path, text)
    from sign_in_door_preservation import preceding_source as before_sign_in_door
    text = before_sign_in_door(path, text)
    from stopped_documents_preservation import preceding_source as before_stopped_documents
    text = before_stopped_documents(path, text)
    from stale_series_preservation import preceding_source as before_stale_series
    text = before_stale_series(path, text)
    from heatmap_accuracy_preservation import preceding_source as before_heatmap_accuracy
    text = before_heatmap_accuracy(path, text)
    from massive_door_preservation import preceding_source as before_door
    text = before_door(path, text)
    from risk_composite_preservation import preceding_source as before_risk
    text = before_risk(path, text)
    from ranker_schedule_preservation import preceding_source as before_schedule
    text = before_schedule(path, text)
    from ticker_batch_preservation import preceding_source as before_batch
    text = before_batch(path, text)
    plans = json.loads((ROOT/'tests/fixtures/research-network/transition.json').read_text(encoding='utf-8'))['sources']
    if relative not in plans: return text
    plan = plans[relative]
    assert hashlib.sha256(text.encode()).hexdigest() == plan['after_sha256'], relative
    for old, new in reversed(plan['edits']):
        assert text.count(new) == 1, (relative, 'unexpected integration edit')
        text = text.replace(new, old)
    assert hashlib.sha256(text.encode()).hexdigest() == plan['before_sha256'], relative
    return text
