"""Reverse only the 2026-12-12 provider series edits (files-only providers) in justhodl-symdir before the earlier whole-source assertions.

Khalid: "Continue and don't stop until you have finished every single detail" (every provider's data findable and on
the chart).  The directory now serves lib: ids from data/library/x/ (import, provider name, a /search branch, the
resolver and its cache time); this layer takes exactly those edits out so every older layer sees its own source."""
from pathlib import Path
import hashlib, json
R = Path(__file__).resolve().parents[1]


def normalize(file, raw):
    from symdir_fmp_lane_preservation import normalize as newer
    raw = newer(file, raw)
    manifest = json.loads((R / 'tests/fixtures/provider-series/transition.json').read_bytes()); t = manifest['changes'].get(file)
    if not t: return raw
    digest = lambda s: hashlib.sha256(s).hexdigest()
    if digest(raw) != t['after_sha256']: return raw
    text = raw.decode('utf-8')
    for e in reversed(t['replacements']):
        assert text.count(e['after']) == 1, file
        text = text.replace(e['after'], e['before'])
    before = text.encode('utf-8'); assert digest(before) == t['before_sha256'], file
    return before
