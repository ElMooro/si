"""Reverse only the 2026-12-15 series-cache top-up edits in justhodl-symdir before every older layer.

Coordinator relay 2026-12-15 (chart-pro thread): spot gold (TVC:GOLD) still ended December 11 on both charts.  r_tvsym
now tops up a stale data/series-cache/ copy from the free lanes / FMP lane when the last 30 shared days agree; this layer
takes exactly those edits out so every older layer sees its own source."""
from pathlib import Path
import hashlib, json
R = Path(__file__).resolve().parents[1]


def normalize(file, raw):
    from symdir_titles_stamp_preservation import normalize as newer
    raw = newer(file, raw)
    manifest = json.loads((R / 'tests/fixtures/symdir-cache-topup/transition.json').read_bytes()); t = manifest['changes'].get(file)
    if not t: return raw
    digest = lambda s: hashlib.sha256(s).hexdigest()
    if digest(raw) != t['after_sha256']: return raw
    text = raw.decode('utf-8')
    for e in reversed(t['replacements']):
        assert text.count(e['after']) == 1, file
        text = text.replace(e['after'], e['before'])
    before = text.encode('utf-8'); assert digest(before) == t['before_sha256'], file
    return before
