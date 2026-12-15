"""Reverse only the 2026-12-13 FMP lane edits in justhodl-symdir before every older layer.

Khalid 2026-12-13: "Yes, do it" (wire his paid FMP plan into the watchlist: non-US listings, world indexes, currency
crosses).  r_tvsym asks fmp_lane after the tv-bars bank, quote refreshes FMP-served ids daily, mode fmp-warm banks a
list; this layer takes exactly those edits out so every older layer sees its own source."""
from pathlib import Path
import hashlib, json
R = Path(__file__).resolve().parents[1]


def normalize(file, raw):
    from symdir_cache_topup_preservation import normalize as newer
    raw = newer(file, raw)
    manifest = json.loads((R / 'tests/fixtures/symdir-fmp-lane/transition.json').read_bytes()); t = manifest['changes'].get(file)
    if not t: return raw
    digest = lambda s: hashlib.sha256(s).hexdigest()
    if digest(raw) != t['after_sha256']: return raw
    text = raw.decode('utf-8')
    for e in reversed(t['replacements']):
        assert text.count(e['after']) == 1, file
        text = text.replace(e['after'], e['before'])
    before = text.encode('utf-8'); assert digest(before) == t['before_sha256'], file
    return before
