"""Reverse only the 2026-12-17/18 standard-names edits in justhodl-symdir before every older layer.

Khalid, 2026-12-17: "us10y is for us 10 year treasury. Fix and map everything so they can show on my watchlist".
1.10.2 serves standard trader names (US10Y, DXY, SPX, ES1!, EURUSD, ICE BofA semi-annual YTW ...) from std-names.json,
gives any failing id one more try through that table, refreshes a standard name's cached quote after 3 hours and puts the
typed standard name first in /search; this layer takes exactly those edits out so every older layer sees its own source."""
from pathlib import Path
import hashlib, json
R = Path(__file__).resolve().parents[1]


def normalize(file, raw):
    from symdir_tenor_fix_preservation import normalize as newer
    raw = newer(file, raw)
    manifest = json.loads((R / 'tests/fixtures/symdir-std-names/transition.json').read_bytes()); t = manifest['changes'].get(file)
    if not t: return raw
    digest = lambda s: hashlib.sha256(s).hexdigest()
    if digest(raw) != t['after_sha256']: return raw
    text = raw.decode('utf-8')
    for e in reversed(t['replacements']):
        assert text.count(e['after']) == 1, file
        text = text.replace(e['after'], e['before'])
    before = text.encode('utf-8'); assert digest(before) == t['before_sha256'], file
    return before
