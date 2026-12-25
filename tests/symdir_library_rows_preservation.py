"""Reverse only the 2026-12-23 library-rows edit in justhodl-symdir (1.10.4) before every older layer.

Khalid, 2026-12-22: "Look up where tradingview get their free sources frkm and any missing ones to my system".  A watchlist row wired to
one of JustHodl's own library series froze at the answer saved on its first opening; 1.10.4 reads the library first.  This layer takes
exactly that edit and the version line out."""
from pathlib import Path
import hashlib, json
R = Path(__file__).resolve().parents[1]


def normalize(file, raw):
    from symdir_direct_fred_preservation import normalize as newer
    raw = newer(file, raw)
    manifest = json.loads((R / 'tests/fixtures/symdir-library-rows/transition.json').read_bytes()); t = manifest['changes'].get(file)
    if not t: return raw
    digest = lambda s: hashlib.sha256(s).hexdigest()
    if digest(raw) != t['after_sha256']: return raw
    text = raw.decode('utf-8')
    for e in reversed(t['replacements']):
        assert text.count(e['after']) == 1, file
        text = text.replace(e['after'], e['before'])
    before = text.encode('utf-8'); assert digest(before) == t['before_sha256'], file
    return before
