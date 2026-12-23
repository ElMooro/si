"""Reverse only the 2026-12-18 tenor fix in justhodl-symdir (1.10.3) before every older layer.

Khalid, 2026-12-18 14:51 UTC: "we had a erong mapping for the missing ones more than anything".  tv_equivalents sent a
3-YEAR government yield (TVC:HK03Y, TVC:CH03Y ...) to the 3-month interbank rate; 1.10.3 keeps that fallback only for a
3-month bill (TVC:XX03MY).  This layer takes exactly that edit and the version line out."""
from pathlib import Path
import hashlib, json
R = Path(__file__).resolve().parents[1]


def normalize(file, raw):
    from symdir_library_rows_preservation import normalize as newer
    raw = newer(file, raw)
    manifest = json.loads((R / 'tests/fixtures/symdir-tenor-fix/transition.json').read_bytes()); t = manifest['changes'].get(file)
    if not t: return raw
    digest = lambda s: hashlib.sha256(s).hexdigest()
    if digest(raw) != t['after_sha256']: return raw
    text = raw.decode('utf-8')
    for e in reversed(t['replacements']):
        assert text.count(e['after']) == 1, file
        text = text.replace(e['after'], e['before'])
    before = text.encode('utf-8'); assert digest(before) == t['before_sha256'], file
    return before
