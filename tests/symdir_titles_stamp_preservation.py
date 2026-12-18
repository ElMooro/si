"""Reverse only the 2026-12-16 titles-stamp edits in justhodl-symdir before every older layer.

data/symdir/fred-titles.json read as dead (last written 2026-12-14 by an on-demand bank): mode=titles found nothing left
to title and ended without touching the ledger.  1.10.1 stamps the ledger in place (checked-at metadata) on such a run;
this layer takes exactly those edits out so every older layer sees its own source."""
from pathlib import Path
import hashlib, json
R = Path(__file__).resolve().parents[1]


def normalize(file, raw):
    from symdir_std_names_preservation import normalize as newer
    raw = newer(file, raw)
    manifest = json.loads((R / 'tests/fixtures/symdir-titles-stamp/transition.json').read_bytes()); t = manifest['changes'].get(file)
    if not t: return raw
    digest = lambda s: hashlib.sha256(s).hexdigest()
    if digest(raw) != t['after_sha256']: return raw
    text = raw.decode('utf-8')
    for e in reversed(t['replacements']):
        assert text.count(e['after']) == 1, file
        text = text.replace(e['after'], e['before'])
    before = text.encode('utf-8'); assert digest(before) == t['before_sha256'], file
    return before
