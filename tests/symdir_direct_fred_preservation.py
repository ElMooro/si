"""Reverse only the 2026-12-25 direct-readings edit in justhodl-symdir (1.10.5) before every older layer.

Khalid, 2026-12-24: "Keep fred and also get those numbers from their main sources directly".  A FRED chart keeps FRED's readings and
adds the newer ones its publisher already has; with none stored it opens from the publisher's copy.  This layer takes exactly that
edit and the version line out."""
from pathlib import Path
import hashlib, json
R = Path(__file__).resolve().parents[1]


def normalize(file, raw):
    from symdir_stopped_fred_preservation import normalize as newer
    raw = newer(file, raw)
    manifest = json.loads((R / 'tests/fixtures/symdir-direct-fred/transition.json').read_bytes()); t = manifest['changes'].get(file)
    if not t: return raw
    digest = lambda s: hashlib.sha256(s).hexdigest()
    if digest(raw) != t['after_sha256']: return raw
    text = raw.decode('utf-8')
    for e in reversed(t['replacements']):
        assert text.count(e['after']) == 1, file
        text = text.replace(e['after'], e['before'])
    before = text.encode('utf-8'); assert digest(before) == t['before_sha256'], file
    return before
