"""Reverse only the 2026-12-25 slow-guard edit in justhodl-symdir (commit aa8ac3ef) before every older layer.

A lookup ends after 60 seconds and a slow failure is remembered.  This layer takes exactly the lines out that joined the new test
to the engine's list and the guard to the lists door."""
from pathlib import Path
import hashlib, json
R = Path(__file__).resolve().parents[1]


def normalize(file, raw):
    manifest = json.loads((R / 'tests/fixtures/symdir-slow-guard/transition.json').read_bytes()); t = manifest['changes'].get(file)
    if not t: return raw
    digest = lambda s: hashlib.sha256(s).hexdigest()
    if digest(raw) != t['after_sha256']: return raw
    text = raw.decode('utf-8')
    for e in reversed(t['replacements']):
        assert text.count(e['after']) == 1, file
        text = text.replace(e['after'], e['before'])
    before = text.encode('utf-8'); assert digest(before) == t['before_sha256'], file
    return before
