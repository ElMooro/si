from pathlib import Path
import hashlib,json
R=Path(__file__).resolve().parents[2]
# Same peel as tests/helpers/worker-userstore-preservation.cjs peelHeatRange.
# Stored worker is the raw blob; fixture after_sha256 is the peeled blob.
_HEAT_AFTER = "4c4c7c9bb4ebec4bea6a733c722bda35991e8ea1ac3500d9a35d1dcbd41b4c99"
_HEAT_BEFORE = "128f5848c65c334aaddc03b668de0f0a025a7b14fb69e6a00ac555a42dae1015"
_HEAT_FROM = '        const yUrl = range === "max"\n'
_HEAT_TO = '        const yUrl = range === "max" || forceYahoo\n'

def peel_heat_range(raw, file):
    if file != "cloudflare/workers/justhodl-data-proxy/src/index.js":
        return raw
    if hashlib.sha256(raw.encode()).hexdigest() != _HEAT_AFTER:
        return raw
    assert raw.count(_HEAT_FROM) == 1, "yf range"
    raw = raw.replace(_HEAT_FROM, _HEAT_TO, 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == _HEAT_BEFORE, file
    return raw

def peel_edge_revalidate(raw, file):
    """ops 6551 (2026-10-20): revalidated edge copies; same peel as peelEdgeRevalidate in the .cjs helper.  Without it
    every Lambda deploy failed this gate from commit 12246d7f on (the JS chain was taught, this one was not)."""
    t = json.loads((R/'tests/fixtures/worker-edge-revalidate/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "edge revalidate hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw

def peel_crawler_gate(raw, file):
    """ops 6628 (2026-10-23): crawler gate; same peel as the .cjs helper's crawler-gate block.  The JS chain was taught
    at 14261948e, this one was not, so every Lambda deploy failed preflight until this peel (same trap as ops 6551)."""
    t = json.loads((R/'tests/fixtures/worker-crawler-gate/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "crawler gate hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw

def peel_crypto_tape(raw, file):
    """2026-11-21: same-coin rule and forming bar of the banked crypto tape; same peel as peelCryptoTape in the .cjs helper.
    Both chains are taught in the same commit (the ops 6551 / 6628 trap: a Lambda deploy fails preflight when only the JS one is)."""
    t = json.loads((R/'tests/fixtures/worker-crypto-tape/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "crypto tape hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw

def peel_massive_standin(raw, file):
    """2026-12-02: the stand-in for Massive on /stream, /quotes, /ohlc and /poly; same peel as peelMassiveStandin in the .cjs helper.
    Both chains are taught in the same commit (the ops 6551 / 6628 trap: a Lambda deploy fails preflight when only the JS one is)."""
    t = json.loads((R/'tests/fixtures/worker-massive-standin/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "massive stand-in hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw

def peel_news_flow(raw, file):
    """2027-01-01: the news flow that asks Yahoo's feed only; same peel as peelNewsFlow in the .cjs helper (the newest layer, taken off inside peel_yahoo_stand_in)."""
    t = json.loads((R/'tests/fixtures/worker-news-flow/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "news flow hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw


def peel_yahoo_stand_in(raw, file):
    """2026-12-31: the yahoo stand-ins of futures; same peel as peelShortRange in the .cjs helper (the newest layer, taken off inside peel_ai_practice)."""
    raw = peel_news_flow(raw, file)
    t = json.loads((R/'tests/fixtures/worker-yahoo-stand-in/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "yahoo stand-in hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw


def peel_short_range(raw, file):
    """2026-12-31: the short ranges of futures; same peel as peelShortRange in the .cjs helper (the newest layer, taken off inside peel_ai_practice)."""
    raw = peel_yahoo_stand_in(raw, file)
    t = json.loads((R/'tests/fixtures/worker-short-range/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "short range hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw


def peel_ai_practice(raw, file):
    """2026-12-27: the desk of the coding AI's practice; same peel as peelAiPractice in the .cjs helper (taken off inside peel_brain_videos)."""
    raw = peel_short_range(raw, file)
    t = json.loads((R/'tests/fixtures/worker-ai-practice/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "ai practice hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw


def peel_brain_videos(raw, file):
    """2026-12-27: the written-out videos of the brain; same peel as peelBrainVideos in the .cjs helper (the newest layer, taken off inside peel_empty_preflight)."""
    raw = peel_ai_practice(raw, file)
    t = json.loads((R/'tests/fixtures/worker-brain-videos/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "brain videos hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw


def peel_empty_preflight(raw, file):
    """2026-12-26: a preflight is always answered empty; same peel as peelEmptyPreflight in the .cjs helper (the newest layer, taken off inside peel_second_secret)."""
    raw = peel_brain_videos(raw, file)
    t = json.loads((R/'tests/fixtures/worker-empty-preflight/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "empty preflight hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw


def peel_second_secret(raw, file):
    """2026-12-25: a second service secret accepted while the pass is being changed; same peel as peelSecondSecret in the .cjs helper (the newest layer, taken off inside peel_saved_copies)."""
    raw = peel_empty_preflight(raw, file)
    t = json.loads((R/'tests/fixtures/worker-second-secret/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "second secret hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw


def peel_saved_copies(raw, file):
    """2026-12-25: saved copies served while the symbol engine is switched off; same peel as peelSavedCopies in the .cjs helper (the newest layer, taken off inside peel_owner_session)."""
    raw = peel_second_secret(raw, file)
    t = json.loads((R/'tests/fixtures/worker-saved-copies/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "saved copies hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw


def peel_owner_session(raw, file):
    """2026-12-25: the sign-in for the owner's allowed computer; same peel as peelOwnerSession in the .cjs helper (the newest layer, taken off inside peel_sharadar_desk)."""
    raw = peel_saved_copies(raw, file)
    t = json.loads((R/'tests/fixtures/worker-owner-session/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "owner session hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw


def peel_sharadar_desk(raw, file):
    """2026-12-24: the owner's Sharadar route; same peel as peelSharadarDesk in the .cjs helper (the newest layer, taken off inside peel_sign_in_door)."""
    raw = peel_owner_session(raw, file)
    t = json.loads((R/'tests/fixtures/worker-sharadar-desk/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "sharadar desk hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw


def peel_sign_in_door(raw, file):
    """2026-12-23: the sign-in door's check; same peel as peelSignInDoor in the .cjs helper (taken off inside peel_ticker_changes)."""
    raw = peel_sharadar_desk(raw, file)
    t = json.loads((R/'tests/fixtures/worker-sign-in-door/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "sign-in door hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw


def peel_ticker_changes(raw, file):
    """2026-12-22: a changed ticker goes on under the new one on /yf-ohlc; same peel as peelTickerChanges in the .cjs helper (the newest layer, taken off inside peel_crypto_deep)."""
    raw = peel_sign_in_door(raw, file)
    t = json.loads((R/'tests/fixtures/worker-ticker-changes/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "ticker changes hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw


def peel_crypto_deep(raw, file):
    """2026-12-17: a coin's days before Yahoo from data/crypto-deep; same peel as peelCryptoDeep in the .cjs helper (taken off inside peel_coin_history, after peel_ticker_changes)."""
    raw = peel_ticker_changes(raw, file)
    t = json.loads((R/'tests/fixtures/worker-crypto-deep/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "crypto deep hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw


def peel_coin_history(raw, file):
    """2026-12-16: a coin's older FMP intraday rows; same peel as peelCoinHistory in the .cjs helper (taken off inside peel_deep_intraday, after peel_crypto_deep)."""
    raw = peel_crypto_deep(raw, file)
    t = json.loads((R/'tests/fixtures/worker-coin-history/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "coin history hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw


def peel_deep_intraday(raw, file):
    """2026-12-16: the older FMP intraday bars named on /ohlc; same peel as peelDeepIntraday in the .cjs helper (the newest layer, taken off inside peel_stale_tail)."""
    raw = peel_coin_history(raw, file)
    t = json.loads((R/'tests/fixtures/worker-deep-intraday/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "deep intraday hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw


def peel_stale_tail(raw, file):
    """2026-12-15: the stale-bank tail on daily /yf-ohlc; same peel as peelStaleTail in the .cjs helper (both chains in one commit)."""
    raw = peel_deep_intraday(raw, file)
    t = json.loads((R/'tests/fixtures/worker-stale-tail/transition.json').read_bytes())
    if file != t['path'] or hashlib.sha256(raw.encode()).hexdigest() != t['after_sha256']:
        return raw
    for e in reversed(t['replacements']):
        assert raw.count(e['after']) == 1, "stale tail hunk"
        raw = raw.replace(e['after'], e['before'], 1)
    assert hashlib.sha256(raw.encode()).hexdigest() == t['before_sha256'], file
    return raw

def normalize(raw,file):
    raw = peel_stale_tail(raw, file)
    raw = peel_massive_standin(raw, file)
    raw = peel_crypto_tape(raw, file)
    raw = peel_crawler_gate(raw, file)
    raw = peel_edge_revalidate(raw, file)
    raw = peel_heat_range(raw, file)
    t=json.loads((R/'tests/fixtures/worker-userstore/transition.json').read_bytes())['entries'].get(file)
    if not t:
        return raw
    digest=lambda s:hashlib.sha256(s.encode()).hexdigest()
    assert digest(raw)==t['after_sha256']
    for e in reversed(t['replacements']):
        assert raw.count(e['after'])==1
        raw=raw.replace(e['after'],e['before'])
    assert digest(raw)==t['before_sha256']
    assert raw==(R/t['before_path']).read_text(encoding='utf-8')
    return raw
