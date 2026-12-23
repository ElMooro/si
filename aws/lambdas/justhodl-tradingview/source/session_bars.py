"""Second origin for listed US prices: the site's own whole-market session file.

The provider lane may ask for at most 96 quotes in a run, while the catalog holds some 2,300 listed names.  A name
the lane did not reach kept a price from September although data/warm/polygon-full/today.json.gz (justhodl-polygon-today)
holds the last price of every US stock and fund for the newest session.  One read of that file, no provider request.
Used only when the name's own quote was not obtained, only for a row TradingView lists on a US exchange, and only
while the session is inside the same age ceiling as a native quote.  Never a source of trade permission."""
from datetime import datetime, timezone
import gzip
import json
import price_model as model

KEY = 'data/warm/polygon-full/today.json.gz'
US_EXCHANGES = {'NASDAQ', 'NYSE', 'AMEX', 'CBOE', 'ARCA', 'NYSEARCA', 'BATS'}
# What belonged to the replaced quote and would be untrue beside another price.
NATIVE_FIELDS = ('contract_version', 'evidence', 'replay', 'exact', 'prev', 'change', 'chg_pct', 'provider_reported_change_percent',
                 'previous_observation_date', 'previous_period_start', 'observation_period_start', 'observed_at', 'source_window',
                 'provider_regular_market_at', 'calculated_at', 'provider_identifiers', 'instrument_id', 'identity_scope',
                 'identity_conflict', 'period_completed_verified', 'previous_aggregate_scope_unverified', 'mapping', 'adapter',
                 'superseded_legacy_measurement', 'observation_date_timezone')


def load(s3, bucket):
    """The session file, or {} when it cannot be read (the rows then keep their last good price, marked old)."""
    try:
        raw = s3.get_object(Bucket=bucket, Key=KEY)['Body'].read()
        doc = json.loads(gzip.decompress(raw) if raw[:2] == b'\x1f\x8b' else raw)
        return doc if isinstance(doc, dict) and isinstance(doc.get('rows'), dict) else {}
    except Exception as exc:
        print('[tv-vault] session file not read: %s' % type(exc).__name__)
        return {}


def apply(row, identity, doc, now):
    """Put the session's last price on `row`; False (row untouched) when the file has nothing current for it."""
    provider, symbol = identity
    if provider not in ('fmp', 'polygon') or not set(row.get('exchanges') or []) & US_EXCHANGES:
        return False
    bar = (doc.get('rows') or {}).get(symbol)
    try:
        start = datetime.fromtimestamp(int(doc['t']), timezone.utc)
        price = float(model.number(bar[3]))
        session = str(doc['session'])
        stamp = datetime.fromtimestamp(int(bar[6]) / 1000, timezone.utc)
    except (KeyError, IndexError, TypeError, ValueError):
        return False
    age = (now - start).total_seconds()
    if price <= 0 or not 0 <= age <= model.MAX_AGE or stamp > now:
        return False
    for field in NATIVE_FIELDS:
        row.pop(field, None)
    row.update(value=price, status='LIVE', asof=session, observation_date=session, currency='USD', unit='USD_per_share',
               change_unit='USD_per_share', source='session-file:' + symbol, provider='session-file', provider_symbol=symbol,
               resolved_via=('poly' if provider == 'polygon' else provider) + ':' + symbol,
               expected_price_identity=':'.join(identity), fetched_at=str(doc.get('generated_at')), cached=False,
               age_reference_at=start.isoformat(), age_basis='start of the session the price belongs to',
               comparison_basis='no earlier close in this file; no change is shown',
               price_kind='last price of the session, not an executable fill',
               calls_eligible=False, sizing_eligible=False, execution_eligible=False, comparison_eligible=False,
               quality={'status': 'session_file', 'observation_age_seconds': age, 'max_observation_age_seconds': model.MAX_AGE,
                        'release_calendar_verified': False},
               resolution_note="The name's own quote was not reached this run; last price of the %s session from the site's "
                               "whole-market file." % session)
    return True
