"""
justhodl-fleet-freshness-monitor
================================
Detects silent failures the fleet-error-monitor can't see:
  - Lambda completes 200 (no error) but didn't actually write its expected
    output (the 35-Lambda silent-except-print-around-put_object pattern)
  - S3 freshness drift (CDN cache hits, partition writes to wrong key)
  - Provider API silent degradation (FRED returns 0 rows but no error)

Uses the EXISTING manifest schema at data/_freshness-manifest.json:
{
  "rules": [{"prefix": "data/", "default_max_age_h": 26.0}],
  "exclude_prefixes": ["data/archive/", "data/_archive/", ...],
  "admin_only_keys": ["data/khalid-config.json", ...],
  "key_overrides": {"data/options-flow-scanner.json": 0.2, ...}
}

Logic:
  - Walk every rule's prefix via list_objects_v2
  - Skip excluded prefixes + admin_only_keys
  - Lookup max_age_h from key_overrides first, else rule's default
  - head_object + compare LastModified
  - Alert if age > max_age_h * ALERT_RATIO

Output:
  data/_freshness-monitor.json with last run state
  Telegram + SNS alerts (deduped 4h per key)

v3.1.0 (2026-12-03, after the "648 new stale key(s)" notice that came every morning):
  - a document stored packed (gzip) is unpacked before it is read; five sound documents were called invalid;
  - each document is judged against the schedule of the engine that writes it, read from the live engine
    directory (data/engine-registry.json): a document may reach its limit (flat, or set by hand in key_overrides),
    or 15 hours after its engine's next scheduled run, whichever is later. A weekly engine's document is no
    longer overdue after 39 hours; no limit is ever tightened;
  - the notice names what became overdue SINCE THE RUN BEFORE (the monitor runs once a day; the 4 hour memory
    made every standing row "new" each morning), with the open total, and a weekly reminder when nothing is new.
  - a finding's line says how its engine's own runs ended over three days (CloudWatch run and failed-run counts,
    asked only for the engines behind the findings): "failed every run", "has not run", or "ran without error,
    the document was not rewritten" - a document is also left alone when nothing changed at its source.
  The report's states and fields are unchanged.
"""
import os, json, re, time, math, zlib, calendar, urllib.request, urllib.parse
import boto3
from datetime import datetime, timedelta, timezone
from botocore.exceptions import ClientError
from concurrent.futures import ThreadPoolExecutor, as_completed
from private_artifact import is_private_source
from public_brain_projection import FRESHNESS_REASONS, PUBLIC_FRESHNESS_REPORT, sanitize_public

VERSION = "3.1.0"   # 3.0.0 audit 2026-09-08 INST-13; 3.1.0 packed documents, each engine's own schedule, a notice of what changed
REGION = os.environ.get('AWS_REGION', 'us-east-1')
ACCOUNT = '857687956942'
BUCKET = os.environ.get('S3_BUCKET', 'justhodl-dashboard-live')
SNS_ARN = os.environ.get('SNS_ARN', f'arn:aws:sns:{REGION}:{ACCOUNT}:justhodl-fleet-alerts')
TELEGRAM_BOT_TOKEN = os.environ.get('TELEGRAM_BOT_TOKEN', '')
TELEGRAM_CHAT_ID = os.environ.get('TELEGRAM_CHAT_ID', '')
DEDUPE_HOURS = int(os.environ.get('DEDUPE_HOURS', '4'))
DEFAULT_MAX_AGE_H = float(os.environ.get('DEFAULT_MAX_AGE_H', '26'))
ALERT_RATIO = float(os.environ.get('ALERT_RATIO', '1.5'))
MAX_KEYS_PER_RULE = int(os.environ.get('MAX_KEYS_PER_RULE', '10000'))

s3 = boto3.client('s3', region_name=REGION)
sns = boto3.client('sns', region_name=REGION)


def send_telegram(msg):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return False
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        data = urllib.parse.urlencode({
            'chat_id': TELEGRAM_CHAT_ID,
            'text': msg[:4000],
            'parse_mode': 'Markdown',
            'disable_web_page_preview': 'true',
        }).encode()
        req = urllib.request.Request(url, data=data, method='POST')
        try:
            urllib.request.urlopen(req, timeout=10)
            return True
        except urllib.error.HTTPError as he:
            if he.code == 400:  # Markdown entity parse failure (underscores in keys) → resend plain
                data2 = urllib.parse.urlencode({'chat_id': TELEGRAM_CHAT_ID, 'text': msg[:4000],
                                                'disable_web_page_preview': 'true'}).encode()
                urllib.request.urlopen(urllib.request.Request(url, data=data2, method='POST'), timeout=10)
                return True
            raise
    except Exception as e:
        print("[telegram] DELIVERY_FAILED")
        return False


def publish_sns(subject, msg):
    try:
        sns.publish(TopicArn=SNS_ARN, Subject=subject[:100], Message=msg)
        return True
    except Exception as e:
        print("[sns] DELIVERY_FAILED")
        return False


def load_manifest(stamp=True):
    """Load the rules-based manifest from S3. Returns None if missing."""
    try:
        obj = s3.get_object(Bucket=BUCKET, Key='data/_freshness-manifest.json')
        m = json.loads(obj['Body'].read().decode())
        # ops 4264: living doc -- every run validates these rules, so say so.
        # (4255 forensics flagged this key 651h stale; it is a rules file the
        # monitor consumes, and the honest freshness signal is validation.)
        try:
            if stamp and isinstance(m, dict):
                m['last_validated'] = datetime.now(timezone.utc).isoformat()
                m['validated_by'] = 'justhodl-fleet-freshness-monitor'
                s3.put_object(Bucket=BUCKET,
                              Key='data/_freshness-manifest.json',
                              Body=json.dumps(m, default=str).encode(),
                              ContentType='application/json',
                              CacheControl='no-store')
        except Exception as e:
            print("[manifest-stamp] WRITE_FAILED")
        return m
    except ClientError as e:
        if e.response['Error']['Code'] in ('NoSuchKey', '404'):
            return None
        raise


def is_excluded(key, manifest):
    """Check if a key should be skipped (excluded prefix or admin-only)."""
    if is_private_source(key):
        return True
    excl_prefixes = manifest.get('exclude_prefixes', []) or []
    if any(key.startswith(p) for p in excl_prefixes):
        return True
    admin_only = set(manifest.get('admin_only_keys', []) or [])
    if key in admin_only:
        return True
    # Skip the monitor's own state files (would never go stale by themselves)
    self_keys = (
        'data/_freshness-manifest.json',
        'data/_freshness-monitor.json',
        'data/_freshness-alert-history.json',
        'data/_freshness-seen-keys.json',
        'data/_fleet-monitor.json',
        'data/_fleet-monitor-alert-history.json',
    )
    if key in self_keys:
        return True
    return False


def resolve_max_age(key, rule, manifest):
    """Lookup the max-age threshold for a key. Override > rule default."""
    overrides = manifest.get('key_overrides', {}) or {}
    if key in overrides:
        try:
            value = overrides[key]
            return float(value.get('max_age_h', value.get('default_max_age_h', DEFAULT_MAX_AGE_H)) if isinstance(value, dict) else value)
        except Exception:
            pass
    return float(rule.get('default_max_age_h', DEFAULT_MAX_AGE_H))


def list_keys_under_rule(rule):
    """Enumerate all keys under a rule's prefix (cap at MAX_KEYS_PER_RULE).
    audit 2026-09-08 INST-13: returns (keys, truncated) -- a hit on the cap is reported, never silent."""
    prefix = rule.get('prefix', 'data/')
    keys = []
    paginator = s3.get_paginator('list_objects_v2')
    kw = {'Bucket': BUCKET, 'Prefix': prefix}
    # audit 2026-09-08 INST-13 (ops 5225 finding): listing data/ without a delimiter walks the 9.7M-object
    # warehouse and hits the cap after 10,000 keys, so most expected feeds were never even enumerated.
    # Depth-1 by default; a rule sets "recursive": true to opt into a full walk.
    if rule.get('delimiter'):
        kw['Delimiter'] = rule['delimiter']
    elif not rule.get('recursive'):
        kw['Delimiter'] = '/'
    for page in paginator.paginate(**kw):
        for obj in page.get('Contents', []):
            keys.append(obj)
            if len(keys) >= MAX_KEYS_PER_RULE:
                return keys, True
    return keys, False


# ── each engine's own schedule (v3.1.0) ───────────────────────────────────────
# The flat limit (26 h x 1.5 = 39 h) is right for an engine that runs every day: one missed run and 15 hours.
# The same idea for any schedule: a document dated t is overdue once its engine's next scheduled run after t is
# more than GRACE_H hours in the past. The flat limit stays the floor, so this only ever gives a document longer.
GRACE_H = float(os.environ.get('SCHEDULE_GRACE_H', '15'))
REGISTRY_KEY = 'data/engine-registry.json'
REGISTRY_MAX_AGE_H = float(os.environ.get('REGISTRY_MAX_AGE_H', '80'))
_DOW = {'SUN': 1, 'MON': 2, 'TUE': 3, 'WED': 4, 'THU': 5, 'FRI': 6, 'SAT': 7}
_MONTH = {m.upper(): i for i, m in enumerate(calendar.month_abbr) if m}


def _cron_field(expr, lo, hi, names=None):
    def val(tok):
        tok = tok.upper()
        return names[tok] if names and tok in names else int(tok)
    out = set()
    for part in expr.split(','):
        step = 1
        if '/' in part:
            part, s = part.split('/')
            step = int(s)
        if part in ('*', '?'):
            a, b = lo, hi
        elif '-' in part:
            a, b = (val(x) for x in part.split('-'))
        else:
            a = val(part)
            b = hi if step > 1 else a
        if not (lo <= a <= hi and lo <= b <= hi and step >= 1):
            raise ValueError('schedule field out of range')
        seq = list(range(a, b + 1)) if a <= b else list(range(a, hi + 1)) + list(range(lo, b + 1))
        out.update(seq[::step])
    return sorted(out)


def parse_schedule(expr, tz=None):
    """An EventBridge schedule expression -> a small dict, or None when it is not understood (the flat limit applies)."""
    try:
        expr = (expr or '').strip()
        m = re.fullmatch(r'rate\((\d+)\s+(minute|minutes|hour|hours|day|days)\)', expr)
        if m:
            n, unit = int(m.group(1)), m.group(2)
            hours = n / 60 if unit.startswith('minute') else n if unit.startswith('hour') else n * 24
            return {'rate_h': hours} if hours > 0 else None
        m = re.fullmatch(r'cron\((.+)\)', expr)
        f = m.group(1).split() if m else []
        if len(f) < 5:
            return None
        last_day = f[2].upper() == 'L'
        zone = None
        if tz and tz not in ('UTC', 'Etc/UTC', 'GMT', 'Z'):
            from zoneinfo import ZoneInfo
            zone = ZoneInfo(tz)
        return {'minutes': _cron_field(f[0], 0, 59), 'hours': _cron_field(f[1], 0, 23),
                'doms': None if f[2] in ('*', '?') or last_day else set(_cron_field(f[2], 1, 31)),
                'months': set(_cron_field(f[3], 1, 12, _MONTH)),
                'dows': None if f[4] in ('*', '?') else set(_cron_field(f[4], 1, 7, _DOW)),
                'last_day': last_day, 'zone': zone}
    except Exception:
        return None


def next_run_after(spec, t):
    """The first scheduled start strictly after t (timezone-aware), in UTC; None if none within two years."""
    if 'rate_h' in spec:
        return t + timedelta(hours=spec['rate_h'])
    zone = spec.get('zone') or timezone.utc
    local = t.astimezone(zone)
    day = local.replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=None)
    naive = local.replace(tzinfo=None)
    for _ in range(740):
        ok = day.month in spec['months']
        if ok and spec['last_day']:
            ok = day.day == calendar.monthrange(day.year, day.month)[1]
        if ok and spec['doms'] is not None:
            ok = day.day in spec['doms']
        if ok and spec['dows'] is not None:
            ok = ((day.weekday() + 1) % 7) + 1 in spec['dows']
        if ok:
            for h in spec['hours']:
                for mi in spec['minutes']:
                    cand = day.replace(hour=h, minute=mi)
                    if cand > naive:
                        return cand.replace(tzinfo=zone).astimezone(timezone.utc)
        day += timedelta(days=1)
    return None


class Rhythm:
    """The enabled schedules of one engine."""

    def __init__(self, entries):
        self.specs = [s for s in (parse_schedule(e, tz) for e, tz in entries) if s]

    def next_after(self, t):
        runs = [x for x in (next_run_after(s, t) for s in self.specs) if x]
        return min(runs) if runs else None


def allowed_age_h(t, flat_h, rhythms):
    """Hours a document dated t may reach before it is overdue: the flat limit, or GRACE_H hours after the next
    scheduled run of the engine that writes it, whichever is later. Several writers: the soonest run decides."""
    try:
        runs = [x for x in (r.next_after(t) for r in rhythms or ()) if x]
        if not runs:
            return flat_h
        return max(flat_h, (min(runs) - t).total_seconds() / 3600 + GRACE_H)
    except Exception:
        return flat_h


def load_rhythms(now, writers):
    """engine -> Rhythm from the live engine directory, and its lists of written documents added to `writers`.
    An absent, unreadable or old directory gives {}: every document then keeps the flat limit, as before 3.1.0."""
    try:
        raw, _ = _unpack(s3.get_object(Bucket=BUCKET, Key=REGISTRY_KEY)['Body'].read())
        doc = json.loads(raw)
        made = _parse_ts(doc.get('generated_at'))
        if not made or (now - made).total_seconds() / 3600 > REGISTRY_MAX_AGE_H:
            print("[freshness-monitor] SCHEDULES_UNAVAILABLE directory_old")
            return {}
        out = {}
        for name, rec in (doc.get('engines') or {}).items():
            if not isinstance(rec, dict):
                continue
            entries = [(x.get('expr'), x.get('tz')) for x in rec.get('schedules') or []
                       if isinstance(x, dict) and x.get('state') == 'ENABLED' and x.get('expr')]
            rhythm = Rhythm(entries) if entries else None
            if rhythm and rhythm.specs:
                out[name] = rhythm
            for key in rec.get('outs') or []:
                if isinstance(key, str):
                    writers.setdefault(key, set()).add(name)
        return out
    except Exception:
        print("[freshness-monitor] SCHEDULES_UNAVAILABLE")
        return {}


def writers_of(key, writers):
    """The engines that decide for one document: every engine that declares it, narrowed to those named for it
    when several do (data/fund-owners.json belongs to justhodl-fund-owners, whoever else mentions it)."""
    names = sorted(e for e in writers.get(key, ()) if isinstance(e, str))
    if len(names) > 1:
        stem = re.sub(r'\.json$', '', key.rsplit('/', 1)[-1]).lower()
        own = [e for e in names if len(stem) >= 4 and (stem in e.lower() or e.lower().replace('justhodl-', '') in key.lower())]
        names = own or names
    return names


def rhythms_for(key, writers, rhythms):
    """The schedules that bear on one document. A limit set by hand in key_overrides is a floor like the flat
    limit: most were set when engines ran every 30 minutes, and every engine now runs at most once a day."""
    return [rhythms[e] for e in writers_of(key, writers) if e in rhythms] if rhythms else []


# ── packed documents (v3.1.0) ─────────────────────────────────────────────────
UNPACK_MAX_BYTES = int(os.environ.get('UNPACK_MAX_BYTES', str(32 * 1024 * 1024)))


def _unpack(raw, cap=None):
    """(bytes, whole): a gzip-packed body unpacked up to `cap`; any other body as it is. `whole` is False when the
    packed stream did not end inside what was read (a ranged head, or a body larger than the cap)."""
    if raw[:2] != b'\x1f\x8b':
        return raw, True
    d = zlib.decompressobj(16 + zlib.MAX_WBITS)
    out = d.decompress(raw, cap or UNPACK_MAX_BYTES)
    return out, bool(d.eof)


# ── content validation (audit 2026-09-08 INST-13) ─────────────────────────────
# LastModified only proves a writer ran; it says nothing about what it wrote. For the
# scoped feeds (depth-1 data/*.json + key_overrides) the body is inspected: a zero-byte or
# non-JSON object is EMPTY/INVALID, a fresh wrapper whose OWN generated_at is stale is
# SOURCE_STALE (a writer copying old data forward), and a future timestamp is INVALID.
VALIDATE_MAX_BYTES = int(os.environ.get('VALIDATE_MAX_BYTES', str(16 * 1024 * 1024)))   # 3 MB until 3.1.0: desks of 3-7 MB were never read whole
TS_FIELDS = ('generated_at', 'as_of', 'updated_at', 'updated', 'timestamp', 'ts', 'last_updated', 'run_ts')
_ts_re = re.compile(r'"(generated_at|as_of|updated_at|updated|timestamp|ts|last_updated|run_ts)"\s*:\s*"([^"]{8,40})"')


def _parse_ts(v):
    try:
        if isinstance(v, (int, float)):
            v = float(v)
            return datetime.fromtimestamp(v / 1000.0 if v > 1e11 else v, tz=timezone.utc)
        t = datetime.fromisoformat(str(v).replace('Z', '+00:00'))
        return t if t.tzinfo else t.replace(tzinfo=timezone.utc)
    except Exception:
        return None


def validate_body(key, size, max_age_h, now=None, schema=None, rhythms=None):
    """Fetch (bounded) and classify the object's content. Returns a dict of findings."""
    now = now or datetime.now(timezone.utc)
    if is_private_source(key):
        return {'validated': False, 'content_status': 'UNKNOWN', **failure('PRIVATE_SOURCE_EXCLUDED')}
    out = {'validated': False}
    if size == 0:
        return {'validated': True, 'content_status': 'EMPTY', **failure('ZERO_BYTE_OBJECT')}
    try:
        ts = None
        head_bytes = None
        whole = False
        if size <= VALIDATE_MAX_BYTES:
            try:
                body, whole = _unpack(s3.get_object(Bucket=BUCKET, Key=key)['Body'].read())
            except zlib.error:
                return {'validated': True, 'content_status': 'INVALID', **failure('INVALID_JSON')}
            if not whole:
                head_bytes = body[:262144]   # packed and larger than the cap once unpacked: its head only
        if whole:
            try:
                doc = json.loads(body)
            except Exception:
                return {'validated': True, 'content_status': 'INVALID', **failure('INVALID_JSON')}
            if doc in ({}, [], None, ''):
                return {'validated': True, 'content_status': 'EMPTY', **failure('EMPTY_JSON')}
            schema = schema if isinstance(schema, dict) else {}
            for field in schema.get('required_fields', []):
                value = doc
                for part in field.split('.'):
                    value = value.get(part) if isinstance(value, dict) else None
                if value is None:
                    return {'validated': True, 'content_status': 'INVALID', **failure('REQUIRED_FIELD_MISSING')}
            if schema.get('schema_version') is not None and (not isinstance(doc, dict) or doc.get('schema_version') != schema['schema_version']):
                return {'validated': True, 'content_status': 'INVALID', **failure('SCHEMA_VERSION_MISMATCH')}
            if isinstance(doc, dict):
                fields = tuple(schema.get('timestamp_fields') or ()) or TS_FIELDS
                for f in fields:
                    if doc.get(f) is not None:
                        ts = _parse_ts(doc.get(f))
                        if ts:
                            out['source_ts_field'] = f if f in TS_FIELDS else 'configured_timestamp_field'
                            break
            out['n_top_level'] = len(doc) if isinstance(doc, (list, dict)) else None
        else:
            if head_bytes is None:
                head_bytes = s3.get_object(Bucket=BUCKET, Key=key, Range='bytes=0-65535')['Body'].read()
                try:
                    head_bytes, _ = _unpack(head_bytes)
                except zlib.error:
                    pass
            head = head_bytes.decode('utf-8', 'ignore')
            m = _ts_re.search(head)
            ts = _parse_ts(m.group(2)) if m else None
            if m:
                out['source_ts_field'] = m.group(1)
            out['note'] = 'large object: head-only timestamp check, JSON validity not verified'
            out['partial_validation'] = True
        out['validated'] = not out.get('partial_validation', False)
        if ts is not None:
            src_age_h = (now - ts).total_seconds() / 3600
            out['source_generated_at'] = ts.isoformat()
            out['source_age_h'] = round(src_age_h, 2)
            if src_age_h < -0.1:
                out['content_status'] = 'INVALID'
                out.update(failure('SOURCE_TIME_FUTURE'))
            elif src_age_h > allowed_age_h(ts, max_age_h * ALERT_RATIO, rhythms):
                out['content_status'] = 'SOURCE_STALE'
                out.update(failure('SOURCE_TIME_STALE'))
            else:
                out['content_status'] = 'UNKNOWN' if out.get('partial_validation') else 'OK'
        else:
            out['content_status'] = 'UNKNOWN'
            out.update(failure('NO_SOURCE_TIMESTAMP'))
            out['note'] = ((out.get('note') or '') + ' no valid source timestamp found').strip()
    except Exception as e:
        out['content_status'] = 'UNKNOWN'
        out.update(failure('CONTENT_READ_FAILED'))
    return out


def scoped_key(key, manifest):
    """The feeds whose bodies are inspected: depth-1 data/*.json and manifest key_overrides."""
    ov = set(((manifest or {}).get('key_overrides') or {}).keys())
    return key in ov or (key.startswith('data/') and '/' not in key[len('data/'):])


def load_expected_keys(writers=None):
    """Expected outputs from the deploy-time engine manifest (data/engine-manifest.json).
    `writers`, when given, is filled key -> {every engine that declares it} for the schedule lookup.
    The generator has known false negatives/positives (audit section C), so a declared key that has
    NEVER been seen on S3 is reported as DECLARED_ABSENT (informational); a declared key that WAS seen
    before and is now gone is MISSING (alerting)."""
    try:
        m = json.loads(s3.get_object(Bucket=BUCKET, Key='data/engine-manifest.json')['Body'].read())
    except Exception as e:
        print("[freshness-monitor] EXPECTED_MANIFEST_UNAVAILABLE")
        raise RuntimeError("expected output manifest unavailable") from e
    if not isinstance(m, dict) or not isinstance(m.get('engines'), list) or not m['engines']:
        raise ValueError("expected output manifest has no engine contracts")
    out = {}
    for eng in (m.get('engines') or []):
        for k in (eng.get('keys') or []):
            if isinstance(k, str) and k.endswith('.json'):
                out[k] = eng.get('engine') or eng.get('name')
                if writers is not None and isinstance(out[k], str):
                    writers.setdefault(k, set()).add(out[k])
    return out


def load_seen_keys():
    try:
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key='data/_freshness-seen-keys.json')['Body'].read())
        return doc if isinstance(doc, dict) else {}
    except Exception:
        return {}


def save_seen_keys(seen):
    s3.put_object(Bucket=BUCKET, Key='data/_freshness-seen-keys.json', Body=json.dumps(seen).encode(),
                  ContentType='application/json', CacheControl='max-age=60, public')


def evaluate_key(obj, rule, manifest, rhythms=None, engine=None):
    """Evaluate one S3 object's freshness. `rhythms`: the schedules of the engine(s) that write it, if known."""
    key = obj['Key']
    if is_excluded(key, manifest):
        return None
    # Skip directory markers / non-JSON outputs
    if key.endswith('/'):
        return None
    if not key.endswith('.json'):
        return None
    
    try:
        max_age_h = resolve_max_age(key, rule, manifest)
    except Exception:
        max_age_h = float('nan')
    if not math.isfinite(max_age_h) or max_age_h <= 0:
        return {'key':key, 'status':'UNKNOWN', **failure('INVALID_FRESHNESS_SLA'), 'age_h':None}
    last_modified = obj['LastModified']
    age_h = (datetime.now(timezone.utc) - last_modified).total_seconds() / 3600
    alert_threshold = allowed_age_h(last_modified, max_age_h * ALERT_RATIO, rhythms)
    
    result = {
        'key': key,
        # the limit this document is held to: age may reach max_age_h x ALERT_RATIO (its engine's schedule counted in)
        'max_age_h': round(alert_threshold / ALERT_RATIO, 2),
        'artifact_age_h': round(age_h, 2),
        'age_h': round(age_h, 2),          # kept for v1 consumers (artifact age)
        'last_modified': last_modified.isoformat(),
        'size': obj.get('Size', 0),
    }
    if age_h > alert_threshold:
        result['status'] = 'STALE'
    else:
        result['status'] = 'FRESH'
    # audit 2026-09-08 INST-13: a fresh LastModified is not a fresh feed -- inspect scoped bodies
    if True:  # Every declared/enumerated JSON feed is validated, including nested outputs.
        schema = (manifest.get('key_overrides') or {}).get(key)
        v = validate_body(key, obj.get('Size', 0), max_age_h, schema=schema, rhythms=rhythms)
        result.update(v)
        cs = v.get('content_status')
        if cs in ('EMPTY', 'INVALID'):
            result['status'] = cs
        elif cs in ('SOURCE_STALE', 'UNKNOWN', 'UNVERIFIED'):
            result['status'] = 'UNKNOWN' if cs == 'UNVERIFIED' else cs
    if engine:
        result['engine'] = engine
    return result


def load_alert_history():
    try:
        obj = s3.get_object(Bucket=BUCKET, Key='data/_freshness-alert-history.json')
        doc = json.loads(obj['Body'].read().decode())
        return doc if isinstance(doc, dict) else {}
    except Exception:
        return {}


def save_alert_history(h):
    s3.put_object(
        Bucket=BUCKET,
        Key='data/_freshness-alert-history.json',
        Body=json.dumps(h, default=str).encode(),
        ContentType='application/json',
        CacheControl='no-store',
    )


def should_alert(key, history):
    last_iso = history.get(key)
    if not last_iso:
        return True
    try:
        last_ts = datetime.fromisoformat(last_iso.replace('Z', '+00:00'))
        return (datetime.now(timezone.utc) - last_ts).total_seconds() / 3600 > DEDUPE_HOURS
    except Exception:
        return True


# ── the notice (v3.1.0) ───────────────────────────────────────────────────────
# A finding is a document that is missing, unreadable, dated too long ago, or written too long ago for the
# schedule of the engine that writes it. A document that is only undated (UNKNOWN) and was written inside its
# limit is "unverified": it stays in the report and in the totals, and is never announced as overdue.
PROBLEM_STATES = ('STALE', 'SOURCE_STALE', 'MISSING', 'INVALID', 'EMPTY')
HARD_STATES = ('INVALID', 'EMPTY', 'MISSING')
REMINDER_DAYS = float(os.environ.get('REMINDER_DAYS', '6.5'))


def overdue(row):
    if row.get('status') in PROBLEM_STATES:
        return True
    age, limit = row.get('artifact_age_h'), row.get('max_age_h')
    return (isinstance(age, (int, float)) and isinstance(limit, (int, float)) and not isinstance(age, bool)
            and limit > 0 and age > limit * ALERT_RATIO)


def load_previous():
    """key -> was it a finding in the report of the run before; None when there is no usable report to compare with."""
    try:
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key='data/_freshness-monitor.json')['Body'].read())
        rows = doc.get('results')
        if doc.get('status') not in ('HEALTHY', 'DEGRADED') or not isinstance(rows, list) or not rows:
            return None
        return {r['key']: overdue(r) for r in rows if isinstance(r, dict) and isinstance(r.get('key'), str)}
    except Exception:
        return None


def _past_limit(r):
    """How far past its limit, as a ratio (1.0 = at the limit); 0 when it cannot be told."""
    age = r.get('source_age_h') if r.get('status') == 'SOURCE_STALE' else r.get('artifact_age_h')
    limit = (r.get('max_age_h') or 0) * ALERT_RATIO
    return age / limit if isinstance(age, (int, float)) and limit else 0.0


RUNS_HOURS = int(os.environ.get('RUNS_HOURS', '72'))


def engine_runs(engines, now=None):
    """engine -> (runs, failed runs) over the last RUNS_HOURS, from CloudWatch's own counts; {} when unreadable.
    Asked for the engines behind the findings only (two series each, 500 to a call)."""
    names = sorted(e for e in set(engines) if isinstance(e, str) and re.fullmatch(r'[A-Za-z0-9_-]{1,64}', e))[:600]
    if not names:
        return {}
    try:
        cw = boto3.client('cloudwatch', region_name=REGION)
        end = (now or datetime.now(timezone.utc)).replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
        start = end - timedelta(hours=RUNS_HOURS)
        queries, who = [], {}
        for i, fn in enumerate(names):
            for tag, metric in (('r', 'Invocations'), ('e', 'Errors')):
                who[f"{tag}{i}"] = (fn, tag)
                queries.append({'Id': f"{tag}{i}", 'ReturnData': True, 'MetricStat': {
                    'Metric': {'Namespace': 'AWS/Lambda', 'MetricName': metric, 'Dimensions': [{'Name': 'FunctionName', 'Value': fn}]},
                    'Period': 86400, 'Stat': 'Sum'}})
        totals = {fn: [0, 0] for fn in names}
        for at in range(0, len(queries), 500):
            token = None
            while True:
                kw = {'MetricDataQueries': queries[at:at + 500], 'StartTime': start, 'EndTime': end}
                if token:
                    kw['NextToken'] = token
                got = cw.get_metric_data(**kw)
                for row in got.get('MetricDataResults', []):
                    fn, tag = who.get(row.get('Id'), (None, None))
                    if fn:
                        totals[fn][0 if tag == 'r' else 1] += int(round(sum(row.get('Values') or [])))
                token = got.get('NextToken')
                if not token:
                    break
        return {fn: (v[0], v[1]) for fn, v in totals.items()}
    except Exception:
        print("[freshness-monitor] ENGINE_RUNS_UNAVAILABLE")
        return {}


def drop_not_due(runs, rhythms, now=None):
    """An engine with no run in the window is only in trouble if a run was due in it: a weekly engine is
    rightly silent for three days. Such engines are taken out, so nothing is said about them."""
    now = now or datetime.now(timezone.utc)
    start = now - timedelta(hours=RUNS_HOURS)
    out = {}
    for engine, (n, bad) in (runs or {}).items():
        if n == 0:
            rhythm = (rhythms or {}).get(engine)
            due = rhythm.next_after(start) if rhythm else None
            if not due or due > now - timedelta(hours=2):
                continue
        out[engine] = (n, bad)
    return out


def engine_trouble(r, runs):
    """True when the finding's engine failed runs or did not run at all in the window."""
    got = (runs or {}).get(r.get('engine'))
    return bool(got) and (got[0] == 0 or got[1] > 0)


def _engine_word(r, runs):
    got = (runs or {}).get(r.get('engine'))
    if not got:
        return ''
    n, bad = got
    days = max(1, round(RUNS_HOURS / 24))
    if n == 0:
        return f"; its engine has not run in {days} days"
    if bad >= n:
        return f"; its engine FAILED every run ({bad} of {n} in {days} days)"
    if bad:
        return f"; its engine failed {bad} of {n} runs in {days} days"
    return "; its engine ran without error - the document was not rewritten"


def _overdue_age(r):
    """The age that made it a finding: its own date when that is what is old, else when it was written."""
    age = r.get('source_age_h') if r.get('status') == 'SOURCE_STALE' else r.get('artifact_age_h')
    return age if isinstance(age, (int, float)) else 1e12


def notice_line(r, runs=None):
    def h(x):
        return f"{x:.0f} h" if isinstance(x, (int, float)) else "an unknown time"
    st = r.get('status')
    who = f" <- {r['engine']}" if isinstance(r.get('engine'), str) else ''
    limit = h((r.get('max_age_h') or 0) * ALERT_RATIO) if r.get('max_age_h') else 'unknown'
    if st == 'MISSING':
        what = 'the expected document is absent'
    elif st in ('INVALID', 'EMPTY'):
        what = r.get('reason') or 'unreadable'
    elif st == 'SOURCE_STALE':
        what = f"its own date is {h(r.get('source_age_h'))} old; written {h(r.get('artifact_age_h'))} ago (limit {limit})"
    else:
        what = f"written {h(r.get('artifact_age_h'))} ago (limit {limit})"
    severity = "🔴" if (st in HARD_STATES or engine_trouble(r, runs) or _past_limit(r) > 3) else "🟡"
    return f"{severity} `{r['key']}` [{st}]{who}\n     {what}{_engine_word(r, runs)}"


def compose_notice(new_rows, standing_rows, counts, compared=True, runs=None):
    """(subject, text). new_rows: findings that were not findings at the run before, most serious first.
    standing_rows: the weekly reminder's rows, or None. counts: open, scheduled, unverified, tracked, cleared.
    runs: engine -> (runs, failed runs), when CloudWatch could be read."""
    n_open, cleared = counts['open'], counts.get('cleared')
    if not compared:
        head = f"{len(new_rows)} overdue (no earlier run to compare with)"
    elif new_rows:
        head = f"{len(new_rows)} newly overdue since the last run"
    else:
        head = "nothing new since the last run"
    if cleared:
        head += f", {cleared} cleared"
    lines = [f"🕰️ *FRESHNESS MONITOR* — {head}",
             f"Open in all: {n_open} of {counts['tracked']} tracked documents ({counts['scheduled']} of them written by an engine "
             f"with a live schedule). {counts['unverified']} more carry no date of their own or were too large to read whole; "
             f"they are not counted as overdue."]
    for r in new_rows[:12]:
        lines.append(notice_line(r, runs))
    if len(new_rows) > 12:
        lines.append(f"\n_+{len(new_rows) - 12} more, see data/_freshness-monitor.json_")
    if standing_rows:
        lines.append(f"\n*Still open (weekly reminder)* - failing engines first, then the most recently overdue:")
        for r in standing_rows[:12]:
            lines.append(notice_line(r, runs))
        if len(standing_rows) > 12:
            lines.append(f"\n_+{len(standing_rows) - 12} more, see data/_freshness-monitor.json_")
    failing = sum(1 for r in new_rows if engine_trouble(r, runs))
    subject = (f"Freshness: {len(new_rows)} new" + (f" ({failing} with a failing engine)" if failing else '')
               + f", {n_open} open" + (f", {cleared} cleared" if cleared else ''))
    return subject[:100], "\n".join(lines)


def failure(code):
    return {'reason_code': code, 'reason': FRESHNESS_REASONS[code]}


def finish(state, mode, status_code=200):
    state.update(schema_version='fleet-freshness-monitor.v3', publication=dict(PUBLIC_FRESHNESS_REPORT))
    public = sanitize_public('data/_freshness-monitor.json', state)
    body = json.dumps(public, allow_nan=False).encode()
    if mode == 'validate_only':
        return {'ok': public['status'] != 'UNKNOWN', 'validation_only': True,
                'schema_version': 'audit-freshness-1.0', 'status': 'BLOCKED' if public['status'] == 'UNKNOWN' else 'READY',
                'report_status': public['status'], 'artifact_size_bytes': len(body)}
    s3.put_object(Bucket=BUCKET, Key='data/_freshness-monitor.json', Body=body,
                  ContentType='application/json', CacheControl='no-store')
    summary = {'schema_version': public['schema_version'], 'status': public['status'],
               'reason_code': public.get('reason_code'), 'n_tracked': public.get('n_keys_tracked', 0),
               'stale': public.get('n_stale', 0), 'fresh': public.get('n_fresh', 0),
               'alerts': public.get('n_alerts_raised', 0), 'suppressed': public.get('n_alerts_suppressed', 0),
               'elapsed_s': public.get('elapsed_s'), 'artifact_size_bytes': len(body),
               'output_key': 'data/_freshness-monitor.json'}
    return {'statusCode': status_code, 'body': json.dumps(summary)}


def publish_unknown(code, coverage=None, mode='normal', results=None):
    rows = results or []
    coverage = dict(coverage or {})
    coverage.update(results_complete=True, results_returned=len(rows), enumeration_complete=False)
    state = {'version': VERSION, 'status': 'UNKNOWN', 'generated_at': datetime.now(timezone.utc).isoformat(),
             **failure(code), 'coverage': coverage, 'n_fresh': 0, 'full_expected_coverage': False,
             'results': rows, 'n_keys_tracked': len(rows), 'notifications_suppressed': mode != 'normal'}
    return finish(state, mode, 503)


def lambda_handler(event=None, context=None):
    event = event if isinstance(event, dict) else {}
    if event.get('requestContext') or 'headers' in event:
        return {'statusCode': 405, 'headers': {'Cache-Control': 'no-store'}, 'body': '{"error":"scheduled monitor only"}'}
    mode = event.get('mode', 'normal')
    if mode not in ('normal', 'validate_only', 'quiet_refresh'):
        return {'statusCode': 400, 'body': '{"error":"unsupported monitor mode"}'}
    quiet = mode != 'normal'
    started = time.time()
    run_id = datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')
    print(f"[freshness-monitor] v{VERSION} run_id={run_id}")
    
    try:
        manifest = load_manifest(stamp=not quiet)
    except Exception as e:
        return publish_unknown('FRESHNESS_MANIFEST_UNREADABLE', mode=mode)
    if manifest is None:
        print("[freshness-monitor] manifest missing — cannot run")
        return publish_unknown('FRESHNESS_MANIFEST_MISSING', mode=mode)
    
    rules = manifest.get('rules', []) if isinstance(manifest, dict) else []
    if not isinstance(rules, list) or not rules or any(not isinstance(r, dict) or not isinstance(r.get('prefix', 'data/'), str) for r in rules):
        return publish_unknown('FRESHNESS_MANIFEST_INVALID', mode=mode)
    print(f"[freshness-monitor] {len(rules)} rule(s) in manifest")

    # v3.1.0: who writes each document, and on which schedule - read once, before any document is judged.
    writers, expected_failed = {}, False
    try:
        expected = load_expected_keys(writers)
    except Exception:
        expected, expected_failed = {}, True
    rhythms = load_rhythms(datetime.now(timezone.utc), writers)
    print(f"[freshness-monitor] schedules={len(rhythms)} documents_with_writer={len(writers)}")

    def judge(obj, rule):
        names = writers_of(obj['Key'], writers)
        return evaluate_key(obj, rule, manifest, rhythms_for(obj['Key'], writers, rhythms),
                            names[0] if len(names) == 1 else None)

    # Walk each rule
    all_results = []
    coverage = {'rules': [], 'truncated_rules': [], 'keys_enumerated': 0, 'bodies_validated': 0, 'private_sources_excluded': 0, 'expected_private_sources_excluded': 0}
    present = set()
    for rule in rules:
        if is_private_source(rule.get('prefix', 'data/')):
            coverage['private_sources_excluded'] += 1
            continue
        try:
            objs, truncated = list_keys_under_rule(rule)
        except Exception as e:
            return publish_unknown('FEED_ENUMERATION_FAILED', coverage, mode, all_results)
        print(f"[freshness-monitor] enumerated={len(objs)} truncated={truncated}")
        coverage['rules'].append({'prefix': rule.get('prefix'), 'n_objects': len(objs), 'truncated': truncated})
        if truncated:
            coverage['truncated_rules'].append(rule.get('prefix'))
        coverage['keys_enumerated'] += len(objs)
        for obj in objs:
            if is_private_source(obj['Key']):
                coverage['private_sources_excluded'] += 1
                continue
            if obj['Key'] in present:
                continue
            present.add(obj['Key'])
            r = judge(obj, rule)
            if r is not None:
                all_results.append(r)
                if r.get('validated'):
                    coverage['bodies_validated'] += 1

    # audit 2026-09-08 INST-13: expected outputs that are ABSENT never entered the result set before.
    if expected_failed:
        return publish_unknown('EXPECTED_MANIFEST_UNAVAILABLE', coverage, mode, all_results)
    seen = {k: v for k, v in load_seen_keys().items() if not is_private_source(k)}
    now_iso_seen = datetime.now(timezone.utc).isoformat()
    missing, declared_absent = [], []
    prefixes = [r.get('prefix', 'data/') for r in rules]
    heads = 0
    HEAD_BUDGET = int(os.environ.get('EXPECTED_HEAD_BUDGET', '2500'))
    expected_evaluated = 0
    unknown = []
    family_keys = []
    for k, eng in expected.items():
        if is_private_source(k):
            coverage['expected_private_sources_excluded'] += 1
            continue
        if is_excluded(k, manifest):
            continue
        if '*' in k:
            family_keys.append(k)
            continue
        if k in present:
            seen[k] = now_iso_seen
            expected_evaluated += 1
            continue
        rule = max((r for r in rules if k.startswith(r.get('prefix','data/'))),
                   key=lambda r:len(r.get('prefix','data/')), default={'default_max_age_h':DEFAULT_MAX_AGE_H})
        if heads >= HEAD_BUDGET:
            unknown.append({'key':k,'engine':eng,'status':'UNKNOWN',**failure('EXPECTED_HEAD_BUDGET_EXHAUSTED'),'age_h':None})
            continue
        heads += 1
        try:
            obj = s3.head_object(Bucket=BUCKET, Key=k)
        except Exception as e:
            code = str(getattr(e, 'response', {}).get('Error', {}).get('Code', ''))
            if code in ('404', 'NoSuchKey', 'NotFound'):
                missing.append({'key':k,'engine':eng,'status':'MISSING','last_seen':seen.get(k),
                                **failure('EXPECTED_OUTPUT_MISSING'),'max_age_h':resolve_max_age(k,rule,manifest),'age_h':None})
                expected_evaluated += 1
            else:
                unknown.append({'key':k,'engine':eng,'status':'UNKNOWN',**failure('EXPECTED_OUTPUT_UNREADABLE'),'age_h':None})
            continue
        obj['Key'] = k
        obj['Size'] = obj.get('ContentLength', obj.get('Size', 0))
        result = judge(obj, rule)
        if result is not None:
            result['engine'] = eng
            all_results.append(result)
            coverage['bodies_validated'] += int(result.get('validated', False))
        present.add(k)
        seen[k] = now_iso_seen
        expected_evaluated += 1
    try:
        if not quiet:
            save_seen_keys(seen)
    except Exception as e:
        print("[freshness-monitor] SEEN_KEYS_WRITE_FAILED")
    all_results.extend(missing + unknown)
    coverage.update({'expected_keys_declared': len(expected), 'expected_keys_checked': expected_evaluated, 'unresolved_key_families': family_keys, 'head_budget_exhausted': any(r.get('reason_code') == 'EXPECTED_HEAD_BUDGET_EXHAUSTED' for r in unknown), 'expected_keys_headed': heads, 'missing': len(missing), 'declared_absent_never_seen': len(declared_absent)})

    stale = [r for r in all_results if r.get('status') == 'STALE']
    fresh = [r for r in all_results if r.get('status') == 'FRESH']
    invalid = [r for r in all_results if r.get('status') in ('INVALID', 'EMPTY')]
    source_stale = [r for r in all_results if r.get('status') == 'SOURCE_STALE']
    unknown = [r for r in all_results if r.get('status') == 'UNKNOWN']
    print(f"[freshness-monitor] tracked={len(all_results)}  stale={len(stale)}  fresh={len(fresh)}  invalid/empty={len(invalid)}  source_stale={len(source_stale)}  missing={len(missing)}")
    # alerts cover every non-fresh state, not only LastModified age
    stale = stale + invalid + source_stale + missing + unknown
    
    # v3.1.0: the notice is about what CHANGED. The monitor runs once a day, so the 4 hour memory let every
    # standing row through as "new" each morning (640 a day); the report of the run before is the memory now.
    history = load_alert_history() if not quiet else {}
    problems = [r for r in stale if overdue(r)]
    previous = load_previous() if not quiet else None
    open_now = {r['key'] for r in problems}
    if previous is None:
        findings, cleared = problems, None
    else:
        findings = [r for r in problems if not previous.get(r['key'], False)]
        cleared = sum(1 for k, was in previous.items() if was and k not in open_now)
    new_alerts = [r for r in findings if should_alert(r['key'], history)]
    scheduled = {r['key'] for r in problems if rhythms_for(r['key'], writers, rhythms)}
    print(f"[freshness-monitor] findings={len(problems)} with_live_schedule={len(scheduled)} new={len(new_alerts)} "
          f"cleared={cleared} unverified={len(stale) - len(problems)} compared={previous is not None}")

    # v1.2 escalation: persistent staleness must not hide behind dedupe.
    # If anything is >3x past its SLA (or >=10 keys stale), send an un-deduped
    # digest at most once per 6h via the '_escalation' history slot.
    try:
        ov = set(((manifest or {}).get('key_overrides') or {}).keys())
        def _scoped(r):
            k = r['key']
            return k in ov or ('/' not in k[len('data/'):])
        critical = [r for r in stale if _scoped(r) and ((r.get('age_h') or 0) > 3 * (r.get('max_age_h') or 26) or r.get('status') in ('INVALID', 'EMPTY', 'MISSING'))]
        now_ts = datetime.now(timezone.utc).timestamp()
        last_esc = history.get('_escalation', 0)
        if not quiet and (critical or len(stale) >= 10) and now_ts - last_esc > 6 * 3600:
            worst = sorted(stale, key=lambda r: -(r.get('age_h') or 0))[:8]
            lines = [f"🚨 *FRESHNESS ESCALATION* — {len(stale)} stale ({len(critical)} critical >3×SLA)"]
            for r in worst:
                lines.append(f"• `{r['key']}` {r.get('status')} {(r.get('age_h') or 0):.0f}h (SLA {r.get('max_age_h')}h)")
            send_telegram("\n".join(lines))
            history['_escalation'] = now_ts
    except Exception as e:
        print("[escalation] ALERT_FAILED")

    suppressed = len(stale) - len(new_alerts)
    
    # Send the notice: what became overdue since the run before; once a week also what is still open.
    sent_telegram = False
    sent_sns = False
    stamp = datetime.now(timezone.utc).timestamp()
    try:
        reminder_due = stamp - float(history.get('_standing') or 0) > REMINDER_DAYS * 86400
    except Exception:
        reminder_due = True
    reminder = bool(problems) and reminder_due and previous is not None
    if not quiet and (new_alerts or reminder):
        # how the engines behind the findings ran: only those with a live schedule can be expected to have run
        runs = engine_runs(r.get('engine') for r in problems if r['key'] in scheduled)
        runs = drop_not_due(runs, rhythms)
        new_alerts.sort(key=lambda r: (0 if r.get('status') in HARD_STATES else 1, 0 if engine_trouble(r, runs) else 1, -_past_limit(r)))
        standing = None
        if reminder:
            named = {r['key'] for r in new_alerts}
            standing = sorted((r for r in problems if r['key'] not in named),
                              key=lambda r: (0 if r.get('status') in ('INVALID', 'EMPTY') else 1, 0 if engine_trouble(r, runs) else 1,
                                             0 if r['key'] in scheduled else 1, _overdue_age(r)))
        subject, digest = compose_notice(new_alerts, standing, {'open': len(problems), 'scheduled': len(scheduled),
                                         'unverified': len(stale) - len(problems), 'tracked': len(all_results),
                                         'cleared': cleared}, compared=previous is not None, runs=runs)
        print(f"[freshness-monitor] engines_asked={len(runs)} failing_or_idle={sum(1 for v in runs.values() if v[0] == 0 or v[1] > 0)}")
        sent_telegram = send_telegram(digest)
        sent_sns = publish_sns(subject, digest)

        now_iso = datetime.now(timezone.utc).isoformat()
        for r in new_alerts:
            history[r['key']] = now_iso
        if reminder:
            history['_standing'] = stamp
        save_alert_history(history)
    
    # Run state
    # Sort stale by ratio (most-stale first) for the dashboard
    stale_sorted = sorted(stale, key=lambda r: ((r.get('age_h') or 0) / (r.get('max_age_h') or 1)) if r.get('status') == 'STALE' else 1e9, reverse=True)
    state = {
        'version': VERSION,
        'status': 'DEGRADED' if stale or coverage['truncated_rules'] or family_keys else 'HEALTHY',
        'full_expected_coverage': not unknown and not coverage['truncated_rules'] and not family_keys,
        'n_unknown': len(unknown), 'unknown': unknown,
        'run_id': run_id,
        'generated_at': datetime.now(timezone.utc).isoformat(),
        'n_keys_tracked': len(all_results),
        'n_stale': len(stale),
        'n_fresh': len(fresh),
        'n_invalid_or_empty': len(invalid),
        'n_source_stale': len(source_stale),
        'n_missing': len(missing),
        'missing': missing,
        'invalid_or_empty': invalid,
        'source_stale_top_50': sorted(source_stale, key=lambda r: -(r.get('source_age_h') or 0))[:50],
        'declared_absent_never_seen': declared_absent,
        'coverage': {**coverage, 'results_complete': True, 'results_returned': len(all_results), 'enumeration_complete': not coverage['truncated_rules']},
        'results': all_results, 'stale': stale_sorted, 'source_stale': source_stale,
        'notifications_suppressed': quiet,
        'semantics': "artifact_age_h = S3 LastModified age (a writer ran); source_age_h = the document's own timestamp age (what it wrote). FRESH requires both within SLA for scoped feeds; EMPTY/INVALID = zero-byte or non-JSON; SOURCE_STALE = rewritten with old data; MISSING = a required declared output does not exist; UNKNOWN = missing/invalid time provenance, partial validation or unreadable content (audit 2026-09-08 INST-13)",
        'n_alerts_raised': len(new_alerts) if not quiet else 0,
        'n_alerts_suppressed': suppressed,
        'stale_top_50': stale_sorted[:50],
        'elapsed_s': round(time.time() - started, 2),
        'thresholds': {
            'default_max_age_h': DEFAULT_MAX_AGE_H,
            'alert_ratio': ALERT_RATIO,
            'dedupe_hours': DEDUPE_HOURS,
        },
        'manifest_rules': rules,
        'telegram_sent': sent_telegram,
        'sns_sent': sent_sns,
    }
    print(f"[freshness-monitor] done tracked={len(all_results)} mode={mode}")
    return finish(state, mode)


if __name__ == "__main__":
    print(json.dumps(lambda_handler(), indent=2))
