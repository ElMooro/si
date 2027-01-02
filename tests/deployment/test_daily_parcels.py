"""The daily page jobs that start on the system's own clock (Khalid: everything runs and updates smoothly by itself): each has a parcel, an engine, a
daily schedule and a GitHub spare that steps aside."""
import datetime as dt
import hashlib
import io
import json
import os
import re
import sys
import tempfile
import zipfile

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path[:0] = [os.path.join(ROOT, 'aws', 'shared'), os.path.join(ROOT, 'scripts', 'daily_parcel')]
FLOW = {'chart-closes': 'market-bank-refresh.yml'}


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


JOBS = json.loads(text('scripts', 'daily_parcel', 'jobs.json'))


class S3:
    def __init__(self, **held):
        self.held = held

    def get_object(self, Bucket, Key):
        return {'Body': io.BytesIO(self.held[Key])}

    def put_object(self, Bucket, Key, Body, **k):
        self.held[Key] = Body


def parcel(code, job='x'):
    b = io.BytesIO()
    with zipfile.ZipFile(b, 'w') as z:
        z.writestr('scripts/a.py', code)
    b = b.getvalue()
    sha = hashlib.sha256(b).hexdigest()
    s = S3()
    s.held = {'k.zip': b, 'daily-jobs-bank/v1/%s.json' % job: json.dumps({'key': 'k.zip', 'sha256': sha, 'commit': 'c', 'run': ['scripts/a.py', 'word']}).encode()}
    return s


def test_every_job_has_its_engine_schedule_and_spare():
    rows = {x['name']: x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules']}
    packs = text('.github', 'workflows', 'daily-parcels.yml')
    for job, j in JOBS.items():
        fn = 'justhodl-' + job
        cfg, src = json.loads(text('aws', 'lambdas', fn, 'config.json')), text('aws', 'lambdas', fn, 'source', 'lambda_function.py')
        sch = cfg['eventbridge_scheduler']
        assert 'daily_parcel.start("%s", context)' % job in src and cfg['architectures'] == ['arm64'] and len(cfg['description']) <= 256
        assert rows[sch['schedule_name']]['expr'] == sch['cron'] and rows[sch['schedule_name']]['targets'][0]['arn'].endswith(':function:' + fn)
        flow = text('.github', 'workflows', FLOW.get(job, job + '.yml'))
        assert 'fresh.py %s; then exit 0; fi' % job in flow and len(re.findall(r'- cron:', flow)) == 1
        for p in j['paths'] + [j['run'][0], j['test']]:
            assert os.path.exists(os.path.join(ROOT, p)), p
            assert p + '/**' in packs or p in packs or p.startswith(tuple(j['paths'])), p


def test_a_good_end_leaves_a_word_the_spare_reads():
    import daily_parcel
    import fresh
    with tempfile.TemporaryDirectory() as d:
        s = parcel('import sys; sys.exit(0 if sys.argv[1] == "word" else 5)')
        out = daily_parcel.start('x', None, s, d)
        assert out['commit'] == 'c' and fresh.main('x', s) == 0
        assert fresh.main('x', s, dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=21)) == 1 and fresh.main('y', s) == 1


def test_a_bad_end_or_a_changed_parcel_raises_and_leaves_no_word():
    import daily_parcel
    for s, spoil in ((parcel('raise SystemExit("too little came in")'), False), (parcel('pass'), True)):
        if spoil:
            s.held['k.zip'] += b'x'
        with tempfile.TemporaryDirectory() as d:
            try:
                daily_parcel.start('x', None, s, d)
                raise AssertionError('it should have raised')
            except RuntimeError:
                assert not any('/done/' in k for k in s.held)


def test_an_engine_file_a_job_opens_is_in_its_parcel():
    for job, j in JOBS.items():
        top = os.path.dirname(j['run'][0])
        for p in os.listdir(os.path.join(ROOT, top)) if top != 'scripts' else [os.path.basename(j['run'][0])]:
            if p.endswith('.py') and p != 'run_tests.py':
                for fn in re.findall(r'"lambdas", "(justhodl-[a-z0-9-]+)"', text(*(top.split('/') + [p]))):
                    assert 'aws/lambdas/%s/source' % fn in j['paths'], (job, fn)


def test_libraries_are_pinned_and_the_same_as_on_github():
    ai = re.search(r'^numpy==([\d.]+)', text('scripts', 'market_ai', 'requirements.txt'), re.M).group(1)
    for job, j in JOBS.items():
        if not j.get('libs'):
            continue
        lines = [x for x in text('scripts', 'daily_parcel', j['libs']).splitlines() if x and x[0] != '#']
        assert len(lines) == 3 and all(re.fullmatch(r'[a-z_]+==[\d.]+ --hash=sha256:[0-9a-f]{64}', x) for x in lines)
        v, flow = lines[0].split()[0][7:], text('.github', 'workflows', FLOW.get(job, job + '.yml'))
        assert 'numpy==' + v in flow if 'market_ai/requirements.txt' not in flow else v == ai, job
