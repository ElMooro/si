"""The ops-retention sweep must never archive what the deploy gate reads, however indirectly.

2026-11-29: the sweep archived aws/ops/reports/latest/ops_6371_private_constitution_policy.md.  No test names that file; a
test names ops_6374, and ops_6374 reads it (REPORT) when the test runs it - so tests/deployment/run_tests.py, the first step
of every engine deploy, could not finish.  The workflow now also keeps every artifact an ops source names when a test names
that source.  This runs the workflow's own commands in a throwaway repository."""
import os
import shlex
import subprocess
import tempfile
import textwrap
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OLD = '2026-01-05T00:00:00+0000'            # far outside any window the sweep can be given


def _git(root, *args, date=None):
    env = dict(os.environ, GIT_AUTHOR_NAME='t', GIT_AUTHOR_EMAIL='t', GIT_COMMITTER_NAME='t', GIT_COMMITTER_EMAIL='t')
    if date:
        env.update(GIT_AUTHOR_DATE=date, GIT_COMMITTER_DATE=date)
    subprocess.run(['git', *args], cwd=root, check=True, capture_output=True, text=True, env=env)


def _body():
    workflow = (ROOT / '.github/workflows/ops-retention.yml').read_text(encoding='utf-8')
    body = workflow.split('        run: |\n', 1)[1].split('          git config user.email', 1)[0]
    return textwrap.dedent(body).replace("${{ github.event.inputs.days || '60' }}", '60')


def test_an_artifact_an_ops_source_reads_is_kept_when_a_test_names_that_source():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / 'repo'
        files = {
            'tests/deployment/test_gate.py': "PATH = 'aws/ops/staged/ops_9001_gate_source.py'\n",
            'aws/ops/staged/ops_9001_gate_source.py': "REPORT = 'aws/ops/reports/latest/ops_9002_what_the_gate_reads.md'\n",
            'aws/ops/staged/ops_9004_nobody_names_me.py': "REPORT = 'aws/ops/reports/latest/ops_9005_only_an_unnamed_op_reads.md'\n",
            'aws/ops/reports/latest/ops_9002_what_the_gate_reads.md': 'kept: a test runs the op that reads it\n',
            'aws/ops/reports/latest/ops_9003_nobody_reads_this.md': 'archived\n',
            'aws/ops/reports/latest/ops_9005_only_an_unnamed_op_reads.md': 'archived: no test names the op that reads it\n',
            'aws/ops/reports/latest/ops_9001_gate_source.md': 'kept: its name is the name of a source a test names\n',
        }
        for name, text in files.items():
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            (root / name).write_text(text, encoding='utf-8')
        _git(root, 'init', '-q')
        _git(root, 'add', '-A')
        _git(root, 'commit', '-q', '-m', 'old', date=OLD)
        lists = Path(tmp) / 'lists'
        lists.mkdir()
        body = _body().replace('/tmp/', shlex.quote(lists.resolve().as_posix()) + '/')
        subprocess.run(['bash', '-c', body], cwd=root, check=True, capture_output=True, text=True)
        latest = root / 'aws/ops/reports/latest'
        assert (latest / 'ops_9002_what_the_gate_reads.md').exists(), 'what a test reaches through an ops source must stay loose'
        assert not (latest / 'ops_9003_nobody_reads_this.md').exists() and not (latest / 'ops_9005_only_an_unnamed_op_reads.md').exists()
        assert len(list(lists.glob('ops-artifacts-*.tar.gz'))) == 1
        assert not (root / 'aws/ops/_archive').exists(), 'no pack goes into the public repository'


def test_the_report_the_sweep_took_is_back():
    # restored from the commit before the sweep; ops_6374 (run by test_snapshot_conditional_storage) reads it
    assert (ROOT / 'aws/ops/reports/latest/ops_6371_private_constitution_policy.md').stat().st_size > 100000
    workflow = (ROOT / '.github/workflows/ops-retention.yml').read_text(encoding='utf-8')
    assert "sort -u /tmp/named.direct.txt /tmp/named.via.txt > /tmp/named.txt" in workflow


def test_an_artifact_a_release_script_names_by_its_path_is_kept():
    """2026-12-02: scripts/worker_release.py reads aws/ops/reports/worker-source/6354-36658515237.json (the reviewed
    baseline of the Worker's configuration).  The 2026-11-29 sweep archived it; the next Worker deploy failed with
    FileNotFoundError.  A path under aws/ops/reports or aws/ops/ran written out in scripts/ or aws/ops/checks/ stays loose."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / 'repo'
        files = {
            'scripts/release.py': "BASELINE = ROOT/'aws/ops/reports/worker-source/1234-baseline.json'\n",
            'aws/ops/checks/check.py': "SEEN = 'aws/ops/ran/ops_9100_a_check_reads_me.json'\n",
            'aws/ops/reports/worker-source/1234-baseline.json': '{}\n',
            'aws/ops/reports/worker-source/release-1.json': '{}\n',
            'aws/ops/ran/ops_9100_a_check_reads_me.json': '{}\n',
            'aws/ops/ran/ops_9101_nobody.json': '{}\n',
        }
        for name, text in files.items():
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            (root / name).write_text(text, encoding='utf-8')
        _git(root, 'init', '-q')
        _git(root, 'add', '-A')
        _git(root, 'commit', '-q', '-m', 'old', date=OLD)
        lists = Path(tmp) / 'lists'
        lists.mkdir()
        body = _body().replace('/tmp/', shlex.quote(lists.resolve().as_posix()) + '/')
        subprocess.run(['bash', '-c', body], cwd=root, check=True, capture_output=True, text=True)
        assert (root / 'aws/ops/reports/worker-source/1234-baseline.json').exists(), 'the baseline a release script reads must stay loose'
        assert (root / 'aws/ops/ran/ops_9100_a_check_reads_me.json').exists()
        assert not (root / 'aws/ops/reports/worker-source/release-1.json').exists() and not (root / 'aws/ops/ran/ops_9101_nobody.json').exists()


def test_the_workers_reviewed_baseline_is_back():
    # restored from the commit before the 2026-11-29 sweep (5508ce1e^); scripts/worker_release.py cannot run without it
    import json
    release = (ROOT / 'scripts/worker_release.py').read_text(encoding='utf-8')
    assert "BASELINE = ROOT/'aws/ops/reports/worker-source/6354-36658515237.json'" in release
    doc = json.loads((ROOT / 'aws/ops/reports/worker-source/6354-36658515237.json').read_bytes())
    assert doc['configuration'] and doc['source_members']

