"""2026-12-25: keys and the owner's notes stood in the public repository, most of them inside packed old reports.  What the check catches, and
that it never says what it caught.  Every value here is made up on the spot."""
import gzip
import io
import json
import re
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "aws/ops"))
import check_secrets as c  # noqa: E402

KEY = "q7" + "Zk3Vw9Lm2" + "Rt8Xc4Bn6Hd1"
HEXED = "9f3b" * 2 + "07c1d8e25a64b0f7" + "e3a1c95d"
NOTE = json.dumps({"cat": "macro", "text": "a made up line that is long enough to be a note", "pinned": False, "created": "2026-01-01"})


def kinds(text):
    return [k for _, k in c.findings(text, set())]


def test_a_key_written_into_code_is_found_however_it_is_written():
    for line in ('FINNHUB = "%s"', "EIA_KEY_VALUE = '%s'", 'key = os.environ.get("FMP_KEY", "%s")', '{"POLYGON_API_KEY": "%s"}', 'KEY = "%s"'):
        for value in (KEY, HEXED):
            assert kinds(line % value) == ["key-written-in-code"], line
    assert kinds("https://api.example.com/x?apikey=%s&y=1" % KEY) == ["key-in-an-address"]
    assert kinds("12345678" + "90:AA" + "b1C" * 11) == ["telegram-bot"]


def test_what_github_is_told_to_hide_never_reaches_the_kept_log():
    assert kinds("::add-mask::" + KEY) == ["value-to-be-hidden"] and kinds('print("::add-mask::" + got)') == [] == kinds('echo "::add-mask::$TOKEN"')
    body = (ROOT / ".github/workflows/run-ops.yml").read_text()
    pipe = re.search(r"2>&1 \| (awk -v kept=\S+ '[^']+') \)", body).group(1)
    with tempfile.TemporaryDirectory() as tmp:
        log = Path(tmp) / "log"
        p = subprocess.run(["bash", "-c", "set -o pipefail; (printf 'one\\n::add-mask::%s\\ntwo\\n'; exit 3) | " % KEY + pipe.replace("aws/ops/reports/_lastrun.log", str(log))], capture_output=True, text=True)
        assert p.returncode == 3 and p.stdout.splitlines() == ["one", "::add-mask::" + KEY, "two"] and log.read_text() == "one\ntwo\n"


def test_ordinary_code_is_left_alone():
    for line in ('KEY = "data/finnhub-signals.json"', 'OUT_KEY = "data/warm/history-2026-12-25"', 'NAME = "/justhodl/finnhub/api-key"', 'api_key = "REDACTED"',
                 'managed_secret(("FMP_KEY",), ("/justhodl/fmp/api-key",))', '"row_key": "current_component_score_2"', 'sha = "%s"' % (HEXED * 2)):
        assert kinds(line) == [], line


def test_packed_files_are_opened_and_only_places_are_told():
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w:gz") as pack:
        for name, text in (("old/report.md", "\n".join([NOTE] * 4)), ("old/op.py", 'FMP_KEY = "%s"\n' % KEY)):
            info = tarfile.TarInfo(name)
            info.size = len(text)
            pack.addfile(info, io.BytesIO(text.encode()))
    found = c.look("a.tar.gz", raw.getvalue(), set())
    assert sorted(f["kind"] for f in found) == ["key-written-in-code", "owners-notes"]
    assert KEY not in repr(found) and "made up line" not in repr(found)
    assert c.look("a.gz", gzip.compress(('KEY = "%s"' % KEY).encode()), set())


def test_what_a_script_logs_is_blanked_first():
    import ops_report
    for text in ('FMP_KEY = "%s"' % KEY, "https://x.example/y?token=" + KEY, NOTE, "bot12345678" + "90:AA" + "b1C" * 11):
        clean = ops_report.scrub(text)
        assert KEY not in clean and "made up line" not in clean and "b1Cb1C" not in clean, clean
    assert ops_report.scrub("files kept: 32, read back the same: 32") == "files kept: 32, read back the same: 32"


def test_a_commit_is_refused_and_a_runner_leaves_the_file_out():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        for name in ("scripts/check_secrets.py", "tests/security/retired-secret-sha256.json", ".githooks/pre-commit"):
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            (root / name).write_bytes((ROOT / name).read_bytes())
        (root / ".githooks/pre-commit").chmod(0o755)

        def git(*args, ok=True):
            p = subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t", *args], cwd=root, capture_output=True, text=True)
            assert (p.returncode == 0) is ok, p.stderr
            return p.stdout + p.stderr
        git("init", "-q")
        git("config", "core.hooksPath", ".githooks")
        git("add", "-A")
        git("commit", "-q", "-m", "clean")
        (root / "bad.py").write_text('FMP_KEY = "%s"\n' % KEY)
        (root / "good.md").write_text("fine\n")
        git("add", "-A")
        said = git("commit", "-q", "-m", "a key", ok=False)
        assert "Refused" in said and KEY not in said
        subprocess.run([sys.executable, "scripts/check_secrets.py", "--staged", "--drop"], cwd=root, capture_output=True)
        git("commit", "-q", "-m", "the rest")
        assert git("ls-files", "bad.py").strip() == "" and git("ls-files", "good.md").strip() == "good.md"


def test_the_runners_look_before_they_commit():
    for name in ("run-ops.yml", "run-ops-direct.yml"):
        body = (ROOT / ".github/workflows" / name).read_text()
        look, commit = body.index("check_secrets.py --staged --drop"), min(m.start() for m in re.finditer(r"commit_ops_evidence\.py --run-id|git commit -q -m", body))
        assert look < commit, name
    sweep = (ROOT / ".github/workflows/ops-retention.yml").read_text()
    assert "git add aws/ops/_archive" not in sweep and sweep.index("cmp -") < sweep.index("git commit")
