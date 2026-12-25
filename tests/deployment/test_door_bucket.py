"""The bucket's part of the sign-in door: closed to all but our own readers, and back exactly as it was."""
from pathlib import Path
import copy
import importlib.util

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("door_bucket", ROOT / "aws/ops/checks/door_bucket.py")
b = importlib.util.module_from_spec(spec)
spec.loader.exec_module(b)
POLICY = {"Version": "2012-10-17", "Statement": [
    {"Sid": b.SID, "Effect": "Allow", "Principal": "*", "Action": "s3:GetObject", "Resource": ["arn:aws:s3:::%s/data/*" % b.BUCKET]},
    {"Sid": "Keep", "Effect": "Deny", "Principal": "*", "Action": "s3:DeleteObject", "Resource": "arn:aws:s3:::%s/data/warm/*" % b.BUCKET}]}


def test_closed_answers_our_word_only_and_opens_again_as_it_was():
    before = copy.deepcopy(POLICY)
    shut = b.closed(POLICY, "w" * 43)
    assert POLICY == before
    assert shut["Statement"][0]["Condition"] == {"StringEquals": {"aws:Referer": "w" * 43}}
    assert b.closed(shut, "w" * 43) == shut and b.opened(shut) == POLICY and b.opened(POLICY) == POLICY
    assert not b.others_open(shut) and shut["Statement"][-1] == POLICY["Statement"][-1]


def test_two_words_while_the_secret_is_being_changed():
    both = b.closed(POLICY, ["w" * 43, "v" * 43])
    assert both["Statement"][0]["Condition"] == {"StringEquals": {"aws:Referer": ["v" * 43, "w" * 43]}}
    assert b.opened(both) == POLICY and b.closed(both, "w" * 43) == b.closed(POLICY, "w" * 43) and not b.others_open(both)
    turned = copy.deepcopy(both)
    turned["Statement"][0]["Condition"]["StringEquals"]["aws:Referer"].reverse()
    assert b.plain(turned) == b.plain(both) and b.plain(turned) != b.plain(b.closed(POLICY, "w" * 43))
    import sys
    sys.path.insert(0, str(ROOT / "aws/shared"))
    import os
    import subprocess
    got = subprocess.run([sys.executable, "-c", "import jh_pass;print(jh_pass.value('bucket'))"], env={**os.environ, "JH_SERVICE_TOKEN": "s3cret", "PYTHONPATH": str(ROOT / "aws/shared")}, capture_output=True, text=True, check=True).stdout.strip()
    assert b.made("s3cret") == got


def test_only_the_installers_stay_open():
    keys = b.closed(POLICY, "w")["Statement"][1]["Resource"]
    assert all("/data/desktop/" in k for k in keys) and not any("e2e" in k or k.endswith("desktop/*") for k in keys)


def test_never_closed_without_a_word_or_on_a_policy_it_does_not_know():
    for policy, word in ((POLICY, ""), ({"Statement": []}, "w"), ({"Statement": [dict(POLICY["Statement"][0], Condition={"IpAddress": {}})]}, "w")):
        try:
            b.closed(policy, word)
        except AssertionError:
            continue
        raise RuntimeError("closed all the same")


def test_another_open_statement_is_told():
    assert b.others_open({"Statement": POLICY["Statement"] + [{"Sid": "New", "Effect": "Allow", "Principal": {"AWS": "*"}, "Action": "s3:GetObject"}]}) == ["New"]


def test_the_switch_moves_all_three():
    text = (ROOT / ".github/workflows/site-door.yml").read_text()
    assert "door:mode" in text and "/justhodl/door/mode" in text and "door_bucket.py" in text
