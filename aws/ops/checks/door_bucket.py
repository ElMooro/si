"""The live bucket's own door (Khalid, 2026-12-25: "No outer system should.be able to scrap it or retrieve any kind of sata").

    python aws/ops/checks/door_bucket.py on|off|watch

Our Workers and engines read the bucket over the web with a word only they know (jh_pass "bucket", sent as Referer). With the
site's door on, the bucket's public statement holds for that word alone; off or watch puts the statement back as it was. What an
installed app needs before it can sign in stays open: the Windows installer and its update feed, the phone app and its updates.
The "Site sign-in door" workflow runs this with its own switch, so one press opens or closes everything. Nothing else in the
policy is touched, and the last three policies are kept in the private ops bucket. While the service secret is being changed
(SSM /justhodl/api-admin/token-2 exists) the words made from both are answered: docs/ops/SIGN_IN_DOOR.md."""
from pathlib import Path
import base64
import copy
import hashlib
import hmac
import json
import sys
import time

BUCKET, OPS = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
SECOND = "/justhodl/api-admin/token-2"
SID, OPEN_SID = "PublicReadMergedV1", "JustHodlAppsAndUpdates"
OPEN = ["data/desktop/latest.yml", "data/desktop/*.exe", "data/desktop/*.blockmap", "data/desktop/app-index.json", "data/desktop/phone/*"]


def made(secret, use="bucket"):
    """The value aws/shared/jh_pass.py and door-pass.js make from a service secret."""
    return base64.urlsafe_b64encode(hmac.new(secret.encode(), ("jh-door:%s:v1" % use).encode(), hashlib.sha256).digest()).decode().rstrip("=")


def second(ssm):
    """The other service secret while it is being changed, else ''. Only a parameter that does not exist counts as none."""
    try:
        return ssm.get_parameter(Name=SECOND, WithDecryption=True)["Parameter"]["Value"]
    except ssm.exceptions.ParameterNotFound:
        return ""


def closed(policy, word):
    """The same policy with its public statement answering our own word only (or our two words), and the installers left open."""
    words = [word] if isinstance(word, str) else list(word)
    assert words and all(words), "no word, so nobody could read"
    word = words[0] if len(words) == 1 else sorted(words)
    out = opened(policy)
    public = [s for s in out["Statement"] if s.get("Sid") == SID]
    assert len(public) == 1 and public[0]["Effect"] == "Allow" and not public[0].get("Condition"), "the public statement is not the one known here"
    public[0]["Condition"] = {"StringEquals": {"aws:Referer": word}}
    out["Statement"].insert(out["Statement"].index(public[0]) + 1, {
        "Sid": OPEN_SID, "Effect": "Allow", "Principal": "*", "Action": "s3:GetObject", "Resource": ["arn:aws:s3:::%s/%s" % (BUCKET, k) for k in OPEN]})
    return out


def opened(policy):
    out = copy.deepcopy(policy)
    out["Statement"] = [s for s in out["Statement"] if s.get("Sid") != OPEN_SID]
    for s in out["Statement"]:
        if s.get("Sid") == SID and set(s.get("Condition", {})) == {"StringEquals"} and set(s["Condition"]["StringEquals"]) == {"aws:Referer"}:
            del s["Condition"]
    return out


def others_open(policy):
    """Allow statements that still answer anybody, besides the two known here."""
    return [s.get("Sid") or "(no name)" for s in policy["Statement"] if s["Effect"] == "Allow" and s.get("Principal") in ("*", {"AWS": "*"}) and not s.get("Condition") and s.get("Sid") not in (SID, OPEN_SID)]


def plain(policy):
    """The statements with our words in one order: AWS may hand a list back in another."""
    out = copy.deepcopy(policy["Statement"])
    for s in out:
        got = (s.get("Condition") or {}).get("StringEquals", {}).get("aws:Referer")
        if isinstance(got, list):
            s["Condition"]["StringEquals"]["aws:Referer"] = sorted(got)
    return out


def put(mode, s3, word):
    now = json.loads(s3.get_bucket_policy(Bucket=BUCKET)["Policy"])
    want = closed(now, word) if mode == "on" else opened(now)
    if plain(want) != plain(now):
        s3.put_object(Bucket=OPS, Key="sign-in-door/bucket-policy-%d.json" % time.time(), Body=json.dumps(now).encode())
        s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(want, separators=(",", ":")))
        for _ in range(10):
            time.sleep(2)
            if plain(json.loads(s3.get_bucket_policy(Bucket=BUCKET)["Policy"])) == plain(want):
                break
        else:
            raise SystemExit("the bucket did not keep the new policy")
    return others_open(want)


if __name__ == "__main__":
    import boto3
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "shared"))
    import jh_pass
    mode = sys.argv[1]
    assert mode in ("on", "off", "watch")
    other = second(boto3.client("ssm", region_name="us-east-1")) if mode == "on" else ""
    left = put(mode, boto3.client("s3", region_name="us-east-1"), [jh_pass.value("bucket")] + ([made(other)] if other else []))
    print("the bucket is %s" % ("closed: our own readers only" if mode == "on" else "open as before"), "| other open statements: %d" % len(left))
