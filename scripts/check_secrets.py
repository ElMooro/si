#!/usr/bin/env python3
"""Nothing private goes into the public repository: provider keys, passwords, sign-in tokens, or the text of the owner's notes.

    python3 scripts/check_secrets.py                 every tracked file (the deploy workflows)
    python3 scripts/check_secrets.py --staged        what is about to be committed (the commit hook)
    python3 scripts/check_secrets.py --staged --drop the same, and take a refused file out of the commit (the ops runners)
    python3 scripts/check_secrets.py --since <sha>   the files changed since a commit (the check on every push)

Packed files are opened: until 2026-12-25 old reports with keys and notes in them stood unnoticed inside .tar.gz archives.
Only the place and the kind of a finding are ever printed, never the value, and never a word of a note."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import io
import json
import re
import subprocess
import sys
import tarfile
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TOKENS = re.compile(r"[A-Za-z0-9_-]{20,}")
FORMATS = [
    ("github-token", re.compile(r"(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{50,})")),
    ("aws-access-id", re.compile(r"(?:AKIA|ASIA)(?<![A-Za-z0-9+/]....)[A-Z0-9]{16}(?![A-Za-z0-9+/])")),
    ("private-key", re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----")),
    ("telegram-bot", re.compile(r"(?<=\d{8}):AA[A-Za-z0-9_-]{33}(?![A-Za-z0-9_-])")),
    ("anthropic-key", re.compile(r"sk-ant-[A-Za-z0-9]{3,8}-[A-Za-z0-9_-]{40,}")),
    ("payment-key", re.compile(r"(?:sk|rk)_live_[A-Za-z0-9]{16,}|whsec_[A-Za-z0-9]{24,}")),
    ("sign-in-service-key", re.compile(r"sb_secret_[A-Za-z0-9_-]{20,}")),
    ("eodhd-key", re.compile(r"\.(?<=[0-9a-f]{14}\.)\d{8}(?![0-9A-Za-z.])")),
    ("value-to-be-hidden", re.compile(r"(?<=::add-mask::)[A-Za-z0-9_+/=.-]{12,}")),      # GitHub hides it from its log; in a kept file it stands open
    ("tradingeconomics-key", re.compile(r":(?<=[0-9A-F]{15}:)[0-9A-F]{15}(?![0-9A-Za-z:])")),
]
# What a text must hold for a format to be worth looking for: a plain search is many times faster than the pattern.
HINTS = {"value-to-be-hidden": ("::add-mask::",), "telegram-bot": (":AA",), "payment-key": ("_live_", "whsec_"), "anthropic-key": ("sk-ant-",), "sign-in-service-key": ("sb_secret_",),
         "private-key": ("PRIVATE KEY",), "aws-access-id": ("AKIA", "ASIA"), "github-token": ("gh", "github_pat_")}
# A provider's key written into code: a long random value as text, right after a name that says what it is.
VALUE = re.compile(r"""["']([A-Za-z0-9_.\-]{20,80}=?=?)["']""")
NAME = re.compile(
    r"""(?i)(?:^|[^a-z0-9])(?:[a-z0-9]+_)*(?:(?:fred|fmp|polygon|poly|massive|cmc|coinmarketcap|newsapi|news|bls|census|bea|eia|benzinga|intrinio|eodhd"""
    r"""|finnhub|cryptoquant|tiingo|alpha_?vantage|nasdaq|quandl|sharadar|anthropic|openai|telegram|pjm|estat|ecos|evds|inegi|alpaca|api|admin|service"""
    r"""|bot|secret|access)(?:_[a-z]+)*_?(?:key|token|secret|password|passwd|pass|value|default|api)(?:_[a-z]+)?|finnhub|passw(?:or)?d|key)["'\]\)]{0,2}\s*(?:=>|[:=,])\s*"""
    r"""(?:[a-z_.]{0,40}\(\s*)?(?:["'][^"'\n]{0,60}["']\s*,\s*)?(?:bearer )?$""")
BARE_KEY = re.compile(r"(?i)(?:^|[^a-z0-9_])key[\"'\]\)]{0,2}\s*[:=,]")
IN_ADDRESS = re.compile(r"""(?i)[?&](?:api_?key|token|api_token|registrationkey|userid)=([A-Za-z0-9_.\-]{20,80})(?=["'&\s`<)\\]|$)""")
# Values that are meant to be public (another company's page, kept as a test).
LISTED = json.loads((ROOT / "tests/security/retired-secret-sha256.json").read_text())
PUBLIC, RETIRED = set(LISTED.get("public_sha256", [])), set(LISTED["sha256"])
INNOCENT = re.compile(r"(?i)example|placeholder|your|xxxx|redact|dummy|test|fake|sample|synthetic|undefined|justhodl|provider|approval|secret|token|https?|\.json|\.py|\.js")
# A note of the owner's as the store keeps it: its text beside its category, its pin and its date.
NOTE = re.compile(r'"cat"\s*:\s*"[^"]{0,60}"[^{}]{0,40}"text"\s*:\s*"(?:[^"\\]|\\.){25,}"[^{}]{0,400}"(?:pinned|created)"\s*:')
NOTES_TOO_MANY = 3


def random_looking(value):
    digits = len(re.findall(r"\d", value))
    kinds = bool(digits) + bool(re.search(r"[a-z]", value)) + bool(re.search(r"[A-Z]", value))
    if not digits or kinds < 2 or (digits < 3 and kinds < 3) or len(set(value)) < 11:
        return False
    if re.fullmatch(r"[a-z0-9]+(?:[_.-][a-z0-9]+)+", value) and re.search(r"[a-z]{4}[_.-]|[_.-][a-z]{4}", value):
        return False                                        # words joined together: the name of a field or a file
    return not INNOCENT.search(value) and value.count("_") < 3 and value.count("-") < 5 and value.count(".") < 2


def named(before):
    """Whether what stands before a value on its line says that it is a key. The word "key" alone names many harmless things
    (a file, a row), so it counts only as a line's own KEY = ..."""
    at = NAME.search(before)
    while at:
        if not BARE_KEY.match(at.group()) or re.search(r"^\s*KEY\s*=\s*$", before):
            return True
        at = NAME.search(before, at.start() + 1)
    return False


def findings(text, retired):
    at = [(m.start(), "retired-provider-credential") for m in TOKENS.finditer(text) if len(m.group()) <= 200 and hashlib.sha256(m.group().encode()).hexdigest() in retired]
    for name, pattern in FORMATS:
        if any(hint in text for hint in HINTS.get(name, ("",))):
            at += [(m.start(), name) for m in pattern.finditer(text)]
    for m in VALUE.finditer(text):
        if random_looking(m.group(1)) and hashlib.sha256(m.group(1).encode()).hexdigest() not in PUBLIC:
            before = text[max(0, m.start() - 170):m.start()].rpartition("\n")[2]
            if named(before):
                at.append((m.start(), "key-written-in-code"))
    at += [(m.start(), "key-in-an-address") for m in IN_ADDRESS.finditer(text) if random_looking(m.group(1))]
    result, line, done = [], 1, 0
    for place, kind in sorted(at):
        line += text.count("\n", done, place)
        done = place
        if (line, kind) not in result[-4:]:
            result.append((line, kind))
    return result


def clean(text, retired=None):
    """The same text with every such value and every note blanked: what the ops scripts log goes through here before it is kept."""
    retired = RETIRED if retired is None else retired
    text = NOTE.sub("[a private note, left out]", text)
    text = TOKENS.sub(lambda m: "REDACTED" if hashlib.sha256(m.group().encode()).hexdigest() in retired else m.group(), text)
    for _, pattern in FORMATS:
        text = pattern.sub("REDACTED", text)
    for pattern in (VALUE, IN_ADDRESS):
        def blank(m, whole=text, pattern=pattern):
            before = whole[max(0, m.start() - 170):m.start()].rpartition("\n")[2]
            hit = random_looking(m.group(1)) and (pattern is IN_ADDRESS or named(before) or NAME.search(before))
            return m.group().replace(m.group(1), "REDACTED") if hit else m.group()
        text = pattern.sub(blank, text)
    return text


def note_lines(text):
    """The lines that hold the owner's notes, when a file holds several of them."""
    if '"cat"' not in text or '"text"' not in text:
        return []
    at = [text.count("\n", 0, m.start()) + 1 for m in NOTE.finditer(text)]
    return at if len(at) >= NOTES_TOO_MANY else []


def opened(path, data):
    """(name, text) of a file, and of every file packed inside it."""
    if data[:2] == b"\x1f\x8b":
        try:
            data = gzip.decompress(data)
        except (OSError, EOFError):
            return
        if data[257:262] == b"ustar":
            with tarfile.open(fileobj=io.BytesIO(data)) as pack:
                for member in pack:
                    if member.isfile():
                        yield from opened(path + " > " + member.name, pack.extractfile(member).read())
            return
    try:
        yield path, data.decode()
    except UnicodeError:
        return


def look(path, data, retired):
    out = []
    for name, text in opened(path, data):
        out += [{"path": name, "line": line, "kind": kind} for line, kind in findings(text, retired)]
        notes = note_lines(text)
        if notes:
            out.append({"path": name, "line": notes[0], "kind": "owners-notes"})
    return out


def git(*args):
    return subprocess.run(["git", *args], cwd=ROOT, check=True, capture_output=True).stdout


def one(job):
    relative, staged, retired = job
    try:
        data = git("show", ":" + relative) if staged else (ROOT / relative).read_bytes()
    except (OSError, subprocess.CalledProcessError):
        return []
    return look(relative, data, retired)


def main(argv=None):
    ask = argparse.ArgumentParser()
    ask.add_argument("--staged", action="store_true")
    ask.add_argument("--drop", action="store_true")
    ask.add_argument("--since")
    ask = ask.parse_args(argv)
    retired = RETIRED
    if ask.staged:
        names = git("diff", "--cached", "--name-only", "--diff-filter=ACMR", "-z")
    elif ask.since:
        names = git("diff", "--name-only", "--diff-filter=ACMR", "-z", ask.since, "HEAD")
    else:
        names = git("ls-files", "-z")
    paths = [p for p in names.decode().split("\0") if p]
    failures = []
    jobs = [(relative, ask.staged, retired) for relative in paths]
    if len(jobs) > 400:
        with ProcessPoolExecutor() as many:
            for found in many.map(one, jobs, chunksize=40):
                failures += found
    else:
        for job in jobs:
            failures += one(job)
    # Locations only: neither matched values nor surrounding source enter logs.
    print(json.dumps({"files_scanned": len(paths), "findings": failures}, indent=2))
    if ask.drop and failures:
        for relative in sorted({f["path"].split(" > ")[0] for f in failures}):
            git("reset", "-q", "HEAD", "--", relative)
            print("left out of the commit: " + relative)
    return int(bool(failures))


if __name__ == "__main__":
    sys.exit(main())
