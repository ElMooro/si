"""Did a stranger get anything? (Khalid, 2026-12-25: "Let's monitor to see if any more scrapping is successful first".)

A SUCCESS is an answer with content (200, 206 or 304) to a request that came neither from his apps, nor from his engines, nor from our own checks.
A refused request is never a success; refusals are only counted. docs/ops/STRANGER_WATCH.md says where the result is, how to read it and what it cannot see.

    python3 scripts/stranger_watch.py                 look at everything since the last look (at most once in 50 minutes)
    python3 scripts/stranger_watch.py --test          plant one harmless success and one refusal, wait for the log, and prove both are read rightly
    python3 scripts/stranger_watch.py --detail        what the last days' findings were, sealed to the certificate in SEAL_TO

Public (branch stranger-watch, counts.json and README.md): counts by day and by place, nothing else. Private bucket: the details. A value of the lock
(pass, key, bucket word) is compared in memory and never printed or kept."""
from bisect import bisect_right
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import fnmatch
import gzip
import hashlib
import http.client
import ipaddress
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
for _p in ("aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / _p))
API, LIVE, PRIVATE, HOME = "https://api.cloudflare.com/client/v4", "justhodl-dashboard-live", "justhodl-ops-private-857687956942", "stranger-watch/"
KV = "/storage/kv/namespaces/43a046649f05407dac2b9e50a489e2e9"
REPO, BRANCH = "ElMooro/si", "stranger-watch"
LOCK_ON = datetime(2026, 12, 25, 19, 30, tzinfo=timezone.utc)
WORKERS = {"justhodl-door": "the pages", "justhodl-second-address": "the pages on the second address", "justhodl-data-proxy": "the data proxy",
           "justhodl-ai-proxy": "the AI proxy", "justhodl-yahoo-proxy": "the price proxy"}
PLACES = [*WORKERS.values(), "the stored files", "the engines' own addresses", "the gateways"]
BY_AMAZON = ("the engines' own addresses", "the gateways")                       # only counted by Amazon: these findings hold the name of what answered
H, STATUS, PATHKEY, IP = "$workers.event.request.headers.", "$workers.event.response.status", "$workers.event.path", "$workers.event.request.headers.cf-connecting-ip"
PLANT = "$workers.event.search.planted"
CARRIED = ("x-jh-pass", "x-jh-door", "x-jh-service-token", "x-jh-app", "cookie")
CHECK, A_CHECK = "x-jh-check", "a check of ours"                                 # aws/ops/checks/own_check.py
CONTENT = (200, 206, 304)
# Open on purpose, and nothing in them is data: the phone's way back after a sign-in, search engines' rules, the app's own files, the health lines.
OPEN = {
    "justhodl-door": re.compile(r"^/(app-return\.html|robots\.txt|favicon\.ico|auth-config\.js|jh-landing\.(js|css)|_door/(|door\.js|shim\.js|status|out|session|code/\w+|link/\w+|b/data/desktop/phone/(latest\.json|ui-\d+\.json)))$"),
    "justhodl-second-address": re.compile(r"^/(robots\.txt|app-return\.html|favicon\.ico|auth-config\.js|jh-landing\.(js|css)|_two/shim\.js|_door/(|door\.js|shim\.js|status|link/\w+))$"),
    "justhodl-data-proxy": re.compile(r"^/(data/desktop/JustHodl-Setup\.exe|stripe-webhook)$"),
    "justhodl-ai-proxy": re.compile(r"^/robots\.txt$"),                         # Cloudflare's own rules for crawlers stand in front of it
    "justhodl-yahoo-proxy": re.compile(r"^/(health)?$"),
}


def answered_before_the_lock():
    """What the data proxy's crawler gate answers itself, with a fixed text of its own, before the lock is asked. Read from the Worker, so the two can't drift apart."""
    gate = (ROOT / "cloudflare/workers/justhodl-data-proxy/src/crawler-gate.js").read_text()
    return set(re.findall(r'if \(url\.pathname === "([^"]+)" && url\.hostname\.endsWith\("\.workers\.dev"\)\) \{\s*return new Response\(method === "HEAD" \? null : WORKER_ROBOTS,', gate))


OPEN["justhodl-data-proxy"] = re.compile("%s|^(%s)$" % (OPEN["justhodl-data-proxy"].pattern, "|".join(map(re.escape, sorted(answered_before_the_lock()))) or "(?!)"))


def left_open_in_the_bucket():
    """The files the bucket's own policy hands to anybody: what an app needs before it can sign in. Read from the lock's list, so the two can't drift apart."""
    from door_bucket import OPEN as files
    return re.compile("|".join(fnmatch.translate(f) for f in files))


OPEN_FILES = left_open_in_the_bucket()
LINE = re.compile(r'^\S+ \S+ \[([^\]]+)\] (\S+) (\S+) \S+ (\S+) (\S+) (?:"[^"]*"|-) (\S+) (\S+) (\S+) (\S+) (\S+) (\S+) ("[^"]*"|-) ("[^"]*"|-)')
CLOUDFLARE = """173.245.48.0/20 103.21.244.0/22 103.22.200.0/22 103.31.4.0/22 141.101.64.0/18 108.162.192.0/18 190.93.240.0/20 188.114.96.0/20 197.234.240.0/22 198.41.128.0/17
162.158.0.0/15 104.16.0.0/13 104.24.0.0/14 172.64.0.0/13 131.0.72.0/22 2400:cb00::/32 2606:4700::/32 2803:f800::/32 2405:b500::/32 2405:8100::/32 2a06:98c0::/29 2c0f:f248::/32""".split()


# ---- the rules, without any reading (tests/deployment/test_stranger_watch.py)
class Networks:
    """Whose network an address is on: ours are GitHub's runners, Amazon's Virginia region (the engines), Cloudflare (our Workers) and his own devices."""

    def __init__(self, groups):
        rows = []
        for name, nets in groups.items():
            nets = [ipaddress.ip_network(n, strict=False) for n in nets]
            for v in (4, 6):                                                  # one inside another becomes one
                rows += [(v, int(n.network_address), int(n.broadcast_address), name) for n in ipaddress.collapse_addresses(n for n in nets if n.version == v)]
        self.v = {4: sorted(r[1:] for r in rows if r[0] == 4), 6: sorted(r[1:] for r in rows if r[0] == 6)}
        self.first = {k: [r[0] for r in v] for k, v in self.v.items()}

    def of(self, ip):
        try:
            a = ipaddress.ip_address(str(ip))
        except ValueError:
            return ""
        i, n = bisect_right(self.first[a.version], int(a)), int(a)
        for lo, hi, name in reversed(self.v[a.version][max(0, i - 8):i]):          # four groups may overlap
            if lo <= n <= hi:
                return name
        return ""


def around(ip):
    """The small network an address stands in: a device keeps it while the last part of its address changes."""
    a = ipaddress.ip_address(str(ip))
    return str(ipaddress.ip_network("%s/%d" % (a, 24 if a.version == 4 else 56), strict=False))


def mark(app):
    """The mark of an installed app, as the lock keeps it (src/door-pass.js appMark)."""
    return base64.urlsafe_b64encode(hashlib.sha256(("jh-app:" + app).encode()).digest()).decode().rstrip("=")


def judge_worker(worker, bare, passes, doors, signed, apps, marks, nets, label, planted=""):
    """What one Worker's log says for one stretch of time. All rows are answers with content.
    bare    [count, path, ip]             nothing carried at all
    passes  [count, value, ip]            our own pass            doors  [count, value, ip]  one Worker handing on for a caller it checked
    signed  [count, ip]                   an app's cookie, checked by the lock itself        apps  [count, app key, ip]  the same with the app's key
    -> (successes [count, why, where, ip], old value used by us, networks of his own devices)"""
    out, old_ours, his = [], 0, set()
    for n, path, ip in bare:
        if not OPEN[worker].match(path or ""):
            out.append([n, "nothing carried", path, ip])
    if planted:
        out.append([planted, "nothing carried", "a planted test", ""])
    for n, app, ip in apps:
        if mark(str(app)) in marks:
            his.add(around(ip))
    for n, app, ip in apps:                                                   # another app of his, on the same small network as one we know
        if around(ip) in his:
            marks.add(mark(str(app)))
    ours = lambda ip: nets.of(ip) or (bool(ip) and around(ip) in his and "his") or ""  # noqa: E731
    for n, value, ip in passes:
        which = label.get(value, "")
        if ours(ip):
            old_ours += n if which.endswith("old") else 0
        else:
            out.append([n, "the old pass" if which.endswith("old") else "the pass", "", ip])
    signed_at = {ip for _, ip in signed}
    for n, value, ip in doors:
        if ours(ip) or ip in signed_at or worker != "justhodl-door" and doors_known(ip):
            old_ours += n if label.get(value, "").endswith("old") else 0
        else:
            out.append([n, "the old key" if label.get(value, "").endswith("old") else "the key", "", ip])
    for n, ip in signed:
        if not ours(ip):
            out.append([n, "a signed-in device that is not one of his", "", ip])
    return out, old_ours, his


_seen_at_door = set()


def doors_known(ip):
    """An address the lock itself let in during the same stretch: a proxy sees it again when the page's own call is handed on."""
    return ip in _seen_at_door


def judge_file(row, label, nets, since, until):
    """One line of the bucket's access log -> None (not ours to judge), "refused", "ours", "open" or the reason of a success."""
    m = LINE.match(row)
    if not m or m.group(3) != "-":                                            # signed requests are our own engines
        return None
    if not since <= datetime.strptime(m.group(1), "%d/%b/%Y:%H:%M:%S %z") < until:
        return None
    code, key, ip = m.group(6), m.group(5), m.group(2)
    word = label.get(m.group(12).strip('"'), "")
    if code[0] not in "23":                                                   # a file that isn't there is refused to our own engines as well
        return "ours" if nets.of(ip) else "refused"
    if OPEN_FILES.match(key):
        return "open"
    if word.startswith("bucket"):
        return "ours" if nets.of(ip) else "the old word" if word.endswith("old") else "the word"
    return "nothing carried"


def says_nothing(status, body):
    """An answer that gives nothing away: empty, or a few words without a single figure ({"ok": true}, a rule for crawlers)."""
    return status in CONTENT and len(body) <= 64 and not re.search(rb"[0-9]", body)


def split_checks(rows, label, nets):
    """[count, path, ip, mark] -> (our own checks, everybody else). A mark that isn't ours, or that comes from another network, makes nobody one of us."""
    ours = [r for r in rows if label.get(r[3]) == A_CHECK and nets.of(r[2]) in ("github", "amazon")]
    return sum(r[0] for r in ours), [r[:3] for r in rows if r not in ours]


def summed(findings):
    c = Counter()
    for n, why, *_ in findings:
        c[why] += n
    return dict(c)


def totals(record):
    record["total_since_the_lock"] = {k: sum(v[k] for v in record["days"].values()) + record.get("before", {}).get(k, 0) for k in ("strangers_who_got_something", "refused", "old_pass_tried_by_strangers")}


def settle(record, details, now, empty=lambda place, row, d: False, apart=lambda place, name: False):
    """Earlier findings judged again by today's list of what is open on purpose, and by what can reach JustHodl at all: what turns out to be on the one or
    not on the other is taken off the count, and the record says so. -> the details that changed"""
    worker_of, changed = {v: k for k, v in WORKERS.items()}, []
    for name, d in details:
        off = 0
        for place, rows in d.get("findings", {}).items():
            known = OPEN[worker_of[place]] if place in worker_of else OPEN_FILES if place == "the stored files" else None
            fine = [x for x in rows if known and x[1] == "nothing carried" and (known.match(x[2] or "") or not d.get("asked_again") and empty(place, x, d))
                    or place in BY_AMAZON and apart(place, x[2])]
            day = record.get("days", {}).get(d["until"][:10])
            if not fine or not day:
                continue
            n = sum(x[0] for x in fine)
            day["strangers_who_got_something"] -= n
            day["by_place"][place]["got"] -= n
            d["findings"][place] = [x for x in rows if x not in fine]
            d.setdefault("open_on_purpose", []).extend([place, *x] for x in fine)
            off += n
        if off:
            changed.append((name, d))
            record.setdefault("corrected", []).append({"day": d["until"][:10], "counted_by_mistake": off, "corrected_at": now})
    if changed:
        totals(record)
        if not record["total_since_the_lock"]["strangers_who_got_something"]:
            record.pop("last_success_seen", None)
    return changed


def add_window(record, window, now):
    """The window's counts go into its day. A record holds 60 days."""
    days = record.setdefault("days", {})
    d = days.setdefault(window["day"], {"strangers_who_got_something": 0, "refused": 0, "by_place": {}, "old_pass_used_by_us": 0, "old_pass_tried_by_strangers": 0})
    for k in ("strangers_who_got_something", "refused", "old_pass_used_by_us", "old_pass_tried_by_strangers"):
        d[k] += window.get(k, 0)
    for place, (got, refused) in window["by_place"].items():
        x = d["by_place"].setdefault(place, {"got": 0, "refused": 0})
        x["got"] += got
        x["refused"] += refused
    for k in sorted(days)[:-60]:
        del days[k]
    totals(record)
    if window.get("strangers_who_got_something"):
        record["last_success_seen"] = now
    return record


# ---- reading
def call(url, body=None, headers=None, method=None, timeout=90):
    req = urllib.request.Request(url, data=json.dumps(body).encode() if body is not None else None, method=method,
                                 headers={"Content-Type": "application/json", "User-Agent": "justhodl-ops", **(headers or {})})
    with urllib.request.urlopen(req, timeout=timeout) as f:
        return json.loads(f.read() or b"null")


def cloudflare(path, body=None):
    for i in range(4):
        try:
            return call(API + "/accounts/" + os.environ["CLOUDFLARE_ACCOUNT_ID"] + path, body, {"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"]})
        except urllib.error.HTTPError as e:
            if i == 3 or e.code not in (429, 500, 502, 503, 504):
                raise SystemExit("Cloudflare's log answered %s" % e.code)
            time.sleep(8 * (i + 1))


def rule(key, op, value=None, kind="string"):
    return {"key": key, "operation": op, "type": kind, **({} if value is None else {"value": value})}


def count(worker, groups, rules, since, until, limit=1000):
    """[[count, *values]] of the Worker's requests, by `groups`. A request that lacks a grouped field is left out by Cloudflare, so ask only for what is there."""
    j = cloudflare("/workers/observability/telemetry/query", {
        "queryId": "justhodl-stranger-watch", "timeframe": {"from": int(since.timestamp() * 1000), "to": int(until.timestamp() * 1000)}, "view": "calculations", "limit": limit, "dry": True,
        "parameters": {"datasets": ["cloudflare-workers"], "limit": limit, "calculations": [{"operator": "count"}], "groupBys": [{"type": "number" if g == STATUS else "string", "value": g} for g in groups],
                       "filters": [rule("$metadata.service", "eq", worker), *rules]}})
    if j.get("errors"):
        raise SystemExit("Cloudflare's log refused a question")
    got = ((j.get("result") or {}).get("calculations") or [{}])[0].get("aggregates") or []
    return [[a["count"], *[g.get("value") for g in a.get("groups") or []]] for a in got]


GOT = [rule(STATUS, "gte", 200, "number"), rule(STATUS, "lt", 305, "number")]
NOT_GOT = [rule(STATUS, "gte", 400, "number")]
without = lambda *names: [rule(H + n, "is_null") for n in names]  # noqa: E731
having = lambda name: rule(H + name, "exists")  # noqa: E731


def content(rows):
    """Only real answers: a redirect or an empty 204 gives nothing away. The status is the first group."""
    return [[r[0], *r[2:]] for r in rows if int(r[1] or 0) in CONTENT]


def worker_window(worker, since, until, label, nets, marks, planted_id=""):
    q = lambda groups, rules: count(worker, groups, rules, since, until)  # noqa: E731
    jobs = {
        "bare": lambda: content(q([STATUS, PATHKEY, IP], GOT + without(*CARRIED, CHECK))),
        "checks": lambda: content(q([STATUS, PATHKEY, IP, H + CHECK], GOT + [having(CHECK)] + without(*CARRIED))),
        "passes": lambda: content(q([STATUS, H + "x-jh-pass", IP], GOT + [having("x-jh-pass")] + without("x-jh-door"))),
        "doors": lambda: content(q([STATUS, H + "x-jh-door", IP], GOT + [having("x-jh-door")])),
        "signed": lambda: content(q([STATUS, IP], GOT + [having("cookie")] + without("x-jh-pass", "x-jh-door", "x-jh-service-token"))),
        "apps": lambda: content(q([STATUS, H + "x-jh-app", IP], GOT + [having("x-jh-app"), having("cookie")] + without("x-jh-pass", "x-jh-door"))),
        "copies": lambda: content(q([STATUS, PATHKEY, IP], GOT + [having("x-jh-app")] + without("x-jh-pass", "x-jh-door", "x-jh-service-token", "cookie"))),
        "refused": lambda: q([STATUS], NOT_GOT + without("x-jh-pass", "x-jh-door", "x-jh-service-token", "cookie")),
        "refused_by": lambda: q([IP], NOT_GOT + without("x-jh-pass", "x-jh-door", "x-jh-service-token", "cookie")),
        "tried": lambda: q([H + "x-jh-pass", IP], NOT_GOT + [having("x-jh-pass")]) + q([H + "x-jh-door", IP], NOT_GOT + [having("x-jh-door")]),
        "service": lambda: content(q([STATUS, IP], GOT + [having("x-jh-service-token")] + without("x-jh-pass", "x-jh-door"))),
    }
    if planted_id:
        jobs["planted"] = lambda: content(q([STATUS, PATHKEY, IP], GOT + without(*CARRIED) + [rule(PLANT, "eq", planted_id)]))
    with ThreadPoolExecutor(4) as ex:
        d = dict(zip(jobs, ex.map(lambda f: f(), jobs.values())))
    if worker != "justhodl-door":
        d["signed"], d["apps"] = ([], []) if worker == "justhodl-second-address" else (d["signed"], d["apps"])       # that Worker only hands on; the lock judges
    ours = lambda ip: nets.of(ip) or any(mark(str(a)) in marks and around(i) == around(ip) for _, a, i in d["apps"])  # noqa: E731
    strange = sorted((r for r in d["signed"] if not ours(r[1])), reverse=True)
    d["signed"] = [r for r in d["signed"] if ours(r[1])]
    for n, ip in strange[:40]:                                                # a fresh copy of the app has a cookie too, and may read the few files that are open on purpose
        paths = content(q([STATUS, PATHKEY], GOT + [having("cookie"), rule(IP, "eq", ip)] + without("x-jh-pass", "x-jh-door", "x-jh-service-token")))
        n = sum(k for k, path in paths if not OPEN[worker].match(path or ""))
        d["signed"] += [[n, ip]] if n else []
    d["signed"] += strange[40:]
    planted = sum(r[0] for r in d.get("planted", []))
    checks, others = split_checks(d["checks"], label, nets)
    bare, empty = [], 0
    few = sum(not OPEN[worker].match(r[1] or "") for r in d["bare"] + others) <= 20      # a real run on the data is not asked again, it counts
    for row in d["bare"] + others:                                            # asked once more, as nobody: does it give anything?
        if OPEN[worker].match(row[1] or "") or not few or not empty_answer(worker, row, since, until):
            bare.append(row)
        else:
            empty += row[0]
    got, old, his = judge_worker(worker, bare + d["copies"], d["passes"], d["doors"], d["signed"], d["apps"], marks, nets, label, planted)
    got += [[n, "the service token", "", ip] for n, ip in d["service"] if not nets.of(ip) and around(ip) not in his]
    if worker == "justhodl-door":
        _seen_at_door.update(ip for _, ip in d["signed"])
        _seen_at_door.update(ip for _, _, ip in d["apps"])
    tried = [[n, "the old pass", "", ip] for n, v, ip in d["tried"] if label.get(v, "").endswith("old") and not nets.of(ip) and around(ip) not in his]
    own_tests = sum(n for n, ip in d["refused_by"] if nets.of(ip))             # our own checks ask as strangers too
    return {"got": got, "refused": sum(r[0] for r in d["refused"]) - own_tests, "visitors": sum(not nets.of(ip) for _, ip in d["refused_by"]), "old_ours": old, "his": sorted(his), "tried": tried, "checks": checks, "empty": empty,
            "full": max(len(v) for k, v in d.items() if k != "refused_by") >= 1000}


def file_window(s3, since, until, label, nets):
    """The bucket's own access log, one of its sixteen name parts: files arrive up to two hours late, so this looks two and a half hours back."""
    tally, found, read = Counter(), Counter(), []
    for row in file_rows(s3, since, until, read):
        v = judge_file(row, label, nets, since, until)
        if v in (None, "refused", "ours", "open"):
            tally[v or "signed"] += 1
        else:
            m = LINE.match(row)
            found[(v, m.group(5), m.group(2))] += 1
    return {"got": [[n, *k] for k, n in found.items()], "refused": tally["refused"] * 16, "read": len(read), "tally": dict(tally)}


def file_rows(s3, since, until, read=None):
    lg = s3.get_bucket_logging(Bucket=LIVE)["LoggingEnabled"]
    keys, day = [], since.date()
    while day <= until.date():
        root = "%s857687956942/us-east-1/%s/%s/%s-00-00-00-%s" % (lg.get("TargetPrefix") or "", LIVE, day.isoformat().replace("-", "/"), day.isoformat(), "0123456789ABCDEF"[since.hour % 16])
        keys += [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=lg["TargetBucket"], Prefix=root) for o in p.get("Contents", []) if o["LastModified"] >= since]
        day += timedelta(days=1)
    if read is not None:
        read += keys

    def one(key):
        return s3.get_object(Bucket=lg["TargetBucket"], Key=key)["Body"].read().decode("utf-8", "replace").splitlines()
    with ThreadPoolExecutor(48) as ex:
        for rows in ex.map(one, keys):
            yield from rows


def gives_nothing(url):
    """Asked by nobody, does this engine give anything? A refusal means that it checks its callers itself; a line of a few words is a sign of life."""
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl stranger watch)"}), timeout=40) as f:
            return len(f.read(4000)) < 400
    except urllib.error.HTTPError as e:
        return 400 <= e.code < 500
    except OSError:
        return False


def address_window(since, until, harmless, reach):
    """Engines and gateways that answer at an address of their own: Amazon counts requests and refusals. An engine behind the lock's guard answers only to
    who carried the pass, so only the others count here. What can't reach JustHodl's data or keys (aws/ops/checks/reach.py, asked anew at every look) is
    another project's: neither its answers nor its refusals are JustHodl's."""
    import boto3
    lam, cw = boto3.client("lambda", region_name="us-east-1"), boto3.client("cloudwatch", region_name="us-east-1")
    guarded = {f["FunctionName"] for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"] if str(f.get("Handler")).startswith("door_guard.")}

    def sums(ns, metrics, dims):
        asks = [{"Id": "m%d_%d" % (i, j), "MetricStat": {"Metric": {"Namespace": ns, "MetricName": m, "Dimensions": d}, "Period": 3600, "Stat": "Sum"}} for i, d in enumerate(dims) for j, m in enumerate(metrics)]
        got = defaultdict(lambda: [0] * len(metrics))
        for k in range(0, len(asks), 500):
            for x in cw.get_metric_data(StartTime=since, EndTime=until, MetricDataQueries=asks[k:k + 500])["MetricDataResults"]:
                i, j = map(int, x["Id"][1:].split("_"))
                got[i][j] = int(sum(x["Values"]))
        return got
    seen = lambda ns, m: [x["Dimensions"] for p in cw.get_paginator("list_metrics").paginate(Namespace=ns, MetricName=m) for x in p["Metrics"]]  # noqa: E731
    dims = [d for d in seen("AWS/Lambda", "UrlRequestCount") if len(d) == 1 and d[0]["Name"] == "FunctionName"]
    engines = sums("AWS/Lambda", ("UrlRequestCount", "Url4xxCount", "Url5xxCount"), dims)
    out = {"engines": [], "gates": [], "refused_engines": 0, "refused_gates": 0, "known": 0, "apart": {}}

    def elsewhere(name, why, answered):
        if why:
            return False
        out["apart"][name] = answered
        return True
    for i, (asked, no, broke) in engines.items():
        name, answered = dims[i][0]["Value"], max(0, asked - no - broke)
        if asked and name not in guarded and elsewhere(name, reach.engine(name), answered):
            continue
        out["refused_engines"] += no
        if answered and name not in guarded:
            if name in harmless or gives_nothing(lam.get_function_url_config(FunctionName=name)["FunctionUrl"]):
                out["known"] += answered
            else:
                out["engines"].append([answered, "an engine without the guard answered", name, ""])
    for total, a, b, names in (("Count", "4xx", "5xx", ("ApiId",)), ("Count", "4XXError", "5XXError", ("ApiName",))):
        dims = [d for d in seen("AWS/ApiGateway", total) if tuple(x["Name"] for x in d) == names]
        for i, (asked, no, broke) in sums("AWS/ApiGateway", (total, a, b), dims).items():
            name, answered = dims[i][0]["Value"], max(0, asked - no - broke)
            if asked and names == ("ApiId",) and elsewhere(name, reach.gateway(name), answered):
                continue
            out["refused_gates"] += no
            if answered:
                if name in harmless:
                    out["known"] += answered
                else:
                    out["gates"].append([answered, "a gateway answered", name, ""])
    return out


def values(ssm):
    """Every value the lock has had, with what it is: the ones before the one in use are "old"."""
    import door_bucket
    import own_check
    import service_secret as s
    now_used, label = s.value(ssm), {}
    for name in (s.FIRST, s.SECOND):
        try:
            for page in ssm.get_paginator("get_parameter_history").paginate(Name=name, WithDecryption=True):
                for v in page["Parameters"]:
                    for use in ("key", "pass", "bucket"):
                        label.setdefault(door_bucket.made(v["Value"], use), "%s, %s" % (use, "in use" if v["Value"] == now_used else "old"))
                    for day in own_check.days(datetime.now(timezone.utc)):
                        label.setdefault(door_bucket.made(v["Value"], own_check.use(day)), A_CHECK)
        except ssm.exceptions.ParameterNotFound:
            pass
    return label


def networks(his=()):
    meta = call("https://api.github.com/meta", headers={"Authorization": "Bearer " + os.environ["GH_TOKEN"]} if os.environ.get("GH_TOKEN") else None)
    amazon = call("https://ip-ranges.amazonaws.com/ip-ranges.json")
    return Networks({"github": meta["actions"], "amazon": [p["ip_prefix"] for p in amazon["prefixes"] if p["region"] == "us-east-1"] + [p["ipv6_prefix"] for p in amazon["ipv6_prefixes"] if p["region"] == "us-east-1"],
                     "cloudflare": CLOUDFLARE, "his": list(his)})


def devices():
    """The marks of his own apps: computers his phone allowed, and the ones named when the pass was changed."""
    out = set()
    for prefix in ("door:device:", "door:carry:"):
        cursor = ""
        while True:
            d = cloudflare(KV + "/keys?limit=1000&prefix=" + prefix + ("&cursor=" + cursor if cursor else ""))
            out |= {k["name"].split(":", 2)[2] for k in d["result"]}
            cursor = (d.get("result_info") or {}).get("cursor") or ""
            if not cursor:
                break
    return out


class Store:
    def __init__(self):
        import boto3
        from botocore.config import Config
        self.s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=64, retries={"max_attempts": 6}))

    def get(self, name, default):
        try:
            return json.loads(self.s3.get_object(Bucket=PRIVATE, Key=HOME + name)["Body"].read())
        except self.s3.exceptions.NoSuchKey:
            return default

    def put(self, name, doc):
        self.s3.put_object(Bucket=PRIVATE, Key=HOME + name, Body=json.dumps(doc, indent=1, default=str).encode(), ServerSideEncryption="AES256", ContentType="application/json")


def traffic():
    """GitHub's own count of visits and copies of the public code. Only a token with the owner's rights may read it."""
    out = {}
    for what in ("views", "clones"):
        try:
            j = call("https://api.github.com/repos/%s/traffic/%s" % (REPO, what), headers={"Authorization": "Bearer " + os.environ["GH_TOKEN"]})
            out[what] = [[d["timestamp"][:10], d["count"], d["uniques"]] for d in j[what]]
        except (urllib.error.HTTPError, KeyError):
            out[what] = "GitHub shows this to the owner only"
    return out


def our_runs(day):
    j = call("https://api.github.com/repos/%s/actions/runs?per_page=1&created=%s" % (REPO, day), headers={"Authorization": "Bearer " + os.environ["GH_TOKEN"]})
    return j["total_count"]


READ_ME = """# Did a stranger get anything from JustHodl?

**%s** Last look: %s UTC. The lock went on at 2026-12-25 19:29 UTC.

| Day (UTC) | Strangers who got something | Refused | Tried the old pass and were refused |
|---|---|---|---|
%s

Made by the workflow "Stranger watch" on main. Only counts are here; docs/ops/STRANGER_WATCH.md on main says what counts and what this cannot see.
"""


def publish(record):
    """counts.json and README.md on a branch of their own, so nothing on main moves. One commit a look."""
    head = {"Authorization": "Bearer " + os.environ["GH_TOKEN"], "Accept": "application/vnd.github+json"}
    base = "https://api.github.com/repos/%s" % REPO
    total = record["total_since_the_lock"]["strangers_who_got_something"]
    said = "No. Nobody without his apps or engines got anything." if not total else "YES: %d answers went to strangers since the lock went on." % total
    rows = "\n".join("| %s | %d | %d | %d |" % (k, v["strangers_who_got_something"], v["refused"], v["old_pass_tried_by_strangers"]) for k, v in sorted(record["days"].items(), reverse=True)[:14])
    files = {"counts.json": json.dumps(record, indent=1) + "\n", "README.md": READ_ME % (said, record["looked_at"][:16].replace("T", " "), rows)}
    try:
        parent = call(base + "/git/ref/heads/" + BRANCH, headers=head)["object"]["sha"]
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise
        parent = None
    tree = call(base + "/git/trees", {"tree": [{"path": p, "mode": "100644", "type": "blob", "content": t} for p, t in files.items()]}, head)["sha"]
    commit = call(base + "/git/commits", {"message": "Stranger watch %s [skip-deploy] [skip-ops]" % record["looked_at"][:16], "tree": tree, "parents": [parent] if parent else []}, head)["sha"]
    if parent:
        call(base + "/git/refs/heads/" + BRANCH, {"sha": commit}, head, "PATCH")
    else:
        call(base + "/git/refs", {"ref": "refs/heads/" + BRANCH, "sha": commit}, head)


def reaching(secrets=()):
    import boto3
    from reach import Reach
    return Reach(boto3.Session(region_name="us-east-1"), secrets)


def look(since, until, file_since, file_until, addr_since, addr_until, state, harmless, planted_id="", workers=WORKERS):
    import boto3
    ssm = boto3.client("ssm", region_name="us-east-1")
    label, marks, nets = values(ssm), devices() | set(state.get("marks", [])), networks(state.get("his", {}).keys())
    findings, by_place, extra = defaultdict(list), {}, {"old_ours": 0, "tried": [], "his": set(), "full": False, "visitors": 0, "checks": 0, "empty": 0}
    for worker, place in workers.items():
        w = worker_window(worker, since, until, label, nets, marks, planted_id)
        findings[place] += w["got"]
        by_place[place] = (sum(x[0] for x in w["got"]), w["refused"])
        extra["old_ours"] += w["old_ours"]
        extra["tried"] += w["tried"]
        extra["his"] |= set(w["his"])
        for k in ("visitors", "checks", "empty"):
            extra[k] += w[k]
        extra["full"] = extra["full"] or w["full"]
    if file_until > file_since:
        f = file_window(boto3.client("s3", region_name="us-east-1", config=__import__("botocore.config", fromlist=["Config"]).Config(max_pool_connections=64)), file_since, file_until, label, nets)
        findings["the stored files"] += f["got"]
        by_place["the stored files"] = (sum(x[0] for x in f["got"]) * 1, f["refused"])
        extra["files"] = {"read": f["read"], **f["tally"]}
    if addr_until > addr_since:
        a = address_window(addr_since, addr_until, harmless, reaching(label))
        for place, k in (("the engines' own addresses", "engines"), ("the gateways", "gates")):
            findings[place] += a[k]
            by_place[place] = (sum(x[0] for x in a[k]), a["refused_" + k])
        extra["known"], extra["apart"] = a["known"], a["apart"]
    extra["marks"] = sorted(marks)
    return findings, by_place, extra


def run():
    store, now = Store(), datetime.now(timezone.utc)
    state, config = store.get("state.json", {}), store.get("config.json", {"harmless": {}})
    record = store.get("counts.json", {})
    at = lambda k: datetime.fromisoformat(state[k]) if state.get(k) else LOCK_ON  # noqa: E731
    if state.get("looked_at") and (now - at("looked_at")).total_seconds() < 3000 and not {"--now", "--survey"} & set(sys.argv):
        print("looked less than 50 minutes ago")
        return 0
    floor = now - timedelta(days=6, hours=20)                                   # Cloudflare keeps seven days
    missed = at("until") < floor
    since, until = max(at("until"), floor), now - timedelta(minutes=5)
    f_since, f_until = max(at("file_until"), floor), max(at("file_until"), (now - timedelta(minutes=150)))
    f_until = min(f_until, f_since + timedelta(hours=20))
    a_since, a_until = max(at("addr_until"), floor), (now - timedelta(minutes=20)).replace(minute=0, second=0, microsecond=0)
    if a_until - a_since < timedelta(hours=6) and state.get("addr_until"):
        a_until = a_since
    if "--survey" in sys.argv:
        state = {k: state.get(k) or v for k, v in (("his", {}), ("marks", []))}
    findings, by_place, extra = look(since, until, f_since, f_until, a_since, a_until, state, config["harmless"])
    window = {"day": until.date().isoformat(), "strangers_who_got_something": sum(v[0] for v in by_place.values()), "refused": sum(v[1] for v in by_place.values()), "by_place": by_place,
              "old_pass_used_by_us": extra["old_ours"], "old_pass_tried_by_strangers": sum(x[0] for x in extra["tried"])}
    detail = {"since": since.isoformat(), "until": until.isoformat(), "findings": {k: v[:400] for k, v in findings.items() if v}, "tried": extra["tried"][:200], "files": extra.get("files"), "known": extra.get("known"), "apart": extra.get("apart"), "full": extra["full"], "visitors_refused": extra["visitors"], "asked_again": True}
    if "--survey" in sys.argv:
        return sealed({**detail, "window": window, "traffic": traffic()})
    if store.get("state.json", {}).get("looked_at") != state.get("looked_at"):    # a look by hand and a timed one side by side: only the first counts
        print("another look finished in the meantime, so this one is not counted")
        return 0
    record = store.get("counts.json", {})
    record["last_test"] = store.get("test.json", record.get("last_test"))
    store.put("detail/%s.json" % until.strftime("%Y-%m-%dT%H%M"), detail)
    his = {k: v for k, v in state.get("his", {}).items() if v >= (now - timedelta(days=45)).isoformat()}
    his.update({n: now.isoformat() for n in extra["his"]})
    if record.get("total_since_the_lock", {}).get("strangers_who_got_something"):
        for name, d in settle(record, earlier(store), now.isoformat(), lambda place, x, d: place in WORKERS.values() and empty_answer({v: k for k, v in WORKERS.items()}[place], [x[0], x[2], x[3]], datetime.fromisoformat(d["since"]), datetime.fromisoformat(d["until"])),
                              lambda place, name, r=reaching(): not (r.gateway if place == "the gateways" else r.engine)(name)):
            store.put(name, d)
    record = add_window(record, window, now.isoformat())
    record.update(looked_at=now.isoformat(), looks=record.get("looks", 0) + 1, covers_until={"requests": until.isoformat(), "stored_files": f_until.isoformat(), "engine_addresses": a_until.isoformat()},
                  alarm=bool(window["strangers_who_got_something"]), last_look={"strangers_who_got_something": window["strangers_who_got_something"], "refused": window["refused"], "why": {k: summed(v) for k, v in findings.items() if v}, "answers_with_nothing_in_them": extra["empty"], "our_own_checks": extra["checks"]},
                  gap=record.get("gap") or missed, cut_short=extra["full"], github={"visits_and_copies": traffic(), "our_own_runs_today": our_runs(now.date().isoformat())})
    store.put("counts.json", record)
    store.put("state.json", {"looked_at": now.isoformat(), "until": until.isoformat(), "file_until": f_until.isoformat(), "addr_until": a_until.isoformat(), "his": his, "marks": extra["marks"]})
    publish(record)
    print("strangers who got something: %d; refused: %d; since the lock: %s" % (window["strangers_who_got_something"], window["refused"], record["total_since_the_lock"]))
    return 0


def test():
    """One planted success (a page that is open on purpose, asked by nobody, with a mark that takes it off the open list) and one refusal, read back from the real log."""
    store, tag = Store(), hashlib.sha256(os.urandom(16)).hexdigest()[:16]
    config, began = store.get("config.json", {"harmless": {}}), datetime.now(timezone.utc)

    def ask(url):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (a planted test)"}), timeout=30) as f:
                return f.status, len(f.read())
        except urllib.error.HTTPError as e:
            return e.code, len(e.read())
    got = ask("https://justhodl.ai/app-return.html?planted=" + tag)
    no = ask("https://justhodl-data-proxy.raafouis.workers.dev/data/market-tape.json?planted=" + tag)
    print("planted: a page that is open on purpose answered %s with %d bytes; a data file answered %s with %d bytes" % (*got, *no))
    if got[0] != 200 or no[0] != 401:
        return 1
    two = {k: WORKERS[k] for k in ("justhodl-door", "justhodl-data-proxy")}
    end = time.time() + 600
    while time.time() < end:
        time.sleep(30)
        a, b = began - timedelta(seconds=5), datetime.now(timezone.utc)
        said = count("justhodl-data-proxy", [STATUS], [rule(PLANT, "eq", tag)], a, b)
        if not said or not count("justhodl-door", [STATUS], [rule(PLANT, "eq", tag)], a, b):
            continue
        findings, by_place, _ = look(a, b, b, b, b, b, store.get("state.json", {}), config["harmless"], tag, two)
        _, plain_place, _ = look(a, b, b, b, b, b, store.get("state.json", {}), config["harmless"], "", two)
        alarm = by_place["the pages"][0] >= 1 and [1, "nothing carried", "a planted test", ""] in findings["the pages"]
        quiet = by_place["the data proxy"][0] == 0 and [r[1] for r in said] == [401] and plain_place["the pages"][0] == by_place["the pages"][0] - 1
        ip = count("justhodl-door", [IP], [rule(PLANT, "eq", tag)], a, b)[0][1]
        stays = not empty_answer("justhodl-door", [1, "/app-return.html", ip], a, b)      # asked again it gives a page, so it would still count
        alarm = alarm and stays
        print("the planted success is seen and counted: %s; the refusal is in the log and raises nothing: %s; asked again the success still counts: %s" % (alarm, quiet, stays))
        last = {"at": b.isoformat(), "planted_success_raised_the_alarm": alarm, "refusal_stayed_quiet": quiet, "asked_again_it_still_counts": stays}
        store.put("test.json", last)                                          # a file of its own: a timed look may be writing the counts at this moment
        return 0 if alarm and quiet else 1
    print("the log did not show the planted requests within ten minutes")
    return 1


def sealed(doc):
    import sealed_report
    cert = os.environ.get("SEAL_TO", "").strip()
    pem = base64.b64decode(cert).decode() if cert else None
    print(sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(doc, default=str).encode())).decode(), pem))
    return 0


def earlier(store):
    """[(name, detail)] of the last looks."""
    keys = [o["Key"][len(HOME):] for p in store.s3.get_paginator("list_objects_v2").paginate(Bucket=PRIVATE, Prefix=HOME + "detail/") for o in p.get("Contents", [])][-200:]
    with ThreadPoolExecutor(8) as ex:
        return list(zip(keys, ex.map(lambda k: store.get(k, {}), keys)))


def events(worker, since, until, path, ip=""):
    j = cloudflare("/workers/observability/telemetry/query", {
        "queryId": "justhodl-stranger-trace", "timeframe": {"from": int(since.timestamp() * 1000), "to": int(until.timestamp() * 1000)}, "view": "events", "limit": 20, "dry": True,
        "parameters": {"datasets": ["cloudflare-workers"], "limit": 20, "filters": [rule("$metadata.service", "eq", worker), rule(PATHKEY, "eq", path), rule(IP, "eq", ip) if ip else rule(IP, "is_null"), *GOT, *without(*CARRIED)]}})
    return (((j.get("result") or {}).get("events") or {}).get("events")) or []


def empty_answer(worker, row, since, until):
    """Did these requests by nobody get an answer that gives nothing away? Each is asked once more, word for word, as nobody. Only a plain read or a
    preflight, only at our own addresses, and only if it answers as it did then: in any doubt it stays a success."""
    import own_check
    n, path, ip = row
    asked = events(worker, since, until, path, ip) if ip and n <= 10 else []
    if not asked or len(asked) < n:
        return False
    for e in asked:
        ev = (e.get("$workers") or {}).get("event") or {}
        q, was = ev.get("request") or {}, (ev.get("response") or {}).get("status")
        url, method = q.get("url") or "", q.get("method")
        if method not in ("GET", "OPTIONS") or not own_check.OURS.match(url):
            return False
        try:
            status, body = ask_as_nobody(url, method, own_check.headers(url))
        except OSError:
            return False
        if status != was or not says_nothing(status, body):
            return False
    return True


def ask_as_nobody(url, method, headers):
    u = urllib.parse.urlsplit(url)
    c = http.client.HTTPSConnection(u.netloc, timeout=40)                     # follows no redirect and adds nothing of ours
    try:
        c.request(method, (u.path or "/") + ("?" + u.query if u.query else ""), headers={"User-Agent": "Mozilla/5.0 (a check of the lock)", "Accept": "*/*", "Origin": "https://elsewhere.example", **headers})
        r = c.getresponse()
        return r.status, r.read(4000)
    finally:
        c.close()


def trace(worker, since, until, path, ip=""):
    """The requests behind one finding, as Cloudflare kept them: when, what was asked, by what program, from where. Never a header that opens something."""
    out = []
    for e in events(worker, since, until, path, ip):
        ev = (e.get("$workers") or {}).get("event") or {}
        q = ev.get("request") or {}
        out.append({"at": e.get("timestamp"), "method": q.get("method"), "url": (q.get("url") or "").split("?")[0], "asked_with": sorted((ev.get("search") or {}).keys()), "program": (q.get("headers") or {}).get("user-agent"),
                    "from": {k: (q.get("cf") or {}).get(k) for k in ("asn", "asOrganization", "country", "city")}, "answer": ev.get("response"), "part": {k: (e.get("$workers") or {}).get(k) for k in ("executionModel", "entrypoint", "durableObjectId")}, "headers": sorted((q.get("headers") or {}).keys())})
    return out


def trace_file(s3, d, key, ip, nets):
    """The lines of the bucket's log behind one finding: when, how much, by what program. The word itself is never shown, only whether there was one."""
    since, until = (datetime.fromisoformat(d[k]) - timedelta(minutes=145) for k in ("since", "until"))   # the same stretch as that look, so the same sixteenth
    out = []
    for row in file_rows(s3, since, until):
        m = LINE.match(row)
        if m and m.group(5) == key and m.group(2) == ip:
            out.append(dict(zip(("at", "from", "signed_as", "what", "file", "status", "error", "bytes", "size", "ms", "ms_first"), m.groups()), carried_a_word=m.group(12) not in ("-", '"-"'), program=m.group(13), network=nets.of(ip) or "not one of ours"))
    return out[:20]


def detail():
    store = Store()
    docs, worker_of, now = [d for _, d in earlier(store)], {v: k for k, v in WORKERS.items()}, datetime.now(timezone.utc)
    shown = [d for d in docs if d.get("findings") or d.get("tried") or d.get("open_on_purpose")][-60:]
    traces, floor = [], now - timedelta(days=6, hours=20)
    for d in shown[-10:]:
        rows = [(place, *x) for place, v in d.get("findings", {}).items() for x in v] + [tuple(x) for x in d.get("open_on_purpose", [])]
        for place, n, why, path, ip in rows[:10]:
            if place == "the stored files" and datetime.fromisoformat(d["since"]) > now - timedelta(hours=36):
                traces.append({"place": place, "path": path, "requests": trace_file(store.s3, d, path, ip, networks())})
            if place in worker_of and why == "nothing carried" and datetime.fromisoformat(d["since"]) > floor:
                traces.append({"place": place, "path": path, "requests": trace(worker_of[place], datetime.fromisoformat(d["since"]), datetime.fromisoformat(d["until"]), path, ip)})
    every = {place: content(count(worker, [STATUS, PATHKEY], GOT + without(*CARRIED), max(LOCK_ON, floor), now)) for worker, place in WORKERS.items()}
    inner = [{"place": place, "path": path, "requests": trace(worker, max(LOCK_ON, floor), now, path)} for worker, place in WORKERS.items() for _, path in every[place] if not OPEN[worker].match(path or "")]
    return sealed({"asked_by_the_worker_itself": inner[:20], "with_findings": shown, "looks": len(docs), "traces": traces, "every_answer_to_nobody_in_particular": every})


if __name__ == "__main__":
    raise SystemExit(test() if "--test" in sys.argv else detail() if "--detail" in sys.argv else run())
