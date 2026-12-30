"""The stranger watch (scripts/stranger_watch.py): what counts as a stranger who got something. Every value and address here is made up."""
from datetime import datetime, timezone
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
import stranger_watch as w  # noqa: E402

NETS = w.Networks({"github": ["20.0.0.0/11", "20.1.0.0/16"], "amazon": ["44.192.0.0/11"], "cloudflare": w.CLOUDFLARE, "his": ["198.51.100.0/24"]})
LABEL = {"p-new": "pass, in use", "p-old": "pass, old", "k-new": "key, in use", "k-old": "key, old", "b-new": "bucket, in use", "b-old": "bucket, old"}
OUT = "203.0.113.9"
RUNNER = "20.1.2.3"


def judge(worker="justhodl-data-proxy", **k):
    a = {n: k.get(n, []) for n in ("bare", "passes", "doors", "signed", "apps")}
    return w.judge_worker(worker, a["bare"], a["passes"], a["doors"], a["signed"], a["apps"], set(k.get("marks", [])), NETS, LABEL, k.get("planted", 0))


def test_networks_know_ours_from_others():
    assert [NETS.of(x) for x in ("20.1.2.3", "20.30.1.1", "44.221.64.73", "162.158.1.1", "2a06:98c0:3600::103", OUT, "junk")] == ["github", "github", "amazon", "cloudflare", "cloudflare", "", ""]


def test_an_answer_with_content_to_somebody_who_carried_nothing_is_a_success():
    got, _, _ = judge(bare=[[3, "/data/market-tape.json", OUT], [2, "/data/desktop/JustHodl-Setup.exe", OUT]])
    assert got == [[3, "nothing carried", "/data/market-tape.json", OUT]]
    assert judge("justhodl-door", bare=[[1, "/app-return.html", OUT], [1, "/robots.txt", OUT]])[0] == []
    assert judge("justhodl-door", bare=[[1, "/chart.html", "20.1.2.3"]])[0], "content for nobody is a hole wherever it was asked from"
    assert judge("justhodl-door", bare=[[1, "/app-return.html", OUT]], planted=1)[0] == [[1, "nothing carried", "a planted test", ""]]


def test_only_real_answers_count():
    assert w.content([[5, 301, "/a", OUT], [4, 204, "/b", OUT], [3, 200, "/c", OUT], [2, 206, "/d", OUT], [1, 304, "/e", OUT]]) == [[3, "/c", OUT], [2, "/d", OUT], [1, "/e", OUT]]


def test_the_pass_is_ours_from_our_networks_and_a_strangers_from_any_other():
    got, old, _ = judge(passes=[[9, "p-new", "44.221.64.73"], [4, "p-old", "20.1.2.3"], [2, "p-old", OUT], [1, "p-new", OUT]])
    assert got == [[2, "the old pass", "", OUT], [1, "the pass", "", OUT]] and old == 4


def test_a_device_of_his_makes_its_small_network_his():
    got, _, his = judge("justhodl-door", signed=[[7, OUT], [2, "192.0.2.7"]], apps=[[5, "app-of-his", OUT]], marks=[w.mark("app-of-his")])
    assert got == [[2, "a signed-in device that is not one of his", "", "192.0.2.7"]] and his == {"203.0.113.0/24"}


def test_a_key_seen_at_a_proxy_belongs_to_whoever_the_lock_let_in():
    w._seen_at_door.clear()
    assert judge(doors=[[1, "k-old", OUT]])[0] == [[1, "the old key", "", OUT]]
    w._seen_at_door.add(OUT)
    assert judge(doors=[[1, "k-new", OUT]])[0] == []
    w._seen_at_door.clear()


def test_the_buckets_log():
    line = 'o justhodl-dashboard-live [25/Dec/2026:20:00:00 +0000] %s %s R REST.GET.OBJECT %s "GET /x HTTP/1.1" %s - 10 10 5 4 "%s" "-" -'
    a, b = datetime(2026, 12, 25, 19, tzinfo=timezone.utc), datetime(2026, 12, 25, 21, tzinfo=timezone.utc)
    read = lambda ip, who, key, code, word: w.judge_file(line % (ip, who, key, code, word), LABEL, NETS, a, b)  # noqa: E731
    assert read(OUT, "arn:aws:iam::1:user/x", "data/a.json", 200, "-") is None
    assert read(OUT, "-", "data/a.json", 403, "-") == "refused" and read("162.158.1.1", "-", "data/none.json", 403, "b-new") == "ours"
    assert read(OUT, "-", "data/a.json", 200, "-") == "nothing carried" and read(OUT, "-", "data/desktop/latest.yml", 200, "-") == "open"
    assert read("162.158.1.1", "-", "data/a.json", 200, "b-new") == "ours" and read(OUT, "-", "data/a.json", 200, "b-old") == "the old word"
    assert w.judge_file(line % (OUT, "-", "data/a.json", 200, "-"), LABEL, NETS, b, b) is None


def test_the_record_holds_counts_only_and_adds_up():
    r = {}
    for got in (0, 2):
        w.add_window(r, {"day": "2026-12-25", "strangers_who_got_something": got, "refused": 10, "by_place": {"the pages": (got, 10)}, "old_pass_used_by_us": 1, "old_pass_tried_by_strangers": 0}, "2026-12-25T20:00:00")
    assert r["days"]["2026-12-25"]["by_place"] == {"the pages": {"got": 2, "refused": 20}} and r["total_since_the_lock"]["strangers_who_got_something"] == 2
    assert r["last_success_seen"] == "2026-12-25T20:00:00" and not re.search(r"\d+\.\d+\.\d+\.\d+", json.dumps(r))
    source = (ROOT / "scripts/stranger_watch.py").read_text()
    assert '"why": {k: summed(v)' in source, "the public record says how many and which kind, never where or who"


def test_the_open_list_is_what_the_workers_leave_open():
    data = (ROOT / "cloudflare/workers/justhodl-data-proxy/src/index.js").read_text()
    opened = json.loads(re.search(r'name: "data", open: (\[[^\]]*\])', data).group(1))
    assert opened and all(w.OPEN["justhodl-data-proxy"].match(p) for p in opened)
    door = (ROOT / "cloudflare/workers/justhodl-door/src/index.js").read_text()
    public = re.search(r"const PUBLIC = new Set\(\[([^\]]*)\]", door).group(1)
    assert all(w.OPEN["justhodl-door"].match(p) for p in re.findall(r"'([^']+)'", public)) and w.OPEN["justhodl-door"].match("/app-return.html")
    assert not any(w.OPEN["justhodl-door"].match(p) for p in ("/", "/chart.html", "/_door/p/quotes", "/_door/b/data/ai.json", "/nav-manifest.json"))


def test_what_the_gate_answers_itself_is_a_fixed_text_and_no_alarm():
    gate = (ROOT / "cloudflare/workers/justhodl-data-proxy/src/crawler-gate.js").read_text()
    fixed = w.answered_before_the_lock()
    assert len(fixed) == 1 and re.search(r'WORKER_ROBOTS = "User-agent: \*\\nDisallow: /\\n";', gate), "a rule for crawlers, 26 characters, and no data"
    path = next(iter(fixed))
    assert judge("justhodl-data-proxy", bare=[[1, path, OUT]])[0] == []
    for other in ("/", "/health", path + "/x", "/data" + path, "/data/market-tape.json", ""):
        assert judge("justhodl-data-proxy", bare=[[1, other, OUT]])[0] == [[1, "nothing carried", other, OUT]]


def test_a_finding_that_was_on_purpose_comes_off_the_count_and_a_real_one_stays():
    path, r = next(iter(w.answered_before_the_lock())), {}
    w.add_window(r, {"day": "2026-12-26", "strangers_who_got_something": 3, "refused": 10, "by_place": {"the data proxy": (3, 10)}}, "2026-12-26T02:38:00")
    docs = [("a", {"until": "2026-12-26T02:33:00+00:00", "findings": {"the data proxy": [[1, "nothing carried", path, OUT], [2, "nothing carried", "/data/market-tape.json", OUT]]}}), ("b", {"until": "2026-12-26T01:00:00+00:00", "findings": {}})]
    changed = w.settle(r, docs, "2026-12-26T04:00:00")
    assert [n for n, _ in changed] == ["a"] and changed[0][1]["findings"]["the data proxy"] == [[2, "nothing carried", "/data/market-tape.json", OUT]]
    assert r["total_since_the_lock"]["strangers_who_got_something"] == 2 and r["days"]["2026-12-26"]["by_place"]["the data proxy"]["got"] == 2 and r["last_success_seen"]
    assert r["corrected"] == [{"day": "2026-12-26", "counted_by_mistake": 1, "corrected_at": "2026-12-26T04:00:00"}] and w.settle(r, docs, "x") == []


def test_the_files_left_open_are_the_bucket_policys_own_list_and_nothing_more():
    import door_bucket
    assert all(w.OPEN_FILES.match(k.replace("*", "x")) for k in door_bucket.OPEN)
    assert not any(w.OPEN_FILES.match(k) for k in ("data/ai.json", "data/desktop/e2e/shot.png", "data/desktop/app-index.json.bak", "x/data/desktop/latest.yml", "data/market-tape.json", "index.html"))
    r = {}
    w.add_window(r, {"day": "2026-12-26", "strangers_who_got_something": 1, "refused": 1, "by_place": {"the stored files": (1, 16)}}, "2026-12-26T07:17:00")
    docs = [("a", {"until": "2026-12-26T07:12:00+00:00", "findings": {"the stored files": [[1, "nothing carried", "data/desktop/app-index.json", OUT]]}})]
    assert w.settle(r, docs, "2026-12-26T16:00:00") and r["total_since_the_lock"]["strangers_who_got_something"] == 0 and "last_success_seen" not in r


def test_only_our_own_mark_from_our_own_network_makes_a_question_ours():
    from datetime import datetime, timezone
    import door_bucket
    import own_check
    now = datetime(2026, 12, 26, 18, tzinfo=timezone.utc)
    good, late = (door_bucket.made("secret-one", own_check.use(d)) for d in (now, datetime(2026, 12, 1, tzinfo=timezone.utc)))
    label = {door_bucket.made("secret-one", own_check.use(d)): w.A_CHECK for d in own_check.days(now)}
    rows = [[1, "/data/a.json", RUNNER, good], [2, "/data/a.json", OUT, good], [3, "/data/a.json", RUNNER, "made-up"], [4, "/data/a.json", RUNNER, late]]
    ours, others = w.split_checks(rows, label, NETS)
    assert ours == 1 and [r[0] for r in others] == [2, 3, 4]
    assert good not in (door_bucket.made("secret-one", u) for u in ("key", "pass", "bucket")), "the mark opens nothing"
    assert own_check.headers("https://example.com/data/a.json") == {} and not own_check.OURS.match("https://justhodl.ai.example.com/") and not own_check.OURS.match("http://justhodl.ai/")


def test_an_answer_counts_unless_asking_again_shows_that_it_gives_nothing(monkeypatch):
    assert w.says_nothing(200, b'{"ok":true}') and w.says_nothing(200, b"") and w.says_nothing(200, b"User-agent: *\nDisallow: /\n")
    assert not w.says_nothing(200, b'{"last":512.3}') and not w.says_nothing(200, b"x" * 65) and not w.says_nothing(401, b"") and not w.says_nothing(204, b"")
    asked, answers = [], {}

    def event(url, method="GET", status=200):
        return {"$workers": {"event": {"request": {"url": url, "method": method}, "response": {"status": status}}}}
    import own_check
    monkeypatch.setattr(own_check, "headers", lambda url: {"X-JH-Check": "m"})
    monkeypatch.setattr(w, "ask_as_nobody", lambda url, method, headers: asked.append((url, method)) or answers[url])
    base = "https://justhodl-data-proxy.raafouis.workers.dev"
    say = lambda evs, n=1, ip=OUT: (monkeypatch.setattr(w, "events", lambda *a: evs), w.empty_answer("justhodl-data-proxy", [n, "/p", ip], None, None))[1]  # noqa: E731
    answers.update({base + "/p?u=1": (200, b'{"ok":true}'), base + "/p?id=SPY": (200, b'{"rows":[1,2]}'), base + "/shut": (401, b""), base + "/now-empty": (204, b"")})
    assert say([event(base + "/p?u=1", "OPTIONS")]) and asked == [(base + "/p?u=1", "OPTIONS")]
    assert not say([event(base + "/p?id=SPY")]), "it gives data"
    assert not say([event(base + "/shut")]) and not say([event(base + "/now-empty", "OPTIONS")]), "a gap closed since then still counts"
    assert not say([event(base + "/p?u=1"), event(base + "/p?id=SPY")], 2) and not say([event(base + "/p?u=1")], 2) and not say([]) and not say([event(base + "/p?u=1")], 1, "")
    before = len(asked)
    assert not say([event(base + "/p?u=1", "POST")]) and not say([event("https://elsewhere.example/p?u=1")]) and len(asked) == before, "nothing is written, nobody else is asked"


def rights(resource, action="dynamodb:GetItem"):
    return [{"Statement": [{"Effect": "Allow", "Action": action, "Resource": resource}]}]


def test_only_what_stays_inside_its_own_project_is_apart():
    import reach
    own, arn = {"toy-shop"}, "arn:aws:%s:us-east-1:1:%s"
    assert not reach.outside(rights([arn % ("dynamodb", "table/toy-shop-data"), arn % ("ssm", "parameter/toy-shop/KEY"), "arn:aws:s3:::toy-shop-files/*"]), own)
    assert not reach.outside(rights("*", ["logs:CreateLogStream", "logs:PutLogEvents"]), own)
    for r in ("*", arn % ("dynamodb", "table/*"), arn % ("dynamodb", "table/toy-shopping"), arn % ("ssm", "parameter/justhodl/x"), "arn:aws:s3:::justhodl-dashboard-live/*", arn % ("dynamodb", "table/toy*"),
              arn % ("dynamodb", "table/fed-liquidity"), arn % ("lambda", "function:justhodl-ai"), arn % ("dynamodb", "table/toy-shop-justhodl")):
        assert reach.outside(rights(r), own), r
    assert reach.outside([{"Statement": {"Effect": "Allow", "NotAction": "iam:*", "Resource": "*"}}], own) and reach.outside(rights(["arn:aws:s3:::toy-shop-files/*", "*"]), own)
    assert reach.ours_too("justhodl-x") and reach.ours_too("openbb") and reach.ours_too("jh") and not reach.ours_too("toy-shop")


class Cloud:
    """A small account: engines with tags, settings and rights, and the gateways in front of them."""
    def __init__(self, **over):
        self.tags, self.env, self.docs, self.to = {"project": "toy-shop"}, {"TABLE": "toy-shop-data"}, rights("arn:aws:dynamodb:us-east-1:1:table/toy-shop-data"), "x:function:toy-shop-server/invocations"
        self.__dict__.update(over)

    def client(self, name):
        return self

    def get_paginator(self, what):
        page = {"get_integrations": {"Items": [{"IntegrationType": "AWS_PROXY", "IntegrationUri": self.to}] if self.to else []}, "list_role_policies": {"PolicyNames": list(range(len(self.docs)))},
                "list_attached_role_policies": {"AttachedPolicies": []}}[what]
        return type("P", (), {"paginate": lambda s, **k: [page]})()

    def get_role_policy(self, RoleName, PolicyName):
        return {"PolicyDocument": self.docs[PolicyName]}

    def get_function_configuration(self, FunctionName):
        return {"FunctionArn": "arn:aws:lambda:us-east-1:1:function:" + FunctionName, "Role": "arn:aws:iam::1:role/r", "Environment": {"Variables": self.env}}

    def list_tags(self, Resource):
        if self.tags is None:
            raise PermissionError
        return {"Tags": self.tags}


def test_a_new_gateway_counts_unless_it_is_shown_to_be_apart():
    from reach import Reach
    assert Reach(Cloud()).gateway("a") == ""
    for over in ({"docs": rights("*")}, {"docs": rights("arn:aws:s3:::justhodl-dashboard-live/*", "s3:GetObject")}, {"tags": {}}, {"tags": None}, {"tags": {"project": "justhodl"}}, {"to": ""}, {"to": "https://somewhere.example"},
                 {"to": "x:function:justhodl-ai/invocations"}, {"env": {"BUCKET": "justhodl-dashboard-live"}}, {"env": {"KEY": "p-new"}}):
        assert Reach(Cloud(**over), LABEL).gateway("a"), over


def test_another_projects_answers_come_off_the_count_and_ours_stay():
    record = {}
    w.add_window(record, {"day": "2026-12-29", "strangers_who_got_something": 12, "refused": 1, "by_place": {"the gateways": (12, 1)}}, "t")
    d = {"until": "2026-12-29T15:00:00+00:00", "asked_again": True, "findings": {"the gateways": [[9, "a gateway answered", "theirs", ""], [3, "a gateway answered", "ours", ""]]}}
    assert w.settle(record, [("x", d)], "later", apart=lambda place, name: name == "theirs")
    assert record["total_since_the_lock"]["strangers_who_got_something"] == 3 and record["days"]["2026-12-29"]["by_place"]["the gateways"]["got"] == 3
    assert d["findings"]["the gateways"] == [[3, "a gateway answered", "ours", ""]] and record["last_success_seen"]
