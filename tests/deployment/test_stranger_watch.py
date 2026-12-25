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
