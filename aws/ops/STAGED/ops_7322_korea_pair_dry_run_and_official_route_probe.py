#!/usr/bin/env python3
"""ops 7322 - read only, re-runnable: the Korea chip pair's new value leg on today's real documents, before any deploy,
and a first look at an official route for Korea's chip exports that needs no key.

Khalid, 2026-12-07 08:57 CT: "Korea chip pair: on the same boom-stage table, this pair has no sales reading and no
stage. I have not looked into why. Do this"

  1. justhodl-boom-stage 1.10.0 - `_korea_exports` and `_stage` from the repository, run on the Asia leads and port
     documents as they stand: what the pair would read at its next run
  2. the official route, looked at only (a handful of honest requests, no body copied beyond short figures lines of
     the ministry's own press text, which it licenses for anyone's use with the source named):
       - the customs service's statistics portal: which data addresses its page names
       - the trade ministry's press board: the monthly "exports and imports" release, and what its page holds

Nothing is written; no function is run in AWS; no key is read.
"""
from datetime import datetime, timezone
from pathlib import Path
import ast
import gzip
import html
import json
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7322_korea_pair_dry_run_and_official_route_probe"
BUCKET = "justhodl-dashboard-live"
LAMBDAS = ROOT / "aws" / "lambdas"
CLIENT = "JustHodl-research/1.0 (+https://justhodl.ai)"
PORTAL = "https://tradedata.go.kr/cts/index.do"
BOARD = "https://www.motir.go.kr/kor/article/ATCL3f49a5a8c"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    text = re.sub(r"\(?\b0\d{1,2}\)?[- ]\d{3,4}[- ]\d{4}\b", "<phone>", text)
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def small(value, most=700):
    return clean(json.dumps(value, ensure_ascii=False, default=str))[:most]


def functions(engine, names, space):
    """Named functions (and the constants they use) of an engine's entry file, compiled alone into `space`."""
    text = (LAMBDAS / engine / "source" / "lambda_function.py").read_text(encoding="utf-8")
    tree = ast.parse(text)
    for name in names:
        node = [n for n in tree.body if (isinstance(n, ast.FunctionDef) and n.name == name)
                or (isinstance(n, ast.Assign) and any(getattr(t, "id", None) == name for t in n.targets))]
        assert len(node) == 1, (engine, name)
        exec(compile(ast.Module(body=node, type_ignores=[]), "%s:%s" % (engine, name), "exec"), space)
    return space


def ask(url, most=900_000):
    req = urllib.request.Request(url, headers={"User-Agent": CLIENT, "Accept": "*/*"})
    try:
        with urllib.request.urlopen(req, timeout=25) as resp:
            return resp.status, resp.headers.get("Content-Type", ""), resp.read(most)
    except urllib.error.HTTPError as exc:
        return exc.code, "", b""
    except Exception as exc:
        return None, type(exc).__name__, b""


def text_of(raw):
    page = raw.decode("utf-8", "replace")
    page = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", page)
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"(?s)<[^>]+>", " ", page)))


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1400])
            if not ok:
                fails.append(text)
            return ok

        def read(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("ops 7322 - the Korea chip pair's new leg on today's documents; an official route looked at (read only)")

        r.section("1. justhodl-boom-stage 1.10.0: the KR-semis pair")
        asia, ports, boom = read("data/asia-leads.json"), read("data/portwatch.json"), read("data/boom-stage.json")
        pair = next((p for p in boom.get("pairs") or [] if p.get("id") == "KR-semis"), {})
        r.log("today (version %s, written %s): stage %s (%s); value %s" % (boom.get("version"), str(boom.get("generated_at"))[:16], pair.get("stage"), pair.get("why"), small(pair.get("value"))))
        block = asia.get("korea_exports") or {}
        r.log("the Asia leads document (version %s, written %s): Korea monthly exports last_period %s, last_value %s, yoy_pct %s, chg_3m_pct %s, source_id %s, measurement_status %s, error %s" % (
            asia.get("version"), str(asia.get("generated_at"))[:16], block.get("last_period"), block.get("last_value") and round(block["last_value"] / 1e9, 2),
            block.get("yoy_pct"), block.get("chg_3m_pct"), block.get("source_id"), block.get("measurement_status"), block.get("error")))
        tape = asia.get("korea_flash_tape") or {}
        r.log("the news tape: latest %s; articles read %s; sources %s; error %s" % (small(tape.get("latest"), 200), tape.get("articles_scanned"), small(tape.get("sources"), 200), tape.get("error")))
        space = functions("justhodl-boom-stage", ("KOREA_MONTHS_BEHIND", "_korea_exports", "_stage"), {})
        leg = space["_korea_exports"](asia, now)
        vol = next((e.get("avg_vs_baseline_pct") for e in ports.get("exporters") or [] if e.get("country") == "Korea"), None)
        check(isinstance(leg.get("yoy"), (int, float)), "the whole-month leg: %s%% on the year for %s; context %s%s" % (
            leg.get("yoy"), leg.get("month"), small(leg.get("context"), 700), "" if leg.get("yoy") is not None else " | why: %s" % leg.get("why")))
        if isinstance(leg.get("yoy"), (int, float)):
            flash = (tape.get("latest") or {}).get("yoy_pct")
            value = flash if isinstance(flash, (int, float)) and not isinstance(flash, bool) else leg["yoy"]
            stage, why = space["_stage"](value, vol)
            check(stage != "NA", "with Korea's gateway ports %s%% against their baseline the pair would read %s (%s) on %s%%" % (vol, stage, why, value))
            r.log("the label it would carry: Korea's goods exports on the year, %s (whole month, all goods; OECD figures via FRED)" % leg.get("month"))
        check(space["_korea_exports"]({}, now).get("why") and space["_korea_exports"]({"korea_exports": dict(block, last_period="2020-01-01")}, now).get("why"),
              "without the block, or with an old month, the leg gives a reason and no figure")

        r.section("2a. the customs service's statistics portal: what its page names")
        status, kind, raw = ask(PORTAL)
        page = raw.decode("utf-8", "replace")
        scripts = sorted(set(re.findall(r"<script[^>]+src=[\"']([^\"']+)[\"']", page)))
        dos = sorted(set(re.findall(r"[\"'(]((?:/[\w.-]+)+\.do)\b", page)))
        r.log("status %s, %d bytes; %d script files; %d data addresses ending .do" % (status, len(raw), len(scripts), len(dos)))
        r.log("    scripts: %s" % small(scripts[:40], 1300))
        r.log("    .do addresses: %s" % small(dos[:120], 2600))
        menus = sorted(set(m.strip() for m in re.findall(r">([^<>]{2,30}(?:품목|성질별|신성질|반도체|수출입 ?실적)[^<>]{0,20})<", page)))
        r.log("    menu words naming items: %s" % small(menus[:40], 900))
        rs, rk, robots = ask("https://tradedata.go.kr/robots.txt", 20_000)
        r.log("    robots.txt: status %s, %d bytes: %s" % (rs, len(robots), clean(robots.decode("utf-8", "replace"))[:400] if rs == 200 and b"<html" not in robots[:300].lower() else "(a page, not a robots file)"))
        terms = sorted(set(re.findall(r"(공공누리[^<]{0,40}|이용약관|저작권 ?정책|OPEN API|오픈 ?API)", page)))
        r.log("    words about terms on the page: %s" % small(terms[:12], 500))

        r.section("2b. the trade ministry's press board: the monthly exports and imports release")
        status, kind, raw = ask(BOARD + "?searchKeyword=" + urllib.parse.quote("수출입 동향") + "&searchCondition=1")
        page = raw.decode("utf-8", "replace")
        r.log("board with a search for the release's title: status %s, %d bytes; licence words %s" % (status, len(raw), sorted(set(re.findall(r"공공누리[^<]{0,30}", page)))[:3]))
        rows = re.findall(r"<a[^>]+href=[\"']([^\"']*?/kor/article/ATCL3f49a5a8c/(\d+)/view[^\"']*)[\"'][^>]*>(.*?)</a>", page, re.S)
        found = []
        for href, number, inner in rows:
            title = re.sub(r"\s+", " ", html.unescape(re.sub(r"(?s)<[^>]+>", " ", inner))).strip()
            if title:
                found.append((number, title[:80], href))
        r.log("rows on the page: %d; with 수출입 동향 in the title: %d" % (len(found), sum(1 for f in found if "수출입" in f[1] and "동향" in f[1])))
        for number, title, href in [f for f in found if "수출입" in f[1] and "동향" in f[1]][:6]:
            r.log("    %s | %s" % (number, clean(title)))
        if not found:
            links = sorted(set(re.findall(r"href=[\"']([^\"']*article[^\"']*)[\"']", page)))[:15]
            r.log("    no rows matched my pattern; article links seen: %s" % small(links, 900))
        feeds = sorted(set(re.findall(r"href=[\"']([^\"']*(?:rss|RSS)[^\"']*)[\"']", page)))
        r.log("    feed links on the board: %s" % small(feeds[:6], 400))
        monthly = next((f for f in found if re.search(r"\d{4}년\s*\d{1,2}월\s*수출입\s*동향", f[1])), None)
        if monthly:
            url = urllib.parse.urljoin(BOARD, html.unescape(monthly[2]))
            status, kind, raw = ask(url)
            body = text_of(raw)
            lines = [s.strip() for s in re.split(r"(?<=[.다])\s+|[□ㅇ▪•●◦※]", body) if "반도체" in s and re.search(r"\d", s) and "%" in s]
            files = sorted(set(m.lower() for m in re.findall(r"\.(pdf|hwpx|hwp|xlsx|xls|odt)\b", raw.decode("utf-8", "replace"), re.I)))
            r.log("the newest monthly release (%s): status %s, %d bytes of page, %d characters of text; attachment kinds %s; sentences with chips and a percent: %d" % (
                clean(monthly[1]), status, len(raw), len(body), files, len(lines)))
            for s in lines[:4]:
                r.log("    %s" % clean(s)[:260])
            head = re.search(r"수출[^.]{0,60}?억\s*달러[^.]{0,80}", body)
            r.log("    its headline figures line: %s" % (clean(head.group(0))[:200] if head else None))
        else:
            r.log("no monthly release row found on the first page of the search")

        r.section("Verdict")
        if fails:
            r.fail("%d check(s) failed" % len(fails))
            sys.exit(1)
        r.ok("the pair's new leg reads on today's documents; the official route is described above for the build that follows")


if __name__ == "__main__":
    main()
