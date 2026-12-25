"""ops 16022 - what anybody outside gets from every address of the system, asked with a plain script (http.client, no header of
ours) from outside AWS, and that our own readers still get everything. Read-only; the list is sealed, the counts are not."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import base64
import http.client
import json
import os
import random
import socket
import ssl
import sys
from urllib.parse import quote, urlsplit

os.environ.update(AWS_RETRY_MODE="adaptive", AWS_MAX_ATTEMPTS="12")            # AWS allows few questions a second about its gateways
import boto3  # noqa: E402

HERE = Path(__file__).resolve()
ROOT = HERE.parents[3]
for p in (HERE.parents[1], HERE.parents[1] / "checks", ROOT / "aws/shared"):
    sys.path.insert(0, str(p))
from ops_report import report  # noqa: E402
import door_browser as door  # noqa: E402
import jh_pass  # noqa: E402
import sealed_report  # noqa: E402

R, LIVE = "us-east-1", "justhodl-dashboard-live"
S3 = "https://%s.s3.us-east-1.amazonaws.com/" % LIVE
WORK = ".raafouis.workers.dev"
OWN_LOCK = {"justhodl-community", "justhodl-sharadar-desk", "justhodl-door-relay", "justhodl-tv-notes-ingest"}
MAY = ("data/desktop/latest.yml", "data/desktop/JustHodl-Setup.exe", "data/desktop/app-index.json", "data/desktop/phone/latest.json", "data/desktop/phone/JustHodl.apk")
out, bad, tally = [], [], Counter()


def ask(url, headers=None, method="GET"):
    u, last = urlsplit(url), "no answer"
    for _ in range(2):
        c = (http.client.HTTPSConnection if u.scheme == "https" else http.client.HTTPConnection)(u.netloc, timeout=30)
        try:
            c.request(method, (u.path or "/") + ("?" + u.query if u.query else ""), headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64)", "Accept": "*/*", **(headers or {})})
            r = c.getresponse()
            body = r.read(400000)
            return r.status, len(body), body[:200]
        except Exception as e:  # noqa: BLE001
            last = type(e).__name__
        finally:
            c.close()
    return last, 0, b""


def socket_opens(host, path):
    try:
        s = ssl.create_default_context().wrap_socket(socket.create_connection((host, 443), timeout=15), server_hostname=host)
        s.sendall(("GET %s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n" % (path, host, base64.b64encode(os.urandom(16)).decode())).encode())
        got = s.recv(200).split(b"\r\n")[0].decode()
        s.close()
        return got.split(" ")[1]
    except Exception as e:  # noqa: BLE001
        return type(e).__name__


def main(rep):
    s3, lam = boto3.client("s3", region_name=R), boto3.client("lambda", region_name=R)
    mode = boto3.client("ssm", region_name=R).get_parameter(Name="/justhodl/door/mode")["Parameter"]["Value"]
    reh = {} if mode == "on" else {"X-JH-Rehearse": jh_pass.value("pass")}
    pages = [str(p.relative_to(ROOT)) for p in ROOT.glob("*.html")]
    docs = [k["Key"] for pre in ("data/", "screener/", "portfolio/", "stock/", "equity-research/", "data/warm/") for k in s3.list_objects_v2(Bucket=LIVE, Prefix=pre, MaxKeys=1000).get("Contents", []) if k["Size"] and not k["Key"].startswith("data/desktop/")]
    random.seed(16022)
    docs = random.sample(docs, min(120, len(docs)))
    todo = [("pages", h + quote(p), reh) for h in ("https://justhodl.ai/", "https://www.justhodl.ai/", "https://00s.co/") for p in ([""] + pages if h == "https://justhodl.ai/" else ["", "chart.html", "sharadar.html", "ai.html", "data.html", "robots.txt", "sitemap.xml", "nav-manifest.json"])]
    todo += [("stored files at the site", "https://justhodl.ai/" + quote(d), reh) for d in docs[:40]] + [("stored files at the site", "https://00s.co/" + quote(d), reh) for d in docs[:15]] + [("stored files at the site", "https://justhodl.ai/_door/b/" + quote(d), reh) for d in docs[:15]]
    todo += [("data proxy", b + p, reh) for b in ("https://justhodl-data-proxy" + WORK, "https://api.justhodl.ai", "https://justhodl.ai/_door/p") for p in ["/yf-ohlc?symbol=SPY&range=1mo", "/ohlc?ticker=AAPL", "/quotes?symbols=SPY", "/series?id=DGS10", "/symsearch?q=apple", "/owner-api/sharadar/board", "/userdata/self", "/"] + ["/" + quote(d) for d in docs[:20]]]
    todo += [("other workers", "https://" + n + WORK + p, reh) for n, p in (("justhodl-ai-proxy", "/"), ("justhodl-ai-proxy", "/status"), ("justhodl-yahoo-proxy", "/quote/SPY"), ("justhodl-nq-proxy", "/"), ("justhodl-door", "/chart.html"), ("justhodl-second-address", "/chart.html"))]
    bucket = [("bucket", S3 + quote(d), {}) for d in docs] + [("bucket", "http://%s.s3-website-us-east-1.amazonaws.com/%s" % (LIVE, quote(d)), {}) for d in docs[:10]] + [("bucket", "https://s3.amazonaws.com/%s/%s" % (LIVE, quote(d)), {"Referer": "https://justhodl.ai/"}) for d in docs[:10]] + [("bucket", S3 + "?list-type=2", {}), ("bucket", S3 + "data/desktop/e2e/report.json", {})]
    urls = []
    for page in lam.get_paginator("list_functions").paginate():
        for f in page["Functions"]:
            for u in lam.list_function_url_configs(FunctionName=f["FunctionName"])["FunctionUrlConfigs"]:
                urls.append((f["FunctionName"], u["FunctionUrl"], u["AuthType"], f["Handler"]))
    a2, a1 = boto3.client("apigatewayv2", region_name=R), boto3.client("apigateway", region_name=R)
    gates, sockets = [], []
    for x in a2.get_apis(MaxResults="500")["Items"]:
        for s in a2.get_stages(ApiId=x["ApiId"])["Items"] or [{"StageName": "$default"}]:
            path = "/" if s["StageName"] == "$default" else "/" + s["StageName"] + "/"
            (sockets if x["ProtocolType"] == "WEBSOCKET" else gates).append((x["ApiId"], path))
    for x in a1.get_rest_apis(limit=500)["items"]:
        paths = [r["path"] for r in a1.get_resources(restApiId=x["id"], limit=500)["items"] if set(r.get("resourceMethods", {})) & {"GET", "ANY"}][:3] or ["/"]
        gates += [(x["id"], "/" + s["stageName"] + p.replace("{proxy+}", "x")) for s in a1.get_stages(restApiId=x["id"])["item"] for p in paths]
    todo += bucket + [("engine addresses", u + ("" if u.endswith("/") else "/"), {}) for _, u, _, _ in urls] + [("gateways", "https://%s.execute-api.%s.amazonaws.com%s" % (i, R, p), {}) for i, p in gates]
    with ThreadPoolExecutor(12) as pool:
        got = list(pool.map(lambda t: ask(t[1], t[2]), todo))
        for (kind, url, _), (st, n, head) in zip(todo, got):
            page = kind in ("pages", "stored files at the site")
            shut = st in (401, 403, 404, 400, 405) or (page and st in (301, 302, 308)) or url.endswith(("/robots.txt", "app-return.html")) or (kind == "pages" and st == 200 and n < 700 and b"data" not in head)
            tally[kind, "nothing" if shut else "SOMETHING"] += 1
            out.append("%s | %s | %s %s" % ("ok" if shut else "OPEN", url, st, n))
            if not shut:
                bad.append(url)
        for i, path in sockets:
            st = socket_opens("%s.execute-api.%s.amazonaws.com" % (i, R), path.rstrip("/"))
            tally["push channels", "SOMETHING" if st == "101" else "nothing"] += 1
            out.append("%s | wss %s | %s" % ("OPEN" if st == "101" else "ok", i, st))
        for k in MAY:                                     # what a new or an installed app needs before it can sign in
            st, n, _ = ask(S3 + k, {"Range": "bytes=0-99"})
            tally["app downloads (stay open)", "answers" if st in (200, 206) else "MISSING"] += 1
            out.append("%s | %s | %s" % ("ok" if st in (200, 206) else "MISSING", k, st))
        mine = [("bucket", S3 + quote(d), jh_pass.headers(S3)) for d in docs[:40]] + [("data proxy", "https://justhodl-data-proxy%s/%s" % (WORK, quote(d)), {**reh, **jh_pass.headers("https://justhodl.ai/")}) for d in docs[:20]] + [("app pages", "https://justhodl.ai/" + p, {**reh, "X-JH-App": door.APP, "Cookie": door.NAME + "=" + door.cookie_value()}) for p in ("chart.html", "sharadar.html", "ai.html", "data.html")]
        for (kind, url, h), (st, n, _) in zip(mine, pool.map(lambda t: ask(t[1], t[2]), mine)):
            fine = st == 200 and n > 0
            tally["our own: " + kind, "answers" if fine else "REFUSED"] += 1
            out.append("%s | ours | %s | %s %s" % ("ok" if fine else "REFUSED", url, st, n))
    rep.log("the door is %s%s" % (mode, "" if mode == "on" else ", rehearsed as on at the site and the proxies"))
    for (kind, what), n in sorted(tally.items()):
        rep.log("%s: %s %d" % (kind, what, n))
    rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")


with report("ops_16022_what_a_stranger_gets") as rep:
    door.mask()
    main(rep)
