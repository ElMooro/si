"""What a service secret opens: every place that knows our own values, asked with values made from one given secret (service_secret.py).

`knock(secret)` answers {place: status}. After a change the old secret must be refused everywhere, exactly as somebody who brings
nothing (`knock("")`). Engines are asked only with a secret that should be refused: one that is accepted would run them."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import base64
import hashlib
import hmac
import json
import os
import socket
import ssl
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
from door_bucket import made  # noqa: E402

DATA, AI, SITE = "https://justhodl-data-proxy.raafouis.workers.dev", "https://api.justhodl.ai", "https://justhodl.ai"
BUCKETS = ("https://justhodl-dashboard-live.s3.amazonaws.com", "https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com", "https://s3.amazonaws.com/justhodl-dashboard-live")
FILE, APP = "/data/top-band.json", "p" * 43
REFUSED = {401, 403, 404}


class Stay(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *_):
        return None


def status(url, headers, method="GET", body=None):
    """The answer's number, asked with nothing but these headers (jh_pass would add our own)."""
    import jh_pass
    q = urllib.request.Request(url, data=body, method=method, headers={"User-Agent": "justhodl-ops/service-secret", **headers})
    for attempt in range(3):
        try:
            with jh_pass.plain_open(urllib.request.build_opener(Stay), q, timeout=60) as f:
                f.read(200)
                return f.status
        except urllib.error.HTTPError as e:
            e.read(200)
            if e.code not in (429, 502, 503) or attempt == 2:
                return e.code
        except Exception as e:  # noqa: BLE001
            if attempt == 2:
                return type(e).__name__
        time.sleep(2 + attempt * 3)


def cookie(secret, app=APP, minutes=10):
    b64 = lambda x: base64.urlsafe_b64encode(x).decode().rstrip("=")  # noqa: E731
    now = int(time.time())
    said = b64(json.dumps({"v": 1, "uid": "proof", "d": b64(hashlib.sha256(("jh-app:" + app).encode()).digest()), "iat": now, "exp": now + minutes * 60, "ep": 10 ** 9}).encode())
    return "__Secure-jh_door=%s.%s" % (said, b64(hmac.new(made(secret, "key").encode(), ("door:" + said).encode(), hashlib.sha256).digest()))


def ways(secret):
    """(name, headers) for each value made from the secret; one way with nothing in it for ''."""
    if not secret:
        return [("nothing", {})]
    return [("pass", {"X-JH-Pass": made(secret, "pass")}), ("door", {"X-JH-Door": made(secret, "key")}), ("service", {"X-JH-Service-Token": secret})]


def sites(secret):
    """Our Workers and the stored files. An accepted secret reads one small file; nothing is run or written."""
    asks = [("%s %s" % (n, w), u, h) for n, u in (("data proxy", DATA + FILE), ("ai proxy", AI + "/quotes?tickers=SPY"), ("site", SITE + "/build-manifest.json")) for w, h in ways(secret)]
    if secret:
        c = {"Cookie": cookie(secret), "X-JH-App": APP}
        asks += [("site cookie", SITE + "/build-manifest.json", c), ("site cookie page", SITE + "/downloads.html", {**c, "Accept": "text/html"}), ("site cookie data", SITE + "/_door/p" + FILE, c), ("data proxy cookie", DATA + FILE, c)]
    asks += [("bucket %d" % i, b + FILE, {"Referer": made(secret)} if secret else {}) for i, b in enumerate(BUCKETS)]
    with ThreadPoolExecutor(6) as ex:
        return dict(zip([a[0] for a in asks], ex.map(lambda a: status(a[1], a[2]), asks)))


def engines(secret, addresses):
    """{engine: {way: status}} at the engines' own addresses. Only for a secret that should be refused."""
    def one(item):
        name, url = item
        return name, {w: status(url, {**h, "Content-Type": "application/json", "Origin": SITE}, "POST", b"{}") for w, h in ways(secret)}
    with ThreadPoolExecutor(10) as ex:
        return dict(ex.map(one, sorted(addresses.items())))


def own_sign_in(secret):
    """The data proxy's sign-in for his allowed computer: asked with an account that is not his, so nothing is ever given."""
    return status(DATA + "/owner-session", {"X-JH-Door": made(secret, "key"), "Content-Type": "application/json"}, "POST", b'{"uid":"nobody"}')


def addresses(lam, names):
    """{engine: its Function URL} for these engines."""
    def one(n):
        try:
            return n, [u["FunctionUrl"] for u in lam.list_function_url_configs(FunctionName=n)["FunctionUrlConfigs"]]
        except Exception:  # noqa: BLE001
            return n, []
    with ThreadPoolExecutor(8) as ex:
        return {n: u[0] for n, u in ex.map(one, names) if u}


def gateways(clients):
    """([web gateway address], [push channel (host, path)]) of this account."""
    a2, a1 = clients
    gates, sockets = [], []
    for x in a2.get_apis(MaxResults="500")["Items"]:
        for g in a2.get_stages(ApiId=x["ApiId"])["Items"] or [{"StageName": "$default"}]:
            path = "" if g["StageName"] == "$default" else "/" + g["StageName"]
            host = "%s.execute-api.us-east-1.amazonaws.com" % x["ApiId"]
            sockets.append((host, path or "/")) if x["ProtocolType"] == "WEBSOCKET" else gates.append("https://%s%s/" % (host, path))
    for x in a1.get_rest_apis(limit=500)["items"]:
        time.sleep(1)                                                         # this store answers few questions a second
        paths = [r["path"] for r in a1.get_resources(restApiId=x["id"], limit=500)["items"] if set(r.get("resourceMethods", {})) & {"GET", "ANY"}][:2] or ["/"]
        gates += ["https://%s.execute-api.us-east-1.amazonaws.com/%s%s" % (x["id"], g["stageName"], p.replace("{proxy+}", "x")) for g in a1.get_stages(restApiId=x["id"])["item"] for p in paths]
    return gates, sockets


def channel(host, path, headers):
    """What a push channel says to somebody who wants to open it: 101 = open."""
    try:
        with ssl.create_default_context().wrap_socket(socket.create_connection((host, 443), timeout=15), server_hostname=host) as c:
            c.sendall(("GET %s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n%s\r\n" % (
                path, host, base64.b64encode(os.urandom(16)).decode(), "".join("%s: %s\r\n" % h for h in headers.items()))).encode())
            return int(c.recv(200).split(b" ")[1])
    except Exception as e:  # noqa: BLE001
        return type(e).__name__
