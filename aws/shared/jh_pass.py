"""Our engines' way through the site's sign-in door (Khalid, 2026-12-23: "Yes, add a sign-in").

justhodl.ai, its data proxy, api.justhodl.ai and the live bucket answer their owner only. An engine that reads one of
them over the web says who it is by importing this module once:

    import jh_pass  # noqa: F401  (the site's sign-in door)

From then on every urllib request of that process to one of those addresses carries the pass; requests to anyone else are
left alone, and the pass is not carried along a redirect. Scripts on the runner use `headers(url)` for other clients.

The values are made from the service secret (SSM /justhodl/api-admin/token), the same way the Workers make them
(cloudflare/workers/*/src/door-pass.js), so nothing new is stored. Without the secret nothing is added and nothing breaks
until the door is on."""
import base64
import hashlib
import hmac
import os
import re
import threading
import urllib.request

PASS_HOSTS = re.compile(r"^https://(?:(?:www\.|api\.)?justhodl\.ai|justhodl-(?:data|ai)-proxy\.raafouis\.workers\.dev)(?=[/?#]|$)", re.I)
BUCKET_HOSTS = re.compile(r"^https://(?:justhodl-dashboard-live\.s3(?:\.us-east-1)?\.amazonaws\.com|s3\.amazonaws\.com/justhodl-dashboard-live)(?=[/?#]|$)", re.I)
# Our engines that answer at an address of their own and are asked by other engines (door_guard.py stands in front of them).
ENGINE_HOSTS = re.compile(r"^https://([a-z0-9]+)\.(?:lambda-url|execute-api)\.us-east-1\.(?:on\.aws|amazonaws\.com)(?=[/?#]|$)")
ENGINES = frozenset("""
2lhhfitug2w2m4leajszuptafu0kgend 35t3serkv4gn2hk7utwvp7t2sa0flbum 6kxsmitl3uzekqfzjki7mprzku0ruzin 6nkrwmk2ntjx54okqvtzokosb40whvfb
aamyjez2avm6kvjowjowlcuk5m0pemhl atjkdhikbinborcc2pujbs3jxm0iugqe cm6i7tzsb6fpyvus5zvy43igae0oxmuc enxmdjjowjfwiydpslyykokjee0qdvml
ftbvriu6ftmbtw7luop7kxiepu0gwlcb hnqqkbf7y6avoda5v4rexwk3440ibbru iru4ado3aki625pnswcpycrniq0ctjba kcm6voksx75rzhyxkblfagcbeq0fxdyb
lnd6erie7y4rw2u6r4dpv4enty0mhtua lwybn3kjcpofq5ifcre5ybtuey0fddxz mjqyipzzwjcmx44irtvijecswm0nkikf ngqq4e3hmqi6j5nky2mzoixc5e0yybrh
oanydg4qltq5emsnnb2m23mifm0bqjqh p6kvtojb2y6r4orgbtxh7ld3nu0pfktz qhmg6ybf5qhkviw2c6tlizar4e0xhbrc r6aa3h5dmuexztvixgll3s7jfe0fscwz
ru3djltl3oucvsocjrih37sowu0fxgkm s57bexwijusq7jukyxishguffe0nukpw sc7wgo5xmcfgekvdwz7puk55f40ovfzg uhuftf5gghrsnoeui66g24qeh40ovomr
us3uynmi23u676v3szd27ldwuq0jeqee vsxv2775x5aojiuwaoqb7wipam0rmuln w4bvakowhpbkvy3mqkzp66xfaa0kpfqi zh3c6izcbzcqwcia4m6dmjnupy0dbnns
i5msak7bhk i1hgpjotq7 klehdyiwrl r9ywtw4dj3 fjf6t3ne4h
""".split())
_secret = None
_lock = threading.Lock()
plain_open = urllib.request.OpenerDirector.open


def _service_secret():
    global _secret
    if _secret:
        return _secret
    with _lock:                                       # a cold engine that asks many at once: all wait for the one read
        if _secret:
            return _secret
        got = os.environ.get("JH_SERVICE_TOKEN", "")
        if not got:
            try:
                import boto3
                got = boto3.client("ssm", region_name="us-east-1").get_parameter(
                    Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
            except Exception as exc:  # the caller then gets the door's own refusal, which says what is missing
                print("jh_pass: no service secret (%s)" % type(exc).__name__)
                return ""
        _secret = got
        return got


def value(use):
    """'key', 'pass' or 'bucket', as door-pass.js makes them; '' without the secret."""
    secret = _service_secret()
    if not secret:
        return ""
    mac = hmac.new(secret.encode(), ("jh-door:%s:v1" % use).encode(), hashlib.sha256).digest()
    return base64.urlsafe_b64encode(mac).decode().rstrip("=")


def headers(url):
    """What a request to this address has to carry: {} for anyone who is not us."""
    url = str(url or "")
    engine = ENGINE_HOSTS.match(url)
    if PASS_HOSTS.match(url) or (engine and engine[1] in ENGINES):
        got = value("pass")
        return {"X-JH-Pass": got} if got else {}
    if BUCKET_HOSTS.match(url):
        got = value("bucket")
        return {"Referer": got} if got else {}
    return {}


def install():
    """Every urllib opener of this process, whoever built it."""
    plain = urllib.request.OpenerDirector.open
    if getattr(plain, "jh_pass", False):
        return

    def opened(self, fullurl, data=None, *args, **kwargs):
        url = fullurl if isinstance(fullurl, str) else getattr(fullurl, "full_url", "")
        extra = headers(url)
        if extra:
            if isinstance(fullurl, str):
                fullurl = urllib.request.Request(fullurl)
            for name, got in extra.items():
                fullurl.add_unredirected_header(name, got)
        return plain(self, fullurl, data, *args, **kwargs)
    opened.jh_pass = True
    global plain_open
    plain_open = plain                                # for a check that has to ask as a stranger
    urllib.request.OpenerDirector.open = opened


install()
