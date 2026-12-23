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
import urllib.request

PASS_HOSTS = re.compile(r"^https://(?:(?:www\.|api\.)?justhodl\.ai|justhodl-(?:data|ai)-proxy\.raafouis\.workers\.dev)(?=[/?#]|$)", re.I)
BUCKET_HOSTS = re.compile(r"^https://(?:justhodl-dashboard-live\.s3(?:\.us-east-1)?\.amazonaws\.com|s3\.amazonaws\.com/justhodl-dashboard-live)(?=[/?#]|$)", re.I)
_secret = None


def _service_secret():
    global _secret
    if _secret is None:
        _secret = os.environ.get("JH_SERVICE_TOKEN", "")
        if not _secret:
            try:
                import boto3
                _secret = boto3.client("ssm", region_name="us-east-1").get_parameter(
                    Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
            except Exception as exc:  # the caller then gets the door's own refusal, which says what is missing
                print("jh_pass: no service secret (%s)" % type(exc).__name__)
                return ""
    return _secret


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
    if PASS_HOSTS.match(url):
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
    urllib.request.OpenerDirector.open = opened


install()
