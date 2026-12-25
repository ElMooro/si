"""The second address of the site, 00s.co (Khalid, 2026-12-25: "Yes, use 00s.co"): its place in the owner's Cloudflare account.

Run by .github/workflows/second-address.yml. Prints public facts only (this repository and its logs are public).
  look    which DNS records the domain answers with today, and how its zone stands. Changes nothing.
  setup   adds the zone on the free plan if it is missing and puts in the two records its Worker needs. Safe to repeat.
          Nothing changes for a visitor until the owner points the domain at the nameservers this prints.
  cors    which of our own addresses answer a page of the second address differently from a page of the first. Changes nothing.
The Worker itself (cloudflare/workers/justhodl-second-address) is deployed by deploy-workers.yml like the others."""
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

DOMAIN = "00s.co"
CF = "https://api.cloudflare.com/client/v4"
NAMES = ["", "www", "mail", "email", "smtp", "imap", "pop", "webmail", "ftp", "autodiscover", "_autodiscover._tcp", "_dmarc",
         "default._domainkey", "google._domainkey", "selector1._domainkey", "selector2._domainkey", "k1._domainkey",
         "_domainconnect", "api", "app", "shop", "blog", "m", "calendar", "sip", "lyncdiscover", "_acme-challenge"]
# A name that has a Worker in front needs a proxied record; 100:: is Cloudflare's own "no server behind this" address.
WANTED = [{"type": "AAAA", "name": n, "content": "100::", "proxied": True, "ttl": 1} for n in (DOMAIN, "www." + DOMAIN)]
SETTINGS = {"always_use_https": "on", "min_tls_version": "1.2"}


def call(method, path, body=None):
    req = urllib.request.Request(CF + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"], "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=40) as f:
            return f.status, json.loads(f.read() or b"{}")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"{}")
        except ValueError:
            return e.code, {}


def errors(j):
    return [(e.get("code"), e.get("message")) for e in (j.get("errors") or [])][:3]


def ask_dns(name, kind):
    url = "https://cloudflare-dns.com/dns-query?" + urllib.parse.urlencode({"name": name, "type": kind})
    with urllib.request.urlopen(urllib.request.Request(url, headers={"Accept": "application/dns-json", "User-Agent": "justhodl-ops"}), timeout=20) as f:
        return json.loads(f.read()).get("Answer") or []


def today():
    print("== what %s answers with today" % DOMAIN)
    print("a made-up name:", [a["data"] for a in ask_dns("nothing-here-7391." + DOMAIN, "A")] or "nothing")
    for n in NAMES:
        host = (n + "." if n else "") + DOMAIN
        for kind in (("NS", "SOA", "A", "AAAA", "MX", "TXT", "CAA", "DS") if not n else ("A", "AAAA", "CNAME", "TXT", "MX")):
            try:
                for a in ask_dns(host, kind):
                    print("%s %s -> type %s %s (ttl %s)" % (host, kind, a.get("type"), a.get("data"), a.get("TTL")))
            except Exception as e:  # noqa: BLE001 - a look goes on
                print(host, kind, type(e).__name__)


def zone():
    s, j = call("GET", "/zones?name=" + DOMAIN)
    if s != 200:
        sys.exit("zones: HTTP %s %s" % (s, errors(j)))
    return (j.get("result") or [None])[0]


def rights():
    """What the key may do, asked on the first address (yes or no only)."""
    s, j = call("GET", "/zones?name=justhodl.ai")
    z = (j.get("result") or [{}])[0]
    print("on justhodl.ai the key may:", sorted(z.get("permissions") or []))
    if z:
        print("  read records: HTTP %s, read routes: HTTP %s" % (call("GET", "/zones/%s/dns_records?per_page=1" % z["id"])[0], call("GET", "/zones/%s/workers/routes" % z["id"])[0]))
    s, j = call("GET", "/zones?per_page=50")
    print("zones it sees: %s" % (j.get("result_info") or {}).get("total_count"))


def show(z):
    print("zone: %s, plan %s, nameservers %s" % (z["status"], z["plan"]["name"], " and ".join(z["name_servers"])))
    s, j = call("GET", "/zones/%s/dns_records?per_page=100" % z["id"])
    print("records:", [(x["type"], x["name"], x["content"][:80], x.get("proxied")) for x in j.get("result") or []] if s == 200 else (s, errors(j)))
    s, j = call("GET", "/zones/%s/workers/routes" % z["id"])
    print("routes:", [(x["pattern"], x.get("script")) for x in j.get("result") or []] if s == 200 else (s, errors(j)))


def setup():
    z = zone()
    if not z:
        s, j = call("POST", "/zones", {"name": DOMAIN, "account": {"id": os.environ["CLOUDFLARE_ACCOUNT_ID"]}, "type": "full"})
        print("add the zone: HTTP %s %s" % (s, errors(j)))
        if not j.get("success"):
            sys.exit("the key this repository holds may not add a zone")
        z = j["result"]
    s, j = call("GET", "/zones/%s/dns_records?per_page=100" % z["id"])
    have = j.get("result") or [] if s == 200 else None
    if have is None:
        print("records can't be read: HTTP %s %s" % (s, errors(j)))
    for want in WANTED:
        if any(x["name"] == want["name"] and x["type"] == want["type"] and x["content"] == want["content"] and x["proxied"] for x in have or []):
            continue
        s, j = call("POST", "/zones/%s/dns_records" % z["id"], want)
        print("record %s: HTTP %s %s" % (want["name"], s, errors(j)))
    for name, value in SETTINGS.items():
        s, j = call("PATCH", "/zones/%s/settings/%s" % (z["id"], name), {"value": value})
        print("setting %s: HTTP %s %s" % (name, s, errors(j) or (j.get("result") or {}).get("value")))
    show(z)


def allows(url, origin, method="OPTIONS", timeout=25):
    h = {"Origin": origin, "User-Agent": "Mozilla/5.0 justhodl-ops"}
    if method == "OPTIONS":
        h.update({"Access-Control-Request-Method": "GET"})
    else:
        h["Range"] = "bytes=0-9"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, method=method, headers=h), timeout=timeout) as f:
            return f.status, f.headers.get("Access-Control-Allow-Origin")
    except urllib.error.HTTPError as e:
        return e.code, e.headers.get("Access-Control-Allow-Origin")
    except Exception as e:  # noqa: BLE001 - a look goes on
        return type(e).__name__, None


def cors():
    from concurrent.futures import ThreadPoolExecutor
    from pathlib import Path
    import re
    door = (Path(__file__).parent / "workers/justhodl-door/src/door-pass.js").read_text()
    ids = re.search(r"ENGINES = new Set\(`(.*?)`", door, re.S)[1].split()
    urls = [("engine " + i[:6], "https://%s.lambda-url.us-east-1.on.aws/" % i, "OPTIONS") for i in ids]
    urls += [("bucket", "https://justhodl-dashboard-live.s3.amazonaws.com/data/engine-manifest.json", "GET"),
             ("bucket 2", "https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com/data/engine-manifest.json", "GET"),
             ("data proxy", "https://justhodl-data-proxy.raafouis.workers.dev/data/engine-manifest.json", "GET"),
             ("api", "https://api.justhodl.ai/", "OPTIONS"),
             ("yahoo proxy", "https://justhodl-yahoo-proxy.raafouis.workers.dev/", "OPTIONS"),
             ("sign-in service", "https://bdmjenqcyvzouusfcgow.supabase.co/auth/v1/health", "GET"),
             ("the site's data", "https://justhodl.ai/data/engine-manifest.json", "GET")]
    def ask(u):
        return u[0], allows(u[1], "https://justhodl.ai", u[2]), allows(u[1], "https://" + DOMAIN, u[2])
    with ThreadPoolExecutor(8) as ex:
        rows = list(ex.map(ask, urls))
    def reads(answer, origin):
        return answer[1] in ("*", origin)
    for name, one, two in rows:
        if reads(one, "https://justhodl.ai") != reads(two, "https://" + DOMAIN):
            print("DIFFERS", name, "| first:", one, "| second:", two)
    print("%d addresses asked, %d answer both the same way" % (len(rows), sum(reads(o, "https://justhodl.ai") == reads(t, "https://" + DOMAIN) for _, o, t in rows)))
    print("neither:", [n for n, o, t in rows if not reads(o, "https://justhodl.ai") and not reads(t, "https://" + DOMAIN)])


if __name__ == "__main__":
    what = sys.argv[1] if len(sys.argv) > 1 else "look"
    if what == "cors":
        sys.exit(cors())
    today()
    print("== Cloudflare")
    rights()
    if what == "setup":
        setup()
    else:
        z = zone()
        show(z) if z else print("the zone is not in the account")
