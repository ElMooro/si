"""Can what answers at an address of our Amazon account get at JustHodl's data or keys? (Khalid, 2026-12-30: watch JustHodl only.)

Other projects live in the same account and may be public. Nobody is taken off the watch by name: an engine is apart only when every right that its role
holds stays inside its own project's things, and its settings hold nothing of JustHodl's. Whatever can't be read or isn't understood is not apart, so it
goes on counting."""
from pathlib import Path
import json
import re
import urllib.parse

ROOT = Path(__file__).resolve().parents[3]
# Rights that hand nothing out, whatever they are given on.
GIVES_NOTHING = re.compile(r"^(logs:(createloggroup|createlogstream|putlogevents)|xray:put\w+|cloudwatch:putmetricdata|ses:send(raw|templated)?email|sns:publish|sts:getcalleridentity)$", re.I)
OURS = re.compile(r"justhodl|jh[-_/]|(^|[-_/.])jh($|[-_/.])", re.I)
KIND = re.compile(r"^(table|parameter|function|log-group|secret|key|alias|role|rule|schedule|distribution|repository|project|identity|layer|stateMachine|event-bus|userpool)[/:]+", re.I)


def listed(x):
    return x if isinstance(x, list) else [x] if x is not None else []


def ours_too(own):
    """Would things of this project's name be JustHodl's? Read from the engines in this repository."""
    return len(own) < 3 or bool(OURS.search(own)) or any(d.name.lower().startswith(own.lower()) for d in (ROOT / "aws/lambdas").iterdir())


def outside(documents, own):
    """The first right that leaves the project's own things, in words, or "" when there is none. own = the names its things begin with."""
    for doc in documents:
        for s in listed((doc or {}).get("Statement")):
            if s.get("Effect") != "Allow":
                continue
            if "NotAction" in s or "NotResource" in s or not s.get("Action"):
                return "a right written the other way round"
            acts = listed(s["Action"])
            if all(GIVES_NOTHING.match(a) for a in acts):
                continue
            for r in listed(s.get("Resource")) or ["*"]:
                part = str(r).split(":", 5)
                name = KIND.sub("", part[5]).lstrip("/") if len(part) == 6 and part[0] == "arn" else ""
                fixed = re.split(r"[*?$]", name)[0].lower()
                if not any(re.match(re.escape(o.lower()) + r"($|[-_/.:])", fixed) for o in own) or OURS.search(name):
                    return "%s on %s" % (acts[0], r)
    return ""


class Reach:
    def __init__(self, session, secrets=()):
        self.lam, self.iam, self.v2 = (session.client(x) for x in ("lambda", "iam", "apigatewayv2"))
        self.secrets, self.kept, self.roles = {s for s in secrets if s}, {}, {}

    def rights(self, role):
        docs = []
        for p in self.iam.get_paginator("list_role_policies").paginate(RoleName=role):
            docs += [self.iam.get_role_policy(RoleName=role, PolicyName=n)["PolicyDocument"] for n in p["PolicyNames"]]
        for p in self.iam.get_paginator("list_attached_role_policies").paginate(RoleName=role):
            for a in p["AttachedPolicies"]:
                v = self.iam.get_policy(PolicyArn=a["PolicyArn"])["Policy"]["DefaultVersionId"]
                docs.append(self.iam.get_policy_version(PolicyArn=a["PolicyArn"], VersionId=v)["PolicyVersion"]["Document"])
        return [json.loads(urllib.parse.unquote(d)) if isinstance(d, str) else d for d in docs]

    def engine(self, name):
        """"" = apart from JustHodl; otherwise why it counts."""
        if name not in self.kept:
            try:
                self.kept[name] = self._engine(name)
            except Exception as e:  # noqa: BLE001 - what can't be read counts
                self.kept[name] = "could not be read (%s)" % type(e).__name__
        return self.kept[name]

    def _engine(self, name):
        if OURS.search(name):
            return "an engine of JustHodl's"
        c = self.lam.get_function_configuration(FunctionName=name)
        tags = self.lam.list_tags(Resource=c["FunctionArn"].split(":function:")[0] + ":function:" + name).get("Tags") or {}
        own = {t for t in (tags.get("project"), tags.get("aws:cloudformation:stack-name")) if t}
        if not own:
            return "belongs to no project of its own"
        if any(ours_too(o) for o in own):
            return "its project's name could be JustHodl's"
        for k, v in ((c.get("Environment") or {}).get("Variables") or {}).items():
            if OURS.search(v) or v in self.secrets:
                return "its setting %s has to do with JustHodl" % k
        role = c["Role"].split("/")[-1]
        if role not in self.roles:
            self.roles[role] = self.rights(role)
        return outside(self.roles[role], own)

    def gateway(self, api):
        """The same for a gateway: every engine behind it has to be apart. Anything but an engine behind it counts."""
        if ("gate", api) not in self.kept:
            try:
                to = [g for p in self.v2.get_paginator("get_integrations").paginate(ApiId=api) for g in p["Items"]]
                engines = [re.search(r":function:([\w-]+)", str(g.get("IntegrationUri"))) if g.get("IntegrationType") == "AWS_PROXY" else None for g in to]
                self.kept["gate", api] = "nothing known behind it" if not to else "something other than an engine behind it" if not all(engines) else next((w for w in (self.engine(e[1]) for e in engines) if w), "")
            except Exception as e:  # noqa: BLE001
                self.kept["gate", api] = "could not be read (%s)" % type(e).__name__
        return self.kept["gate", api]
