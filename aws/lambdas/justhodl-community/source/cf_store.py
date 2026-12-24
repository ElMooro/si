"""The feed's one table (justhodl-community): k = what it belongs to, s = which piece. Posts also stand in two lists,
by thumbs up (top) and by time (new). The tests run the same logic on the in-memory twin at the bottom."""
import copy


class Conflict(Exception):
    """A piece that had to be new was there, or one that had to be as read had changed."""


class Dynamo:
    def __init__(self, table, client=None):
        import boto3
        from boto3.dynamodb.types import TypeDeserializer, TypeSerializer
        self.t, self.c = table, client or boto3.client("dynamodb")
        self._s, self._d = TypeSerializer(), TypeDeserializer()

    def _in(self, item):
        from decimal import Decimal
        fix = lambda v: Decimal(str(v)) if isinstance(v, float) else {a: fix(b) for a, b in v.items()} if isinstance(v, dict) else [fix(x) for x in v] if isinstance(v, list) else v
        return {a: self._s.serialize(fix(b)) for a, b in item.items() if b is not None}

    def _out(self, item):
        from decimal import Decimal
        fix = lambda v: (int(v) if v == v.to_integral_value() else float(v)) if isinstance(v, Decimal) else {a: fix(b) for a, b in v.items()} if isinstance(v, dict) else [fix(x) for x in v] if isinstance(v, list) else v
        return {a: (bytes(b["B"]) if "B" in b else fix(self._d.deserialize(b))) for a, b in item.items()} if item else None

    def get(self, k, s):
        return None if not s else self._out(self.c.get_item(TableName=self.t, Key=self._in({"k": k, "s": s})).get("Item"))

    def many(self, keys):
        out, keys = {}, list(dict.fromkeys(keys))
        for i in range(0, len(keys), 100):
            ask = {self.t: {"Keys": [self._in({"k": k, "s": s}) for k, s in keys[i:i + 100]]}}
            for _ in range(5):
                r = self.c.batch_get_item(RequestItems=ask)
                for it in r["Responses"].get(self.t, []):
                    o = self._out(it)
                    out[(o["k"], o["s"])] = o
                ask = r.get("UnprocessedKeys") or {}
                if not ask:
                    break
        return out

    def put(self, item, new=False):
        self.write([("new" if new else "put", item)])

    def _update(self, k, s, add=None, set=None, want=None):
        names, vals, parts, cond = {}, {}, [], ["attribute_exists(k)"]
        def word(name, v, tag):
            n = f"#{tag}{len(names)}"
            names[n] = name
            if v is not None:
                vals[f":{tag}{len(vals)}"] = v
                return n, f":{tag}{len(vals) - 1}"
            return n, None
        if add:
            parts.append("ADD " + ", ".join(" ".join(word(a, v, "a")) for a, v in add.items()))
        if set:
            put = [(a, v) for a, v in set.items() if v is not None]
            if put:
                parts.append("SET " + ", ".join("=".join(word(a, v, "s")) for a, v in put))
            cut = [a for a, v in set.items() if v is None]
            if cut:
                parts.append("REMOVE " + ", ".join(word(a, None, "r")[0] for a in cut))
        for a, v in (want or {}).items():
            n, val = word(a, v, "w")
            cond.append(f"{n} = {val}" if val else f"attribute_not_exists({n})")
        out = {"TableName": self.t, "Key": self._in({"k": k, "s": s}), "UpdateExpression": " ".join(parts), "ConditionExpression": " AND ".join(cond)}
        if names:
            out["ExpressionAttributeNames"] = names
        if vals:
            out["ExpressionAttributeValues"] = self._in(vals)
        return out

    def write(self, ops):
        """Everything or nothing. ops: ('put', item) ('new', item) ('del', k, s) ('mustdel', k, s) ('upd', k, s, {add,set,want})."""
        out = []
        for o in ops:
            if o[0] in ("put", "new"):
                out.append({"Put": {"TableName": self.t, "Item": self._in(o[1]), **({"ConditionExpression": "attribute_not_exists(k)"} if o[0] == "new" else {})}})
            elif o[0] in ("del", "mustdel"):
                out.append({"Delete": {"TableName": self.t, "Key": self._in({"k": o[1], "s": o[2]}), **({"ConditionExpression": "attribute_exists(k)"} if o[0] == "mustdel" else {})}})
            else:
                out.append({"Update": self._update(o[1], o[2], **o[3])})
        if len(out) == 1:
            (kind, args), = out[0].items()
            try:
                getattr(self.c, {"Put": "put_item", "Delete": "delete_item", "Update": "update_item"}[kind])(**args)
            except self.c.exceptions.ConditionalCheckFailedException as e:
                raise Conflict from e
            return
        try:
            self.c.transact_write_items(TransactItems=out)
        except self.c.exceptions.TransactionCanceledException as e:
            raise Conflict from e

    def query(self, k, prefix="", after=None, limit=200, desc=False):
        names, vals, cond = {"#k": "k", "#s": "s"}, {":k": k}, "#k = :k"
        if after is not None:
            vals[":a"], vals[":z"] = after, prefix + "\uffff"
            cond += " AND #s BETWEEN :a AND :z"
        elif prefix:
            vals[":p"] = prefix
            cond += " AND begins_with(#s, :p)"
        if len(names) and "#s" not in cond:
            names.pop("#s")
        r = self.c.query(TableName=self.t, KeyConditionExpression=cond, ExpressionAttributeNames=names, ExpressionAttributeValues=self._in(vals), Limit=limit, ScanIndexForward=not desc)
        return [self._out(i) for i in r["Items"]]

    def feed(self, feed, by, since=0, limit=30, start=None):
        """by 'rank' (thumbs up) or 'at' (time), biggest first -> (posts, start of the next page or None)."""
        cond, vals, names = "#f = :f", {":f": feed}, {"#f": "feed"}
        if since:
            names["#r"], vals[":r"] = by, since
            cond += " AND #r >= :r"
        r = self.c.query(TableName=self.t, IndexName="by_" + by, KeyConditionExpression=cond, ExpressionAttributeNames=names, ExpressionAttributeValues=self._in(vals), Limit=limit, ScanIndexForward=False, **({"ExclusiveStartKey": self._in(start)} if start else {}))
        return [self._out(i) for i in r["Items"]], (self._out(r["LastEvaluatedKey"]) if r.get("LastEvaluatedKey") else None)

    def of(self, who, start=None):
        """The keys of everything a person wrote -> (keys, start of the next page or None)."""
        r = self.c.query(TableName=self.t, IndexName="by_who", KeyConditionExpression="who = :w", ExpressionAttributeValues=self._in({":w": who}), Limit=100, **({"ExclusiveStartKey": self._in(start)} if start else {}))
        return [self._out(i) for i in r["Items"]], (self._out(r["LastEvaluatedKey"]) if r.get("LastEvaluatedKey") else None)

    def clear(self, k):
        n = 0
        while True:
            r = self.c.query(TableName=self.t, KeyConditionExpression="#k = :k", ExpressionAttributeNames={"#k": "k", "#s": "s"}, ExpressionAttributeValues=self._in({":k": k}), ProjectionExpression="#k, #s", Limit=25)
            if not r["Items"]:
                return n
            ask = {self.t: [{"DeleteRequest": {"Key": i}} for i in r["Items"]]}
            while ask:
                ask = self.c.batch_write_item(RequestItems=ask).get("UnprocessedItems") or {}
            n += len(r["Items"])


class Memory:
    """The same table in memory, for the tests."""
    def __init__(self):
        self.d = {}

    def get(self, k, s):
        return copy.deepcopy(self.d.get((k, s)))

    def many(self, keys):
        return {x: self.get(*x) for x in keys if x in self.d}

    def put(self, item, new=False):
        self.write([("new" if new else "put", item)])

    def write(self, ops):
        for o in ops:
            key = (o[1]["k"], o[1]["s"]) if o[0] in ("put", "new") else (o[1], o[2])
            if (o[0] == "new" and key in self.d) or (o[0] in ("mustdel", "upd") and key not in self.d):
                raise Conflict
            if o[0] == "upd" and any(self.d[key].get(a) != v for a, v in (o[3].get("want") or {}).items()):
                raise Conflict
        for o in ops:
            if o[0] in ("put", "new"):
                self.d[(o[1]["k"], o[1]["s"])] = {a: copy.deepcopy(b) for a, b in o[1].items() if b is not None}
            elif o[0] in ("del", "mustdel"):
                self.d.pop((o[1], o[2]), None)
            else:
                it = self.d[(o[1], o[2])]
                for a, v in (o[3].get("add") or {}).items():
                    it[a] = it.get(a, 0) + v
                for a, v in (o[3].get("set") or {}).items():
                    it.pop(a, None) if v is None else it.__setitem__(a, copy.deepcopy(v))

    def query(self, k, prefix="", after=None, limit=200, desc=False):
        l = sorted((s, i) for (a, s), i in self.d.items() if a == k and s.startswith(prefix) and (after is None or s >= after))
        return [copy.deepcopy(i) for _, i in (reversed(l) if desc else l)][:limit]

    def feed(self, feed, by, since=0, limit=30, start=None):
        l = sorted((i for i in self.d.values() if i.get("feed") == feed and i.get(by, 0) >= since), key=lambda i: -i[by])
        if start:
            l = l[[i["k"] for i in l].index(start["k"]) + 1:] if start["k"] in [i["k"] for i in l] else l
        out = [copy.deepcopy(i) for i in l[:limit]]
        return out, ({"k": out[-1]["k"], "s": out[-1]["s"], "feed": feed, by: out[-1][by]} if len(l) > limit else None)

    def of(self, who, start=None):
        return [{"k": i["k"], "s": i["s"]} for i in list(self.d.values()) if i.get("who") == who][:100], None

    def clear(self, k):
        gone = [x for x in self.d if x[0] == k]
        for x in gone:
            del self.d[x]
        return len(gone)
