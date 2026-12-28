import argparse
import json
import re
import sqlite3
import sys


def stop(m):
    print(m, file=sys.stderr)
    sys.exit(1)


p = argparse.ArgumentParser()
p.add_argument("--db", required=True)
s = p.add_subparsers(dest="cmd", required=True)
for n, a in {"add": ["name", "qty", "to"], "take": ["name", "qty", "frm"], "move": ["name", "qty", "frm", "to"]}.items():
    q = s.add_parser(n)
    for x in a:
        q.add_argument(x)
s.add_parser("list").add_argument("--place")
s.add_parser("total")
s.add_parser("history").add_argument("name", nargs="?")
s.add_parser("undo")
argv = sys.argv[1:]
if any(x in argv for x in ("add", "take", "move")) and any(re.fullmatch(r"-\d.*", x) for x in argv):
    stop("the number has to be above zero")
a = p.parse_args(argv)
db = sqlite3.connect(a.db)
db.execute("create table if not exists stock(name text, place text, qty integer, primary key(name, place))")
db.execute("create table if not exists log(id integer primary key autoincrement, do text, name text, qty integer, frm text, dest text)")


def shift(name, qty, frm, to):
    if frm is not None:
        r = db.execute("select qty from stock where name=? and place=?", (name, frm)).fetchone()
        if not r or r[0] < qty:
            stop("not enough pieces there")
        db.execute("update stock set qty=qty-? where name=? and place=?", (qty, name, frm))
    if to is not None:
        db.execute("insert into stock values(?,?,?) on conflict(name, place) do update set qty=qty+excluded.qty", (name, to, qty))


if a.cmd in ("add", "take", "move"):
    if not re.fullmatch(r"\d+", a.qty) or int(a.qty) < 1:
        stop("the number has to be whole and above zero")
    frm, to = getattr(a, "frm", None), getattr(a, "to", None)
    if frm == to:
        stop("that is the same place")
    shift(a.name, int(a.qty), frm, to)
    db.execute("insert into log(do, name, qty, frm, dest) values(?,?,?,?,?)", (a.cmd, a.name, int(a.qty), frm, to))
elif a.cmd == "list":
    print(json.dumps([dict(zip(("name", "place", "qty"), r)) for r in db.execute("select name, place, qty from stock where qty>0 and (? is null or place=?) order by name, place", (a.place, a.place))]))
elif a.cmd == "total":
    print(json.dumps(dict(db.execute("select name, sum(qty) from stock group by name having sum(qty)>0 order by name"))))
elif a.cmd == "history":
    print(json.dumps([dict(zip(("do", "name", "qty", "from", "to"), r)) for r in db.execute("select do, name, qty, frm, dest from log where ? is null or name=? order by id", (a.name, a.name))]))
else:
    r = db.execute("select id, name, qty, frm, dest from log order by id desc limit 1").fetchone()
    if not r:
        stop("nothing to undo")
    shift(r[1], r[2], r[4], r[3])
    db.execute("delete from log where id=?", (r[0],))
db.commit()
