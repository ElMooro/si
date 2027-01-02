def st(at, *a):
    return run("stock.py", "--db", "room.db", *a, at=at)


def does(at, *a):
    o = st(at, *a)
    ok(o.code == 0, "%s should work; it stopped with code %d: %s" % (o.cmd, o.code, o.err.strip()[-200:]))
    return o


def wont(at, *a):
    was = st(at, "list").out
    o = st(at, *a)
    ok(o.code == 1 and o.err.strip(), "%s should fail with exit code 1 and a message on stderr; the code was %d" % (o.cmd, o.code))
    ok(st(at, "list").out == was, "%s failed, so nothing should have changed" % o.cmd)


def L(*r):
    return [dict(zip(("name", "place", "qty"), x)) for x in r]


@shown()
def add_take_move():
    d = folder()
    does(d, "add", "bolt", 5, "A1"), does(d, "add", "bolt", 2, "A1"), does(d, "add", "axle", 1, "B 2"), does(d, "move", "bolt", 3, "A1", "C3"), does(d, "take", "axle", 1, "B 2")
    eq(js(st(d, "list")), L(("bolt", "A1", 4), ("bolt", "C3", 3)), "list")
    eq(js(st(d, "total")), {"bolt": 7}, "total")
    eq(js(st(d, "list", "--place", "C3")), L(("bolt", "C3", 3)), "list --place C3")


@shown()
def refusals():
    d = folder()
    does(d, "add", "nut", 3, "A")
    wont(d, "take", "nut", 4, "A"), wont(d, "add", "nut", 0, "A"), wont(d, "move", "nut", 1, "A", "A")


@hidden()
def odd_names():
    d = folder()
    does(d, "add", "O'Brien \"x\"; drop table", 2, "Kühl raum"), does(d, "add", "Ärmel", 1, "ß")
    eq(sorted(js(st(d, "total")).values()), [1, 2], "totals of odd names")
    eq(js(st(d, "list", "--place", "Kühl raum"))[0]["name"], "O'Brien \"x\"; drop table", "the odd name")


@hidden()
def more_refusals():
    d = folder()
    eq(js(st(d, "list")), [], "an empty room")
    does(d, "add", "nut", 3, "A")
    wont(d, "add", "nut", "2.5", "A"), wont(d, "take", "nut", 1, "B"), wont(d, "move", "nut", 9, "A", "B"), wont(d, "add", "nut", "-1", "A"), wont(d, "add", "nut", "two", "A")
    does(d, "take", "nut", 3, "A")
    eq(js(st(d, "total")), {}, "total when nothing is left")


@shown(2)
def undo():
    d = folder()
    does(d, "add", "bolt", 5, "A"), does(d, "move", "bolt", 2, "A", "B"), does(d, "take", "bolt", 1, "B")
    eq(js(st(d, "history")), [{"do": "add", "name": "bolt", "qty": 5, "from": None, "to": "A"}, {"do": "move", "name": "bolt", "qty": 2, "from": "A", "to": "B"}, {"do": "take", "name": "bolt", "qty": 1, "from": "B", "to": None}], "history")
    does(d, "undo"), does(d, "undo")
    eq(js(st(d, "list")), L(("bolt", "A", 5)), "list after two undos")
    does(d, "undo"), wont(d, "undo")
    eq(js(st(d, "history")), [], "history after undoing all")


@hidden(2)
def undo_and_redo_things():
    d = folder()
    does(d, "add", "a", 2, "X"), does(d, "add", "b", 1, "X"), does(d, "undo"), does(d, "add", "a", 4, "Y")
    wont(d, "take", "a", 9, "Y")
    eq([(h["name"], h["qty"]) for h in js(st(d, "history", "a"))], [("a", 2), ("a", 4)], "history a")
    eq(js(st(d, "history", "b")), [], "history b")
    does(d, "undo")
    eq(js(st(d, "total")), {"a": 2}, "total")
