"""Practice and trial tasks made from families: one kind of question asked about eight different worlds, each with its own made-up
tables. A family is on one shelf for good, so a trial never asks what was practised with other names; nothing here is on the exam
(own.py holds that). Every task has a right answer that the tests of this folder run. New families go at the end of a list."""
import random

import own as O

# parent table, its label, its group column and groups, child table, its state column and states, its number column, the thing counted
WORLDS = [
    ("clinics", "clinic", "town", ["Ely", "Bath", "Hull"], "visits", "result", ["done", "missed", "moved"], "fee"),
    ("farms", "farm", "region", ["north", "south", "west"], "harvests", "crop", ["corn", "wheat", "beans"], "tons"),
    ("drivers", "driver", "depot", ["Rome", "Oslo", "Bern"], "trips", "status", ["ended", "late", "void"], "km"),
    ("films", "film", "genre", ["drama", "comedy", "crime"], "showings", "hall", ["red", "blue", "small"], "seats"),
    ("houses", "house", "street", ["Oak", "Elm", "Pine"], "repairs", "trade", ["roof", "pipes", "paint"], "cost"),
    ("members", "member", "gym", ["east", "mall", "river"], "checkins", "sport", ["swim", "yoga", "run"], "minutes"),
    ("sensors", "sensor", "floor", ["one", "two", "roof"], "readings", "quality", ["good", "weak", "bad"], "level"),
    ("funds", "fund", "family", ["Birch", "Cedar", "Maple"], "flows", "side", ["in", "out", "switch"], "amount"),
]
NAMES = ["Ada", "Bo", "Cleo", "Dov", "Eve", "Finn", "Gus"]


def made(w):
    """A small world with gaps in it: one parent without a group, one without children, some numbers missing, equal values."""
    p, one, g, gs, c, st, ss, num = w
    r = random.Random("jh-" + p if w in WORLDS else "jh-%s-%s-%s" % (p, c, num))
    parents = [(i + 1, NAMES[i], None if i == 4 else gs[r.randrange(3)]) for i in range(7)]
    kids, day = [], 0
    for i in range(16):
        day += r.randrange(1, 9)
        m, d = 1 + day // 28, 1 + day % 28
        kids.append((100 + i, r.choice([1, 1, 2, 3, 3, 5, 6, 7]), "2025-%02d-%02d" % (m, d), r.choice(ss), None if i in (4, 11) else r.choice([10, 20, 25, 40, 55, 70, 90])))
    return parents, kids


def q(v):
    return "null" if v is None else "'%s'" % v if isinstance(v, str) else str(v)


def db(w):
    p, one, g, gs, c, st, ss, num = w
    P, K = made(w)
    return ("create table %s(id integer primary key, name text, %s text);\ninsert into %s values%s;\ncreate table %s(id integer primary key, %s_id integer, day text, %s text, %s integer);\ninsert into %s values%s;"
            % (p, g, p, ",".join("(%s)" % ",".join(map(q, x)) for x in P), c, one, st, num, c, ",".join("(%s)" % ",".join(map(q, x)) for x in K)))


SQL = [   # shelf, question, answer, does the order count; {p} parents {o} one {g} group {c} children {s} state {a} {b} two states {n} number
    ("p", "Give the name of every {o} and its number of {c}, 0 for those without any.", "select p.name, count(k.id) from {p} p left join {c} k on k.{o}_id=p.id group by p.id", 0),
    ("p", "Give each {s} and the total {n} of its {c}, largest total first.", "select {s}, sum({n}) t from {c} group by {s} order by t desc", 1),
    ("p", "Give the names of the {p} that have no {c} with {s} '{a}'.", "select name from {p} where id not in (select {o}_id from {c} where {s}='{a}')", 0),
    ("p", "Give each month (YYYY-MM) with its number of {c}, oldest first.", "select substr(day,1,7) m, count(*) from {c} group by m order by m", 1),
    ("p", "Give each {g} and its number of {p}; {p} without a {g} count under 'none'.", "select coalesce({g},'none'), count(*) from {p} group by 1", 0),
    ("p", "Give id and {n} of the three {c} with the highest {n}; for equal {n} the lower id comes first.", "select id, {n} from {c} where {n} is not null order by {n} desc, id limit 3", 1),
    ("p", "Give, for every {o} that has {c}, the name, the first day and the last day of its {c}.", "select p.name, min(k.day), max(k.day) from {p} p join {c} k on k.{o}_id=p.id group by p.id", 0),
    ("p", "Give the ids of {c} whose {n} is above the average {n} of all {c} (missing {n} don't count in the average).", "select id from {c} where {n} > (select avg({n}) from {c})", 0),
    ("p", "Give id, day and the number of days since the same {o}'s {c} before it (null for its first one).", "select id, day, julianday(day)-julianday(lag(day) over(partition by {o}_id order by day,id)) from {c}", 0),
    ("p", "Give name, id of the {c} row and its rank by {n} within the same {o} (1 = highest, equal {n} share a rank and leave a gap after it); leave out rows without a {n}.", "select p.name, k.id, rank() over(partition by k.{o}_id order by k.{n} desc) from {c} k join {p} p on p.id=k.{o}_id where k.{n} is not null", 0),
    ("p", "Give for each {o} with {c} the name and the share (0 to 1) of its {c} that have {s} '{b}'.", "select p.name, avg(k.{s}='{b}') from {p} p join {c} k on k.{o}_id=p.id group by p.id", 0),
    ("p", "Give id and the running total of {n} over all {c} by day (then id), missing {n} counted as 0.", "select id, sum(coalesce({n},0)) over(order by day,id) from {c}", 0),
    ("p", "Give the names of the {p} that have more than two {c}.", "select p.name from {p} p join {c} k on k.{o}_id=p.id group by p.id having count(*)>2", 0),
    ("p", "Give each {g} (leave out {p} without one) with the total {n} of its {c}, 0 where there is none.", "select p.{g}, coalesce(sum(k.{n}),0) from {p} p left join {c} k on k.{o}_id=p.id where p.{g} is not null group by p.{g}", 0),
    ("p", "Give for each {o} with {c} the name and one column each with the number of {c} whose {s} is '{a}' and '{b}'.", "select p.name, sum(k.{s}='{a}'), sum(k.{s}='{b}') from {p} p join {c} k on k.{o}_id=p.id group by p.id", 0),
    ("p", "Give the names of {p} that have {c} with {s} '{a}' as well as {c} with {s} '{b}'.", "select name from {p} where id in (select {o}_id from {c} where {s}='{a}') and id in (select {o}_id from {c} where {s}='{b}')", 0),
    ("p", "Give id and day of the {c} that took place in February or March 2025 and have a {n}, by day and then id.", "select id, day from {c} where day>='2025-02-01' and day<'2025-04-01' and {n} is not null order by day, id", 1),
    ("p", "Give the {n} that occurs most often among the {c} and how often; when several occur equally often give the highest of them.", "select {n}, count(*) k from {c} where {n} is not null group by {n} order by k desc, {n} desc limit 1", 0),
    ("t", "Give for each {o} with {c} the name and the {n} of its latest row (by day, then id), null when that {n} is missing.", "select p.name, k.{n} from (select *, row_number() over(partition by {o}_id order by day desc, id desc) r from {c}) k join {p} p on p.id=k.{o}_id where r=1", 0),
    ("t", "Give the days on which more than one of the {c} took place or, if there are none, no rows.", "select day from {c} group by day having count(*)>1", 0),
    ("t", "Give each {s} with the name of the {o} that has the most {c} of it; ties go to the name first in the alphabet.", "select {s}, name from (select k.{s}, p.name, row_number() over(partition by k.{s} order by count(*) desc, p.name) r from {c} k join {p} p on p.id=k.{o}_id group by k.{s}, p.id) where r=1", 0),
    ("t", "Give id and the average {n} of that row and the two rows before it (all {c} by day and id, missing {n} left out of the average).", "select id, avg({n}) over(order by day,id rows between 2 preceding and current row) from {c}", 0),
    ("t", "Give pairs of names of {p} that share the same {g}, each pair once with the alphabetically first name on the left.", "select a.name, b.name from {p} a join {p} b on a.{g}=b.{g} and a.name<b.name", 0),
    ("t", "Give the total {n} of the {c} in each quarter as 'Q1', 'Q2' and so on, only quarters with {c}, in order.", "select 'Q'||((cast(substr(day,6,2) as integer)+2)/3) x, sum({n}) from {c} group by x order by x", 1),
    ("t", "Give the names of {p} whose {c} have no missing {n}, only {p} that have {c}.", "select p.name from {p} p join {c} k on k.{o}_id=p.id group by p.id having count(k.{n})=count(*)", 0),
]


def frame(w):
    p, one, g, gs, c, st, ss, num = w
    P, K = made(w)
    n = {x[0]: x for x in P}
    f = lambda v: "None" if v is None else repr(v)                           # noqa: E731
    return "df = pd.DataFrame({'%s': [%s], 'day': pd.to_datetime([%s]), '%s': [%s], '%s': [%s]})" % (
        one, ", ".join(repr(n[x[1]][1]) for x in K), ", ".join(repr(x[2]) for x in K), st, ", ".join(repr(x[3]) for x in K), num, ", ".join(f(None if x[4] is None else float(x[4])) for x in K))


DATA = [
    ("p", "the total {n} per {o} as a Series indexed by {o}, missing {n} counted as 0", "df.groupby('{o}')['{n}'].sum()"),
    ("p", "a dictionary from each {s} to its number of rows", "{{k: int(v) for k, v in df['{s}'].value_counts().items()}}"),
    ("p", "the rows with a known {n}, sorted by {n} from high to low and then by day, with a fresh index from 0", "df.dropna(subset=['{n}']).sort_values(['{n}','day'], ascending=[False,True]).reset_index(drop=True)"),
    ("p", "a table with {o} as rows and {s} as columns (both sorted) that counts the rows, 0 where there are none", "pd.crosstab(df['{o}'], df['{s}'])"),
    ("p", "df with every missing {n} replaced by the median {n} of the same {s}", "df.assign(**{{'{n}': df['{n}'].fillna(df.groupby('{s}')['{n}'].transform('median'))}})"),
    ("p", "a Series of the mean {n} per calendar month, indexed by text such as '2025-01'", "df.groupby(df['day'].dt.strftime('%Y-%m'))['{n}'].mean()"),
    ("p", "the latest row of every {o}, sorted by {o}, with a fresh index from 0; of rows on the same day the later one in the table counts", "df.sort_values('day', kind='stable').groupby('{o}').tail(1).sort_values('{o}').reset_index(drop=True)"),
    ("p", "the names of every {o} with at least three rows, as a sorted list", "sorted(df['{o}'].value_counts().loc[lambda s: s >= 3].index)"),
    ("p", "the days since the previous row of the same {o}, as a Series of floats aligned with df (the table is already sorted by day), missing for the first", "df.groupby('{o}')['day'].diff().dt.days.astype(float)"),
    ("p", "a DataFrame indexed by {s} with the columns 'low', 'high' and 'spread' (high minus low) of {n}", "df.groupby('{s}')['{n}'].agg(low='min', high='max').assign(spread=lambda x: x['high']-x['low'])"),
    ("p", "the share of rows with a missing {n}, as a float", "float(df['{n}'].isna().mean())"),
    ("p", "a DataFrame equal to df with an extra last column 'size' that is 'big' where {n} is 55 or more, 'small' where it is lower, and 'unknown' where it is missing", "df.assign(size=['unknown' if pd.isna(v) else 'big' if v >= 55 else 'small' for v in df['{n}']])"),
    ("p", "the {o} with the highest total {n}, as text; of equal totals the one first in the alphabet", "str(df.groupby('{o}')['{n}'].sum().idxmax())"),
    ("p", "the mean {n} of each {s} as a Series indexed by {s} and sorted from high to low, only over rows in the first 60 days counted from the first day in the table (day 1 included)", "df[df['day'] < df['day'].min() + pd.Timedelta(days=60)].groupby('{s}')['{n}'].mean().sort_values(ascending=False)"),
    ("p", "a list of dictionaries, one per row with a missing {n}, with the keys '{o}' and 'day', the day as text 'YYYY-MM-DD'", "[{{'{o}': a, 'day': d.strftime('%Y-%m-%d')}} for a, d, v in zip(df['{o}'], df['day'], df['{n}']) if pd.isna(v)]"),
    ("t", "the running number of rows per {o} (1 for its first row, then 2 ...), as a Series aligned with df", "df.groupby('{o}').cumcount() + 1"),
    ("t", "for each {o} the {s} it has most often, as a Series indexed by {o}; ties go to the one first in the alphabet", "df.groupby('{o}')['{s}'].agg(lambda s: s.mode().iloc[0])"),
    ("t", "the part of each row's {n} in the total {n} of its {s}, as a Series aligned with df, missing stays missing", "df['{n}'] / df.groupby('{s}')['{n}'].transform('sum')"),
    ("t", "the number of rows on each weekday as a dictionary from 'Mon', 'Tue' ... 'Sun' to the count, all seven days in it", "{{k: int((df['day'].dt.dayofweek == i).sum()) for i, k in enumerate(['Mon','Tue','Wed','Thu','Fri','Sat','Sun'])}}"),
    ("t", "the average of {n} over each row and the two before it in the table, as a Series, using the values that are known and missing only where none is", "df['{n}'].rolling(3, min_periods=1).mean()"),
    ("t", "the median {n} per {o} as a Series indexed by {o}, leaving out each {o} without any known {n}", "df.groupby('{o}')['{n}'].median().dropna()"),
]


def files(w):
    p, one, g, gs, c, st, ss, num = w
    P, K = made(w)
    n = {x[0]: x[1] for x in P}
    return {c + ".csv": "day,%s,%s,%s\n" % (one, st, num) + "".join("%s,%s,%s,%s\n" % (x[2], n[x[1]], x[3], "" if x[4] is None else x[4]) for x in K[:12])}


SHELL = [   # {f} the file {c}.csv with the columns day,{o},{s},{n}
    ("p", "prints the number of rows of {f} without its header line", "tail -n +2 {f} | wc -l"),
    ("p", "prints each {s} in {f} with its number of rows as `{s} count` (without the header), sorted by name", "awk -F, 'NR>1{{c[$3]++}} END{{for(k in c)print k,c[k]}}' {f} | sort"),
    ("p", "prints the total of the column {n} in {f}; empty values count as 0", "awk -F, 'NR>1{{s+=$4}} END{{print s+0}}' {f}"),
    ("p", "prints the days of the rows in {f} whose {n} is empty, one per line", "awk -F, 'NR>1&&$4==\"\"{{print $1}}' {f}"),
    ("p", "prints the different names in the column {o} of {f}, sorted, joined on one line by single spaces", "tail -n +2 {f} | cut -d, -f2 | sort -u | paste -sd' ' -"),
    ("p", "prints the whole row of {f} with the highest {n}; the first such row when several are equal", "awk -F, 'NR>1&&$4!=\"\"&&(!f||$4>m){{m=$4;l=$0;f=1}} END{{print l}}' {f}"),
    ("p", "writes the rows of {f} with {s} '{a}' (with the header line on top) to a new file picked.csv and then prints how many lines picked.csv has", "awk -F, 'NR==1||$3==\"{a}\"' {f} > picked.csv; wc -l < picked.csv"),
    ("p", "prints {f} with a semicolon in place of each comma and without the header", "tail -n +2 {f} | tr ',' ';'"),
    ("p", "prints the last three rows of {f} in reverse order, the newest first", "tail -n 3 {f} | tac"),
    ("p", "prints for each month (YYYY-MM) in {f} the number of rows as `month count`, oldest first", "tail -n +2 {f} | cut -c1-7 | sort | uniq -c | awk '{{print $2,$1}}'"),
    ("p", "makes one file per {s}, named after it with the ending .txt, that holds the {o} column of its rows in {f} in order, and then prints the names of all .txt files, sorted", "awk -F, 'NR>1{{print $2 > ($3\".txt\")}}' {f}; ls -1 *.txt"),
    ("p", "prints the average {n} of the rows in {f} that have one, with one decimal", "awk -F, 'NR>1&&$4!=\"\"{{s+=$4;n++}} END{{printf \"%.1f\\n\",s/n}}' {f}"),
    ("t", "prints for each {o} in {f} its name and its highest {n} as `name value`, sorted by name; names without any {n} are left out", "awk -F, 'NR>1&&$4!=\"\"&&(!($2 in m)||$4>m[$2]){{m[$2]=$4}} END{{for(k in m)print k,m[k]}}' {f} | sort"),
    ("t", "prints {f} with a new first column that numbers the rows from 1; the header gets the name nr", "awk 'NR==1{{print \"nr,\"$0;next}}{{print NR-1\",\"$0}}' {f}"),
    ("t", "prints the names that occur in {f} exactly once in the column {o}, sorted, one per line; prints `none` when there are none", "x=$(tail -n +2 {f} | cut -d, -f2 | sort | uniq -u); echo \"${{x:-none}}\""),
    ("t", "prints `yes` when every day in {f} is the same as or later than the day in the line before it, otherwise `no`", "tail -n +2 {f} | cut -d, -f1 | sort -c 2>/dev/null && echo yes || echo no"),
    ("t", "prints the {n} column of {f} as a bar of # signs, one # for each full 10, one line per row, an empty line where the value is empty", "awk -F, 'NR>1{{b=\"\";for(i=10;i<=$4;i+=10)b=b\"#\";print b}}' {f}"),
]

WEB = [   # {G} the three groups, {g1} {g2} {g3} each of them; {names} Ada, Bo, Cleo, Dov
    ("p", "a select with id `pick` that has the options {G} (in this order) and an element with id `said` that shows `You chose X` for the chosen option X as soon as it changes and is empty before that",
     "ok($$('#pick option').map(txt).join()==='{g1},{g2},{g3}','the options should be {g1}, {g2}, {g3}');ok(txt($('#said'))==='','#said should start empty');type($('#pick'),$$('#pick option')[1].value);await wait(20);ok(txt($('#said'))==='You chose {g2}','#said should be You chose {g2}, not '+txt($('#said')))",
     "<select id=pick><option>{g1}<option>{g2}<option>{g3}</select><p id=said></p><script>pick.onchange=()=>document.getElementById('said').textContent='You chose '+pick.value</script>"),
    ("p", "a table with id `t` whose header row says {o} and {n} and whose body rows are made by JavaScript from [['Bo',40],['Ada',90],['Cleo',20]], sorted by {n} from high to low",
     "ok($$('#t th').map(txt).join().toLowerCase()==='{o},{n}','the header should say {o} and {n}');let r=$$('#t tr').filter(x=>x.querySelector('td')).map(x=>[...x.children].map(txt).join(':')).join();ok(r==='Ada:90,Bo:40,Cleo:20','the rows should be Ada 90, Bo 40, Cleo 20, not '+r)",
     "<table id=t><thead><tr><th>{o}</th><th>{n}</th></tr></thead><tbody></tbody></table><script>const b=document.querySelector('#t tbody');[['Bo',40],['Ada',90],['Cleo',20]].sort((a,b)=>b[1]-a[1]).forEach(r=>{{const e=b.insertRow();r.forEach(v=>e.insertCell().textContent=v)}})</script>"),
    ("p", "three buttons with the texts {G} and an element with id `now`; pressing a button writes its text in #now and gives that button, and only that one, the class `on`",
     "let b=$$('button');ok(b.map(txt).join()==='{g1},{g2},{g3}','three buttons {g1}, {g2}, {g3}');b[2].click();await wait(20);b[0].click();await wait(20);ok(txt($('#now'))==='{g1}','#now should be {g1}');ok(b.filter(x=>x.classList.contains('on')).map(txt).join()==='{g1}','only the pressed button should have the class on')",
     "<button>{g1}</button><button>{g2}</button><button>{g3}</button><p id=now></p><script>const b=[...document.querySelectorAll('button')];b.forEach(x=>x.onclick=()=>{{b.forEach(y=>y.classList.toggle('on',y===x));document.getElementById('now').textContent=x.textContent}})</script>"),
    ("p", "a form with a number box with id `{n}`, a button with id `send` and an element with id `msg`; pressing the button (without leaving the page) shows `Too low` in #msg when the number is under 10, `Saved` when it is 10 or more, and `Missing` when the box is empty",
     "$('#send').click();await wait(20);ok(txt($('#msg'))==='Missing','an empty box should say Missing');type($('#{n}'),'9');$('#send').click();await wait(20);ok(txt($('#msg'))==='Too low','9 should say Too low');type($('#{n}'),'10');$('#send').click();await wait(20);ok(txt($('#msg'))==='Saved','10 should say Saved')",
     "<form><input type=number id={n}><button id=send>Send</button></form><p id=msg></p><script>document.querySelector('form').onsubmit=e=>{{e.preventDefault();const v=document.getElementById('{n}').value;document.getElementById('msg').textContent=v===''?'Missing':+v<10?'Too low':'Saved'}}</script>"),
    ("p", "a list `<ul id=\"l\">` of the {p} Ada, Bo, Cleo and Dov where each item has a button with the class `x` that takes that item out of the list, and an element with id `left` that always shows how many are left, starting at 4",
     "ok($$('#l li').length===4&&txt($('#left'))==='4','it should start with 4 items and 4 in #left');$$('#l .x')[1].click();await wait(20);ok($$('#l li').length===3&&!txt($('#l')).includes('Bo'),'Bo should be gone');ok(txt($('#left'))==='3','#left should be 3')",
     "<ul id=l></ul><p id=left></p><script>const L=document.getElementById('l'),c=()=>document.getElementById('left').textContent=L.children.length;['Ada','Bo','Cleo','Dov'].forEach(n=>{{const e=document.createElement('li');e.textContent=n+' ';const b=document.createElement('button');b.className='x';b.textContent='x';b.onclick=()=>{{e.remove();c()}};e.append(b);L.append(e)}});c()</script>"),
    ("p", "a bar chart made of divs: inside a div with id `bars` that is 200 pixels high, three elements with class `bar` for the {n} of {G}: 50, 100 and 25, each as high as its value in percent of the div, standing on its bottom edge side by side",
     "let p=$('#bars').getBoundingClientRect(),b=$$('#bars .bar').map(e=>e.getBoundingClientRect());ok(b.length===3,'three .bar needed');ok(Math.abs(b[0].height-100)<4&&Math.abs(b[1].height-200)<4&&Math.abs(b[2].height-50)<4,'the heights should be 100, 200 and 50 pixels, not '+b.map(x=>Math.round(x.height)));ok(b.every(x=>Math.abs(x.bottom-p.bottom)<3),'every bar should stand on the bottom edge');ok(b[1].left>=b[0].right-1&&b[2].left>=b[1].right-1,'the bars should stand side by side')",
     "<div id=bars style='height:200px;display:flex;align-items:flex-end;gap:4px'><div class=bar style='height:50%;width:30px;background:#07c'></div><div class=bar style='height:100%;width:30px;background:#07c'></div><div class=bar style='height:25%;width:30px;background:#07c'></div></div>"),
    ("p", "a button with id `more` and a paragraph with id `info` with the text `About {c}` that is hidden at first; the button shows and hides it, its text is `Show` while the paragraph is hidden and `Hide` while it is shown, and its aria-expanded is `false` or `true`",
     "const v=()=>{{const e=$('#info');return getComputedStyle(e).display!=='none'&&getComputedStyle(e).visibility!=='hidden'}};ok(!v()&&txt($('#more'))==='Show'&&$('#more').getAttribute('aria-expanded')==='false','it should start hidden, with Show and aria-expanded false');$('#more').click();await wait(20);ok(v()&&txt($('#more'))==='Hide'&&$('#more').getAttribute('aria-expanded')==='true','after one press it should be shown, with Hide and aria-expanded true');$('#more').click();await wait(20);ok(!v()&&txt($('#more'))==='Show','after two presses it should be hidden again')",
     "<button id=more aria-expanded=false>Show</button><p id=info hidden>About {c}</p><script>more.onclick=()=>{{const i=document.getElementById('info');i.hidden=!i.hidden;more.textContent=i.hidden?'Show':'Hide';more.setAttribute('aria-expanded',!i.hidden)}}</script>"),
    ("p", "a page heading (h1) `{P}`, then three sections, each with an h2 {G} and one paragraph, and above them a navigation (nav) with three links that jump to the sections by their ids",
     "ok(txt($('h1'))==='{P}','the h1 should be {P}');ok($$('section h2').map(txt).join()==='{g1},{g2},{g3}','the three sections need the h2 {g1}, {g2}, {g3}');let a=$$('nav a');ok(a.length===3&&a.every((x,i)=>{{const h=x.getAttribute('href')||'',t=h[0]==='#'&&h.length>1&&document.getElementById(h.slice(1));return t&&(t.closest('section')||t)===$$('section')[i]}}),'each link should lead to its own section')",
     "<h1>{P}</h1><nav><a href='#a1'>{g1}</a> <a href='#a2'>{g2}</a> <a href='#a3'>{g3}</a></nav><section id=a1><h2>{g1}</h2><p>x</p></section><section id=a2><h2>{g2}</h2><p>x</p></section><section id=a3><h2>{g3}</h2><p>x</p></section>"),
    ("t", "a slider (`<input type=\"range\">`) with id `r` from 0 to 200, starting at 50, and an element with id `v` that always shows its value followed by ` {n}`, such as `50 {n}`",
     "ok($('#r').min==='0'&&$('#r').max==='200','the slider should go from 0 to 200');ok(txt($('#v'))==='50 {n}','#v should start as 50 {n}');type($('#r'),'120');await wait(20);ok(txt($('#v'))==='120 {n}','#v should follow the slider to 120 {n}')",
     "<input type=range id=r min=0 max=200 value=50><p id=v></p><script>const s=()=>document.getElementById('v').textContent=r.value+' {n}';r.oninput=s;s()</script>"),
    ("t", "a list `<ol id=\"o\">` of {G} and a button with id `flip` that turns the order of the list around at every press",
     "const o=()=>$$('#o li').map(txt).join();ok(o()==='{g1},{g2},{g3}','it should start as {g1}, {g2}, {g3}');$('#flip').click();await wait(20);ok(o()==='{g3},{g2},{g1}','one press should turn it around');$('#flip').click();await wait(20);ok(o()==='{g1},{g2},{g3}','two presses should bring it back')",
     "<ol id=o><li>{g1}<li>{g2}<li>{g3}</ol><button id=flip>flip</button><script>flip.onclick=()=>{{const l=document.getElementById('o');[...l.children].reverse().forEach(e=>l.append(e))}}</script>"),
    ("t", "a check box with id `all` and three check boxes with class `one` for {G}; ticking #all ticks all three, unticking it unticks them, and #all becomes ticked by itself as soon as all three are ticked one by one",
     "$('#all').click();await wait(20);ok($$('.one').length===3&&$$('.one').every(x=>x.checked),'ticking #all should tick all three');$('#all').click();await wait(20);ok($$('.one').every(x=>!x.checked),'unticking #all should untick them');for(const x of $$('.one'))x.click();await wait(20);ok($('#all').checked,'#all should be ticked when all three are')",
     "<input type=checkbox id=all><label><input type=checkbox class=one>{g1}</label><label><input type=checkbox class=one>{g2}</label><label><input type=checkbox class=one>{g3}</label><script>const a=document.getElementById('all'),o=[...document.querySelectorAll('.one')];a.onchange=()=>o.forEach(x=>x.checked=a.checked);o.forEach(x=>x.onchange=()=>a.checked=o.every(y=>y.checked))</script>"),
]

# code like JustHodl's own: a rule in words, its right answer and its checks, each with a few different numbers
CASES = [[3, 1, 2], [2, 0, 5], [4, 2, 10], [5, 3, 1], [6, 1, 20], [2, 2, 3]]
JH = [
    ("p", "python", "average_{0}(closes): return a list as long as closes with the mean of the last {0} closes at each position rounded to {1} decimals, and None at positions where fewer than {0} closes exist.",
     "def average_{0}(closes):\n    return [round(sum(closes[i-{0}+1:i+1])/{0}, {1}) if i >= {0}-1 else None for i in range(len(closes))]", ["average_{0}([1,2,4,8,16,32,64])", "average_{0}([])", "average_{0}([5.5])"]),
    ("p", "python", "change_{0}(closes): return a list as long as closes with the percent change against the close {0} positions earlier, rounded to {1} decimals; None where there is no such close or where it is 0.",
     "def change_{0}(closes):\n    return [round((c/closes[i-{0}]-1)*100, {1}) if i >= {0} and closes[i-{0}] else None for i, c in enumerate(closes)]", ["change_{0}([10,11,12,0,9,7,14,21])", "change_{0}([])", "change_{0}([0,0,0,5,5,5,5])"]),
    ("p", "python", "stale(items, now): items is a dict from a name to the time (in hours) it was last written, or None when it never was. Return the sorted names that are older than {2} hours at time now or were never written; exactly {2} hours is not stale.",
     "def stale(items, now):\n    return sorted(k for k, t in items.items() if t is None or now - t > {2})", ["stale({{'a':0,'b':{2},'c':None,'d':-1}}, {2})", "stale({{}}, 5)", "stale({{'z':1,'y':2}}, 100)"]),
    ("p", "python", "weigh(scores, weights): both are dicts by name; a score may be None. Return the weighted average of the scores that are there, with the weights of the missing ones left out, rounded to {1} decimals; None when nothing is there or the weights add up to 0. A name without a weight counts with weight {0}.",
     "def weigh(scores, weights):\n    s = [(v, weights.get(k, {0})) for k, v in scores.items() if v is not None]\n    w = sum(x[1] for x in s)\n    return round(sum(a*b for a, b in s)/w, {1}) if w else None", ["weigh({{'a':10,'b':20,'c':None}},{{'a':1,'b':3,'c':9}})", "weigh({{'a':7,'q':1}},{{'a':2}})", "weigh({{}},{{}})", "weigh({{'a':5}},{{'a':0}})"]),
    ("p", "python", "retry(call, tries={0}): call is a function without arguments that may raise an exception. Call it until it works, at most tries times, and return its result; when every try fails raise the last exception. Don't wait between tries.",
     "def retry(call, tries={0}):\n    for i in range(tries):\n        try:\n            return call()\n        except Exception:\n            if i == tries-1:\n                raise", ["(lambda n: (retry(lambda: n.append(1) or (len(n) >= {0} and 'ok') or 1/0), len(n)))([])", "retry(lambda: 5, 1)"]),
    ("p", "python", "pages(rows, size={0}): return a list of dicts, one per page of at most size rows, each with 'page' (from 1), 'rows' (the rows of that page) and 'more' (True when another page follows). No rows give one empty page.",
     "def pages(rows, size={0}):\n    n = max(1, -(-len(rows)//size))\n    return [{{'page': i+1, 'rows': rows[i*size:(i+1)*size], 'more': i+1 < n}} for i in range(n)]", ["pages(list(range(7)))", "pages([])", "pages([1,2,3,4],2)", "pages(list(range({0})))"]),
    ("p", "python", "short(n): write a number for people: under 1,000 as it is without decimals, then thousands with K, millions with M and billions with B, with {1} decimals and no space; a minus sign stays in front; None gives 'n/a'.",
     "def short(n):\n    if n is None:\n        return 'n/a'\n    s, a = '-' if n < 0 else '', abs(n)\n    for lim, u in ((1e9,'B'),(1e6,'M'),(1e3,'K')):\n        if a >= lim:\n            return '%s%.{1}f%s' % (s, a/lim, u)\n    return '%s%.0f' % (s, a)", ["short({0}000)", "short(-2500000)", "short(999)", "short(None)", "short(7.2e9)", "short(0)"]),
    ("p", "javascript", "toneOf(v, low, high): return 'bad' when v is below low, 'good' when it is above high, 'plain' otherwise, and 'none' when v is null, undefined or NaN; when low or high is left out it is {0} and {2}{0}.",
     "function toneOf(v,low={0},high={2}{0}){{if(v==null||Number.isNaN(v))return 'none';return v<low?'bad':v>high?'good':'plain'}}", ["toneOf(1,2,3)", "toneOf(5,2,3)", "toneOf(2,2,3)", "toneOf(null,1,2)", "toneOf(NaN)", "toneOf(0)", "toneOf(100000)", "toneOf({0})"]),
    ("p", "javascript", "groupBy(rows, key, most): rows is an array of objects. Return an array of [value, count] of the values of rows[i][key], the most frequent first and equal ones in the order they first appear, at most `most` of them; when most is left out it is {0}.",
     "function groupBy(rows,key,most={0}){{const m=new Map();rows.forEach(r=>m.set(r[key],(m.get(r[key])||0)+1));return [...m].sort((a,b)=>b[1]-a[1]).slice(0,most)}}", ["groupBy([{{a:1}},{{a:2}},{{a:2}},{{a:3}},{{a:4}},{{a:5}},{{a:6}},{{a:7}}],'a')", "groupBy([],'a',3)", "groupBy([{{a:'x'}},{{a:'y'}},{{a:'y'}}],'a',1)"]),
    ("p", "javascript", "path(values, width, height): return the points of a line chart as text `x,y x,y ...`: x goes from 0 to width in equal steps, y is 0 for the highest value and height for the lowest, both rounded to {1} decimals as numbers; null values are left out but keep their place; when all values are equal y is half the height.",
     "function path(values,width,height){{const v=values.filter(x=>x!=null),hi=Math.max(...v),lo=Math.min(...v),r=x=>+x.toFixed({1});return values.map((x,i)=>x==null?null:r(values.length>1?width*i/(values.length-1):0)+','+r(hi===lo?height/2:height*(hi-x)/(hi-lo))).filter(x=>x).join(' ')}}", ["path([1,3,2],100,{0}0)", "path([5,5],10,20)", "path([1,null,4,2],90,30)"]),
    ("p", "python", "runs(flags): flags is a list of (day, True or False) in order. Return a list of (first day, last day, length) for every stretch of True in a row that lasts at least {0} entries.",
     "def runs(flags):\n    out, cur = [], []\n    for d, f in list(flags) + [(None, False)]:\n        if f:\n            cur.append(d)\n        else:\n            if len(cur) >= {0}:\n                out.append((cur[0], cur[-1], len(cur)))\n            cur = []\n    return out", ["runs([(i, i % 8 != 0) for i in range(17)])", "runs([])", "runs([(1,True),(2,True),(3,False),(4,True)])", "runs([(i, True) for i in range({0})])"]),
    ("p", "python", "merge(old, new, keep={2}): old and new are lists of dicts with 'day' and 'v'. Return one list sorted by day with one entry per day where new replaces old, and only the latest keep days.",
     "def merge(old, new, keep={2}):\n    m = {{r['day']: r for r in old}}\n    m.update({{r['day']: r for r in new}})\n    return [m[d] for d in sorted(m)][-keep:]", ["merge([{{'day':'a%02d'%i,'v':i}} for i in range(9)],[{{'day':'a03','v':99}},{{'day':'b','v':1}}])", "merge([],[])", "merge([{{'day':'2','v':1}}],[{{'day':'1','v':2}}],1)"]),
    ("t", "python", "highs(closes): return the positions of every close that is higher than each of the {0} closes before it; positions with fewer than {0} closes before them don't count.",
     "def highs(closes):\n    return [i for i in range({0}, len(closes)) if closes[i] > max(closes[i-{0}:i])]", ["highs([1,2,3,2,5,4,6,7,1,8])", "highs([])", "highs([3,3,3,3,3,3,3,4])"]),
    ("t", "python", "budget(spent, limit): spent is a list of (engine, dollars). Return the engines, in order of first appearance, whose dollars added up are at or above limit; when limit is None it is {2}.",
     "def budget(spent, limit):\n    limit = {2} if limit is None else limit\n    s = {{}}\n    for e, d in spent:\n        s[e] = s.get(e, 0) + d\n    return [e for e, d in s.items() if d >= limit]", ["budget([('b',1),('a',3),('b',2),('c',{2})],3)", "budget([('x',{2}),('y',0)],None)", "budget([],1)"]),
    ("t", "python", "bands(values): give each value of the list a band: 0 when it is below {1}, then one band higher for every full {0} above that ({1} up to but not including {1}+{0} is band 1), at most band 5; None stays None.",
     "def bands(values):\n    return [None if v is None else 0 if v < {1} else min(5, 1 + int((v-{1})//{0})) for v in values]", ["bands([-1,0,{1},{1}+{0},{1}+{0}-0.5,1000,None])", "bands([])", "bands([0.5,2,3,4,5,6,7,8,9])"]),
    ("t", "javascript", "since(days, today): days is an array of 'YYYY-MM-DD'. Return how many of them lie within the last {2} days up to today (a 'YYYY-MM-DD' too), today included and later days left out.",
     "function since(days,today){{const t=Date.parse(today);return days.filter(d=>{{const a=(t-Date.parse(d))/864e5;return a>=0&&a<{2}}}).length}}", ["since(['2026-03-01','2026-02-28','2026-03-02','2026-02-20','2026-02-09','2026-02-10'],'2026-03-01')", "since([],'2026-01-01')", "since(['2025-12-31','2026-01-01'],'2026-01-01')"]),
]


def of_world(w):
    p, one, g, gs, c, st, ss, num = w
    return dict(p=p, o=one, g=g, c=c, s=st, a=ss[0], b=ss[1], n=num, f=c + ".csv", G=", ".join(gs), g1=gs[0], g2=gs[1], g3=gs[2], P=p.capitalize())


def tasks():
    yield from made_of(WORLDS, CASES, lambda i, j: "%d-%d" % (i, j))


# words for further worlds, for practice only: when a kind is used up it makes itself new problems from the same families
PARENTS = [("shops", "shop"), ("boats", "boat"), ("schools", "school"), ("bakers", "baker"), ("parks", "park"), ("pilots", "pilot"), ("lakes", "lake"), ("teams", "team"), ("plants", "plant"), ("banks", "bank"), ("singers", "singer"), ("bridges", "bridge")]
GROUPS = [("city", ["Lyon", "Cork", "Graz"]), ("zone", ["inner", "outer", "far"]), ("class", ["first", "second", "third"]), ("county", ["Kent", "Mayo", "Lake"]), ("team", ["green", "gold", "white"]), ("league", ["alpha", "beta", "gamma"])]
CHILDREN = [("orders", "state", ["paid", "open", "refused"]), ("lessons", "topic", ["art", "math", "music"]), ("tours", "guide", ["Ana", "Ben", "Cid"]), ("deliveries", "outcome", ["kept", "lost", "returned"]), ("tests", "grade", ["pass", "fail", "retry"]), ("rides", "gear", ["low", "mid", "top"])]
NUMBERS = ["price", "hours", "points", "weight", "score", "length", "rate", "volume"]


def more(kind, v):
    """The v-th further round of a kind: eight new worlds, or six new sets of numbers."""
    r, W = random.Random("more-%s-%d" % (kind, v)), []
    for p, one in r.sample(PARENTS, 8):
        g, gs = r.choice(GROUPS)
        c, st, ss = r.choice([x for x in CHILDREN if x[0] != p])
        W.append((p, one, g if g != one else "area", gs, c, st, ss, r.choice(NUMBERS)))
    C = [[r.randrange(2, 8), r.randrange(1, 4), r.randrange(1, 25)] for _ in range(6)]
    return [t for t in made_of(W, C, lambda i, j: "%d-v%d.%d" % (i, v, j), kind) if t["shelf"] == "practice"]


def made_of(worlds, cases, name, only=None):
    W = [(w, of_world(w)) for w in worlds]
    ids = lambda kind, L, n: ["gen/%s/%s" % (kind, name(i, j)) for i in range(len(L)) for j in range(n)]                       # noqa: E731
    if only in (None, "sql"):
        yield from O.sql_tasks([(s, db(w), a.format(**d), r.format(**d), o) for s, a, r, o in SQL for w, d in W], ids("sql", SQL, len(W)))
    if only in (None, "data"):
        yield from O.data_tasks([(s, frame(w), a.format(**d), r.format(**d)) for s, a, r in DATA for w, d in W], ids("data", DATA, len(W)))
    if only in (None, "shell"):
        yield from O.shell_tasks([(s, files(w), a.format(**d), r.format(**d)) for s, a, r in SHELL for w, d in W], ids("shell", SHELL, len(W)))
    if only in (None, "web"):
        yield from O.web_tasks([(s, a.format(**d), t.format(**d), r.format(**d)) for s, a, t, r in WEB for w, d in W], ids("web", WEB, len(W)))
    if only not in (None, "justhodl"):
        return
    rows = []
    for s, lang, a, r, calls in JH:
        for c in cases:
            right, C = r.format(*c), [x.format(*c) for x in calls]
            rows.append((s, lang, a.format(*c), right, C))
    want = answers(rows)
    out = []
    for (s, lang, a, right, C), v in zip(rows, want):
        if lang == "python":
            out.append((s, lang, a, right, "\n".join("_g = %s\nassert _g == %s, 'it gave %%r, it should give %s' %% (_g,)" % (x, y, y.replace("\\", "\\\\").replace("'", "\\'").replace("%", "%%")) for x, y in zip(C, v))))
        else:
            out.append((s, lang, a, right, "const A=require('assert');" + ";".join("A.deepStrictEqual(%s,%s)" % (x, y) for x, y in zip(C, v))))
    yield from O.jh_tasks(out, ids("justhodl", JH, len(cases)))


def answers(rows):
    """What the right answers give, worked out once with our own code (no answer of the model runs here)."""
    import json
    import subprocess
    out, js = [], []
    for s, lang, a, right, C in rows:
        if lang == "python":
            ns = {}
            exec(right, ns)                                                   # noqa: S102 - the text above, nothing else
            out.append([repr(eval(c, ns)) for c in C])                        # noqa: S307
        else:
            js.append("(()=>{%s;return [%s].map(x=>JSON.stringify(x))})()" % (right, ",".join(C)))
            out.append(len(js) - 1)
    got = json.loads(subprocess.run(["node", "-e", "console.log(JSON.stringify([%s]))" % ",".join(js)], capture_output=True, text=True, check=True, timeout=30).stdout)
    return [got[x] if isinstance(x, int) else x for x in out]
