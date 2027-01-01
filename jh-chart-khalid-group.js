/* jh-chart-khalid-group.js 1.0.0 (2027-01-01) - "The group first", a tool in the Khalid menu on chart.html.
   Khalid, Dec 28 2026 18:41 UTC: "keep scanning my brain to read the notes to determine if there are any new indicators or chart tools you
   can build. Test them first and give them a score". The videos in his brain say one thing more than any other about which stock to pick:
   find the strong group, buy its strongest stock, never the laggard. Tested on US stocks since 1998 it held up before 2011 and since.
   Where the stock on the chart stands, the history of its group, every group from strong to weak, and the record. Rules and arithmetic:
   scripts/khalid_ind/groups.py; figures: data/khalid-indicators/groups.json and group-<n>.json. It draws nothing over the chart.
   jh-reskin-skip: its colours carry meaning. */
(function () {
  "use strict";
  var VERSION = "1.0.0", BACK = 126, W = typeof window !== "undefined" ? window : null, D = W ? W.document : null, GREEN = "#26a69a", RED = "#ef5350", GOLD = "#f0b429";
  function num(x) { return typeof x === "number" && isFinite(x); }
  /* file: one group's weeks {d: [first day, steps...], s, avg, hi, lo}; bars: daily [{time, close}]; flag(day): the S&P 500's state or null
     -> [{d, s, own, kind}], kind 1 = it led a strong group, -1 = it trailed in a weak one, 0 neither, null = no reading; only while the S&P 500 was above its 200-day average */
  function history(file, bars, flag) {
    var t = 0, j = -1, day = bars.map(function (b) { return Math.floor(b.time / 86400); });
    return file.d.map(function (g, i) {
      t += g; while (j + 1 < day.length && day[j + 1] <= t) j++;
      var own = j >= BACK && t - day[j] <= 8 && bars[j - BACK].close > 0 ? (bars[j].close / bars[j - BACK].close - 1) * 100 : null, f = flag ? flag(t) : 1;
      return { d: t, s: file.s[i], own: own, kind: own == null || f == null ? null : !(f & 1) ? 0 : file.s[i] >= 80 && own >= file.hi[i] ? 1 : file.s[i] <= 20 && own <= file.lo[i] ? -1 : 0 };
    });
  }
  function member(of) { var o = {}; of.split(" ").forEach(function (p) { var k = p.lastIndexOf(":"); o[p.slice(0, k).replace(/[^A-Z0-9]/g, "")] = +p.slice(k + 1); }); return o; }
  var api = { version: VERSION, history: history, member: member };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  if (!W || !D) return;
  W.JHKhalidGroup = api;

  var DOC = null, OF = null, FLAG = null, FILES = {}, all = false, sel = null;
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function view() { try { return W.jhGetView ? W.jhGetView() : {}; } catch (e) { return {}; } }
  function key(s) { return String(s || "").toUpperCase().replace(/^.*:/, "").replace(/[^A-Z0-9]/g, ""); }
  function pts(x, d) { return (x > 0 ? "+" : x < 0 ? "\u2212" : "") + Math.abs(x).toFixed(d == null ? 1 : d); }
  function read(f) { return W.fetch("/data/khalid-indicators/" + f, { cache: "no-store" }).then(function (r) { if (!r.ok) throw 0; return r.json(); }); }
  function get() {
    return DOC ? Promise.resolve(DOC) : Promise.all([read("groups.json"), read("lessons.json").catch(function () { return null; })]).then(function (a) {
      DOC = a[0]; OF = member(DOC.of); FLAG = a[1] && W.JHKhalidLessons ? W.JHKhalidLessons.flags(a[1].market) : null; return DOC;
    });
  }
  function one(id) { return FILES[id] ? Promise.resolve(FILES[id]) : read("group-" + id + ".json").then(function (d) { FILES[id] = d; return d; }); }
  function month(d) { return new Date(d * 864e5).toLocaleDateString("en-US", { month: "short", year: "numeric", timeZone: "UTC" }); }

  function plot(H, name, mine) {                     // the group's strength week by week since 1998; the band under it: when this stock led or trailed
    var w = 800, h = 230, l = 30, r = 8, t = 8, b = 46, a = H[0].d, z = H[H.length - 1].d, X = function (d) { return l + (d - a) / Math.max(1, z - a) * (w - l - r); }, Y = function (v) { return t + (100 - v) / 100 * (h - t - b); }, o = "", i, k;
    o += "<rect x=" + l + " y=" + Y(100) + " width=" + (w - l - r) + " height=" + (Y(80) - Y(100)) + " fill='rgba(38,166,154,.14)'/><rect x=" + l + " y=" + Y(20) + " width=" + (w - l - r) + " height=" + (Y(0) - Y(20)) + " fill='rgba(239,83,80,.14)'/>";
    [0, 20, 50, 80, 100].forEach(function (v) { o += "<text x=2 y=" + (Y(v) + 4) + " font-size=11 fill='#868b99'>" + v + "</text>"; });
    var y0 = new Date(a * 864e5).getUTCFullYear() + 1, y1 = new Date(z * 864e5).getUTCFullYear(), st = y1 - y0 > 12 ? 4 : y1 - y0 > 5 ? 2 : 1;
    for (i = y1; i >= y0; i -= st) { k = X(Date.UTC(i, 0, 1) / 864e5); if (k > l + 12 && k < w - 24) o += "<line x1=" + k.toFixed(1) + " x2=" + k.toFixed(1) + " y1=" + t + " y2=" + (h - b) + " stroke='rgba(134,139,153,.18)'/><text x=" + (k - 12).toFixed(1) + " y=" + (h - 32) + " font-size=11 fill='#868b99'>" + i + "</text>"; }
    for (i = 0, k = ""; i < H.length; i++) k += (i && H[i].d - H[i - 1].d < 40 ? "L" : "M") + X(H[i].d).toFixed(1) + " " + Y(H[i].s).toFixed(1);
    o += "<path d='" + k + "' fill=none stroke='" + GOLD + "' stroke-width=1.4 />";
    if (mine) { o += "<rect x=" + l + " y=" + (h - 18) + " width=" + (w - l - r) + " height=12 rx=2 fill='rgba(134,139,153,.16)'/>"; H.forEach(function (q, j) { if (q.kind) { var e = j + 1 < H.length ? H[j + 1].d : q.d + 7; o += "<rect x=" + X(q.d).toFixed(1) + " y=" + (h - 18) + " width=" + Math.max(1, X(Math.min(e, z)) - X(q.d)).toFixed(1) + " height=12 fill='" + (q.kind > 0 ? GREEN : RED) + "'/>"; } }); }
    return "<svg viewBox='0 0 " + w + " " + (mine ? h : h - 24) + "' style='width:100%;height:auto' role=img data-hist=" + H.length + " aria-label='How strong the group " + esc(name) + " has been since " + month(a) + "'>" + o + "</svg>";
  }
  function pair(x, span) {                           // points against similar stocks, before 2011 in gray and since in colour
    var a = x.early[span][0], b = x.late[span][0], X = function (v) { return 62 + Math.max(-6, Math.min(6, v)) / 6 * 58; }, r = function (v, y, c) { return "<rect x=" + Math.min(X(0), X(v)).toFixed(1) + " y=" + y + " width=" + Math.max(1, Math.abs(X(v) - X(0))).toFixed(1) + " height=7 rx=1.5 fill='" + c + "'/>"; };
    return "<svg viewBox='0 0 124 22' width=124 height=22 role=img aria-label='" + pts(a) + " before 2011, " + pts(b) + " since'>" + r(a, 2, "#868b99") + r(b, 12, b > 0 ? GREEN : RED) + "<line x1=62 x2=62 y1=0 y2=22 stroke='rgba(134,139,153,.6)'/></svg><div><i>" + pts(a) + " before 2011</i></div><div>" + pts(b) + " since</div>";
  }
  function open() {
    var T = W.JHKhalidTools; if (T) { T.css(); T.close(); } css(); sel = null; all = false;
    var p = D.createElement("div"); p.id = "jhkt-then"; p.className = "gf"; p.setAttribute("role", "dialog"); p.setAttribute("aria-label", "The group first");
    p.innerHTML = "<div class=khi-top><b>The group first</b><button type=button class=khi-x aria-label=Close>×</button></div><div class=jhkt-body>Loading…</div>";
    D.body.appendChild(p);
    p.addEventListener("click", function (e) {
      e.stopPropagation(); var t = e.target, o;
      if (t.classList.contains("khi-x")) { p.remove(); return; }
      if ((o = t.closest("[data-go]")) && W.jhGoSymbol) { p.remove(); W.jhGoSymbol(o.getAttribute("data-go"), "chart"); return; }
      if ((o = t.closest("[data-g]"))) { sel = +o.getAttribute("data-g"); p.scrollTop = 0; draw(p); return; }
      if (t.closest("[data-all]")) { all = !all; draw(p); }
    });
    get().then(function () { draw(p); }, function () { p.querySelector(".jhkt-body").textContent = "The groups could not be read, try again in a minute."; });
  }
  function stocks(z, side) { return z[side].length ? z[side].map(function (s) { return "<button type=button data-go='" + esc(s[0]) + "' title='" + esc(s[1]) + ", " + pts(s[2]) + "% in six months'>" + esc(s[0]) + "</button>"; }).join(" ") : "–"; }
  function draw(p) {
    var v = view(), nm = esc(v.symbol || "this symbol"), body = p.querySelector(".jhkt-body"), keep = body.scrollTop, mine = OF[key(v.symbol)], G = DOC.groups, n = G.length, B = (W.lastBars || []).filter(function (b) { return b && num(b.close) && b.close > 0; });
    var at = function (id) { return G.filter(function (z) { return z.id === id; })[0]; }, show = at(sel == null ? mine : sel) || G[0], own = show.id === mine, R = DOC.record, S = R.signs, M = R.money, up = DOC.up;
    one(show.id).then(function (f) {
      if (!D.contains(p)) return;
      var can = own && v.tf === "1d" && B.length > BACK, H = history(f, can ? B : [], FLAG), now = H[H.length - 1], k = can ? now.kind : null, say;
      if (mine == null) say = nm + " is in no group here: this covers well traded US stocks whose industry has six or more of them. Below are all " + n + " groups, the strongest first.";
      else {
        var z = at(mine);
        say = nm + " belongs to <b>" + esc(z.name) + "</b>, number " + z.rank + " of " + n + " groups by the last six months.";
        if (own && can && now.own != null) say += " It is " + pts(now.own, 0) + "% in that time, its group " + pts(z.avg, 0) + "% on average. " + (k > 0 ? "<b class=v-held>It leads a strong group</b>, the kind your videos say to buy." : k < 0 ? "<b class=gf-bad>It trails in a weak group</b>, the kind your videos say to leave alone." : z.s >= 80 ? "The group is strong, but " + nm + " isn't one of its leaders." : z.s <= 20 ? "The group is weak" + (now.own <= f.lo[f.lo.length - 1] ? "" : ", though " + nm + " isn't one of its laggards") + "." : "The group is neither strong nor weak, so the rule says nothing.");
        else if (own) say += " Switch the chart to daily bars with half a year of prices to see where " + nm + " stands in it.";
      }
      var rows = all ? G : G.slice(0, 10).concat(G.slice(-10)), kinds = [["leader", "Leader of a strong group", "In the top fifth of groups, and ahead of seven in ten stocks there."], ["laggard", "Laggard of a weak group", "In the bottom fifth of groups, and behind seven in ten stocks there."]];
      body.innerHTML = "<p data-say>" + say + "</p>" + (up ? "" : "<p class=gf-bad>The S&P 500 is under its 200-day average now. At such times neither half of this rule has held up, so don't lean on it.</p>") +
        "<h5>" + esc(f.name) + ": how strong it has been</h5>" + plot(H, f.name, can) + "<div class=khi-note>100 is the strongest group of all, 0 the weakest, by the average change of its stocks over six months. It stands at " + Math.round(show.s) + (show.year == null ? "" : ", and stood at " + Math.round(show.year) + " a year ago") + "." + (can ? " The band below is green where " + nm + " led a strong group and red where it trailed in a weak one, while the S&P 500 was above its 200-day average." : "") + "</div>" +
        "<h5>Does it work?</h5><div class=jhkt-t><table data-rec><tr><th>The kind of stock</th><th>Points against similar stocks, next six months</th><th>As money since 2011</th></tr><tr data-sp><td><b>S&P 500, simply held</b></td><td>–</td><td>" + pts(M.spx_held.late) + "% a year</td></tr>" +
        kinds.map(function (q) { return "<tr><td><b class=" + (q[0] === "leader" ? "v-held" : "gf-bad") + ">" + q[1] + "</b><div><i>" + q[2] + "</i></div></td><td>" + pair(S[q[0]], "m6") + "</td><td>" + pts(M[q[0] + "_held"].late) + "% a year<div><i>worst fall " + M[q[0] + "_held"].worst + "%</i></div></td></tr>"; }).join("") + "<tr><td><b>The average stock</b></td><td>–</td><td>" + pts(M.all_held.late) + "% a year</td></tr></table></div>" +
        "<div class=khi-note>It held up before 2011 and since, companies that are gone included. It is best as a way to choose between stocks, above all to leave the laggards alone: buying all the leaders each month, after costs, did " + (M.leader_held.late < M.spx_held.late ? "worse than" : "better than") + " holding the S&P 500 since 2011. " + R.tried + " ways of writing the videos' rules about groups were tried, so some of it may still be luck. Checked that way and dropped: sister stocks confirming a move, a new high alone or with its group, selling when the group breaks.</div>" +
        "<h5>The groups today</h5><div class=jhkt-t><table data-groups><tr><th>Group</th><th>Six months</th><th>Its leaders and laggards</th></tr><tr data-sp><td><b>S&P 500</b><div><i>for comparison</i></div></td><td>" + pts(DOC.spx) + "%</td><td></td></tr>" +
        rows.map(function (z, i) { return (!all && i === 10 ? "<tr><td><button type=button data-all>" + (n - 20) + " more in between</button></td><td></td><td></td></tr>" : "") + "<tr data-row=" + z.id + (z.id === mine ? " class=gf-me" : "") + "><td>" + z.rank + ". <button type=button data-g=" + z.id + " title='See its history'>" + esc(z.name) + "</button><div><i>" + z.n + " stocks" + (z.year == null ? "" : ", strength " + Math.round(z.s) + ", a year ago " + Math.round(z.year)) + "</i></div></td><td class=" + (z.avg >= 0 ? "v-held" : "gf-bad") + ">" + pts(z.avg) + "%</td><td class=gf-s>" + (z.s > 20 ? "<div><i>Leaders</i> " + stocks(z, "lead") + "</div>" : "") + (z.s < 80 ? "<div><i>Laggards</i> " + stocks(z, "trail") + "</div>" : "") + "</td></tr>"; }).join("") + "</table></div>" + (all ? "<button type=button class=jhkt-b data-all>Show fewer</button>" : "") + "<div class=khi-note>From the close of " + esc(DOC.as_of) + ". " + DOC.count.lead + " stocks lead a strong group today, " + DOC.count.trail + " trail in a weak one.</div>";
      body.scrollTop = keep; p.setAttribute("data-rows", String(body.querySelectorAll("[data-row]").length)); p.setAttribute("data-kind", String(k)); p.setAttribute("data-weeks", String(H.filter(function (q) { return q.kind; }).length));
    }, function () { body.textContent = "The group's history could not be read, try again in a minute."; });
  }
  function css() {
    if (D.getElementById("jhkg-css")) return; var s = D.createElement("style"); s.id = "jhkg-css";
    s.textContent = "#jhkt-then .gf-bad{color:#ef5350}#jhkt-then.gf td i{font-style:normal;color:#868b99;font-size:12px}#jhkt-then.gf .gf-s button{margin-right:4px;text-decoration:none;color:#5b9cf6}#jhkt-then.gf .gf-me td{background:rgba(240,180,41,.12)}@media(max-width:640px){#jhkt-then.gf .gf-s{flex:1 1 100%}}";
    (D.head || D.documentElement).appendChild(s);
  }
  api.open = open;
})();
