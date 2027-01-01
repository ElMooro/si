/* jh-fallen-giants.js 1.0.0 - Fallen giants (fallen-giants.html): the S&P 500's biggest names, how far they fell, how far they stand over
   their lowest price, squeezes, weekly double bottoms, the 250-week average, and every valuation and growth figure, sortable.
   Reads /data/fallen-giants.json, /data/fallen-giants/t/<T>.json (justhodl-fallen-giants) and /data/fallen-giants/record.json.
   Khalid, 2027-01-01: "Build an engine and page that tracks the biggest names in sp500 with the biggest declines and also how far are they
   from their all time low". Nothing is drawn over a line or over its newest point: marks stand in a strip above the chart. */
(function (root) {
  "use strict";
  var UP = "#2fbf71", DN = "#ff5c6c", AMB = "#f0b45a", BLUE = "#4da3ff", SPX = "S&P 500", DAY = 864e5;
  var MON = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(" ");
  /* key: [heading, format, first press sorts from the low end?, what it is] */
  var M = {
    cap: ["Market value", "usd", 0, "What the whole company is worth today"],
    px: ["Price", "px", 0, "Last close"],
    dn: ["Under its<br>highest price", "pct", 1, "Last close against its highest close ever"],
    up_low: ["Over its<br>lowest price", "up", 1, "Last close against its lowest close ever. Splits are taken out, so an old company's low can be a few cents"],
    lost: ["Value lost<br>since the high", "usd", 0, "Today's share count at the highest price, less today's market value"],
    dn52: ["Under its<br>one-year high", "pct", 1, "Last close against the highest close of the last year"],
    hi: ["Highest price", "pxd", 0, "Highest close, splits and spin-offs taken out"],
    low: ["Lowest price", "pxd", 1, "Lowest close, splits and spin-offs taken out"],
    low_since: ["Lowest close<br>since", "since", 1, "The last day it closed lower than today"],
    start: ["Record<br>starts", "date", 1, "First day of its price record. Its highest and lowest prices are counted from here"],
    d1: ["Day", "pct", 1, "Change in a day"], w1: ["Week", "pct", 1, "Change in a week"], m1: ["Month", "pct", 1, "Change in a month"], m3: ["3 months", "pct", 1, "Change in three months"], m6: ["6 months", "pct", 1, "Change in six months"],
    ytd: ["This year", "pct", 1, "Change since the last close of the year before"], y1: ["A year", "pct", 1, "Change in a year"], y3: ["3 years", "pct", 1, "Change in three years"], y5: ["5 years", "pct", 1, "Change in five years"],
    sq: ["Weekly<br>squeeze", "sq", 0, "The weekly Bollinger bands are among their tightest 5% of the last two and a half years, or just broke out"],
    sq_t: ["Weekly band<br>width rank", "rank", 1, "0 = the tightest weekly bands of the last two and a half years, 100 = the widest"],
    dq: ["Daily<br>squeeze", "sq", 0, "The same on daily closes, over the last six months"],
    dq_t: ["Daily band<br>width rank", "rank", 1, "0 = the tightest daily bands of the last six months, 100 = the widest"],
    db: ["Weekly double<br>bottom", "db", 0, "Two lows at about the same price six weeks to a year apart, after a fall of 20% or more"],
    db_gap: ["To its<br>breakout line", "pct", 0, "Price against the high between the two lows. A close over it finishes the double bottom"],
    db_goal: ["Textbook<br>target", "px", 0, "The height of the double bottom added on top of its breakout line. A rule of thumb, not a forecast"],
    ma_gap: ["Against its<br>250-week average", "ma", 1, "Price against the average of its last 250 weekly closes"],
    ma: ["250-week<br>average", "px", 0, "The average of its last 250 weekly closes"],
    ma_w: ["Weeks under<br>the average", "int", 0, "Finished weeks in a row under its 250-week average"],
    rsi: ["Weekly RSI", "int", 1, "Strength index over 14 weeks: under 30 counts as oversold"],
    pe: ["P/E", "x", 1, "Price against the profit of the last four quarters"],
    fpe: ["Forward P/E", "x", 1, "Price against the profit analysts expect over the next twelve months"],
    peg: ["PEG", "x2", 1, "Forward P/E divided by the profit growth analysts expect for the next fiscal year. Under 1 is cheap for its growth"],
    ps: ["P/S", "x2", 1, "Market value against the sales of the last four quarters"],
    pb: ["P/B", "x2", 1, "Price against book value"],
    pfcf: ["Price to free<br>cash flow", "x", 1, "Market value against the cash left after investment, last four quarters"],
    eve: ["EV/EBITDA", "x", 1, "Market value and net debt against profit before interest, tax and write-downs"],
    fcfy: ["Free cash<br>flow yield", "pct0", 0, "Cash left after investment, as a share of market value"],
    dy: ["Dividend<br>yield", "pct0", 0, "Dividends of the last four quarters against the price"],
    sq_y: ["Sales, quarter<br>on a year", "pct", 0, "Sales of the newest quarter against the same quarter a year before"],
    sy: ["Sales, year<br>on a year", "pct", 0, "Sales of the last four quarters against the four before"],
    s3: ["Sales growth,<br>3 years", "pct", 0, "Yearly growth over three years"],
    eq_y: ["Profit a share,<br>quarter on a year", "pct", 0, "Newest quarter against the same quarter a year before"],
    ey: ["Profit a share,<br>year on a year", "pct", 0, "The last year against the year before"],
    eg: ["Profit growth<br>expected", "pct", 0, "Next fiscal year against this one, both analysts' estimates"],
    sg: ["Sales growth<br>expected", "pct", 0, "Next fiscal year against this one, both analysts' estimates"],
    ord: ["Orders on<br>a year", "ord", 0, "New orders or bookings if the company says so on its call, else its backlog: signed work not yet delivered"],
    ord_usd: ["Backlog", "usd", 0, "Signed work not yet delivered, as filed"],
    adv: ["Paid ahead by<br>customers, on a year", "pct", 0, "Money customers paid before delivery. Not an order figure, shown beside it"],
    fy: ["Free cash flow<br>on a year", "pct", 0, "The last year against the year before"],
    gm: ["Gross<br>margin", "pct0", 0, "Share of sales left after making the goods"], om: ["Operating<br>margin", "pct0", 0, "Share of sales left after running the business"], nm: ["Net<br>margin", "pct0", 0, "Share of sales left as profit"],
    roe: ["Return on<br>equity", "pct0", 0, "Profit against shareholders' money"], roic: ["Return on<br>invested capital", "pct0", 0, "Operating profit after tax against all money put in"],
    nde: ["Net debt<br>to EBITDA", "x1", 0, "Years of profit before interest and tax that the debt would take. Under 0 means more cash than debt"],
    icov: ["Interest<br>cover", "x1", 1, "How many times profit pays the interest"], cr: ["Current<br>ratio", "x2", 1, "What comes in within a year against what is due"],
    z: ["Altman Z", "x1", 1, "Under 1.8 is the danger zone for bankruptcy, over 3 is safe"], f: ["Piotroski F", "int", 1, "Nine checks of a company's books. 8 or 9 is strong, 2 or less weak"],
    sh: ["Share count<br>on a year", "pct", 1, "Under 0 means it bought back its own shares"], short: ["Sold<br>short", "pct0", 0, "Share of the traded shares that is sold short"]
  };
  var GROUPS = [["main", "Main figures", "cap px dn up_low sq db ma_gap pe peg ps sy ord eg y1"], ["fall", "Falls and lows", "cap px dn hi lost dn52 up_low low low_since start d1 w1 m1 m3 m6 ytd y1 y3 y5"],
    ["sig", "Signals", "dn sq sq_t dq dq_t db db_gap db_goal ma_gap ma ma_w rsi"], ["val", "Valuation", "cap px pe fpe peg ps pb pfcf eve fcfy dy"],
    ["grow", "Growth and orders", "sq_y sy s3 sg eq_y ey eg ord ord_usd adv fy"], ["qual", "Quality and debt", "gm om nm roe roic nde icov cr z f sh short"]];
  var FILTERS = [["", "All"], ["d30", "Down 30% or more"], ["d50", "Down 50% or more"], ["sq", "Weekly squeeze"], ["sqb", "Squeeze just broke"], ["dq", "Daily squeeze"], ["db1", "Double bottom forming"], ["db2", "Double bottom finished"], ["ma", "Under 250-week average"], ["two", "Two signals or more"]];
  var TEST = {
    d30: function (r) { return r.dn <= -30; }, d50: function (r) { return r.dn <= -50; }, sq: function (r) { return r.sq === 1; }, sqb: function (r) { return r.sq > 1; }, dq: function (r) { return r.dq === 1; },
    db1: function (r) { return r.db === 1; }, db2: function (r) { return r.db === 2; }, ma: function (r) { return ok(r.ma_gap) && r.ma_gap < 0; },
    two: function (r) { return (r.sq === 1 || r.sq === 2) + (r.db > 0) + (ok(r.ma_gap) && r.ma_gap < 0) >= 2; }
  };
  var WORDS = {
    sq_on: ["Weekly squeeze started", AMB], sq_up: ["Weekly squeeze broke upward", UP], sq_dn: ["Weekly squeeze broke downward", DN], dq_on: ["Daily squeeze started", AMB], dq_up: ["Daily squeeze broke upward", UP], dq_dn: ["Daily squeeze broke downward", DN],
    db_form: ["Weekly double bottom forming", BLUE], db_done: ["Weekly double bottom finished", UP], ma_dn: ["Fell under its 250-week average", DN], ma_up: ["Back over its 250-week average", UP], low5: ["New five-year low", DN],
    fall20: ["Down 20% from its high", DN], fall30: ["Down 30% from its high", DN], fall40: ["Down 40% from its high", DN], fall50: ["Down 50% from its high", DN], fall60: ["Down 60% from its high", DN], fall70: ["Down 70% from its high", DN]
  };
  var NEWS = [["db_done db_form", "Weekly double bottoms"], ["sq_up sq_dn sq_on", "Weekly Bollinger squeezes"], ["ma_dn ma_up", "The 250-week average"], ["fall70 fall60 fall50 fall40 fall30 low5", "New deep falls and five-year lows"], ["dq_up dq_dn dq_on", "Daily Bollinger squeezes"]];

  /* ---------------------------------------------------------------- words and numbers */
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function ok(v) { return typeof v === "number" && isFinite(v); }
  function big(n) { return Math.round(n).toLocaleString("en-US"); }
  function pct(v, plain) { if (!ok(v)) return "–"; var a = Math.abs(v), t = a >= 99.5 ? big(a) : a.toFixed(1); return (+t === 0 ? "" : v < 0 ? "−" : plain ? "" : "+") + t + "%"; }
  function num(v, d) { return !ok(v) ? "–" : (v < 0 ? "−" : "") + (Math.abs(v) >= 1000 ? big(Math.abs(v)) : Math.abs(v).toFixed(d)); }
  function usd(v) { if (!ok(v)) return "–"; var a = Math.abs(v), s = a >= 1e12 ? (a / 1e12).toFixed(2) + "T" : a >= 1e9 ? (a / 1e9).toFixed(a >= 1e11 ? 0 : 1) + "B" : a >= 1e6 ? big(a / 1e6) + "M" : big(a); return (v < 0 ? "−$" : "$") + s; }
  function px(v, sp) { return !ok(v) ? "–" : (sp ? "" : "$") + (v >= 1000 ? big(v) : v >= 1 ? v.toFixed(2) : v.toFixed(v < 0.1 ? 4 : 2)); }
  function day(s, yr) { return s ? MON[+s.slice(5, 7) - 1] + " " + (+s.slice(8, 10)) + (yr === false ? "" : ", " + s.slice(0, 4)) : "–"; }
  function my(s) { return MON[+s.slice(5, 7) - 1] + " " + s.slice(0, 4); }
  function many(n, w) { return big(n) + " " + (n === 1 ? w : /y$/.test(w) ? w.slice(0, -1) + "ies" : w + "s"); }
  function tone(v, s) { return "<span class='" + (v >= 0 ? "up" : "dn") + "'>" + s + "</span>"; }
  function sm(s) { return "<small>" + s + "</small>"; }
  function objects(doc) { return doc.rows.map(function (a) { var o = {}; doc.cols.forEach(function (k, i) { o[k] = a[i]; }); return o; }); }
  function kind(r) { var k = r.ord_k || ""; return (/backlog/.test(k) ? "backlog" : /bookings/.test(k) ? "bookings" : "orders") + (/organic/.test(k) ? ", organic" : "") + (/12m/.test(k) ? ", 12 months" : "") + (/part/.test(k) ? ", one business" : ""); }

  /* ---------------------------------------------------------------- one cell */
  function cell(r, k, why) {
    var v = r[k], f = M[k][1], sp = r.t === SPX, no = function () { return "<td class='mut' data-w='" + esc(why || (sp ? "Not counted for the index" : "Not on file")) + "'>–</td>"; };
    if (f === "sq") { if (!v) return "<td class='mut'>no</td>"; var w = v === 1 ? ["In a squeeze", "am"] : v === 2 ? ["Broke up", "up"] : ["Broke down", "dn"]; return "<td><span class='" + w[1] + "'>" + w[0] + "</span>" + sm("since " + day(r[k + "_d"])) + "</td>"; }
    if (f === "db") { if (!v) return "<td class='mut'>no</td>"; return "<td><span class='" + (v === 2 ? "up" : "bl") + "'>" + (v === 2 ? "Finished" : "Forming") + "</span>" + sm("since " + day(r.db_d)) + "</td>"; }
    if (f === "since") return v ? "<td>" + my(v) + "</td>" : "<td class='dn'>its whole record</td>";
    if (v == null) return no();
    if (f === "date") return "<td>" + day(v) + "</td>";
    if (!ok(v)) return no();
    if (f === "usd") return "<td>" + usd(v) + (k === "ord_usd" && r.ord_d ? sm(day(r.ord_d)) : "") + "</td>";
    if (f === "px") return "<td>" + px(v, sp) + "</td>";
    if (f === "pxd") return "<td>" + px(v, sp) + sm(day(r[k + "_d"])) + "</td>";
    if (f === "pct") return "<td>" + tone(v, pct(v)) + (k === "adv" && r.adv_d ? sm(day(r.adv_d)) : "") + "</td>";
    if (f === "up") return "<td>" + (v >= 900 ? num(1 + v / 100, v < 9900 ? 1 : 0) + " times" : pct(v)) + sm(px(r.low, sp) + ", " + my(r.low_d)) + "</td>";
    if (f === "ma") return "<td>" + tone(v, pct(v)) + (v < 0 && r.ma_d ? sm("under since " + day(r.ma_d)) : "") + "</td>";
    if (f === "pct0") return "<td>" + (v < 0 ? "<span class='dn'>" + pct(v, 1) + "</span>" : pct(v, 1)) + "</td>";
    if (f === "ord") return "<td>" + tone(v, pct(v)) + sm(kind(r) + ", " + my(r.ord_d)) + "</td>";
    return "<td>" + (f === "x" || f === "x1" ? num(v, 1) : f === "x2" ? num(v, 2) : num(v, 0)) + "</td>";
  }
  /* states sort by what they are, then newest first; everything else by its number; blanks always last */
  function val(r, k) {
    var v = r[k], f = M[k] ? M[k][1] : "";
    if (f === "sq" || f === "db") return v ? (f === "db" ? v : v === 1 ? 3 : v === 2 ? 2 : 1) * 1e6 + Math.round(Date.parse(r[k === "db" ? "db_d" : k + "_d"] || "2000-01-01") / DAY) : null;
    if (f === "since") return v ? Date.parse(v) : 0;
    if (f === "date") return v ? Date.parse(v) : null;
    return ok(v) ? v : null;
  }
  function order(rows, k, low) {
    return rows.slice().sort(function (a, b) { var x = val(a, k), y = val(b, k); if (x == null || y == null) return x == null && y == null ? (b.cap || 0) - (a.cap || 0) : x == null ? 1 : -1; return (low ? x - y : y - x) || (b.cap || 0) - (a.cap || 0); });
  }
  function pick(rows, size, f, q) {
    var a = rows.filter(function (r) { return r.t !== SPX; });
    if (q) { q = q.toUpperCase(); return a.filter(function (r) { return r.t.indexOf(q) === 0 || (r.name + " " + r.sector + " " + r.industry).toUpperCase().indexOf(q) >= 0; }); }
    if (size) a = a.slice().sort(function (x, y) { return (y.cap || 0) - (x.cap || 0); }).slice(0, size);
    return f ? a.filter(TEST[f]) : a;
  }

  /* ---------------------------------------------------------------- arithmetic on weekly closes */
  function sma(c, n) { var o = [], s = 0; c.forEach(function (v, i) { s += v; if (i >= n) s -= c[i - n]; o.push(i >= n - 1 ? s / n : null); }); return o; }
  function bands(c, n) { return c.map(function (_, i) { if (i < n - 1) return null; var a = c.slice(i - n + 1, i + 1), m = a.reduce(function (x, y) { return x + y; }, 0) / n, d = Math.sqrt(a.reduce(function (x, y) { return x + (y - m) * (y - m); }, 0) / n); return [m - 2 * d, m + 2 * d]; }); }
  function yoy(w, v, diff) { var j = 0; return w.map(function (d, i) { var t = Date.parse(d) - 365 * DAY; while (j + 1 < i && Date.parse(w[j + 1]) <= t) j++; var b = Date.parse(w[j]); return i && b <= t && t - b < 15 * DAY && v[j] != null && v[i] != null ? (diff ? v[i] - v[j] : v[j] > 0 ? 100 * (v[i] / v[j] - 1) : null) : null; }); }

  /* ---------------------------------------------------------------- pictures (width in px, so text keeps its size on a phone) */
  function falls(rows, W) {
    var phone = W < 620, L = phone ? 62 : 228, H = 26, R = phone ? 62 : 178, top = 22, g = "", y = top, pw = W - L - R, max = Math.min(100, Math.ceil(Math.max.apply(null, rows.map(function (r) { return -r.dn; })) / 20) * 20), X = function (v) { return L + pw * v / max; }, t;
    for (t = 0; t <= max; t += max > 60 ? 20 : 10) g += "<line class='g' x1='" + X(t) + "' x2='" + X(t) + "' y1='" + (top - 4) + "' y2='" + (top + rows.length * H) + "'/>" + (phone && t % 40 ? "" : "<text x='" + X(t) + "' y='12' text-anchor='middle'>" + (t ? "−" + t + "%" : "High") + "</text>");
    if (!phone) g += "<text x='" + (W - 4) + "' y='12' text-anchor='end'>over its lowest price</text>";
    rows.forEach(function (r) {
      var sp = r.t === SPX, w = X(-r.dn) - L;
      g += "<g data-t='" + esc(r.t) + "'><rect x='0' y='" + y + "' width='" + W + "' height='" + H + "' fill='" + (sp ? "#0c1626" : "transparent") + "'/><text class='lb' x='4' y='" + (y + 17) + "'" + (sp ? " style='fill:" + BLUE + "'" : "") + ">" + esc(r.t) + "</text>" + (phone || sp ? "" : "<text x='64' y='" + (y + 17) + "'>" + esc(r.name.length > 22 ? r.name.slice(0, 21) + "…" : r.name) + "</text>")
        + "<rect x='" + L + "' y='" + (y + 5) + "' width='" + Math.max(1.5, w).toFixed(1) + "' height='" + (H - 11) + "' rx='3' fill='" + (sp ? BLUE : DN) + "'/><text class='lb' x='" + (L + w + 6).toFixed(1) + "' y='" + (y + 17) + "'>" + "−" + Math.abs(r.dn).toFixed(0) + "%</text>"
        + (phone ? "" : "<text x='" + (W - 4) + "' y='" + (y + 17) + "' text-anchor='end'>" + (r.up_low >= 900 ? num(1 + r.up_low / 100, r.up_low < 9900 ? 1 : 0) + " times" : pct(r.up_low)) + ", " + my(r.low_d) + "</text>") + "</g>";
      y += H;
    });
    return "<svg class='fg-svg' data-falls='" + rows.length + "' viewBox='0 0 " + W + " " + (y + 2) + "' role='img' aria-label='How far each company stands under its highest price'>" + g + "</svg>";
  }
  function ticks(lo, hi, log) {
    var o = [], s, v, e;
    if (log) { for (e = Math.floor(Math.log10(lo)) - 1; e <= Math.log10(hi) + 1; e++) [1, 2, 5].forEach(function (m) { v = m * Math.pow(10, e); if (v >= lo && v <= hi) o.push(v); }); if (o.length > 7) o = o.filter(function (x) { return /^1/.test(String(+(x / Math.pow(10, Math.floor(Math.log10(x) + 1e-9))).toFixed(1))); }); if (o.length > (hi / lo > 20 ? 1 : 3)) return o; o = []; }
    s = Math.pow(10, Math.floor(Math.log10((hi - lo) / 4))); [1, 2, 2.5, 5, 10].some(function (m) { if ((hi - lo) / (m * s) <= 5.5) { s *= m; return true; } });
    for (v = Math.ceil(lo / s) * s; v <= hi + 1e-9; v += s) o.push(Math.abs(v) < s / 1e6 ? 0 : v); return o;
  }
  /* lines over time. lines = [{v, color, w, name}], first one leads; fill = [[low, high]] band; marks = [{d, color, text}] stand in the strip above */
  function chart(o) {
    var W = o.W, H = o.H, L = 8, R = o.R || 74, T = o.marks || o.zones ? 30 : 12, B = 22, w = o.w, n = w.length, t0 = Date.parse(w[0]), t1 = Date.parse(w[n - 1]), g = "", all = [];
    o.lines.forEach(function (l) { l.v.forEach(function (v) { if (v != null) all.push(v); }); }); (o.fill || []).forEach(function (b) { if (b) all.push(o.log ? Math.max(b[0], 1e-9) : b[0], b[1]); });
    var lo = Math.min.apply(null, all), hi = Math.max.apply(null, all); if (o.zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); } if (o.log) { var inn = Math.min.apply(null, o.lines[0].v.filter(function (v) { return v != null; })); lo = Math.max(lo, inn * 0.7) / 1.04; hi *= 1.05; } else { var p = (hi - lo) * 0.05 || 1; if (!o.zero || lo < 0) lo -= p; hi += p; }
    var f = o.log ? Math.log : function (v) { return v; }, a = f(lo), b = f(hi), X = function (d) { return L + (W - L - R) * (d - t0) / Math.max(1, t1 - t0); }, Y = function (v) { return T + (H - T - B) * (b - f(Math.max(v, lo))) / (b - a); }, x = w.map(function (d) { return X(Date.parse(d)); });
    (o.zones || []).forEach(function (z) { var q = Math.max(L, X(Date.parse(z[0]))), e = Math.min(W - R, X(Date.parse(z[1]))); if (e <= q) return; g += "<rect x='" + q.toFixed(1) + "' y='" + T + "' width='" + Math.max(3, e - q).toFixed(1) + "' height='" + (H - T - B) + "' fill='#1b2536'/><text x='" + Math.max(L + 16, (q + e) / 2).toFixed(1) + "' y='" + (T - 8) + "' text-anchor='middle'>" + z[2] + "</text>"; });
    ticks(lo, hi, o.log).forEach(function (v) { g += "<line class='" + (v === 0 ? "z" : "g") + "' x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(v).toFixed(1) + "' y2='" + Y(v).toFixed(1) + "'/><text x='" + (W - R + 6) + "' y='" + (Y(v) + 4).toFixed(1) + "' class='tk'>" + o.fmt(v) + "</text>"; });
    var y0 = +w[0].slice(0, 4) + 1, y1 = +w[n - 1].slice(0, 4), st = Math.max(1, Math.ceil((y1 - y0 + 1) * 46 / (W - L - R))), yr; st = st > 10 ? 20 : st > 5 ? 10 : st > 2 ? 5 : st;
    for (yr = y0; yr <= y1; yr++) if (yr % st === 0) { var q = X(Date.UTC(yr, 0, 1)); if (q < W - R - 14) g += "<text x='" + q.toFixed(1) + "' y='" + (H - 6) + "' text-anchor='middle'>" + yr + "</text><line class='g' x1='" + q.toFixed(1) + "' x2='" + q.toFixed(1) + "' y1='" + (H - B) + "' y2='" + (H - B + 4) + "'/>"; }
    if (o.fill) { var up = "", dn = ""; o.fill.forEach(function (z, i) { if (!z) return; up += (up ? "L" : "M") + x[i].toFixed(1) + " " + Y(z[1]).toFixed(1); dn = "L" + x[i].toFixed(1) + " " + Y(z[0]).toFixed(1) + dn; }); if (up) g += "<path d='" + up + dn + "Z' fill='#8fa3c7' fill-opacity='.16' stroke='#8fa3c7' stroke-opacity='.45' stroke-width='1'/>"; }
    o.lines.slice().reverse().forEach(function (l) { var d = "", on = false; l.v.forEach(function (v, i) { if (v == null) { on = false; return; } d += (on ? "L" : "M") + x[i].toFixed(1) + " " + Y(v).toFixed(1); on = true; }); g += "<path d='" + d + "' fill='none' stroke='" + l.color + "' stroke-width='" + (l.w || 1.8) + "' stroke-linejoin='round'/>"; });
    (o.marks || []).forEach(function (m) { var q = X(Date.parse(m.d)); if (q < L || q > W - R + 1) return; g += "<path d='M" + (q - 5).toFixed(1) + " 8h10l-5 8z' fill='" + m.color + "' data-m='" + esc(m.text) + "'/>"; });
    var end = o.lines[0].v[n - 1];                                                 // the newest figure stands in the margin, clear of the line
    if (end != null) g += "<rect x='" + (W - R + 2) + "' y='" + (Y(end) - 9).toFixed(1) + "' width='" + (R - 4) + "' height='18' rx='4' fill='" + o.lines[0].color + "'/><text x='" + (W - R + 7) + "' y='" + (Y(end) + 4).toFixed(1) + "' style='fill:#000;font-weight:700'>" + o.fmt(end) + "</text>";
    g += "<line data-cross='1' x1='-9' x2='-9' y1='" + T + "' y2='" + (H - B) + "' stroke='#fff' stroke-opacity='.5'/>";
    return { svg: "<svg class='fg-svg' data-line='" + n + "' data-first='" + w[0] + "' data-last='" + w[n - 1] + "' viewBox='0 0 " + W + " " + H + "' role='img' aria-label='" + esc(o.label) + "'>" + g + "</svg>", x: x, W: W };
  }
  function bars(h, W, H, fmt) {
    var R = 66, T = 10, B = 20, max = Math.max.apply(null, h.map(function (r) { return r[1]; }).concat(0)), min = Math.min.apply(null, h.map(function (r) { return r[1]; }).concat(0)), pad = (max - min) * 0.06, Y = function (v) { return T + (H - T - B) * (max + pad - v) / (max - min + 2 * pad); }, bw = (W - R - 6) / h.length, g = "", ev = Math.max(1, Math.ceil(h.length * 92 / (W - R)));
    ticks(min, max, false).forEach(function (v) { g += "<line class='" + (v ? "g" : "z") + "' x1='4' x2='" + (W - R) + "' y1='" + Y(v).toFixed(1) + "' y2='" + Y(v).toFixed(1) + "'/><text x='" + (W - R + 6) + "' y='" + (Y(v) + 4).toFixed(1) + "'>" + fmt(v) + "</text>"; });
    h.forEach(function (r, i) { var y = Y(Math.max(0, r[1])), x = 4 + i * bw; g += "<rect data-i='" + i + "' x='" + (x + 1).toFixed(1) + "' y='" + y.toFixed(1) + "' width='" + Math.max(2, Math.min(30, bw - 2)).toFixed(1) + "' height='" + Math.max(1, Math.abs(Y(r[1]) - Y(0))).toFixed(1) + "' rx='2' fill='" + (r[1] < 0 ? DN : "#7c9cff") + "'/>" + ((h.length - 1 - i) % ev ? "" : "<text x='" + (x + Math.min(30, bw) / 2).toFixed(1) + "' y='" + (H - 5) + "' text-anchor='" + (i > h.length - 2 && h.length > 3 ? "end" : "middle") + "'>" + my(r[0]) + "</text>"); });
    return "<svg class='fg-svg' data-bars='" + h.length + "' viewBox='0 0 " + W + " " + H + "' role='img' aria-label='History by quarter'>" + g + "</svg>";
  }

  /* ---------------------------------------------------------------- what the numbers say */
  function say(rows, sp, size) {
    var a = order(rows, "dn", true), n = function (f) { return rows.filter(TEST[f]).length; }, x = function (r) { return "<b>" + esc(r.name) + "</b> (" + esc(r.t) + ", −" + Math.abs(r.dn).toFixed(0) + "%)"; };
    if (!a.length) return "";
    return "<p>" + x(a[0]) + " fell the most of " + (size ? "the " + size + " largest companies" : "all " + rows.length + " companies") + ", then " + a.slice(1, 4).map(x).join(", ") + ". The S&amp;P 500 itself is " + Math.abs(sp.dn).toFixed(1) + "% under its high.</p><p>" + n("d30") + " of " + rows.length + " are down 30% or more, and " + n("ma") + " trade under their 250-week average.</p>";
  }
  function verdict(rec) {
    var s = rec.signals, held = s.filter(function (x) { return x.verdict === "better"; }).length, worse = s.filter(function (x) { return x.verdict === "worse"; }), f = rec.recovery.filter(function (r) { return r.fall === 50; })[0], c = function (id) { return rec.crises.filter(function (c) { return c.id === id; })[0].rows.filter(function (r) { return r.id === "fall50"; })[0]; }, a = c("1998"), b = c("2008"), z = c("2019");
    return "<p><b>" + (held ? many(held, "signal") + " of " + s.length + " beat the average company in both halves of history." : "None of these signals beat simply owning the average S&amp;P 500 company.") + "</b> Each of the " + s.length + " signals was counted on every company that was in the index on the day, " + big(rec.gone) + " that later left it included, since 1998."
      + (worse.length ? " One did worse in both halves: " + worse.map(function (x) { return x.label.charAt(0).toLowerCase() + x.label.slice(1); }).join(", ") + "." : "") + "</p><p><b>A big fall is no bargain by itself.</b> After a fall of 50%, " + f.y5.back + " of 100 companies were back at their old high within five years, and " + f.lost90 + " of 100 went on to lose 90%.</p>"
      + "<p><b>The crises disagree.</b> Bought once they were down 50%, companies made " + pct(a.y1.ret) + " in the year after in 1998 and " + pct(z.y1.ret) + " in 2019 and 2020. In 2008 they made " + pct(b.y1.ret) + ", but " + b.worse.more20 + " of 100 first fell another 20% or more. So use this page to find names worth a look, not as a buy signal.</p>";
  }
  var api = { M: M, GROUPS: GROUPS, FILTERS: FILTERS, TEST: TEST, WORDS: WORDS, SPX: SPX, esc: esc, pct: pct, usd: usd, px: px, day: day, objects: objects, cell: cell, val: val, order: order, pick: pick, sma: sma, bands: bands, yoy: yoy, falls: falls, ticks: ticks, chart: chart, bars: bars, say: say, verdict: verdict, kind: kind, mount: mount };
  if (typeof module === "object" && module.exports) { module.exports = api; return; }
  root.JHFallenGiants = api;

  /* ================================================================ the page */
  function mount(win) {
    var D = win.document, $ = function (id) { return D.getElementById(id); }, doc, rec, rows, sp, by = {}, files = {};
    var S = { size: 200, f: "", q: "", g: "main", k: "dn", low: true, n: 40, days: 14, t: "", range: "all", view: "px", b: "d30", bv: "level", h: "y1", who: "all" };
    function get(u) { return win.fetch(u).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    function inner(el, less) { return Math.max(280, Math.floor(el.clientWidth || 900) - (less || 0)); }
    function chips(id, list, cur, cb, lead) { var el = $(id); el.innerHTML = (lead ? "<i>" + lead + "</i>" : "") + list.map(function (x) { return "<button type='button' class='fg-chip" + (x[0] === cur ? " on" : "") + "' aria-pressed='" + (x[0] === cur) + "' data-k='" + esc(x[0]) + "'>" + esc(x[1]) + "</button>"; }).join(""); el.onclick = function (e) { var b = e.target.closest("[data-k]"); if (b) cb(b.getAttribute("data-k")); }; }
    function tip(html, e) { var t = $("fg-tip"); if (!html) { t.hidden = true; return; } t.innerHTML = html; t.hidden = false; var w = t.offsetWidth, h = t.offsetHeight, x = e.clientX + 14, y = e.clientY + 14; if (x + w > win.innerWidth - 6) x = Math.max(6, e.clientX - w - 14); if (y + h > win.innerHeight - 6) y = Math.max(6, e.clientY - h - 14); t.style.left = x + "px"; t.style.top = y + "px"; }
    function hover(el, f, press) { el.onmousemove = function (e) { tip(f(e), e); }; el.onmouseleave = function () { tip(""); }; if (!press) el.onclick = function (e) { tip(f(e), e); }; }
    function open(e) { var r = e.target.closest("[data-t]"); if (!r) return; tip(""); one(r.getAttribute("data-t"), true); }
    function wire(box, c, text) { var line = box.querySelector("[data-cross]"); hover(box, function (e) { var m = e.target.getAttribute && e.target.getAttribute("data-m"); if (m) return esc(m); var s = box.querySelector("svg").getBoundingClientRect(), x = (e.clientX - s.left) * c.W / s.width, lo = 0, hi = c.x.length - 1; while (hi - lo > 1) { var k = lo + hi >> 1; if (c.x[k] > x) hi = k; else lo = k; } if (x - c.x[lo] > c.x[hi] - x) lo = hi; line.setAttribute("x1", c.x[lo]); line.setAttribute("x2", c.x[lo]); return text(lo); }); }

    function status() { $("fg-status").textContent = "Closing prices of " + day(doc.as_of) + " · weekly signals up to the week of " + day(doc.week) + " · " + doc.counts.members + " companies · last closes agree with a second source for " + doc.check.agree + " of " + doc.check.second_source + " · new every morning after a US session"; }
    function top() {
      chips("fg-size", [[50, "50 largest"], [100, "100 largest"], [200, "200 largest"], [0, "All " + doc.counts.members]], S.size, function (k) { S.size = +k; S.n = 40; top(); news(); table(); }, "Companies");
      var a = pick(rows, S.size), c = function (f) { return a.filter(TEST[f]).length; };
      $("fg-say").innerHTML = say(a, sp, S.size);
      $("fg-tiles").innerHTML = [["d30", "down 30% or more"], ["sq", "in a weekly squeeze"], ["db1", "double bottoms forming"], ["db2", "double bottoms finished"], ["ma", "under their 250-week average"], ["two", "with two signals or more"]].map(function (x) { return "<button type='button' data-f='" + x[0] + "'><b>" + c(x[0]) + "</b>" + x[1] + "</button>"; }).join("");
      $("fg-tiles").onclick = function (e) { var b = e.target.closest("[data-f]"); if (b) { filter(b.getAttribute("data-f")); $("s-list").scrollIntoView({ block: "start", behavior: "smooth" }); } };
      $("fg-falls").innerHTML = falls([sp].concat(order(a, "dn", true).slice(0, 20)), inner($("fg-falls"))); $("fg-falls").onclick = open;
    }
    function filter(k) { S.f = k; S.n = 40; S.q = ""; $("fg-q").value = ""; var g = { sq: ["sig", "sq"], sqb: ["sig", "sq"], dq: ["sig", "dq"], db1: ["sig", "db"], db2: ["sig", "db"] }[k]; if (g) { S.g = g[0]; S.k = g[1]; S.low = false; } table(); }

    function news() {
      chips("fg-days", [[7, "Last 7 days"], [14, "Last 14 days"], [35, "Last 35 days"]], S.days, function (k) { S.days = +k; news(); });
      var from = new Date(Date.parse(doc.as_of) - S.days * DAY).toISOString().slice(0, 10), inS = {}; pick(rows, S.size).forEach(function (r) { inS[r.t] = r; });
      var line = function (t, d, k, more) { var r = by[t]; return "<div class='fg-ev' data-t='" + esc(t) + "'><b>" + esc(t) + "</b><div>" + esc(r.name) + sm("<span style='color:" + WORDS[k][1] + "'>" + WORDS[k][0] + "</span>") + "</div><div class='v'>" + day(d, false) + sm(more || "−" + Math.abs(r.dn).toFixed(0) + "% from high") + "</div></div>"; };
      $("fg-news").innerHTML = NEWS.map(function (b) {
        var ks = b[0].split(" "), l = doc.events.filter(function (e) { return e[0] >= from && inS[e[1]] && ks.indexOf(e[2]) >= 0; });
        if (ks[0] === "fall70") { var seen = {}; l = l.filter(function (e) { var k = e[1]; if (seen[k]) return false; seen[k] = 1; return true; }); }
        l.sort(function (x, y) { return x[0] < y[0] ? 1 : x[0] > y[0] ? -1 : ks.indexOf(x[2]) - ks.indexOf(y[2]) || (by[y[1]].cap || 0) - (by[x[1]].cap || 0); });
        return "<div class='fg-card' data-news='" + l.length + "'><h3>" + b[1] + " <span>" + (l.length || "none") + "</span></h3>" + l.slice(0, 7).map(function (e) { return line(e[1], e[0], e[2]); }).join("") + (l.length > 7 ? "<details><summary>" + (l.length - 7) + " more</summary>" + l.slice(7).map(function (e) { return line(e[1], e[0], e[2]); }).join("") + "</details>" : "") + "</div>";
      }).join("") + (function () {
        var w = { sq: ["Weekly bands nearly in a squeeze", function (v) { return "tighter than " + Math.round(100 - v) + "%"; }], db: ["Close to finishing its double bottom", function (v) { return Math.abs(v).toFixed(1) + "% to go"; }], ma: ["Just over its 250-week average", function (v) { return "+" + v.toFixed(1) + "%"; }] };
        var l = doc.near.filter(function (x) { return inS[x[0]]; }), put = function (x) { var r = by[x[0]]; return "<div class='fg-ev' data-t='" + esc(x[0]) + "'><b>" + esc(x[0]) + "</b><div>" + esc(r.name) + sm(w[x[1]][0]) + "</div><div class='v'>" + w[x[1]][1](x[2]) + sm("−" + Math.abs(r.dn).toFixed(0) + "% from high") + "</div></div>"; };
        l.sort(function (a, b) { return "db ma sq".indexOf(a[1]) - "db ma sq".indexOf(b[1]) || Math.abs(a[2]) - Math.abs(b[2]); });
        return "<div class='fg-card' data-near='" + l.length + "'><h3>About to trigger <span>" + (l.length || "none") + "</span></h3>" + l.slice(0, 7).map(put).join("") + (l.length > 7 ? "<details><summary>" + (l.length - 7) + " more</summary>" + l.slice(7).map(put).join("") + "</details>" : "") + "</div>";
      })();
      $("fg-news").onclick = open;
    }

    function table() {
      var cols = GROUPS.filter(function (g) { return g[0] === S.g; })[0][2].split(" "); if (cols.indexOf(S.k) < 0 || win.innerWidth < 700) cols = [S.k].concat(cols.filter(function (k) { return k !== S.k; }));      // on a phone the figure it is sorted by stands first
      chips("fg-groups", GROUPS, S.g, function (k) { S.g = k; table(); }, "Show");
      chips("fg-filter", FILTERS, S.q ? "-" : S.f, filter, "Only");
      var a = order(pick(rows, S.size, S.f, S.q), S.k, S.low), show = a.slice(0, S.n);
      var sel = $("fg-by"); if (!sel.options.length) { sel.innerHTML = GROUPS.map(function (g) { return "<optgroup label='" + g[1] + "'>" + g[2].split(" ").map(function (k) { return "<option value='" + g[0] + ":" + k + "'>" + M[k][0].replace(/<br>/g, " ") + "</option>"; }).join("") + "</optgroup>"; }).join(""); sel.onchange = function () { var v = sel.value.split(":"); S.g = v[0]; S.k = v[1]; S.low = !!M[S.k][2]; S.n = 40; table(); }; }
      sel.value = S.g + ":" + S.k; $("fg-dir").textContent = S.low ? "Lowest first" : "Highest first"; $("fg-dir").onclick = function () { S.low = !S.low; table(); };
      $("fg-count").textContent = many(a.length, "company") + (S.q ? " matching " + S.q : "") + ", the S&P 500 on top";
      var tr = function (r) { var y = doc.why[r.t] || {}; return "<tr data-t='" + esc(r.t) + "'" + (r.t === SPX ? " class='sp'" : "") + "><th class='n'><b>" + esc(r.t) + "</b><small>" + esc(r.t === SPX ? "the index, as one company" : r.name) + "</small></th>" + cols.map(function (k) { return cell(r, k, y[k]); }).join("") + "</tr>"; };
      $("fg-table").innerHTML = "<table class='fg-t' data-jhx-off='1'><thead><tr><th class='n' data-k='t'>Company</th>" + cols.map(function (k) { return "<th data-k='" + k + "' data-w='" + esc(M[k][3]) + "'" + (k === S.k ? " class='on" + (S.low ? " asc" : "") + "' aria-sort='" + (S.low ? "ascending" : "descending") + "'" : "") + ">" + M[k][0] + "</th>"; }).join("") + "</tr></thead><tbody>" + [sp].concat(show).map(tr).join("") + "</tbody></table>";
      var box = $("fg-table");
      box.onclick = function (e) { var h = e.target.closest("th[data-k]"), w = e.target.closest("td[data-w]"); if (h) { var k = h.getAttribute("data-k"); if (k === "t") k = "cap"; if (k === S.k) S.low = !S.low; else { S.k = k; S.low = !!M[k][2]; } S.n = 40; tip(""); table(); } else if (w) { e.stopPropagation(); tip(w.getAttribute("data-w"), e); } else open(e); };
      box.onmousemove = function (e) { var w = e.target.closest("[data-w]"); tip(w ? esc(w.getAttribute("data-w")) : "", e); }; box.onmouseleave = function () { tip(""); };
      var m = $("fg-more"); m.hidden = a.length <= S.n; m.textContent = "Show " + Math.min(100, a.length - S.n) + " more"; m.onclick = function () { S.n += 100; table(); };
      D.body.setAttribute("data-fg-sort", S.k + (S.low ? ":low" : ":high"));
    }

    /* ---- one company */
    function one(t, go) {
      t = String(t || "").trim().toUpperCase().replace(".", "-"); if (/^(S&P 500|SPX|SPY|\^GSPC)$/.test(t)) t = SPX;
      var box = $("fg-one"); S.t = t; $("fg-t").value = t === SPX ? "" : t;
      if (!by[t]) { box.innerHTML = "<p class='fg-note'>" + esc(t) + " isn’t one of the S&amp;P 500 companies.</p>"; return; }
      if (go) { $("s-one").scrollIntoView({ block: "start", behavior: "smooth" }); try { win.history.replaceState(null, "", "#t=" + encodeURIComponent(t === SPX ? "SPX" : t)); } catch (e) { } }
      var id = t === SPX ? "_SPX" : t;
      (files[id] || (files[id] = get("/data/fallen-giants/t/" + id + ".json"))).then(function (d) { if (S.t === t) company(d, by[t]); }).catch(function () { delete files[id]; box.innerHTML = "<p class='fg-note'>The history didn’t load. Press Show to try again.</p>"; });
    }
    function company(d, r) {
      var box = $("fg-one"), isx = r.t === SPX, y = doc.why[r.t] || {}, T = function (b, s) { return "<div><b>" + b + "</b>" + s + "</div>"; };
      var sig = []; if (r.sq) sig.push(["sq", "Weekly squeeze"]); if (r.db) sig.push(["db", "Weekly double bottom"]); if (ok(r.ma_gap) && r.ma_gap < 0) sig.push(["ma", ""]);
      var words = [r.sq === 1 ? "Its weekly bands have been in a squeeze since " + day(r.sq_d) + ". It hasn’t picked a direction yet." : r.sq ? "Its weekly squeeze broke " + (r.sq === 2 ? "upward" : "downward") + " on " + day(r.sq_d) + "." : "",
        r.db === 1 ? "A weekly double bottom is forming: lows in the weeks of " + day(d.db[0]) + " and " + day(d.db[1]) + ". It’s finished once a week closes over " + px(r.db_line, isx) + ", " + Math.abs(r.db_gap).toFixed(1) + "% " + (r.db_gap < 0 ? "above" : "below") + " today’s price." : r.db === 2 ? "It finished a weekly double bottom in the week of " + day(r.db_d) + ", closing over " + px(r.db_line, isx) + ". It now stands " + pct(r.db_gap) + " from that line." : "",
        !ok(r.ma_gap) ? y.ma || "" : r.ma_gap < 0 ? "It trades " + Math.abs(r.ma_gap).toFixed(1) + "% under its 250-week average of " + px(r.ma, isx) + ", under it since " + day(r.ma_d) + "." : "It trades " + r.ma_gap.toFixed(1) + "% over its 250-week average of " + px(r.ma, isx) + "."].filter(Boolean);
      var h = "<h3 class='big'>" + esc(isx ? "S&P 500 index" : r.name) + " <span>" + esc(isx ? "" : r.t + " · " + (r.industry || r.sector || "")) + (isx ? "" : " · <a href='/why.html?ticker=" + encodeURIComponent(r.t.replace("-", ".")) + "'>all its figures</a>") + " · <a href='/chart.html?s=" + encodeURIComponent(isx ? "SPY" : r.t.replace("-", ".")) + "'>open the full chart</a></span></h3>";
      h += "<div class='fg-tiles'>" + T(pct(r.dn), "under its highest close, " + px(r.hi, isx) + " on " + day(r.hi_d)) + T(r.up_low >= 900 ? num(1 + r.up_low / 100, 1) + " times" : pct(r.up_low), "over its lowest close, " + px(r.low, isx) + " on " + day(r.low_d)) + T(usd(r.cap), "market value" + (r.lost > 0 ? ", " + usd(r.lost) + " less than at the high" : "")) + T(ok(r.pe) ? num(r.pe, 1) : "–", ok(r.pe) ? "P/E; forward " + num(r.fpe, 1) + (ok(r.peg) ? ", PEG " + num(r.peg, 2) : "") : "P/E. " + esc(y.pe || "Not on file")) + T(pct(r.sy), "sales, year on a year" + (ok(r.sq_y) ? "; newest quarter " + pct(r.sq_y) : "")) + T(pct(r.ord), ok(r.ord) ? kind(r) + " on a year, " + my(r.ord_d) : isx ? "orders: not counted for the index" : "orders. " + esc(y.ord || "None reported")) + "</div>";
      h += "<div class='fg-say'>" + words.map(function (x) { return "<p>" + x + "</p>"; }).join("") + "</div>";
      h += "<div class='fg-chips' id='fg-range'></div><div class='fg-card'><div id='fg-line'></div><p class='fg-key' id='fg-key'></p></div>";
      var hist = d.log && d.log.length > 2 ? [d.log, "Backlog: signed work not yet delivered", usd] : d.calls && d.calls.length > 2 ? [d.calls, "Orders on a year, as said on each call", pct] : d.adv && d.adv.length > 2 ? [d.adv, "Money customers paid ahead <span>not an order figure</span>", usd] : null;
      h += "<div class='fg-two'>" + (d.ev && d.ev.length ? "<div class='fg-card'><h3>Its latest signals</h3>" + d.ev.slice().reverse().filter(function (e) { return WORDS[e[0]]; }).slice(0, 10).map(function (e) { return "<div class='fg-li'><span style='color:" + WORDS[e[0]][1] + "'>" + WORDS[e[0]][0] + "</span><em>" + day(e[1]) + "</em></div>"; }).join("") + "</div>" : "") + (hist ? "<div class='fg-card'><h3>" + hist[1] + "</h3><div id='fg-hist'></div></div>" : "") + "</div>";
      box.innerHTML = h; box.setAttribute("data-one", r.t);
      if (hist) { var hb = $("fg-hist"); hb.innerHTML = bars(hist[0], inner(hb), 210, hist[2]); hover(hb, function (e) { var i = e.target.getAttribute && e.target.getAttribute("data-i"); return i == null ? "" : "<b>" + hist[2](hist[0][+i][1]) + "</b><br>" + day(hist[0][+i][0]); }); }
      line(d, r);
    }
    function line(d, r) {
      var isx = r.t === SPX, w = d.w[0], c = d.w[1], from = +w[0].slice(0, 4);
      var key = S.range + ":" + S.view;
      chips("fg-range", [["all:px", "Since " + from], ["10:px", "10 years"], ["3:px", "3 years, with Bollinger bands"], ["all:yoy", "Change on a year"]], key, function (k) { k = k.split(":"); S.range = k[0]; S.view = k[1]; line(d, r); });
      var cut = S.range === "all" ? "" : (+d.as_of.slice(0, 4) - +S.range) + d.as_of.slice(4), i0 = 0; while (w[i0] < cut) i0++;
      var box = $("fg-line"), W = inner(box), H = W < 620 ? 300 : 400, C;
      if (S.view === "yoy") {
        var v = yoy(w, c), j = v.findIndex(function (x) { return x != null; }); if (j < 0) { box.innerHTML = "<p class='fg-note'>Less than a year of prices.</p>"; return; }
        C = chart({ W: W, H: H, w: w.slice(j), lines: [{ v: v.slice(j), color: "#c4cad6" }], zero: true, fmt: function (x) { return pct(x).replace(/\.0%/, "%"); }, label: "Price against a year before" }); box.innerHTML = C.svg;
        wire(box, C, function (i) { return "<b>" + day(w[j + i]) + "</b><br>" + pct(v[j + i]) + " on a year"; }); $("fg-key").textContent = "Each week’s close against the close a year before."; return;
      }
      var m = sma(c, 250), bb = S.range === "3" ? bands(c, 20) : null, cutv = function (a) { return a.slice(i0); };
      var marks = (d.ev || []).filter(function (e) { return WORDS[e[0]] && !/^dq/.test(e[0]) && e[1] >= w[i0]; }).map(function (e) { return { d: e[1], color: WORDS[e[0]][1], text: WORDS[e[0]][0] + ", " + day(e[1]) }; });
      if (r.db && d.db && d.db[0] >= w[i0]) marks.push({ d: d.db[0], color: BLUE, text: "First low of the double bottom, " + day(d.db[0]) }, { d: d.db[1], color: BLUE, text: "Second low of the double bottom, " + day(d.db[1]) });
      var lines = [{ v: cutv(c), color: "#e8ebf1" }]; if (m.slice(i0).some(function (x) { return x != null; })) lines.push({ v: cutv(m), color: AMB, w: 1.8 });
      C = chart({ W: W, H: H, w: cutv(w), lines: lines, fill: bb ? cutv(bb) : null, log: true, marks: marks, fmt: function (x) { return px(x, isx).replace(/\.00$/, ""); }, label: "Weekly closes and the 250-week average" }); box.innerHTML = C.svg;
      wire(box, C, function (i) { i += i0; return "<b>" + day(w[i]) + "</b><br>Close " + px(c[i], isx) + (m[i] != null ? "<br><span style='color:" + AMB + "'>250-week average " + px(m[i], isx) + "</span>" : "") + (bb && bb[i] ? "<br>Bands " + px(bb[i][0], isx) + " to " + px(bb[i][1], isx) : ""); });
      $("fg-key").innerHTML = "<i style='background:#e8ebf1'></i>Weekly close <i style='background:" + AMB + "'></i>" + (lines.length > 1 ? "250-week average" : "no 250-week average here: too few weeks") + (bb ? " <i style='background:#8fa3c7'></i>Bollinger bands, 20 weeks" : "") + " · the small arrows above the chart are its signals · each step up the scale is the same change in percent";
    }

    /* ---- how many are fallen, since 1998 */
    function breadth() {
      var B = rec.breadth, t = doc.tail || [], map = { d20: 1, d30: 2, d50: 3, b: 4 }, w = B.w.concat(t.map(function (x) { return x[0]; })), v = B[S.b].concat(t.map(function (x) { return x[map[S.b]]; }));
      chips("fg-bk", [["d20", "Down 20% or more"], ["d30", "Down 30% or more"], ["d50", "Down 50% or more"], ["b", "Under their 250-week average"]], S.b, function (k) { S.b = k; breadth(); });
      chips("fg-bv", [["level", "Share of companies"], ["yoy", "Change on a year"]], S.bv, function (k) { S.bv = k; breadth(); });
      var s = S.bv === "yoy" ? yoy(w, v, true) : v, j = s.findIndex(function (x) { return x != null && (S.bv === "yoy" || S.b !== "b" || x > 0); }); if (S.bv !== "yoy" && S.b !== "b") j = Math.max(j, 26); w = w.slice(j); s = s.slice(j); v = v.slice(j);
      var box = $("fg-breadth"), W = inner(box), zone = rec.crises.map(function (c) { return [c.from, c.to, c.id === "2019" ? "2020" : c.id]; }), f = S.bv === "yoy" ? function (x) { return (x > 0 ? "+" : x < 0 ? "−" : "") + Math.abs(x).toFixed(0) + " pts"; } : function (x) { return x.toFixed(0) + "%"; };
      var C = chart({ W: W, H: W < 620 ? 260 : 320, w: w, lines: [{ v: s, color: S.b === "b" ? AMB : "#ff8a94" }], zero: true, zones: zone, fmt: f, label: "Share of S&P 500 companies" }); box.innerHTML = C.svg; wire(box, C, function (i) { return "<b>" + day(w[i]) + "</b><br>" + (S.bv === "yoy" ? f(s[i]) + " on a year" : s[i].toFixed(1) + " of 100 companies"); });
      var top_ = v.reduce(function (a, x, i) { return x > v[a] ? i : a; }, 0), n = v.length - 1;
      $("fg-breadth-note").textContent = "Now " + v[n].toFixed(0) + " of 100. The most since 1998 was " + v[top_].toFixed(0) + " of 100, in the week of " + day(w[top_]) + ". The companies are those in the index each week, so ones that failed later are counted. Highs are counted from the start of 1998, so the first months read too low.";
    }

    /* ---- does it work */
    function test() {
      var HZ = [["m1", "A month later"], ["m3", "3 months"], ["m6", "6 months"], ["y1", "A year later"]], sg = function (v) { return !ok(v) ? "–" : tone(v, (v > 0 ? "+" : v < 0 ? "−" : "") + Math.abs(v).toFixed(1)); };
      $("fg-verdict").innerHTML = verdict(rec);
      chips("fg-hz", HZ, S.h, function (k) { S.h = k; test(); });
      var cr = function (c, id) { var x = c.rows.filter(function (r) { return r.id === id; })[0], m = x && x[S.h]; return m && ok(m.ret) ? "<td>" + tone(m.ret, pct(m.ret)) + sm("average company " + pct(m.avg)) + sm(many(m.n, "time") + (x.who === "alive" ? ", survivors" : "")) + "</td>" : "<td class='mut' data-w='Too few to count'>–</td>"; };
      $("fg-signals").innerHTML = "<table class='fg-t tst' data-jhx-off='1'><thead><tr><th class='n'>Signal</th><th>Return since 1998</th><th>Against the average<br>company, 1998 to 2010</th><th>Against the average<br>company, since 2011</th><th>Beat the<br>S&amp;P 500</th><th>1998 crisis</th><th>2008 crisis</th><th>2019 and 2020</th></tr></thead><tbody>"
        + "<tr class='sp'><th class='n'><b>S&amp;P 500</b><small>bought on the same days</small></th><td>" + pct(rec.any.all[S.h].sp) + "</td><td>–</td><td>–</td><td>–</td>" + rec.crises.map(function (c) { return "<td>" + tone(c.any[S.h].sp, pct(c.any[S.h].sp)) + "</td>"; }).join("") + "</tr>"
        + rec.signals.map(function (s) { var a = s.all[S.h], e = s.early && s.early[S.h], l = s.late && s.late[S.h]; return "<tr><th class='n'><b>" + esc(s.label) + "</b><small>" + many(s.all.n, "time") + "</small></th><td>" + tone(a.ret, pct(a.ret)) + sm("average company " + pct(a.avg)) + "</td><td>" + sg(e && e.edge) + "</td><td>" + sg(l && l.edge) + "</td><td>" + a.beat + "%</td>" + rec.crises.map(function (c) { return cr(c, s.id); }).join("") + "</tr>"; }).join("") + "</tbody></table>";
      $("fg-recovery").innerHTML = "<table class='fg-t' data-jhx-off='1'><thead><tr><th class='n'>After a fall of</th><th>Back at the high<br>within a year</th><th>within<br>3 years</th><th>within<br>5 years</th><th>within<br>10 years</th><th>Went on to<br>lose 90%</th><th>Middle company,<br>5 years later</th><th>S&amp;P 500,<br>same 5 years</th></tr></thead><tbody>" + rec.recovery.map(function (r) { return "<tr><th class='n'><b>" + r.fall + "%</b><small>" + many(r.y1.n, "time") + "</small></th>" + ["y1", "y3", "y5", "y10"].map(function (k) { return "<td>" + r[k].back + "%</td>"; }).join("") + "<td>" + r.lost90 + "%</td><td>" + tone(r.mid5, pct(r.mid5)) + "</td><td>" + pct(r.sp5) + "</td></tr>"; }).join("") + "</tbody></table>";
      $("fg-traits").innerHTML = "<table class='fg-t' data-jhx-off='1'><thead><tr><th class='n'>Among companies down 30% or more</th><th>Extra return in a year,<br>1998 to 2010</th><th>since 2011</th><th>Held up</th></tr></thead><tbody>" + rec.traits.map(function (x) { return "<tr><th class='n'><b>" + esc(x.label) + "</b><small>" + esc(x.what) + "</small></th><td>" + sg(x.early && x.early.gap) + "</td><td>" + sg(x.late && x.late.gap) + "</td><td>" + (x.verdict === "held" ? "<span class='up'>yes</span>" : "<span class='mut'>no</span>") + "</td></tr>"; }).join("") + "</tbody></table>";
      $("fg-test-note").textContent = "Bought at the close after the signal, dividends in, no trading costs taken off. “Against the average company” is in percentage points, month by month, so a busy month counts once. A company that stopped trading keeps its last price. In the 1998 column, signals that need years of earlier prices can only be counted on companies that still trade today, marked “survivors”, which flatters them. Test last run " + day(rec.generated_at.slice(0, 10)) + ", once a month.";
      [].forEach.call(D.querySelectorAll("#s-test [data-w]"), function (e) { e.title = e.getAttribute("data-w"); });
    }
    function method() {
      var k = doc.counts;
      $("fg-method").innerHTML = "<ul><li><b>Highest and lowest price.</b> Closing prices with splits and spin-offs taken out and dividends not added. The record starts when the price source starts, which the “Record starts” column shows, so for an old company the true low can be earlier.</li>"
        + "<li><b>Squeeze.</b> Bollinger bands of 20 closes and two deviations. A squeeze starts when they are in their tightest 5% of the last 125, and lasts until they leave the tightest 25%. The first close outside the bands within 13 weeks says which way it broke.</li>"
        + "<li><b>Weekly double bottom.</b> After a fall of 20% or more, two weekly lows within 5% of each other, six weeks to a year apart, with a rise of 12% or more between them. Forming once the second low is in, finished at the first weekly close over the high between them. Shown for 26 weeks.</li>"
        + "<li><b>250-week average.</b> The plain average of the last 250 weekly closes. " + (k.members - k.with_ma) + " companies have traded for less than that and show a blank.</li>"
        + "<li><b>Orders.</b> " + k.calls + " companies gave a growth rate for the whole company’s orders or bookings on their last earnings call. For " + k.backlog + " more it’s the growth of their backlog in SEC filings. The other " + (k.members - k.orders) + " report neither, so the cell stays blank and is never filled with sales. Press a blank to see why.</li>"
        + "<li><b>PEG.</b> Forward P/E divided by next fiscal year’s expected profit growth, both on analysts’ own numbers. Blank when growth is under 1% or over 100%, or a loss is expected. Many sites divide by five-year growth, so theirs can differ.</li>"
        + "<li><b>Market value.</b> Price times the newest share count on file. After a merger the new shares count once they are filed, so a name like Kimberly-Clark can look too small for some weeks.</li>"
        + "<li><b>P/E.</b> Blank for a company that lost money over the last four quarters.</li><li><b>S&amp;P 500 row.</b> The 503 companies added up as if they were one.</li></ul><p>Sources: " + doc.sources.map(function (s) { return "<a href='" + esc(s.url) + "'" + (/^https/.test(s.url) ? " target='_blank' rel='noopener'" : "") + ">" + esc(s.name) + "</a>"; }).join(", ") + ". The test uses Sharadar’s record of every company, the ones that no longer trade included, from December 31, 1997.</p>";
    }
    function hash() {
      var h = decodeURIComponent(win.location.hash.slice(1)), m = /^t=([\w.\-&^ ]+)$/.exec(h), f = /^only=(\w+)$/.exec(h), s = /^sort=(\w+)$/.exec(h);
      if (f && TEST[f[1]]) { filter(f[1]); $("s-list").scrollIntoView(); } if (s && M[s[1]]) { S.k = s[1]; S.low = !!M[S.k][2]; GROUPS.some(function (g) { if (g[2].split(" ").indexOf(S.k) >= 0) { S.g = g[0]; return true; } }); table(); $("s-list").scrollIntoView(); }
      if (m) { one(m[1], true); return true; } return false;
    }
    Promise.all([get("/data/fallen-giants.json"), get("/data/fallen-giants/record.json").catch(function () { return null; })]).then(function (d) {
      doc = d[0]; rec = d[1]; rows = objects(doc); sp = rows[0]; rows.forEach(function (r) { by[r.t] = r; });
      status(); top(); news(); table(); method(); if (rec) { breadth(); test(); } else { $("s-breadth").hidden = $("s-test").hidden = true; }
      $("fg-names").innerHTML = rows.slice(1).map(function (r) { return "<option value='" + esc(r.t) + "'>" + esc(r.name) + "</option>"; }).join("");
      $("fg-form").onsubmit = function (e) { e.preventDefault(); var q = $("fg-t").value.trim(), hit = by[q.toUpperCase().replace(".", "-")] ? q : (pick(rows, 0, "", q)[0] || { t: q }).t; one(hit, true); };
      var tm; $("fg-q").oninput = function () { clearTimeout(tm); tm = setTimeout(function () { S.q = $("fg-q").value.trim(); S.n = 40; table(); }, 160); };
      if (!hash()) one(order(pick(rows, 50), "dn", true)[0].t, false);
      win.addEventListener("hashchange", hash);
      var w = win.innerWidth, rt; win.addEventListener("resize", function () { if (win.innerWidth === w) return; w = win.innerWidth; clearTimeout(rt); rt = setTimeout(function () { top(); if (rec) breadth(); if (S.t) one(S.t, false); }, 200); });
      D.addEventListener("click", function (e) { if (!e.target.closest("[data-w],svg,.fg-card")) tip(""); });
      D.body.setAttribute("data-fg-ready", doc.as_of);
      if (/^#s-/.test(win.location.hash) && D.querySelector(win.location.hash)) setTimeout(function () { D.querySelector(win.location.hash).scrollIntoView(); }, 60);
    }).catch(function (e) { $("fg-status").textContent = "The list didn’t load (" + e.message + "). Reload the page to try again."; D.body.setAttribute("data-fg-error", e.message); });
  }
})(typeof window !== "undefined" ? window : globalThis);
