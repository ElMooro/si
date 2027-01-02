/* The US stock market's session by New York's clock, with the exchange's holidays and 1 PM closes (2026-12-22).
   The chart, the watchlist and the second chart each kept their own clock: one was fixed to summer time and could say
   "market open" in the evening, and none knew that Christmas is a day off.
   jhUsSession(ms) -> { state: "open" | "pre" | "post" | "closed", why: "Christmas Day" | "", close: minutes after midnight } */
(function (root) {
  "use strict";
  function iso(y, m, d) { return new Date(Date.UTC(y, m - 1, d)).toISOString().slice(0, 10); }
  function dow(y, m, d) { return new Date(Date.UTC(y, m - 1, d)).getUTCDay(); }
  function nth(y, m, wd, n) { return iso(y, m, 1 + (wd - dow(y, m, 1) + 7) % 7 + 7 * (n - 1)); }
  function observed(y, m, d) { var w = dow(y, m, d); return iso(y, m, d + (w === 6 ? -1 : w === 0 ? 1 : 0)); }
  function goodFriday(y) {
    var a = y % 19, b = Math.floor(y / 100), c = y % 100, d = b >> 2, e = b % 4, f = Math.floor((b + 8) / 25), g = Math.floor((b - f + 1) / 3),
      h = (19 * a + b - d - g + 15) % 30, i = c >> 2, k = c % 4, l = (32 + 2 * e + 2 * i - h - k) % 7, m = Math.floor((a + 11 * h + 22 * l) / 451),
      q = h + l - 7 * m + 114;
    return iso(y, Math.floor(q / 31), q % 31 + 1 - 2);
  }
  var YEARS = {};
  function year(y) {
    if (YEARS[y]) return YEARS[y];
    var off = {}, half = {}, may = dow(y, 5, 31);
    if (dow(y, 1, 1) !== 6) off[observed(y, 1, 1)] = "New Year's Day";      // a Saturday New Year is not observed on the Friday
    off[nth(y, 1, 1, 3)] = "Martin Luther King Jr. Day"; off[nth(y, 2, 1, 3)] = "Presidents' Day"; off[goodFriday(y)] = "Good Friday";
    off[iso(y, 5, 31 - (may + 6) % 7)] = "Memorial Day"; if (y >= 2022) off[observed(y, 6, 19)] = "Juneteenth";
    off[observed(y, 7, 4)] = "Independence Day"; off[nth(y, 9, 1, 1)] = "Labor Day"; off[nth(y, 11, 4, 4)] = "Thanksgiving"; off[observed(y, 12, 25)] = "Christmas Day";
    var after = new Date(Date.parse(nth(y, 11, 4, 4)) + 864e5).toISOString().slice(0, 10); half[after] = "day after Thanksgiving";
    [[7, 3, "eve of Independence Day"], [12, 24, "Christmas Eve"]].forEach(function (x) { var k = iso(y, x[0], x[1]), w = dow(y, x[0], x[1]); if (w > 0 && w < 6 && !off[k]) half[k] = x[2]; });
    return (YEARS[y] = { off: off, half: half });
  }
  function clock(ms) {
    var g = {};
    new Intl.DateTimeFormat("en-US", { timeZone: "America/New_York", weekday: "short", year: "numeric", month: "2-digit", day: "2-digit", hour: "numeric", minute: "numeric", hour12: false })
      .formatToParts(new Date(ms == null ? Date.now() : ms)).forEach(function (x) { g[x.type] = x.value; });
    return { day: g.year + "-" + g.month + "-" + g.day, y: +g.year, wd: g.weekday, m: (+g.hour % 24) * 60 + +g.minute };
  }
  root.jhUsSession = function (ms) {
    var c = clock(ms), Y = year(c.y), why = Y.off[c.day] || "", half = Y.half[c.day] || "", close = half ? 780 : 960;
    if (c.wd === "Sat" || c.wd === "Sun" || why) return { state: "closed", why: why, close: close };
    var s = c.m >= 240 && c.m < 570 ? "pre" : c.m >= 570 && c.m < close ? "open" : c.m >= close && c.m < (half ? 1020 : 1200) ? "post" : "closed";
    return { state: s, why: half ? half + ", closes at 1 PM" : "", close: close };
  };
})(typeof window !== "undefined" ? window : this);
