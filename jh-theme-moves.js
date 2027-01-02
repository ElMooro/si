/* jh-theme-moves.js 1.0.0 - Hottest themes: the winners and losers of a theme, and the hottest stocks both ways (/theme-heat.html).
 * Khalid, 2026-12-30: "when i click on any theme on this map it should show me the stocks and etfs affected the most either positively
 * or negatively. And with their gains or dumps pecentages ocer 1D, 1w, 1 M , 1 Quarter and yoy", "add a section for hottest stocks which
 * obviously would track hottest stocks from hottest themes and also vice versa", "also add inflows and outflows to that stock etfs".
 * Reads data/theme-heat/moves.json and hot-stocks.json (justhodl-theme-heat, th_moves). S&P 500 first in every list. A fund's money is its
 * true creations; a stock's is what came through the funds holding it, and its buying pressure is an estimate: each says so. */
(function (root) {
  "use strict";
  var VERSION = "1.0.0";
  var WIN = [["d", "1D", "a day"], ["w", "1W", "a week"], ["m", "1M", "a month"], ["q", "1Q", "a quarter"], ["y", "1Y", "a year"]];
  var IX = { name: 0, d: 1, w: 2, m: 3, q: 4, y: 5, cap: 6, close: 7, blank: 8, flow: 9, press: 10, retail: 11, pshare: 12 };
  var TOP = 10;
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

  function esc(s) { return String(s == null ? "" : s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/'/g, "&#39;").replace(/"/g, "&quot;"); }
  function num(x) { return typeof x === "number" && isFinite(x); }
  function sign(x) { return x > 0 ? "+" : x < 0 ? "\u2212" : ""; }
  function pct(x, d) { if (!num(x)) return "&ndash;"; var a = Math.abs(x); return sign(x) + (a >= 1000 ? Math.round(a).toLocaleString("en-US") : a.toFixed(d == null ? (a >= 100 ? 0 : 1) : d)) + "%"; }
  function usd(x) {
    if (!num(x)) return "&ndash;";
    var a = Math.abs(x), s = sign(x) + "$";
    return a >= 1e12 ? s + (a / 1e12).toFixed(2) + "T" : a >= 1e9 ? s + (a / 1e9).toFixed(a >= 1e10 ? 1 : 2) + "B" : a >= 1e6 ? s + (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + "M" : a >= 1e3 ? s + (a / 1e3).toFixed(0) + "K" : s + a.toFixed(0);
  }
  function size(x) { return num(x) && x > 0 ? usd(x).slice(1) : "&ndash;"; }
  function cls(x) { return !num(x) ? "" : x > 0 ? "pos" : x < 0 ? "neg" : ""; }
  function day(s) { return s ? MON[+s.slice(5, 7) - 1] + " " + (+s.slice(8, 10)) + (s.slice(0, 4) !== String(new Date().getFullYear()) ? ", " + s.slice(0, 4) : "") : ""; }
  function wix(w) { for (var i = 0; i < WIN.length; i++) if (WIN[i][0] === w) return i; return 2; }

  /* ---------------- rows ---------------- */
  function share(f, cap) { return num(f) && num(cap) && cap > 0 ? 100 * f / cap : null; }
  function flowOf(r, w) { return r && r[IX.flow] ? r[IX.flow][wix(w)] : null; }
  function valOf(r, ui) { return ui.basis === "money" ? share(flowOf(r, ui.w), r[IX.cap]) : r[IX[ui.w]]; }
  // [ticker] ranked by what is shown, biggest first; a missing figure is never ranked
  function ranked(M, list, ui) {
    return list.filter(function (t) { return M.rows[t] && num(valOf(M.rows[t], ui)); }).sort(function (a, b) { return valOf(M.rows[b], ui) - valOf(M.rows[a], ui) || (a < b ? -1 : 1); });
  }
  function split(M, list, ui) {
    var r = ranked(M, list, ui);
    return { up: r.filter(function (t) { return valOf(M.rows[t], ui) > 0; }), down: r.filter(function (t) { return valOf(M.rows[t], ui) < 0; }).reverse(), n: r.length };
  }
  function sized(M, list, ui) { return ui.big ? list.filter(function (t) { return M.rows[t] && M.rows[t][IX.cap] >= 2e9; }) : list; }

  function moneyCell(x, cap, what) {
    var s = share(x, cap);
    return "<td class='num " + cls(x) + "' title='" + esc(what) + "'>" + usd(x) + (num(s) ? "<small>" + pct(s, Math.abs(s) >= 10 ? 0 : 2) + "</small>" : "") + "</td>";
  }
  function changeCells(vals, ui) {
    return WIN.map(function (w, i) { return "<td class='num " + cls(vals[i]) + (w[0] === ui.w ? " on" : "") + "'>" + pct(vals[i]) + "</td>"; }).join("");
  }
  function head(ui, first, cols, tail) {
    function th(c) { return "<th class='num wrap'" + (c[1] ? " title='" + esc(c[1]) + "'" : "") + ">" + c[0] + (ui.basis === "money" && c[2] ? " &#9662;" : "") + "</th>"; }
    var money = cols.map(th).join(""), ch = WIN.map(function (w) { return "<th class='num" + (w[0] === ui.w ? " on" : "") + "' data-thm-win='" + w[0] + "' title='Rank by the change over " + w[2] + "'>" + w[1] + (w[0] === ui.w && ui.basis !== "money" ? " &#9662;" : "") + "</th>"; }).join("");
    return "<thead><tr><th>" + first + "</th>" + (ui.basis === "money" ? money + ch : ch + money) + (tail || []).map(th).join("") + "</tr></thead>";
  }
  // the money columns stand first when the list is ranked by money, so a phone shows them without a swipe
  function cells(ui, ch, money) { return ui.basis === "money" ? money + ch : ch + money; }
  function benchTr(M, ui, extra, tail) {
    var b = M.bench || {}, i = wix(ui.w);
    return "<tr class='bench'><td class='nm'><b>S&amp;P 500</b></td>" + cells(ui, changeCells(b.ch || [], ui), moneyCell((b.flow || [])[i], b.aum, "Shares created minus redeemed in " + (b.funds || []).join(" and ")) + (extra || "")) + (tail || "") + "</tr>";
  }
  // an estimate: its dollars, and what part of all the dollars traded they are
  function pressCell(x, s) { return "<td class='num est " + cls(x) + "' title='" + esc(PRESS_SAY) + "'>" + usd(x) + (num(s) ? "<small>" + pct(s, 0) + " of trading</small>" : "") + "</td>"; }
  function shortName(n) { return String(n || "").replace(/,? (Class [A-Z] )?(Common|Ordinary|American Depositary|Capital) (Stock|Shares?).*$/i, "").replace(/,? Class [A-Z]$/i, ""); }
  function nameCell(t, name, more) { name = shortName(name); return "<td class='nm'><b>" + esc(t) + "</b> <span class='thm-n'>" + esc(name || "") + "</span>" + (more || "") + "</td>"; }
  var FUNDS_SAY = "Money that came into (or left) the funds holding the stock, times its weight in them. The part of its buying and selling that can be counted.";
  var PRESS_SAY = "An estimate, not a flow: each day's dollars traded, counted as buying when it closed near its high and as selling when near its low (Chaikin's money flow).";
  function wl(ui) { return WIN[wix(ui.w)][1]; }

  function stockTable(M, list, ui, full) {
    var i = wix(ui.w);
    var h = head(ui, "Stock", [["Via funds " + wl(ui), FUNDS_SAY, 1], ["Pressure est. " + wl(ui), PRESS_SAY]], full ? [["Small investors", "Nasdaq retail tracker: what small investors are doing in the 320 names they trade most"], ["Value", "Market value"]] : []);
    return "<div class='pm-scroll'><table class='pm-tbl thm-t' data-jhx-off data-jh-nosort>" + h + "<tbody>" + benchTr(M, ui, "<td></td>", full ? "<td></td><td></td>" : "") + list.map(function (t) {
      var r = M.rows[t];
      return "<tr data-sym='" + esc(t) + "' title='" + esc((r[0] || t) + ", worth " + (num(r[IX.cap]) ? usd(r[IX.cap]).slice(1) : "not known") + (r[IX.retail] ? ". Small investors: " + r[IX.retail].toLowerCase() : "")) + "'>" + nameCell(t, r[0]) + cells(ui, changeCells([r[1], r[2], r[3], r[4], r[5]], ui),
        moneyCell(flowOf(r, ui.w), r[IX.cap], FUNDS_SAY) + pressCell((r[IX.press] || [])[i], (r[IX.pshare] || [])[i])) + (full ? "<td class='num'>" + esc(r[IX.retail] || "") + (r[IX.retail] ? "" : "&ndash;") + "</td><td class='num'>" + size(r[IX.cap]) + "</td>" : "") + "</tr>";
    }).join("") + "</tbody></table></div>";
  }
  function fundTable(M, list, ui) {
    var i = wix(ui.w);
    return "<div class='pm-scroll'><table class='pm-tbl thm-t' data-jhx-off data-jh-nosort>" + head(ui, "Fund", [["In or out " + wl(ui), "Shares created minus shares redeemed, times the fund's price: the fund's true flow", 1]], [["Assets", ""]]) + "<tbody>" + benchTr(M, ui, "", "<td class='num'>" + size((M.bench || {}).aum) + "</td>") + list.map(function (t) {
      var r = M.rows[t], fd = (M.flow_days || {})[t] || [], n = (fd[1] || [])[i], want = (M.flow_sessions || [])[i];
      var note = num(flowOf(r, ui.w)) ? (n && n < want && i ? " <span class='pm-dim' title='its issuer has published this many days'>" + n + "d</span>" : "") + (fd[2] === "fmp" ? " <span class='pm-dim' title='counted from changes in its share count, not published by the day'>est.</span>" : "") : "";
      return "<tr data-sym='" + esc(t) + "' title='" + esc((r[0] || t) + (fd[0] ? ". Flows to " + day(fd[0]) : "")) + "'>" + nameCell(t, r[0], note) + cells(ui, changeCells([r[1], r[2], r[3], r[4], r[5]], ui), moneyCell(flowOf(r, ui.w), r[IX.cap], "Shares created minus redeemed")) + "<td class='num'>" + size(r[IX.cap]) + "</td></tr>";
    }).join("") + "</tbody></table></div>";
  }

  function chips(ui) {
    return "<div class='thm-chips'><span class='pm-seg'>" + WIN.map(function (w) { return "<button type='button' data-thm-win='" + w[0] + "' class='" + (w[0] === ui.w ? "on" : "") + "'>" + w[1] + "</button>"; }).join("") + "</span>" +
      "<span class='pm-seg'><button type='button' data-thm-basis='price' class='" + (ui.basis !== "money" ? "on" : "") + "'>Price</button><button type='button' data-thm-basis='money' class='" + (ui.basis === "money" ? "on" : "") + "'>Money in and out</button></span>" +
      "<span class='pm-seg'><button type='button' data-thm-big='0' class='" + (!ui.big ? "on" : "") + "'>All sizes</button><button type='button' data-thm-big='1' class='" + (ui.big ? "on" : "") + "'>$2B and up</button></span></div>";
  }

  /* everything about one theme: winners, losers, funds, and all of them on request */
  function panelHtml(M, th, ui) {
    if (!M) return "<p class='pm-note'>Loading the stocks and funds&hellip;</p>";
    var me = (M.themes || {})[th.id];
    if (!me) return "<p class='pm-note'>No stock or fund figures for this theme today.</p>";
    var all = me.stocks || [], list = sized(M, all, ui), s = split(M, list, ui), f = ranked(M, me.funds || [], ui), money = ui.basis === "money", W = WIN[wix(ui.w)];
    var rest = (me.funds || []).filter(function (t) { return f.indexOf(t) < 0; });
    var h = chips(ui) + "<p class='thm-asof'>Closes of " + day(M.as_of) + (M.at && M.at[ui.w] ? " against " + day(M.at[ui.w]) : "") + ". " +
      (all.length ? all.length + " US-listed stocks and " : "") + (me.funds || []).length + ((me.funds || []).length === 1 ? " fund" : " funds") + (all.length ? ": " + s.up.length + (money ? " with money coming in, " : " up, ") + s.down.length + (money ? " with money going out" : " down") : "") + ".</p>";
    if (all.length) {
      var none = function (w) { return "<p class='pm-note'>None " + w + " over " + W[2] + ".</p>"; };
      h += "<div class='thm-two'><div><h3 class='thm-h up'>" + (money ? "Most money coming in" : "Biggest winners") + " <span>" + W[1] + "</span></h3>" + (s.up.length ? stockTable(M, s.up.slice(0, TOP), ui) : none(money ? "with money coming in" : "up")) + "</div>" +
        "<div><h3 class='thm-h down'>" + (money ? "Most money going out" : "Biggest losers") + " <span>" + W[1] + "</span></h3>" + (s.down.length ? stockTable(M, s.down.slice(0, TOP), ui) : none(money ? "with money going out" : "down")) + "</div></div>";
    }
    h += "<h3 class='thm-h'>Its funds, " + (money ? "most money in for their size first" : "best over " + W[2] + " first") + "</h3>" + fundTable(M, f.concat(rest), ui);
    if (all.length) {
      var gone = list.filter(function (t) { return !M.rows[t] || !num(valOf(M.rows[t], ui)); });
      h += "<button type='button' class='pm-btn' data-thm-all='" + (ui.all ? "0" : "1") + "'>" + (ui.all ? "Show only the biggest" : "Show all " + list.length + " stocks") + "</button>";
      if (ui.all) h += stockTable(M, ranked(M, list, ui).concat(gone), ui, true);
    }
    h += "<p class='pm-note'>" + (all.length ? "The stocks are every US-listed one its funds hold, plus the theme's best-known names. " : "This one holds no stocks, so its funds are the whole list. ") +
      (all.length && M.flow_cover && num(M.flow_cover[Math.min(3, wix(ui.w))]) && M.flow_cover[Math.min(3, wix(ui.w))] < 95 ? "Over " + W[2] + ", via funds counts the ETFs that hold about " + M.flow_cover[Math.min(3, wix(ui.w))] + "% of all ETF money. " : "") +
      (me.abroad && me.abroad[0] ? esc(me.abroad[0]) + " also holds " + me.abroad[1] + " shares that trade only abroad: they aren't in the list. " : "") +
      "Changes are price only, without dividends, over 1, 5, 21, 63 and 252 sessions; a dash means there is no figure (too new, or two price sources disagree). " +
      "<b>In or out</b> of a fund is real: shares created minus redeemed. A stock has no such figure, since every buyer has a seller. So <b>via funds</b> is the money that came into the funds holding it, times its weight, and <b>pressure</b> is an estimate of buying against selling from where it closed each day. The small figures are the share of the fund's assets, of the company's value, and of all the dollars traded in it. Press a row for its chart.</p>";
    return h;
  }

  /* ---------------- hottest stocks, both ways ---------------- */
  var HX = { name: 0, heat: 1, chg: 2, momentum: 3, attention: 4, inflows: 5, d: 6, w: 7, m: 8, q: 9, y: 10, cap: 11, flow: 12, press: 13, retail: 14, themes: 15, pshare: 16 };
  function heatChip(h, color, more) { return "<span class='th-h' style='background:" + color(h) + "'>" + (num(h) ? h.toFixed(0) : "&ndash;") + "</span>" + (more || ""); }
  function pts(x) { return num(x) ? sign(x) + Math.abs(x).toFixed(0) : "&ndash;"; }
  function hotHead(ui, first, last) {
    return "<thead><tr><th>#</th><th>" + first + "</th><th class='num'>Heat</th><th class='num' title='Change in a month of the part of heat that comes from price and trading'>1M change</th>" + (last ? "<th>" + last + "</th>" : "") +
      WIN.map(function (w) { return "<th class='num" + (w[0] === ui.w ? " on" : "") + "' data-thm-win='" + w[0] + "'>" + w[1] + "</th>"; }).join("") +
      "<th class='num' title='" + esc(FUNDS_SAY) + "'>Via funds " + wl(ui) + "</th><th class='num' title='" + esc(PRESS_SAY) + "'>Pressure est. " + wl(ui) + "</th><th title='Nasdaq retail tracker'>Small investors</th><th class='num'>Value</th></tr></thead>";
  }
  function hotBench(H, ui, last) {
    var b = H.bench || {}, i = wix(ui.w);
    return "<tr class='bench'><td>&ndash;</td><td class='nm'><b>S&amp;P 500</b></td><td class='num'>&ndash;</td><td class='num'>&ndash;</td>" + (last ? "<td></td>" : "") + changeCells(b.ch || [], ui) + moneyCell((b.flow || [])[i], b.aum, "Shares created minus redeemed in " + (b.funds || []).join(" and ")) + "<td></td><td></td><td></td></tr>";
  }
  function themeChips(ids, T, color) {
    if (!ids || !ids.length) return "<span class='pm-dim'>no theme here</span>";
    return ids.slice(0, 3).map(function (id) { var t = T[id] || {}; return "<button type='button' class='thm-tag' data-thm-open='" + esc(id) + "'><i style='background:" + color(t.heat) + "'>" + (num(t.heat) ? t.heat.toFixed(0) : "") + "</i>" + esc(t.name || id) + "</button>"; }).join("") + (ids.length > 3 ? "<span class='pm-dim'> +" + (ids.length - 3) + "</span>" : "");
  }
  function hotTr(H, t, n, ui, color, last) {
    var r = H.rows[t], i = wix(ui.w);
    return "<tr data-sym='" + esc(t) + "'><td class='num'>" + n + "</td>" + nameCell(t, r[0]) + "<td class='num' title='momentum " + pts(r[3]) + ", attention " + pts(r[4]) + ", inflows " + pts(r[5]) + "'>" + heatChip(r[1], color) + "</td><td class='num " + cls(r[2]) + "'>" + pts(r[2]) + "</td>" + (last == null ? "" : "<td class='thm-tags'>" + last + "</td>") +
      changeCells([r[6], r[7], r[8], r[9], r[10]], ui) + moneyCell((r[HX.flow] || [])[i], r[HX.cap], FUNDS_SAY) + pressCell((r[HX.press] || [])[i], (r[HX.pshare] || [])[i]) + "<td>" + (r[HX.retail] ? esc(r[HX.retail]) : "&ndash;") + "</td><td class='num'>" + size(r[HX.cap]) + "</td></tr>";
  }
  function themeMap(doc) { var m = {}; (doc.themes || []).forEach(function (t) { m[t.id] = t; }); return m; }
  function fromThemesHtml(H, doc, ui, color) {
    var T = (doc.themes || []).filter(function (t) { return t.kind === "theme" && (H.by_theme[t.id] || []).length; }), show = ui.moreThemes ? T : T.slice(0, 8), n = 5;
    var b = show.map(function (t, k) {
      return "<tr class='grp thm-grp' data-thm-open='" + esc(t.id) + "'><td class='num'>" + (k + 1) + "</td><td colspan='13'>" + esc(t.name) + " " + heatChip(t.heat, color) + " <span class='pm-dim'>" + esc(t.state || "") + " &middot; press for its winners and losers</span></td></tr>" +
        H.by_theme[t.id].slice(0, n).map(function (s, i) { return hotTr(H, s, i + 1, ui, color); }).join("");
    }).join("");
    return "<div class='pm-scroll'><table class='pm-tbl thm-t thm-hot' data-jh-nosort>" + hotHead(ui, "Hottest theme, then its hottest stocks") + "<tbody>" + hotBench(H, ui) + b + "</tbody></table></div>" +
      "<button type='button' class='pm-btn' data-thm-more='themes'>" + (ui.moreThemes ? "Show the 8 hottest themes" : "Show all " + T.length + " themes") + "</button>";
  }
  function fromStocksHtml(H, doc, ui, color) {
    var T = themeMap(doc), list = ui.moreStocks ? H.list : H.list.slice(0, 25), lone = H.list.filter(function (t) { return !(H.rows[t][HX.themes] || []).length; }).length;
    return "<p class='pm-note'>The " + H.list.length + " hottest of " + (H.eligible || 0).toLocaleString("en-US") + " US stocks worth $500 million or more, in a theme or not. " + lone + " of them belong to none of the themes here.</p>" +
      "<div class='pm-scroll'><table class='pm-tbl thm-t thm-hot' data-jh-nosort>" + hotHead(ui, "Stock", "Its themes, with their heat") + "<tbody>" + hotBench(H, ui, true) + list.map(function (t, i) { return hotTr(H, t, i + 1, ui, color, themeChips(H.rows[t][HX.themes], T, color)); }).join("") + "</tbody></table></div>" +
      "<button type='button' class='pm-btn' data-thm-more='stocks'>" + (ui.moreStocks ? "Show the first 25" : "Show all " + H.list.length) + "</button>";
  }
  function throughHtml(H, doc, ui, color) {
    var T = themeMap(doc), list = ui.moreThrough ? H.through : H.through.slice(0, 12), b = H.bench || {};
    return "<div class='pm-scroll'><table class='pm-tbl thm-t' data-jh-nosort><thead><tr><th>#</th><th>Theme</th><th class='num' title='The middle stock of the theme, on the same 0-100 heat'>Its stocks' heat</th><th class='num'>In a month</th><th class='num'>Theme's own heat</th><th class='num' title='Share of its stocks at 75 or more'>Stocks that are hot</th><th class='num'>1M return</th><th>What it says</th><th>Its hottest</th></tr></thead><tbody>" +
      "<tr class='bench'><td>&ndash;</td><td class='nm'><b>S&amp;P 500</b></td><td></td><td></td><td></td><td></td><td class='num " + cls((b.ch || [])[2]) + "'>" + pct((b.ch || [])[2]) + "</td><td></td><td></td></tr>" +
      list.map(function (x, i) {
        var t = T[x.id] || {}, r1 = t.ret && t.ret["1m"], early = x.ahead >= 8 && x.median >= 50, late = x.ahead <= -8;
        return "<tr class='thm-grp2' data-thm-open='" + esc(x.id) + "'><td class='num'>" + (i + 1) + "</td><td class='nm'>" + esc(t.name || x.id) + "</td><td class='num'>" + heatChip(x.median, color) + "</td><td class='num " + cls(x.chg) + "'>" + pts(x.chg) + "</td><td class='num'>" + heatChip(t.heat, color) + "</td><td class='num'>" + x.hot + " of " + x.n + "</td><td class='num " + cls(r1) + "'>" + pct(r1) + "</td><td>" +
          (early ? "<span class='pos'>Its stocks are ahead of the theme</span>" : late ? "<span class='warn'>Its stocks lag the theme</span>" : "<span class='pm-dim'>In line</span>") + "</td><td>" + x.top.map(function (s) { return "<b>" + esc(s) + "</b>"; }).join(", ") + "</td></tr>";
      }).join("") + "</tbody></table></div><button type='button' class='pm-btn' data-thm-more='through'>" + (ui.moreThrough ? "Show the first 12" : "Show all " + H.through.length + " themes") + "</button>";
  }
  function verdictHtml(R) {
    if (!R || !R.hot20) return "";
    var a = R.hot20.field && R.hot20.field.late, s = R.hot20.spx && R.hot20.spx.late;
    if (!a || !s) return "";
    var ok = R.hot20.field.verdict === "pass" && R.hot20.spx.verdict === "pass";
    function p(x) { return pct(100 * x); }
    return "<div class='pm-status thm-v'><b>" + (ok ? "Tested: hot stocks went on to do better." : "Hot is not a reason to buy.") + "</b> Holding the 20 hottest of the 1,500 largest US companies for the next month, month after month since 2011, made " + p(a.net_ann).replace("+", "") + " a year after trading costs. All 1,500 made " + p(a.base_ann).replace("+", "") +
      ", the S&amp;P 500 " + p(s.base_ann).replace("+", "") + ". The worst fall was " + p(a.net_worst).replace("\u2212", "") + ", against " + p(s.base_worst).replace("\u2212", "") + " for the S&amp;P 500. Companies that died are in the test. Fund inflows, a third of heat, have no history yet, so they aren't. " + (ok ? "" : "Read this list as what is moving, not as what to buy.") + "</div>";
  }
  function hotHtml(H, doc, ui, color) {
    if (!H) return "<p class='pm-note'>Loading the hottest stocks&hellip;</p>";
    var w = H.weights || {}, r = H.rule || {};
    return "<div class='thm-chips'><span class='pm-seg'>" + WIN.map(function (x) { return "<button type='button' data-thm-win='" + x[0] + "' class='" + (x[0] === ui.w ? "on" : "") + "'>" + x[1] + "</button>"; }).join("") + "</span><span class='pm-dim'>sets the money columns; the lists stay in order of heat</span></div>" +
      verdictHtml(H.record) +
      "<h3 class='thm-h'>From the hottest themes to their hottest stocks</h3>" + fromThemesHtml(H, doc, ui, color) +
      "<h3 class='thm-h'>From the market's hottest stocks to their themes</h3>" + fromStocksHtml(H, doc, ui, color) +
      "<h3 class='thm-h'>Themes heating up through their stocks</h3><p class='pm-note'>Ranked by the heat of each theme's middle stock. A theme whose stocks rank far above its own heat may be warming before its funds show it.</p>" + throughHtml(H, doc, ui, color) +
      "<p class='pm-note'><b>How a stock's heat is worked out</b>: momentum " + Math.round(100 * (w.momentum || 0)) + "% (its 6-month return against the S&amp;P 500), attention " + Math.round(100 * (w.attention || 0)) + "% (dollars traded over 21 sessions against the year before) and inflows " + Math.round(100 * (w.inflows || 0)) + "% (money through the funds that hold it, against its value), each ranked 0-100 against the stocks of the theme stock heat map, so one stock has one heat everywhere on this page. " +
      "Stocks under $500 million, under $2 million traded a day, or pinned to a takeover price are left out. Closes of " + day(H.as_of) + (H.first_day ? "; the list has been kept since " + day(H.first_day) : "") + ".</p>";
  }

  /* ---------------- on the page ---------------- */
  function mount(win, TH) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    var color = TH.heatColor, M = null, H = null, doc = null, theme = null, pop = null, back = null, jump = null;
    var ui = { w: "m", basis: "price", big: false, all: false };
    try { var keep = JSON.parse(win.localStorage.getItem("jh-thm") || "{}"); if (IX[keep.w]) ui.w = keep.w; ui.basis = keep.basis === "money" ? "money" : "price"; ui.big = !!keep.big; } catch (e) { /* private window */ }
    function save() { try { win.localStorage.setItem("jh-thm", JSON.stringify({ w: ui.w, basis: ui.basis, big: ui.big })); } catch (e) { /* private window */ } }
    function j(u) { return fetch(u, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error(String(r.status)); return r.json(); }); }
    j("/data/theme-heat/moves.json").then(function (x) { M = x; draw(); }).catch(function () { M = { rows: {}, themes: {} }; draw(); });
    j("/data/theme-heat/hot-stocks.json").then(function (x) { H = x; draw(); }).catch(function () { var e = $("th-hot"); if (e) e.innerHTML = "<p class='pm-note'>Could not load the hottest stocks. Reload the page to try again.</p>"; });

    function find(id) { return (doc && doc.themes || []).filter(function (t) { return t.id === id; })[0]; }
    function keepScroll(el, html) { var old = [].map.call(el.querySelectorAll(".pm-scroll"), function (x) { return x.scrollLeft; }); el.innerHTML = html; [].forEach.call(el.querySelectorAll(".pm-scroll"), function (x, i) { if (old[i]) x.scrollLeft = old[i]; }); }
    function draw() {
      if (!doc) return;
      var here = $("th-d-moves"), t = find(theme);
      if (here && t) keepScroll(here, panelHtml(M, t, ui));
      var hot = $("th-hot"); if (hot && H) keepScroll(hot, hotHtml(H, doc, ui, color));
      if (pop) fill();
      if (M && H) d.body.setAttribute("data-thm-ready", "1");
    }
    function fill() {
      var t = find(pop.getAttribute("data-theme")); if (!t) return;
      pop.querySelector(".thm-title").innerHTML = esc(t.name) + " " + heatChip(t.heat, color) + " <span class='pm-dim'>" + esc(t.state || "") + "</span>";
      keepScroll(pop.querySelector(".thm-body"), panelHtml(M, t, ui));
    }
    function close() { if (!back) return; back.parentNode.removeChild(back); back = pop = null; d.removeEventListener("keydown", key, true); if (jump && jump.focus) try { jump.focus(); } catch (e) { /* gone */ } }
    function key(ev) { if (ev.key === "Escape") { ev.preventDefault(); ev.stopPropagation(); close(); } }
    function open(id, ev) {
      if (!find(id)) return;
      close(); ui.all = false; jump = d.activeElement;
      back = d.createElement("div"); back.className = "thm-back"; back.setAttribute("data-jhx-off", ""); back.setAttribute("data-jh-own-order", "");
      back.innerHTML = "<div class='thm-pop' role='dialog' aria-modal='true' aria-label='Biggest winners and losers' data-theme='" + esc(id) + "'><div class='thm-top'><div class='thm-title'></div><button type='button' class='pm-btn' data-thm-story>Its history and heat</button><button type='button' class='thm-x' data-thm-close aria-label='Close'>&times;</button></div><div class='thm-body'></div></div>";
      d.body.appendChild(back); pop = back.firstChild;
      // shown inside a taller frame (a section placed on another page): next to the tile, since the middle of the frame can be off the screen
      if (win.parent !== win && win.innerHeight > 1300 && ev && ev.clientY) { back.style.alignItems = "flex-start"; pop.style.marginTop = Math.max(10, Math.min(ev.clientY - 160, win.innerHeight - 720)) + "px"; pop.style.maxHeight = "700px"; }
      fill(); d.addEventListener("keydown", key, true);
      try { pop.querySelector("[data-thm-close]").focus({ preventScroll: true }); } catch (e) { /* old browser */ }
    }
    d.addEventListener("click", function (ev) {
      var t = ev.target; if (!t || !t.closest) return;
      function own() { ev.stopPropagation(); ev.preventDefault(); }
      if (back && t === back || t.closest("[data-thm-close]")) { own(); close(); return; }
      var b = t.closest("[data-thm-win]"); if (b) { own(); ui.w = b.getAttribute("data-thm-win"); save(); draw(); return; }
      b = t.closest("[data-thm-basis]"); if (b) { own(); ui.basis = b.getAttribute("data-thm-basis"); save(); draw(); return; }
      b = t.closest("[data-thm-big]"); if (b) { own(); ui.big = b.getAttribute("data-thm-big") === "1"; save(); draw(); return; }
      b = t.closest("[data-thm-all]"); if (b) { own(); ui.all = b.getAttribute("data-thm-all") === "1"; draw(); return; }
      b = t.closest("[data-thm-more]"); if (b) { own(); var k = { themes: "moreThemes", stocks: "moreStocks", through: "moreThrough" }[b.getAttribute("data-thm-more")]; ui[k] = !ui[k]; draw(); return; }
      b = t.closest("[data-thm-open]"); if (b) { own(); if (api.onOpen) api.onOpen(b.getAttribute("data-thm-open")); open(b.getAttribute("data-thm-open"), ev); return; }
      b = t.closest("[data-thm-story]"); if (b) { own(); close(); var s = $("s-theme"); if (s) s.scrollIntoView({ behavior: "smooth", block: "start" }); }
    }, true);
    return { open: open, close: close, theme: function (id, x) { theme = id; doc = x; draw(); } };
  }

  var api = { VERSION: VERSION, WIN: WIN, IX: IX, pct: pct, usd: usd, ranked: ranked, split: split, panelHtml: panelHtml, hotHtml: hotHtml, fromThemesHtml: fromThemesHtml, fromStocksHtml: fromStocksHtml, throughHtml: throughHtml, verdictHtml: verdictHtml, mount: mount, onOpen: null };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHThemeMoves = api;
})(typeof window !== "undefined" ? window : globalThis);
