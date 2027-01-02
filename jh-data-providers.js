/* jh-data-providers: every outside data provider JustHodl reads (data.html).
 *
 * 2026-12-25 (Khalid: "make sure all data providers are in data.html"). The list is /data-providers.json, made in every site
 * build from the engines' own code by scripts/data_providers/build.py, so a new provider appears by itself. The stored
 * files' age and shelves come live from /data/provider-catalog.json; a shelf neither file explains is added at the end.
 * Mounts into <section id="jh-data-providers">. */
(function (root) {
  "use strict";
  var doc = root.document;
  var ACCESS = { free: ["free", "Free source"], paid: ["paid plan", "Comes with a plan you pay for"], account: ["account", "Read through an account or key of yours"], paused: ["paused", "Not read any more; the last files are kept"] };
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function fmt(n) { return Number(n || 0).toLocaleString("en-US"); }
  function many(n, one, more) { return fmt(n) + " " + (n === 1 ? one : more); }

  /* the built list plus the live store catalog: newest file per provider, and any store the list does not know */
  function merge(list, catalog) {
    var bySlug = {}, own = {}, known = {}, rows = [], groups = list.groups.slice();
    ((catalog && catalog.providers) || []).forEach(function (p) { if (p && p.slug) bySlug[p.slug] = p; });
    (list.own_shelves || []).forEach(function (s) { own[s] = 1; });
    list.providers.forEach(function (p) {
      var age = null, sets = 0;
      p.shelves.forEach(function (s) {
        var c = bySlug[s]; known[s] = 1;
        if (!c) return;
        sets += Number(c.series_count || c.datasets || 0) || 0;
        if (c.freshest_h != null && (age == null || c.freshest_h < age)) age = Number(c.freshest_h);
      });
      rows.push(Object.assign({}, p, { age: age }));
    });
    Object.keys(bySlug).forEach(function (s) {
      if (known[s] || own[s]) return;
      rows.push({ id: s, name: bySlug[s].name || s, group: "new", gives: "In our stores, not described yet", access: "free", site: "", engines: 0, direct: 0, shelves: [s], age: bySlug[s].freshest_h == null ? null : Number(bySlug[s].freshest_h) });
    });
    groups = groups.map(function (g) { return { id: g.id, name: g.name, count: rows.filter(function (r) { return r.group === g.id; }).length }; });
    if (!groups.some(function (g) { return g.id === "new"; })) {
      var n = rows.filter(function (r) { return r.group === "new"; }).length;
      if (n) groups.push({ id: "new", name: "New, not sorted yet", count: n });
    }
    return { rows: rows, groups: groups, total: rows.length, built: list.built };
  }
  function age(h) { return h == null ? "" : h < 48 ? "new data today" : "newest file " + Math.round(h / 24) + " days old"; }
  function find(rows, q) {
    var words = String(q || "").toLowerCase().split(/\s+/).filter(Boolean);
    return rows.filter(function (r) {
      var t = (r.name + " " + r.gives + " " + r.site + " " + r.access).toLowerCase();
      return words.every(function (w) { return t.indexOf(w) >= 0; });
    });
  }
  function row(r) {
    var a = ACCESS[r.access] || ACCESS.free, facts = [];
    if (r.engines) facts.push(many(r.engines, "engine", "engines"));
    if (r.direct) facts.push(many(r.direct, "FRED number", "FRED numbers") + " straight from here");
    if (r.access !== "paused" && r.age != null) facts.push(age(r.age));
    var name = r.shelves.length ? '<a href="/library.html?p=' + encodeURIComponent(r.shelves[0]) + '">' + esc(r.name) + "</a>" : "<b>" + esc(r.name) + "</b>";
    return '<li class="jdp-r"><div class="jdp-n">' + name + (r.access === "free" ? "" : '<span class="jdp-a jdp-' + r.access + '" title="' + esc(a[1]) + '">' + a[0] + "</span>") + '</div><div class="jdp-g">' + esc(r.gives) + "</div>" +
      (facts.length ? '<div class="jdp-f">' + esc(facts.join(" · ")) + "</div>" : "") + "</li>";
  }
  function css() {
    if (doc.getElementById("jdp-css")) return;
    var s = doc.createElement("style"); s.id = "jdp-css";
    s.textContent = ".jdp{margin:0 0 20px;padding:16px;background:#0d141c;border:1px solid #1c2733;border-radius:10px;font-family:system-ui,-apple-system,'Segoe UI',sans-serif}" +
      ".jdp h2{margin:0 0 4px;font-size:17px;color:#e8f1f8}.jdp p{margin:0 0 12px;color:#9db4c6;font-size:13px;line-height:1.45}" +
      ".jdp input{width:100%;box-sizing:border-box;background:#070b10;color:#e8f1f8;border:1px solid #2f4a6a;border-radius:8px;padding:10px 12px;font-size:16px;margin:0 0 12px}" +
      ".jdp details{border-top:1px solid #1c2733}.jdp summary{cursor:pointer;padding:12px 2px;color:#e8f1f8;font-size:14px;font-weight:600}.jdp summary i{font-style:normal;color:#9db4c6;font-weight:400;margin-left:8px}" +
      ".jdp ul{list-style:none;margin:0 0 14px;padding:0;display:grid;grid-template-columns:repeat(auto-fill,minmax(270px,1fr));gap:2px 22px}" +
      ".jdp-r{padding:8px 0;border-top:1px solid #16202b;min-width:0}.jdp-n{font-size:13px;color:#e8f1f8;overflow-wrap:anywhere}.jdp-n a{color:#8fd0ff;font-weight:700;text-decoration:none}.jdp-n a:hover{text-decoration:underline}" +
      ".jdp-g{font-size:12px;color:#b6c8d6;line-height:1.4;margin-top:2px}.jdp-f{font-size:11px;color:#7f97a9;margin-top:3px}" +
      ".jdp-a{font-size:10px;border:1px solid #5d7285;color:#b6c8d6;border-radius:8px;padding:1px 7px;margin-left:7px;white-space:nowrap}.jdp-paid{border-color:#F0B429;color:#F0B429}.jdp-paused{color:#9a8f8f}";
    doc.head.appendChild(s);
  }
  function draw(host, m) {
    var small = root.matchMedia && root.matchMedia("(max-width:640px)").matches, paid = m.rows.filter(function (r) { return r.access === "paid"; }).length, off = m.rows.filter(function (r) { return r.access === "paused"; }).length;
    host.innerHTML = '<div class="jdp"><h2>Every data provider: ' + fmt(m.total) + "</h2><p>All the outside sources the system reads. " + fmt(paid) + " come with a plan you pay for and " + fmt(off) + " are paused. The list renews itself every day.</p>" +
      '<input type="search" id="jdp-q" placeholder="Find a provider or a kind of data" aria-label="Find a provider or a kind of data" autocomplete="off"><div id="jdp-b" aria-live="polite" data-jh-chrome></div></div>';
    var body = doc.getElementById("jdp-b"), box = doc.getElementById("jdp-q");
    function show() {
      var q = box.value.trim(), hit = find(m.rows, q);
      body.innerHTML = hit.length ? m.groups.map(function (g, i) {
        var rs = hit.filter(function (r) { return r.group === g.id; });
        return rs.length ? "<details" + (q || !small || i === 0 ? " open" : "") + "><summary>" + esc(g.name) + "<i>" + fmt(rs.length) + "</i></summary><ul>" + rs.map(row).join("") + "</ul></details>" : "";
      }).join("") : "<p>No provider matches that.</p>";
    }
    box.addEventListener("input", show); show();
    host.setAttribute("data-jdp-ready", String(m.total));
  }
  function read(url) { return root.fetch(url).then(function (r) { if (!r.ok) throw new Error("status " + r.status); return r.json(); }); }
  function start() {
    var host = doc.getElementById("jh-data-providers");
    if (!host) return;
    css();
    Promise.all([read("/data-providers.json?d=" + new Date().toISOString().slice(0, 10)), read("/data/provider-catalog.json").catch(function () { return null; })])
      .then(function (x) { draw(host, merge(x[0], x[1])); })
      .catch(function () { host.innerHTML = '<div class="jdp"><h2>Every data provider</h2><p>The list could not be read. Reload the page to try again.</p></div>'; });
  }
  var api = { merge: merge, find: find, row: row, age: age };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHDataProviders = api;
  if (!doc) return;
  if (doc.readyState === "loading") doc.addEventListener("DOMContentLoaded", start); else start();
})(typeof window !== "undefined" ? window : globalThis);
