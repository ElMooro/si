(function () {
  "use strict";
  var PROXY = (window.JUSTHODL_AUTH_CONFIG && window.JUSTHODL_AUTH_CONFIG.syncBase) || "https://justhodl-data-proxy.raafouis.workers.dev";
  var state = {
    data: null, filter: "ALL", query: "", assetClass: "ALL", industry: "ALL",
    capBucket: "ALL", sortKey: "score", sortDirection: "desc", page: 1,
    pageSize: 25, detailReturnFocus: null
  };
  var $ = function (id) { return document.getElementById(id); };

  function node(tag, cls, text) {
    var n = document.createElement(tag);
    if (cls) n.className = cls;
    if (text != null) n.textContent = String(text);
    return n;
  }
  function set(id, value) { var n = $(id); if (n) n.textContent = value == null || value === "" ? "--" : String(value); }
  function pct(value) { return value == null ? "--" : Number(value).toFixed(1) + "%"; }
  function num(value, digits) { return value == null || Number.isNaN(Number(value)) ? "--" : Number(value).toFixed(digits == null ? 1 : digits); }
  function ago(iso) {
    var t = Date.parse(iso || "");
    if (Number.isNaN(t)) return "unknown";
    var m = Math.max(0, Math.round((Date.now() - t) / 60000));
    return m < 2 ? "now" : m < 60 ? m + "m ago" : m < 2880 ? Math.round(m / 60) + "h ago" : Math.round(m / 1440) + "d ago";
  }
  function actionLabel(value) { return String(value || "WAIT").replace(/_/g, " "); }
  function line(label, copy) {
    var row = node("div", "k-line");
    row.append(node("b", "", label), node("span", "", copy));
    return row;
  }
  function clear(n) { while (n.firstChild) n.removeChild(n.firstChild); }
  function textValue(value) {
    if (value == null || value === "") return "--";
    if (Array.isArray(value)) return value.map(textValue).join(" · ");
    if (typeof value === "object") {
      return Object.keys(value).map(function (key) {
        var item = value[key];
        return key.replace(/_/g, " ") + ": " + (typeof item === "object" ? textValue(item) : String(item));
      }).join(" · ");
    }
    return String(value);
  }
  function industryLabel(row) { return row.industry || row.category || row.sector || "Unclassified"; }
  function gateMap(row) {
    var gates = row && row.gates;
    if (gates && typeof gates === "object" && !Array.isArray(gates) && Object.keys(gates).length) return gates;
    return null;
  }
  function criteriaCount(row) {
    var gates = gateMap(row);
    if (gates) return Object.keys(gates).filter(function (key) { return gates[key] === true; }).length;
    var value = row.criteria;
    if (Array.isArray(value)) return value.length ? value.length : null;
    if (value && typeof value === "object") return Object.keys(value).filter(function (key) { return value[key] === true || (value[key] && value[key].passed === true); }).length;
    return value == null ? null : Number(value);
  }
  function trendPct(row) {
    var technical = row.technical || {};
    return technical.vs_250d_pct != null ? technical.vs_250d_pct : technical.vs_200d_pct;
  }
  function sortValue(row, key) {
    if (key === "criteria") return criteriaCount(row);
    if (key === "industry") return industryLabel(row);
    if (key === "vs_200d") return trendPct(row);
    if (key === "rr") return row.risk_reward && row.risk_reward.ratio;
    if (key === "stage") return row.discovery_stage || row.action;
    return row[key];
  }
  function gateRow(row) {
    var gates = gateMap(row);
    if (!gates) return null;
    var wrap = node("div", "k-gates");
    Object.keys(gates).forEach(function (key) {
      var on = gates[key] === true;
      wrap.append(node("span", on ? "on" : "", (on ? "✓ " : "· ") + key.replace(/_/g, " ")));
    });
    return wrap;
  }
  function showView(id) {
    var known = false;
    document.querySelectorAll(".k-section").forEach(function (section) {
      if (section.id === id) known = true;
    });
    if (!known) id = "bases";
    document.querySelectorAll(".k-section").forEach(function (section) {
      section.hidden = section.id !== id;
    });
    document.querySelectorAll("[data-view]").forEach(function (button) {
      button.classList.toggle("active", button.dataset.view === id);
    });
    var main = $("main");
    if (main) main.scrollTop = 0;
  }
  function compareRows(a, b) {
    var av = sortValue(a, state.sortKey), bv = sortValue(b, state.sortKey);
    var aNull = av == null || av === "" || (typeof av === "number" && Number.isNaN(av));
    var bNull = bv == null || bv === "" || (typeof bv === "number" && Number.isNaN(bv));
    if (aNull || bNull) return aNull === bNull ? String(a.ticker || "").localeCompare(String(b.ticker || "")) : (aNull ? 1 : -1);
    var result = typeof av === "number" && typeof bv === "number"
      ? av - bv
      : String(av).localeCompare(String(bv), undefined, { numeric: true, sensitivity: "base" });
    return state.sortDirection === "asc" ? result : -result;
  }

  async function fetchData(force) {
    if (window.jhKhalidSnapshot) return (await window.jhKhalidSnapshot.load({force: force === true})).feed;
    var paths = ["/data/khalid.json", PROXY + "/data/khalid.json"];
    var last;
    for (var i = 0; i < paths.length; i += 1) {
      try {
        var res = await fetch(paths[i] + (paths[i].indexOf("?") > -1 ? "&" : "?") + "t=" + Date.now(), { cache: "no-store", headers: { Accept: "application/json" } });
        if (!res.ok) throw new Error("HTTP " + res.status);
        return await res.json();
      } catch (err) { last = err; }
    }
    throw last || new Error("Khalid data is unavailable");
  }

  function renderCommand(data) {
    var stance = data.stance || "WAIT";
    set("stance", actionLabel(stance));
    $("stance").className = "k-stance " + (/BUY/.test(stance) ? "ready" : /CASH|DEFENSIVE|HOLD/.test(stance) ? "defensive" : "");
    set("confidence", Math.round((data.confidence || 0) * 100) + "% confidence");
    set("headline", data.decision && data.decision.headline);
    set("plain-english", data.decision && data.decision.plain_english);
    set("setup-score", data.score == null ? "--" : Math.round(data.score));
    set("risk-score", data.risk_score == null ? "--" : Math.round(data.risk_score));
    set("risk-mode", data.risk_control && data.risk_control.mode);
    set("shelter", data.risk_control && data.risk_control.default_shelter && data.risk_control.default_shelter.primary);
    set("shelter-why", data.risk_control && data.risk_control.default_shelter && data.risk_control.default_shelter.why);
    var bond = data.risk_control && data.risk_control.bond_market;
    var bondGaps = (data.gaps || []).filter(function (gap) { return /bond/i.test(String(gap)); });
    set("bond-regime", (bond && bond.regime) || (bondGaps.length ? "NO READ" : null));
    set("bond-summary", (bond && bond.summary) || (bondGaps.length ? bondGaps[0] : (bond && bond.note)));
    set("capital-decision", (data.risk_board && data.risk_board.capital_decision) || (data.decision && data.decision.capital_decision));
    set("exposure-cap", ((data.risk_board && data.risk_board.exposure_cap_pct) == null ? "--" : data.risk_board.exposure_cap_pct + "%"));
    $("capital-banner").className = "k-capital-banner " + ((data.risk_board && data.risk_board.allows_new_entries) ? "invest" : "cash");
    var reasons = $("risk-reasons"); clear(reasons);
    ((data.risk_control && data.risk_control.reasons) || []).forEach(function (x) { reasons.append(line("GATE", x)); });
    bondGaps.forEach(function (gap) { reasons.append(line("GAP", gap)); });

    var broken = (data.missing_inputs || []).filter(function (input) {
      return input && input.status && input.status !== "OK" && input.status !== "FRESH";
    }).length;
    var kpis = $("kpis"); clear(kpis);
    [
      ["READY", data.decision && data.decision.selected_count],
      ["HIGH CONVICTION", data.decision && data.decision.high_conviction_count],
      ["TRACKED", data.decision && data.decision.opportunities_tracked],
      ["EXECUTION UNIVERSE", data.decision && data.decision.universe_scored],
      ["FRESH INPUTS", data.coverage && data.coverage.fresh],
      ["HELD OR BROKEN", (data.coverage ? data.coverage.stale + data.coverage.missing : 0) + broken]
    ].forEach(function (item) {
      var box = node("div", "k-kpi");
      box.append(node("span", "", item[0]), node("strong", "", item[1] == null ? "--" : item[1]));
      kpis.append(box);
    });
  }

  function opportunities(data) {
    return (data.opportunity_radar && data.opportunity_radar.length)
      ? data.opportunity_radar
      : [].concat(data.selected || [], data.building_bases || [], data.watch_reclaims || [], data.crypto_watch || []);
  }
  function fillSelect(id, values, allLabel) {
    var select = $(id), current = select.value || "ALL"; clear(select);
    var all = node("option", "", allLabel); all.value = "ALL"; select.append(all);
    values.filter(Boolean).filter(function (value, index, allValues) { return allValues.indexOf(value) === index; })
      .sort().forEach(function (value) {
        var option = node("option", "", value); option.value = value; select.append(option);
      });
    select.value = values.indexOf(current) > -1 ? current : "ALL";
  }
  function filteredOpportunities() {
    var q = state.query.toUpperCase();
    return opportunities(state.data).filter(function (r) {
      var rejected = r.action === "REJECTED";
      var statusOk = state.filter === "REJECTED"
        ? rejected
        : !rejected && (state.filter === "ALL" || r.action === state.filter || r.discovery_stage === state.filter);
      return statusOk &&
        (state.assetClass === "ALL" || r.asset_class === state.assetClass) &&
        (state.industry === "ALL" || industryLabel(r) === state.industry) &&
        (state.capBucket === "ALL" || r.cap_bucket === state.capBucket) &&
        (!q || String(r.ticker || "").toUpperCase().indexOf(q) > -1 ||
          String(r.name || "").toUpperCase().indexOf(q) > -1 ||
          String(industryLabel(r) || "").toUpperCase().indexOf(q) > -1);
    }).sort(compareRows);
  }
  function renderOpportunities() {
    var list = $("opportunity-list"); clear(list);
    var changes = $("opportunity-changes"); clear(changes);
    var changeData = state.data.opportunity_changes || {};
    [["NEW", changeData.new], ["PROMOTED", changeData.promoted], ["DEMOTED", changeData.demoted], ["DATA HOLD", changeData.held], ["DORMANT", changeData.dormant]].forEach(function (item) {
      var chip = node("span"); chip.append(node("b", "", (item[1] || []).length), document.createTextNode(" " + item[0])); changes.append(chip);
    });
    var allRows = opportunities(state.data);
    fillSelect("asset-class-filter", allRows.map(function (row) { return row.asset_class; }), "All asset classes");
    fillSelect("industry-filter", allRows.map(industryLabel), "All industries / categories");
    fillSelect("cap-filter", allRows.map(function (row) { return row.cap_bucket; }), "All cap buckets");
    $("asset-class-filter").value = state.assetClass;
    $("industry-filter").value = state.industry;
    $("cap-filter").value = state.capBucket;
    var rows = filteredOpportunities();
    rows.slice(0, 9).forEach(function (row) {
      var card = node("article", "k-card");
      card.tabIndex = 0; card.setAttribute("role", "button"); card.setAttribute("aria-label", "Open " + row.ticker + " analysis");
      var top = node("div", "k-card-top");
      var ident = node("div"); ident.append(node("span", "k-ticker", row.ticker), node("span", "k-name", row.name || row.asset_class));
      var status = row.discovery_stage || row.action;
      var badge = node("span", "k-action " + (status === "ENTRY_READY" ? "ready" : ""), actionLabel(status));
      top.append(ident, badge);
      var score = node("div", "k-card-score");
      var meter = node("div", "k-meter"); var fill = node("i"); fill.style.width = Math.max(0, Math.min(100, row.score || 0)) + "%"; meter.append(fill);
      score.append(meter, node("strong", "", num(row.score, 1)));
      var copy = node("p", "k-card-copy", row.plain_english || "Evidence is still being assembled.");
      var facts = node("div", "k-card-facts");
      [
        ["ASSET", row.asset_class || "--"],
        ["SOURCES", row.source_count == null ? "--" : row.source_count],
        ["ENTRY", actionLabel((row.entry_trigger && row.entry_trigger.state) || row.action || "WAIT")]
      ].forEach(function (x) { var f = node("div", "k-fact"); f.append(node("span", "", x[0]), node("b", "", x[1])); facts.append(f); });
      card.append(top, score, copy, facts);
      var gates = gateRow(row);
      if (gates) card.append(gates);
      card.addEventListener("click", function () { showDetail(row, card); });
      card.addEventListener("keydown", function (ev) { if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); showDetail(row, card); } });
      list.append(card);
    });
    var body = $("opportunity-table-body"); clear(body);
    var pageCount = Math.max(1, Math.ceil(rows.length / state.pageSize));
    state.page = Math.min(state.page, pageCount);
    var start = (state.page - 1) * state.pageSize;
    rows.slice(start, start + state.pageSize).forEach(function (row) {
      var tr = node("tr");
      var tickerCell = node("td"), open = node("button", "k-table-open", row.ticker);
      open.type = "button"; open.setAttribute("aria-label", "Open " + row.ticker + " analysis");
      open.addEventListener("click", function () { showDetail(row, open); }); tickerCell.append(open);
      var values = [
        tickerCell, row.asset_class, num(row.score, 1),
        criteriaCount(row) == null ? "--" : criteriaCount(row),
        industryLabel(row) || "--", row.cap_bucket || "--",
        row.technical && trendPct(row) != null ? pct(trendPct(row)) : "--",
        row.risk_reward && row.risk_reward.ratio != null ? num(row.risk_reward.ratio, 2) + "x" : "--",
        actionLabel(row.discovery_stage || row.action)
      ];
      values.forEach(function (value) {
        if (value && value.nodeType) tr.append(value);
        else tr.append(node("td", "", value));
      });
      body.append(tr);
    });
    document.querySelectorAll("[data-sort]").forEach(function (button) {
      var th = button.closest("th");
      th.setAttribute("aria-sort", button.dataset.sort === state.sortKey ? (state.sortDirection === "asc" ? "ascending" : "descending") : "none");
    });
    set("page-status", "Page " + state.page + " of " + pageCount + " · " + rows.length + " results");
    $("page-prev").disabled = state.page <= 1;
    $("page-next").disabled = state.page >= pageCount;
    $("opportunity-empty").hidden = rows.length > 0;
  }

  function renderAssets(data) {
    var grid = $("asset-grid"); clear(grid);
    (data.asset_views || []).forEach(function (view) {
      var card = node("article", "k-asset " + String(view.stance || "").toLowerCase());
      card.append(node("h3", "", view.asset_class), node("b", "", actionLabel(view.stance)), node("p", "", view.reason));
      grid.append(card);
    });
    var domains = $("domain-list"); clear(domains);
    (data.domains || []).forEach(function (d) {
      var row = node("div", "k-domain");
      var bar = node("div", "k-domain-bar"); var fill = node("i"); fill.style.width = Math.max(0, Math.min(100, d.score || 0)) + "%"; bar.append(fill);
      row.append(node("span", "k-domain-name", d.domain), bar, node("span", "k-domain-state", actionLabel(d.direction)));
      domains.append(row);
    });
    var crypto = $("crypto-list"); clear(crypto);
    (data.crypto_watch || []).slice(0, 7).forEach(function (r) { crypto.append(line(r.ticker, r.plain_english)); });
    if (!(data.crypto_watch || []).length) crypto.append(line("CLEAR", "No crypto setup meets the long-horizon watch criteria."));
  }

  function renderAuthorityDiagnostics(data) {
    var box = $("risk-authority-diagnostics");
    if (!box) {
      box = node("article", "k-panel"); box.id = "risk-authority-diagnostics";
      $("risk-board-method").before(box);
    }
    clear(box);
    box.append(node("h3", "", data.risk_control && data.risk_control.mode === "DATA_HOLD" ? "DATA HOLD — risk authority explanations" : "Risk authority explanations"));
    var packet = data.risk_authority_diagnostics, reference = data.risk_artifact || {};
    function clock(v) { return typeof v === "string" && v.length <= 40 && /(?:Z|[+-]\d\d:\d\d)$/.test(v) && Number.isFinite(Date.parse(v)); }
    var valid = packet && packet.schema_version === "khalid-risk-diagnostics.v1" && packet.artifact === "data/khalid-risk.json" &&
      clock(packet.generated_at) && clock(packet.expires_at) && packet.generated_at === reference.generated_at &&
      reference.artifact === packet.artifact && reference.authoritative === true &&
      Array.isArray(packet.rows) && packet.rows.length === 4;
    box.append(node("p", "k-note", valid ? "Dated risk publication: " + packet.generated_at + ". Explanation only; this does not grant entry permission." : "Risk explanations unavailable for this packet. Existing policy remains in force."));
    var profiles = [
      ["risk_gate", "Risk Gate", "risk-gate-research.v1", ["composite", "sizing_multiplier"], "Risk Gate withholds unqualified regime and sizing authority."],
      ["bond_warroom", "Bond shortage classifier", null, ["eurodollar_shortage.score"], "The bond desk explicitly withholds offshore-dollar shortage classifier authority."],
      ["eurodollar_stress", "Eurodollar Stress", "eurodollar-native-research.v1", ["composite_score"], "Eurodollar research withholds unvalidated stress scores and thresholds."],
      ["credit_composite", "Credit Composite", "credit-composite-abstention.v1", ["composite", "composite_score"], "Credit donors have no qualified composite vote or sizing authority."]
    ];
    var suffix = " Dated observations do not replace the required numeric authority. The existing critical-input rejection remains in force.";
    profiles.forEach(function (profile) {
      var matches = valid ? packet.rows.filter(function (r) { return r && r.source_id === profile[0]; }) : [];
      var row = matches.length === 1 ? matches[0] : {}, d = row.authority_diagnostic;
      var known = row.status === "INVALID" && d && d.schema_version === "withheld-authority-diagnostic.v1" &&
        d.code === "PRODUCER_AUTHORITY_WITHHELD" && d.effect === "EXPLANATION_ONLY" && d.source_id === profile[0] &&
        d.producer_contract === profile[2] && Array.isArray(d.unavailable_authority_paths) &&
        d.unavailable_authority_paths.length === profile[3].length && d.unavailable_authority_paths.every(function (v) { return typeof v === "string" && v.length <= 64; }) && JSON.stringify(d.unavailable_authority_paths) === JSON.stringify(profile[3]) &&
        d.explanation === profile[4] + suffix && clock(row.source_as_of) &&
        typeof row.age_h === "number" && Number.isFinite(row.age_h) && row.age_h >= 0 && row.age_h <= Number.MAX_SAFE_INTEGER &&
        typeof row.max_age_h === "number" && Number.isFinite(row.max_age_h) && row.max_age_h > 0 && row.max_age_h <= Number.MAX_SAFE_INTEGER;
      var item = node("div", "k-line"); item.dataset.sourceId = profile[0];
      item.style.gridTemplateColumns = "1fr"; item.style.overflowWrap = "anywhere";
      item.append(node("b", "", profile[1] + (known ? " · INVALID at publication" : " · Explanation unavailable")),
        node("span", "", known ? profile[4] + " Source: " + row.source_as_of + "; age at publication: " + row.age_h + "h. Numeric authority remains withheld." : "Missing, unrecognized or inconsistent diagnostic; no neutral score inferred."));
      box.append(item);
    });
  }

  function renderRisk(data) {
    renderAuthorityDiagnostics(data);
    var risks = $("risk-list"), contradictions = $("contradiction-list"), catalysts = $("catalyst-list");
    clear(risks); clear(contradictions); clear(catalysts);
    (data.risks || []).slice(0, 14).forEach(function (x) { risks.append(line(x.severity || x.scope, x.risk)); });
    (data.contradictions || []).slice(0, 14).forEach(function (x) { contradictions.append(line(x.ticker || "SYSTEM", x.issue)); });
    (data.catalysts || []).slice(0, 14).forEach(function (x) { catalysts.append(line(x.ticker || "SYSTEM", x.label + ": " + x.detail)); });
    set("risk-count", (data.risks || []).length);
    set("contradiction-count", (data.contradictions || []).length);
    set("catalyst-count", (data.catalysts || []).length);
    if (!(data.risks || []).length) risks.append(line("CLEAR", "No active system veto is reported."));
    if (!(data.contradictions || []).length) contradictions.append(line("NONE", "No material conflict is reported in the top queue."));
    if (!(data.catalysts || []).length) catalysts.append(line("NONE", "No verified catalyst cleared the current queue."));
    var board = data.risk_board || {};
    set("risk-board-decision", board.capital_decision);
    set("risk-board-cap", board.exposure_cap_pct == null ? "--" : board.exposure_cap_pct + "%");
    set("risk-board-score", board.risk_score == null ? "--" : num(board.risk_score, 1));
    set("risk-board-method", board.method);
    var domains = $("risk-board-domains"); clear(domains);
    (board.domains || []).forEach(function (domain) {
      var card = node("article", "k-risk-card severity-" + String(domain.severity || "unknown").toLowerCase());
      var head = node("div", "k-risk-card-head");
      var title = node("div"); title.append(node("span", "", domain.label), node("small", "", domain.domain + " · " + domain.status + (domain.age_h == null ? "" : " · " + num(domain.age_h, 1) + "h")));
      head.append(title, node("strong", "", domain.score == null ? actionLabel(domain.severity) : num(domain.score, 1)));
      card.append(head, node("p", "", domain.summary));
      var metrics = node("div", "k-risk-metrics");
      (domain.metrics || []).forEach(function (metric) {
        metrics.append(line(metric.label, textValue(metric.value) + (metric.unit || "")));
      });
      card.append(metrics); domains.append(card);
    });
    var boardConflicts = $("board-conflicts"); clear(boardConflicts);
    (board.conflicts || []).forEach(function (conflict) { boardConflicts.append(line(conflict.label, conflict.detail)); });
    if (!(board.conflicts || []).length) boardConflicts.append(line("NONE", "No material disagreement is reported across authoritative lenses."));
    set("board-conflict-count", (board.conflicts || []).length);
    var breadth = $("breadth-clusters"); clear(breadth);
    (data.breadth_clusters || []).forEach(function (cluster) {
      var card = node("article", "k-breadth-card");
      card.append(node("span", "k-action", actionLabel(cluster.state)), node("h3", "", cluster.group), node("strong", "", num(cluster.score, 1)));
      card.append(node("p", "", cluster.plain_english));
      card.append(line("LEADERS", (cluster.leaders || []).join(", ")));
      breadth.append(card);
    });
    if (!(data.breadth_clusters || []).length) breadth.append(node("p", "k-empty", "No peer group has enough members for breadth confirmation."));
  }

  function renderMethod(data) {
    var hard = $("hard-gates"), rules = $("evidence-rules"), body = $("input-table");
    clear(hard); clear(rules); clear(body);
    ((data.methodology && data.methodology.hard_gates) || []).forEach(function (x) { hard.append(node("li", "", x)); });
    ((data.methodology && data.methodology.evidence_rules) || []).forEach(function (x) { rules.append(node("li", "", x)); });
    (data.inputs || []).forEach(function (input) {
      var tr = node("tr");
      [
        input.key, input.domain, input.status,
        input.age_h == null ? "--" : num(input.age_h, 1) + "h",
        input.max_age_h + "h", input.producer
      ].forEach(function (value, i) {
        var td = node("td", i === 2 ? "status-" + String(value).toLowerCase() : "", value);
        tr.append(td);
      });
      body.append(tr);
    });
    var coverage = data.coverage || {};
    set("coverage-badge", Math.round((coverage.ratio || 0) * 100) + "% FRESH");
  }

  function showDetail(row, opener) {
    var box = $("detail-content"); clear(box);
    var title = node("h2", "", row.ticker); title.id = "detail-title";
    box.append(node("p", "k-eyebrow", row.asset_class + " · " + actionLabel(row.discovery_stage || row.action)), title, node("p", "k-detail-summary", row.plain_english));
    var stats = node("div", "k-detail-grid");
    [
      ["Discovery", num(row.score, 1)], ["Coverage", pct(row.component_coverage == null ? null : row.component_coverage * 100)], ["Entry", actionLabel((row.entry_trigger && row.entry_trigger.state) || row.action)],
      ["RSI", num(row.technical && row.technical.rsi, 1)], ["R / R", row.risk_reward && row.risk_reward.ratio != null ? num(row.risk_reward.ratio, 2) + "x" : "--"], ["VS 250D", trendPct(row) == null ? "--" : pct(trendPct(row))],
      ["Dilution", pct(row.dilution && row.dilution.yoy_pct)]
    ].forEach(function (x) { var s = node("div", "k-detail-stat"); s.append(node("span", "", x[0]), node("b", "", x[1])); stats.append(s); });
    box.append(stats);
    box.append(node("h3", "", "CLASSIFICATION + MOMENTUM"));
    box.append(
      line("INDUSTRY / CATEGORY", industryLabel(row) || "--"),
      line("CAP BUCKET", row.cap_bucket || "--"),
      line("MARKET CAP", row.market_cap == null ? "--" : textValue(row.market_cap)),
      line("MOMENTUM", textValue(row.momentum))
    );
    box.append(node("h3", "", "CRITERIA + GATES"));
    var gates = gateMap(row);
    if (gates) {
      var passed = Object.keys(gates).filter(function (key) { return gates[key] === true; }).length;
      box.append(line("PASSED", passed + " of " + Object.keys(gates).length));
      Object.keys(gates).forEach(function (key) {
        box.append(line(gates[key] === true ? "PASS" : "OPEN", key.replace(/_/g, " ")));
      });
    } else {
      box.append(line("CRITERIA", Array.isArray(row.criteria) && !row.criteria.length ? "No criteria record on this name." : textValue(row.criteria)));
      box.append(line("GATES", Array.isArray(row.gates) && !row.gates.length ? "No gate record on this name." : textValue(row.gates)));
    }
    if (row.lifecycle) {
      box.append(node("h3", "", "LIFECYCLE"));
      box.append(
        line("FIRST SEEN", ago(row.lifecycle.first_seen)),
        line("OBSERVATIONS", row.lifecycle.observations),
        line("PRIOR STAGE", actionLabel(row.lifecycle.prior_stage || "NEW")),
        line("MAX SCORE", num(row.lifecycle.max_score, 1))
      );
    }
    if ((row.why_underappreciated || []).length) {
      box.append(node("h3", "", "WHY IT MAY BE UNDERAPPRECIATED"));
      row.why_underappreciated.forEach(function (x) { box.append(line("EDGE", x)); });
    }
    if ((row.catalysts || []).length) {
      box.append(node("h3", "", "POTENTIAL UNLOCKS"));
      row.catalysts.forEach(function (x) { box.append(line("CATALYST", x)); });
    }
    box.append(node("h3", "", "RISK / REWARD"));
    var rr = row.risk_reward || {}, dump = row.dump_risk || {};
    box.append(
      line("R / R", rr.ratio == null ? "--" : num(rr.ratio, 2) + "x"),
      line("PIVOT / STOP / TARGET", [rr.pivot, rr.stop, rr.target_2 || rr.target_1].map(textValue).join(" / ")),
      line("EMPIRICAL DUMP LOSS", dump.empirical_loss_pct == null ? "--" : pct(dump.empirical_loss_pct))
    );
    if (dump.structural_estimate) {
      box.append(line(
        dump.structural_estimate.label || "STRUCTURAL DUMP-RISK ESTIMATE — NOT A PROBABILITY",
        pct(dump.structural_estimate.estimated_loss_pct) + " · " + (dump.structural_estimate.method || "")
      ));
    }
    (dump.evidence || []).forEach(function (item) { box.append(line("DUMP EVIDENCE", textValue(item))); });
    if ((row.risks || []).length) {
      box.append(node("h3", "", "THESIS RISKS"));
      row.risks.forEach(function (x) { box.append(line("RISK", x)); });
    }
    box.append(node("h3", "", "ENTRY DISCIPLINE"));
    var entry = row.entry_trigger || {};
    box.append(line("DAILY", entry.daily || "--"), line("4H", entry.four_hour || "--"), line("INVALIDATE", entry.invalidation || "--"));
    Object.keys(row.evidence || {}).forEach(function (key) {
      var items = row.evidence[key] || [];
      if (!items.length) return;
      box.append(node("h3", "", key.toUpperCase()));
      items.forEach(function (item) {
        var e = node("div", "k-evidence-item");
        e.append(node("b", "", (item.label || key) + (item.value == null ? "" : " · " + item.value)), node("span", "", (item.detail || "--") + " [" + (item.source || "unspecified") + "]"));
        box.append(e);
      });
    });
    if ((row.vetoes || []).length) { box.append(node("h3", "", "VETOES")); row.vetoes.forEach(function (x) { box.append(line("BLOCK", x)); }); }
    if ((row.cautions || []).length) { box.append(node("h3", "", "CAUTIONS")); row.cautions.forEach(function (x) { box.append(line("WATCH", x)); }); }
    var detail = $("detail");
    state.detailReturnFocus = opener || document.activeElement;
    detail.inert = false;
    detail.classList.add("open");
    detail.setAttribute("aria-hidden", "false");
    $("detail-close").focus();
  }
  function closeDetail() {
    var detail = $("detail");
    if (!detail.classList.contains("open")) return;
    detail.classList.remove("open");
    detail.setAttribute("aria-hidden", "true");
    detail.inert = true;
    if (state.detailReturnFocus && state.detailReturnFocus.isConnected) {
      state.detailReturnFocus.focus();
    }
    state.detailReturnFocus = null;
  }

  function render(data) {
    state.data = data;
    $("loading").hidden = true; $("error").hidden = true; $("dashboard").hidden = false;
    var hash = (location.hash || "").replace("#", "").split("/")[0];   // #bases/held opens the best setup at a stage
    showView(hash || "bases");
    var live = document.querySelector(".k-live");
    live.className = "k-live " + (data.status === "OK" ? "" : data.status === "DEGRADED" ? "stale" : "bad");
    set("feed-status", data.status || "UNKNOWN");
    set("updated-at", "Updated " + ago(data.generated_at));
    renderCommand(data); renderOpportunities(); renderAssets(data); renderRisk(data); renderMethod(data);
    if (window.JHKhalidProviderFlow) window.JHKhalidProviderFlow.render($("provider-flow-research"), data.provider_flow_research);
  }
  var loadTicket = 0;
  async function load(force) {
    var ticket = ++loadTicket;
    $("loading").hidden = false; $("error").hidden = true;
    try { var data = await fetchData(force); if (ticket === loadTicket && state.data !== data) render(data); }
    catch (err) {
      if (ticket !== loadTicket || err.name === "AbortError") return;
      $("loading").hidden = true; $("dashboard").hidden = true; $("error").hidden = false;
      set("error-copy", "Khalid could not load its decision artifact. " + err.message);
      document.querySelector(".k-live").className = "k-live bad"; set("feed-status", "OFFLINE");
    }
  }

  if (window.jhKhalidSnapshot) window.jhKhalidSnapshot.subscribe(function (event) {
    if (event.status === "ready") { render(event.snapshot.feed); return; }
    if (event.status === "loading") ++loadTicket;
    state.data = {};
    $("dashboard").hidden = true;
    $("loading").hidden = event.status !== "loading";
    $("error").hidden = event.status !== "error";
    if (event.status === "error") {
      set("error-copy", "Khalid could not load its decision artifact.");
      document.querySelector(".k-live").className = "k-live bad"; set("feed-status", "OFFLINE");
    }
  });

  document.addEventListener("click", function (ev) {
    var view = ev.target.closest("[data-view]");
    if (view) {
      showView(view.dataset.view);
      if (history.replaceState) history.replaceState(null, "", "#" + view.dataset.view);
    }
    var filter = ev.target.closest("[data-filter]");
    if (filter) {
      state.filter = filter.dataset.filter;
      state.page = 1;
      document.querySelectorAll("[data-filter]").forEach(function (x) { x.classList.toggle("active", x === filter); });
      renderOpportunities();
    }
    var sort = ev.target.closest("[data-sort]");
    if (sort) {
      if (state.sortKey === sort.dataset.sort) {
        state.sortDirection = state.sortDirection === "asc" ? "desc" : "asc";
      } else {
        state.sortKey = sort.dataset.sort;
        state.sortDirection = sort.dataset.sort === "score" ? "desc" : "asc";
      }
      state.page = 1;
      renderOpportunities();
    }
  });
  $("asset-search").addEventListener("input", function (ev) { state.query = ev.target.value.trim(); state.page = 1; renderOpportunities(); });
  [
    ["asset-class-filter", "assetClass"],
    ["industry-filter", "industry"],
    ["cap-filter", "capBucket"]
  ].forEach(function (binding) {
    $(binding[0]).addEventListener("change", function (ev) {
      state[binding[1]] = ev.target.value;
      state.page = 1;
      renderOpportunities();
    });
  });
  $("page-prev").addEventListener("click", function () { if (state.page > 1) { state.page -= 1; renderOpportunities(); } });
  $("page-next").addEventListener("click", function () { state.page += 1; renderOpportunities(); });
  $("detail-close").addEventListener("click", closeDetail);
  document.addEventListener("keydown", function (ev) {
    if (ev.key === "Escape") closeDetail();
    if (ev.key === "Tab" && $("detail").classList.contains("open")) {
      ev.preventDefault();
      $("detail-close").focus();
    }
  });
  $("refresh-btn").addEventListener("click", function () { load(true); });
  $("retry-btn").addEventListener("click", function () { load(true); });
  load();
}());
