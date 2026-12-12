// Small inline icon set used by the shell and the search palette (stroke icons, 24x24).
(function (root) {
  const P = {
    chart: '<path d="M4 19h16"/><path d="M7 15v-4M7 8V6"/><rect x="5.5" y="8" width="3" height="7"/><path d="M12 17v-3M12 8V5"/><rect x="10.5" y="8" width="3" height="6"/><path d="M17 13v-2M17 6V4"/><rect x="15.5" y="6" width="3" height="5"/>',
    search: '<circle cx="11" cy="11" r="6"/><path d="M20 20l-4.5-4.5"/>',
    flow: '<path d="M3 8h13l-3-3M21 16H8l3 3"/>',
    candles: '<path d="M6 4v16M12 3v18M18 6v12"/><rect x="4" y="8" width="4" height="7"/><rect x="10" y="6" width="4" height="9"/><rect x="16" y="9" width="4" height="5"/>',
    gauge: '<path d="M4 16a8 8 0 1 1 16 0"/><path d="M12 16l4-5"/>',
    bank: '<path d="M3 10l9-6 9 6M5 10v8M9 10v8M15 10v8M19 10v8M3 20h18"/>',
    globe: '<circle cx="12" cy="12" r="9"/><path d="M3 12h18M12 3c3 3.5 3 14.5 0 18M12 3c-3 3.5-3 14.5 0 18"/>',
    coin: '<circle cx="12" cy="12" r="9"/><path d="M9 9h4.5a2 2 0 0 1 0 4H9h5a2 2 0 0 1 0 4H9M11 7v2M11 17v2"/>',
    cpu: '<rect x="6" y="6" width="12" height="12" rx="2"/><path d="M9 2v4M15 2v4M9 18v4M15 18v4M2 9h4M2 15h4M18 9h4M18 15h4"/>',
    up: '<path d="M6 15l6-6 6 6"/>',
    down: '<path d="M6 9l6 6 6-6"/>',
    star: '<path d="M12 3l2.7 5.6 6.1.9-4.4 4.3 1 6.1L12 17l-5.4 2.9 1-6.1-4.4-4.3 6.1-.9z"/>',
    bell: '<path d="M6 16V11a6 6 0 0 1 12 0v5l2 2H4z"/><path d="M10 20a2 2 0 0 0 4 0"/>',
    clock: '<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>',
    grid: '<rect x="4" y="4" width="7" height="7"/><rect x="13" y="4" width="7" height="7"/><rect x="4" y="13" width="7" height="7"/><rect x="13" y="13" width="7" height="7"/>',
    page: '<path d="M6 3h8l4 4v14H6z"/><path d="M14 3v4h4"/>',
    engine: '<circle cx="12" cy="12" r="3"/><path d="M12 2v3M12 19v3M2 12h3M19 12h3M5 5l2 2M17 17l2 2M5 19l2-2M17 7l2-2"/>',
    desk: '<rect x="3" y="4" width="18" height="13" rx="2"/><path d="M8 21h8M12 17v4"/>',
    action: '<path d="M13 2L4 14h7l-1 8 9-12h-7z"/>',
    more: '<circle cx="5" cy="12" r="1.5"/><circle cx="12" cy="12" r="1.5"/><circle cx="19" cy="12" r="1.5"/>',
    newtab: '<path d="M14 4h6v6M20 4l-9 9M18 14v6H4V6h6"/>',
    tab: '<rect x="3" y="5" width="18" height="14" rx="2"/><path d="M3 9h18"/>',
    plus: '<path d="M12 5v14M5 12h14"/>',
    layout1: '<rect x="4" y="5" width="16" height="14" rx="1.5"/>',
    layout2: '<rect x="4" y="5" width="16" height="14" rx="1.5"/><path d="M12 5v14"/>',
    layout4: '<rect x="4" y="5" width="16" height="14" rx="1.5"/><path d="M12 5v14M4 12h16"/>',
    heat: '<rect x="4" y="4" width="5" height="5"/><rect x="10" y="4" width="5" height="5"/><rect x="16" y="4" width="4" height="5"/><rect x="4" y="10" width="5" height="5"/><rect x="10" y="10" width="5" height="5"/><rect x="16" y="10" width="4" height="5"/><rect x="4" y="16" width="5" height="4"/><rect x="10" y="16" width="5" height="4"/><rect x="16" y="16" width="4" height="4"/>',
    tools: '<path d="M4 20l6-6M14 4a5 5 0 0 0 5 7l-3-3 2-2 3 3a5 5 0 0 0-7-5zM9 9l6 6"/>',
  };
  root.JHIcon = (name, cls) => `<svg class="ic ${cls || ''}" viewBox="0 0 24 24" aria-hidden="true">${P[name] || P.page}</svg>`;
})(typeof self !== 'undefined' ? self : this);
