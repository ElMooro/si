#!/usr/bin/env node
// Builds app-index.json: everything the desktop app can open, organised.
//
// Sources (all read from the repository, so the index is always what the site really has):
//   desktop/registry.json        the hand-made layout of the sidebar (the one file to edit)
//   jh-chart-tvrail.js           every chart desk: jhOpenWorkspace(kind) -> [title, page]
//   jh-chart-engine.js           the chart's desk buttons (id, short label) so the app clicks the real button
//   nav-manifest.json            every page on the site
//   engine-manifest.json         every engine and the documents it writes
//   data/engine-wiring.json      which page shows which engine
//
// Usage:  node desktop/scripts/build-index.mjs [--root <repo>] [--out <file>] [--check]
//   --check  exits 1 when the registry points at a desk or page that does not exist.

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

export const SCHEMA = 'jh-desktop-index.v1';

const SITE_SUFFIX = /\s*(?:[|·—–-]\s*)?(?:JustHodl(?:\.AI| AI)?(?:\s+JustHodl Terminal)?)\s*$/i;

export function cleanTitle(raw) {
  let t = String(raw || '').replace(/\s+/g, ' ').trim();
  t = t.replace(/^JustHodl(?:\.AI| AI)?\s*[|·—–-]\s*/i, '');
  for (let i = 0; i < 2; i++) t = t.replace(SITE_SUFFIX, '').trim();
  return t || String(raw || '').trim();
}

export function splitTitle(raw) {
  const t = cleanTitle(raw);
  const i = t.indexOf(' · ');
  if (i < 0) return { title: t, subtitle: '' };
  return { title: t.slice(0, i).trim(), subtitle: t.slice(i + 3).trim() };
}

// The jhOpenWorkspace meta map: `key: ["Title", "/page.html"],` (key may be quoted).
export function parseDeskMeta(src) {
  const start = src.indexOf('window.jhOpenWorkspace');
  if (start < 0) return [];
  const body = src.slice(start, src.indexOf('var pair', start) > 0 ? src.indexOf('var pair', start) : undefined);
  const re = /^\s*(?:"([A-Za-z0-9_]+)"|([A-Za-z0-9_]+))\s*:\s*\[\s*"((?:[^"\\]|\\.)*)"\s*,\s*"((?:[^"\\]|\\.)*)"\s*\]/gm;
  const out = [];
  const seen = new Set();
  let m;
  while ((m = re.exec(body))) {
    const key = m[1] || m[2];
    if (seen.has(key)) continue;
    seen.add(key);
    const full = JSON.parse('"' + m[3] + '"');
    const href = JSON.parse('"' + m[4] + '"');
    const { title, subtitle } = splitTitle(full);
    out.push({ key, title, subtitle, href });
  }
  return out;
}

function stripTags(s) {
  return String(s || '').replace(/<[^>]*>/g, '').replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').trim();
}

// The chart's desk buttons and which jhOpenWorkspace kind each one opens.
export function parseDeskButtons(src) {
  const buttons = new Map();
  const bre = /<button class=['"]?wsico wsdesk['"]?\s+id=['"]?(btn-[a-z0-9]+)['"]?\s+title='([^']*)'>([\s\S]*?)<\/button>/g;
  let m;
  while ((m = bre.exec(src))) {
    const inner = m[3];
    const l = /<span class=['"]?l['"]?>([\s\S]*?)<\/span>/.exec(inner);
    const g = /<span class=['"]?g['"]?>([^<]{1,6})<\/span>/.exec(inner);
    buttons.set(m[1], { button: m[1], label: l ? stripTags(l[1]) : '', glyph: g ? g[1] : '', tip: m[2] });
  }
  const byKind = new Map();
  const kre = /getElementById\(\s*["'](btn-[a-z0-9]+)["']\s*\)[^\n;]*;[^\n]{0,260}?jhOpenWorkspace\(\s*["']([A-Za-z0-9_]+)["']\s*\)/g;
  while ((m = kre.exec(src))) {
    const b = buttons.get(m[1]);
    if (b && !byKind.has(m[2])) byKind.set(m[2], b);
  }
  return byKind;
}

export function parseRegistryItem(item) {
  if (typeof item !== 'string') return null;
  const i = item.indexOf(':');
  if (i < 0) return null;
  const type = item.slice(0, i).trim();
  const rest = item.slice(i + 1).trim();
  const bar = rest.indexOf('|');
  if (type === 'desk') {
    const key = (bar < 0 ? rest : rest.slice(0, bar)).trim();
    const title = bar < 0 ? '' : rest.slice(bar + 1).trim();
    return title ? { type: 'desk', key, title } : { type: 'desk', key };
  }
  if (type === 'page') {
    const href = (bar < 0 ? rest : rest.slice(0, bar)).trim();
    const title = bar < 0 ? '' : rest.slice(bar + 1).trim();
    return { type: 'page', href, title };
  }
  return null;
}

function pageFile(href) {
  return String(href || '').split(/[?#]/)[0].replace(/^\/+/, '');
}

// Desks renamed in the app without touching the chart's byte-pinned desk list.
// Khalid 2026-12-16: "change the Bloomberg Go name to just GO".
export const DESK_RENAME = { go: { title: 'GO', subtitle: 'every engine by command' } };

export function buildIndex({ registry, tvrailSrc, chartEngineSrc, navManifest, engineManifest, wiring, pageExists, now, commit }) {
  const problems = [];
  const desks = parseDeskMeta(tvrailSrc || '');
  const buttons = parseDeskButtons(chartEngineSrc || '');
  const deskByKey = new Map();
  for (const d of desks) {
    const b = buttons.get(d.key);
    const entry = { key: d.key, title: d.title, subtitle: d.subtitle, href: d.href, ...(DESK_RENAME[d.key] || {}) };
    if (b) Object.assign(entry, { button: b.button, label: b.label, glyph: b.glyph });
    deskByKey.set(d.key, entry);
  }
  if (!desks.length) problems.push({ level: 'error', what: 'no chart desks found in jh-chart-tvrail.js' });

  // Every page, titles cleaned, one entry per file.
  const pages = [];
  const pageByHref = new Map();
  for (const cat of (navManifest && navManifest.categories) || []) {
    for (const p of cat.pages || []) {
      const href = '/' + pageFile(p.href);
      if (pageByHref.has(href)) continue;
      const e = { href, title: cleanTitle(p.title) || href, category: cat.name };
      pageByHref.set(href, e);
      pages.push(e);
    }
  }

  // Sections from the registry.
  const placed = new Set();
  const sections = [];
  for (const s of (registry && registry.sections) || []) {
    const items = [];
    for (const raw of s.items || []) {
      const it = parseRegistryItem(raw);
      if (!it) { problems.push({ level: 'error', what: `section ${s.id}: cannot read item ${JSON.stringify(raw)}` }); continue; }
      if (it.type === 'desk') {
        if (!deskByKey.has(it.key)) { problems.push({ level: 'error', what: `section ${s.id}: no chart desk "${it.key}" in jh-chart-tvrail.js` }); continue; }
        placed.add(it.key);
        items.push(it.title ? { type: 'desk', key: it.key, title: it.title } : { type: 'desk', key: it.key });
      } else {
        const href = '/' + pageFile(it.href);
        if (pageExists && !pageExists(href)) { problems.push({ level: 'error', what: `section ${s.id}: page ${href} does not exist` }); continue; }
        const known = pageByHref.get(href);
        items.push({ type: 'page', href: it.href.startsWith('/') ? it.href : '/' + it.href, title: it.title || (known && known.title) || href });
      }
    }
    sections.push({ id: s.id, title: s.title, icon: s.icon || 'folder', items });
  }
  const unplaced = desks.filter(d => !placed.has(d.key)).map(d => ({ type: 'desk', key: d.key }));
  if (unplaced.length) sections.push({ id: 'more-desks', title: 'More chart desks', icon: 'plus', auto: true, items: unplaced });

  // Engines: name, the page that shows it (wiring first, then <name>.html), its documents.
  const pageForEngine = new Map();
  for (const w of (wiring && wiring.wired) || []) {
    if (w.engine && w.page && !pageForEngine.has(w.engine)) pageForEngine.set(w.engine, '/' + pageFile(w.page));
  }
  const engines = [];
  for (const e of (engineManifest && engineManifest.engines) || []) {
    const name = e.engine;
    if (!name) continue;
    const docs = (e.keys || []).filter(k => /^data\/.+\.json$/.test(k)).slice(0, 6);
    let page = pageForEngine.get(name) || '';
    if (!page) {
      const guess = '/' + name.replace(/^justhodl-/, '') + '.html';
      if (pageByHref.has(guess) || (pageExists && pageExists(guess))) page = guess;
    }
    const entry = { name };
    if (page) entry.page = page;
    if (docs.length) entry.docs = docs;
    engines.push(entry);
  }
  engines.sort((a, b) => a.name.localeCompare(b.name));

  const index = {
    schema: SCHEMA,
    generated_at: now || new Date().toISOString(),
    commit: commit || '',
    home: { href: (registry && registry.home) || '/chart.html', title: 'Chart' },
    counts: { desks: desks.length, sections: sections.length, pages: pages.length, engines: engines.length },
    desks: [...deskByKey.values()],
    sections,
    pages,
    engines,
    problems,
  };
  return index;
}

function readJSON(p, fallback) {
  try { return JSON.parse(fs.readFileSync(p, 'utf8')); } catch (e) { return fallback; }
}

function main(argv) {
  const here = path.dirname(fileURLToPath(import.meta.url));
  const args = { root: path.resolve(here, '..', '..'), out: '', check: false };
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '--root') args.root = path.resolve(argv[++i]);
    else if (argv[i] === '--out') args.out = path.resolve(argv[++i]);
    else if (argv[i] === '--check') args.check = true;
  }
  const R = (p) => path.join(args.root, p);
  const read = (p) => { try { return fs.readFileSync(R(p), 'utf8'); } catch (e) { return ''; } };
  let commit = process.env.GITHUB_SHA || '';
  const index = buildIndex({
    registry: readJSON(R('desktop/registry.json'), { sections: [] }),
    tvrailSrc: read('jh-chart-tvrail.js'),
    chartEngineSrc: read('jh-chart-engine.js'),
    navManifest: readJSON(R('nav-manifest.json'), {}),
    engineManifest: readJSON(R('engine-manifest.json'), {}),
    wiring: readJSON(R('data/engine-wiring.json'), {}),
    pageExists: (href) => fs.existsSync(R(pageFile(href))),
    commit,
  });
  const errors = index.problems.filter(p => p.level === 'error');
  const text = JSON.stringify(index);
  if (args.out) {
    fs.mkdirSync(path.dirname(args.out), { recursive: true });
    fs.writeFileSync(args.out, text);
  }
  const c = index.counts;
  console.log(`desktop index: ${c.desks} chart desks, ${c.sections} sections, ${c.pages} pages, ${c.engines} engines, ${text.length} bytes`);
  for (const p of index.problems) console.log(`${p.level}: ${p.what}`);
  if (args.check && errors.length) process.exit(1);
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) main(process.argv.slice(2));
