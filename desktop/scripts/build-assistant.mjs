#!/usr/bin/env node
// Builds assistant/catalog.json for the assistant (src/main/assistant): every engine's documents with what the engine says it does, and
// every page's name, so a question can find its tool. All of it comes from this repository; no data goes in.
//   node desktop/scripts/build-assistant.mjs [--root <repo>] [--out <file>]
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
const arg = (k, d) => { const i = process.argv.indexOf(k); return i > 0 ? process.argv[i + 1] : d; };
const here = path.dirname(fileURLToPath(import.meta.url)), root = path.resolve(arg('--root', path.join(here, '..', '..'))), out = path.resolve(arg('--out', path.join(here, '..', 'build', 'assistant', 'catalog.json')));
const json = (p) => { try { return JSON.parse(fs.readFileSync(path.join(root, p), 'utf8')); } catch (e) { return null; } };
const index = JSON.parse(fs.readFileSync(path.resolve(arg('--index', path.join(here, '..', 'build', 'app-index.json'))), 'utf8'));
const titles = new Map(index.pages.map((p) => [p.href, p.title]));
// a document that is an engine's working paper, a history or a copy for one ticker is not where an answer stands
const SIDE = /history|_state|-state|\/t\/|\/_|backup|snapshot|archive|-log\b|ledger|shadow|manifest|replay|\.gz$|evidence|audit|cache|token|prev-|-prev|series\.json|calls\.json/i;
const plain = (t) => String(t || '').replace(/\bdata\/[\w./-]+\.json\b/g, ' ').replace(/\b(?:ops|v)\s?\d[\d.]*\b/gi, ' ').replace(/\s+/g, ' ').trim().slice(0, 320);
const tools = [];
for (const e of index.engines) {
  if (!e.docs || !e.docs.length || e.retired) continue;
  const c = json(`aws/lambdas/${e.name}/config.json`) || {}, what = plain(c.description || c.Description), docs = e.docs.filter((d) => /\.json$/.test(d) && !SIDE.test(d)).slice(0, 3);
  if (!docs.length) continue;
  const page = e.page || '', name = (page && titles.get(page)) || e.name.replace(/^justhodl-/, '').replace(/-/g, ' ');
  tools.push({ n: String(name).slice(0, 90), k: docs, ...(page ? { p: page } : {}), w: what });
}
const pages = index.pages.map((p) => ({ n: String(p.title).slice(0, 110), p: p.href, c: p.category || '' }));
fs.mkdirSync(path.dirname(out), { recursive: true });
fs.writeFileSync(out, JSON.stringify({ schema: 'jh-assistant-catalog.v1', tools, pages }));
console.log(`assistant catalogue: ${tools.length} tools, ${pages.length} pages, ${Math.round(fs.statSync(out).size / 1024)} KB`);
