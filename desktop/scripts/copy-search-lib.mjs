// Copies the site's series search (jh-search-lib.js at the repo root) into build/, so the installer carries the same
// lookup chart.html and data.html use. Run by "npm run index" before electron-builder (extraResources ships it).
import { copyFileSync, mkdirSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const from = join(here, '..', '..', 'jh-search-lib.js');
const to = join(here, '..', 'build', 'jh-search-lib.js');
const code = readFileSync(from, 'utf8');
if (!/root\.JHSearchLib\s*=/.test(code)) { console.error('jh-search-lib.js does not set JHSearchLib'); process.exit(1); }
mkdirSync(dirname(to), { recursive: true });
copyFileSync(from, to);
console.log(`copied jh-search-lib.js (${code.length} bytes) to build/`);
