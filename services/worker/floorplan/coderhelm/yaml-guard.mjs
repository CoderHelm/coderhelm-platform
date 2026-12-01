// Containment for the vendored Floorplan's YAML reader (scripts/lib/serverless.mjs, parseYaml).
// One of its patterns (`key: &anchor` / `key: !Tag` heads) backtracks exponentially on a crafted
// line, and both Floorplan's scan (Serverless configs and what they include) and CoderHelm's
// infrastructure detectors (lib/fp.mjs yaml) run that reader on the team's own YAML. Vendored files
// are never edited, so before Floorplan lists any file, every YAML file in the snapshot is read
// once by that same reader in a child process with a time limit, and one over the size cap is not
// read at all. A file that fails either is moved out of the snapshot: the map is built without it,
// and the driver hands the list back so the build says which files it left out.
import fs from 'node:fs';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

/** Larger YAML files are left out unread. */
export const YAML_MAX_BYTES = 512 * 1024;
/** The longest one file may take to read; a real one takes milliseconds. */
export const YAML_TIME_MS = 3000;

const PROBE = path.join(path.dirname(fileURLToPath(import.meta.url)), 'yaml-probe.mjs');
const SKIP_DIR = /^(\.git|node_modules)$/;
const YAML_FILE = /\.ya?ml$/i;

/** Every YAML file under `root` (relative paths), the map folder and dependency folders left out. */
function yamlFiles(root) {
  const out = [];
  const walk = (rel) => {
    let entries;
    try { entries = fs.readdirSync(path.join(root, rel), { withFileTypes: true }); } catch { return; }
    for (const e of entries) {
      const p = rel ? `${rel}/${e.name}` : e.name;
      if (e.isDirectory()) { if (!SKIP_DIR.test(e.name) && p !== 'floorplan') walk(p); }
      else if (e.isFile() && YAML_FILE.test(e.name)) out.push(p);
    }
  };
  walk('');
  return out.sort();
}

/** Reads `files` (absolute) with Floorplan's reader in child processes, each file under `timeMs`.
 *  Resolves to the indexes that ran out of time. */
function probe(skill, files, timeMs) {
  return new Promise((resolve) => {
    const slow = [];
    const start = (from) => {
      if (from >= files.length) return resolve(slow);
      const child = spawn(process.execPath, [PROBE, skill, from], { stdio: ['pipe', 'pipe', 'ignore'] });
      let current = from;
      let timer = null;
      let buf = '';
      const arm = () => { clearTimeout(timer); timer = setTimeout(() => { slow.push(current); child.kill('SIGKILL'); }, timeMs); };
      arm(); // also covers starting the process and loading the reader
      child.stdout.on('data', (d) => {
        buf += d;
        let nl;
        while ((nl = buf.indexOf('\n')) >= 0) {
          const [kind, n] = buf.slice(0, nl).split(' ');
          buf = buf.slice(nl + 1);
          if (kind === 'S') { current = Number(n); arm(); }
        }
      });
      child.on('close', (code, signal) => {
        clearTimeout(timer);
        if (signal === 'SIGKILL') return start(current + 1);
        resolve(slow);
      });
      child.stdin.end(JSON.stringify(files));
    };
    start(0);
  });
}

/**
 * Leaves out of the snapshot at `root` every YAML file over `maxBytes`, or that Floorplan's reader
 * (the release at `skill`) can't read within `timeMs`, moving each under `aside`.
 * Returns [{ file, why }] (`file` relative to `root`; `why` is 'size' or 'time').
 */
export async function guardYaml(root, skill, { aside, maxBytes = YAML_MAX_BYTES, timeMs = YAML_TIME_MS } = {}) {
  const left = [];
  const read = [];
  for (const rel of yamlFiles(root)) {
    let size = 0;
    try { size = fs.statSync(path.join(root, rel)).size; } catch { continue; }
    if (size > maxBytes) left.push({ file: rel, why: 'size' });
    else read.push(rel);
  }
  for (const i of await probe(skill, read.map((r) => path.join(root, r)), timeMs)) left.push({ file: read[i], why: 'time' });
  for (const { file } of left) {
    const to = path.join(aside || path.join(path.dirname(root), 'left-out'), file);
    fs.mkdirSync(path.dirname(to), { recursive: true });
    fs.renameSync(path.join(root, file), to);
  }
  return left.sort((a, b) => a.file.localeCompare(b.file));
}
