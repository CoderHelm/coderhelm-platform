// Child process of yaml-guard.mjs: reads each file (a JSON list on stdin, from the index in argv)
// with the vendored Floorplan's YAML reader, as Floorplan's scan reads it and as CoderHelm's
// detectors read it (lib/fp.mjs yaml), printing "S <i>" before and "D <i>" after each one, so the
// parent can stop it on the file that runs too long.
import fs from 'node:fs';
import { loadFloorplan, yaml } from './lib/fp.mjs';

const [skill, from] = process.argv.slice(2);
const fp = await loadFloorplan(skill);
const files = JSON.parse(fs.readFileSync(0, 'utf8'));
for (let i = Number(from); i < files.length; i++) {
  process.stdout.write(`S ${i}\n`);
  try {
    const text = fs.readFileSync(files[i], 'utf8');
    try { fp.parseYaml(text); } catch { /* unreadable is fine: only the time matters here */ }
    yaml(text);
  } catch { /* a file that can't be read is skipped by the readers too */ }
  process.stdout.write(`D ${i}\n`);
}
