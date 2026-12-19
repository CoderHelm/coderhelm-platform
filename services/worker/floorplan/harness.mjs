// Runs CoderHelm's Floorplan driver (driver.mjs) the way the run sandbox
// does: a folder with the driver, job.json, the vendored Floorplan release in
// fp/ and the repositories in root/. Shared by driver.test.mjs and
// make-fixture.mjs.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import zlib from 'node:zlib';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

export const HERE = path.dirname(fileURLToPath(import.meta.url));
export const VENDOR = path.resolve(HERE, '../../../vendor/floorplan');

export const read = (f) => JSON.parse(fs.readFileSync(path.join(HERE, f), 'utf8'));

/** The answers the worker's model jobs would send for the fernway fixture. */
export const fernwayAnswers = () => ({ 'floorplan/architecture.json': read('architecture.fernway.json'), ...read('descriptions.fernway.json') });

/** The answers for the library fixture: one website whose pages one catch-all route dispatches by type. */
export const libraryAnswers = () => ({
  'floorplan/architecture.json': {
    $schema: 'floorplan/architecture@1',
    project: { name: 'Library', summary: 'A website where readers find a shelf of books and join the library.' },
    nodes: [{ id: 'site', label: 'Library website', kind: 'ui', summary: 'Where readers find a shelf, sign up and pay for the year.', paths: ['library-web'] }],
  },
});

/** The answers for the gallery fixture: one website whose catch-all route loads each kind of page
 *  with a function of its own and draws it with a view of its own. */
export const galleryAnswers = () => ({
  'floorplan/architecture.json': {
    $schema: 'floorplan/architecture@1',
    project: { name: 'Gallery', summary: 'A website where visitors see the rooms and book a seat at an event.' },
    nodes: [{ id: 'site', label: 'Gallery website', kind: 'ui', summary: 'The rooms, the events and the front page, from the content store.', paths: ['gallery-web'] }],
  },
});

export function workdir(answers, mode, extra = {}, fixture = 'fernway') {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'app-map-'));
  fs.cpSync(path.join(HERE, 'fixtures', fixture), path.join(dir, 'root'), { recursive: true });
  fs.cpSync(VENDOR, path.join(dir, 'fp'), { recursive: true });
  fs.copyFileSync(path.join(HERE, 'driver.mjs'), path.join(dir, 'driver.mjs'));
  fs.cpSync(path.join(HERE, 'coderhelm'), path.join(dir, 'coderhelm'), { recursive: true, filter: (p) => !/\.test\.mjs$/.test(p) });
  const heads = fixture === 'fernway' ? { 'fernway-web': 'a1', 'fernway-api': 'b2' } : { [`${fixture}-web`]: 'c3' };
  fs.writeFileSync(path.join(dir, 'job.json'), JSON.stringify({ mode, answers, heads, ...extra }));
  return dir;
}

export function run(dir, env = {}) {
  return spawnSync(process.execPath, ['driver.mjs'], { cwd: dir, encoding: 'utf8', env: { ...process.env, CODERHELM_OUT: path.join(dir, 'out'), ...env } });
}

export function drive(dir, env = {}) {
  const r = run(dir, env);
  assert.equal(r.status, 0, r.stderr);
  const result = JSON.parse(zlib.gunzipSync(output(dir, 'result.b64')));
  const g = output(dir, 'graph.b64');
  const graph = g ? JSON.parse(zlib.gunzipSync(g)) : null;
  return { result, graph };
}

/** One of the driver's outputs, its parts joined the way the worker joins
 * them; null when it wrote none. */
export function output(dir, name) {
  const out = path.join(dir, 'out');
  const parts = fs.readdirSync(out).filter((f) => f === name || f.startsWith(name + '.')).sort();
  if (!parts.length) return null;
  return Buffer.from(parts.map((f) => fs.readFileSync(path.join(out, f), 'utf8')).join(''), 'base64');
}

/** A map as committed for the Rust adapter's tests: nothing that changes run to run. */
export function stable(graph) {
  const extract = graph.extract && { ...graph.extract, ms: Object.fromEntries(Object.keys(graph.extract.ms || {}).map((k) => [k, 0])) };
  return { ...graph, meta: { ...graph.meta, generatedAt: '2026-11-21T00:00:00.000Z', scanAt: '2026-11-21T00:00:00.000Z', root: '/sandbox/root' }, ...(extract ? { extract } : {}) };
}

/** The parts of a map the adapter relies on. */
export function shape(graph) {
  return {
    schema: graph.schema,
    nodes: graph.nodes.map((n) => [n.id, n.kind, n.label, n.level ?? null]),
    files: graph.files.map((f) => [f.p, f.n, f.r, f.name]),
    routes: graph.routes.map((r) => [r.f, r.m, r.p, r.name]),
    links: graph.links.map((l) => [l.a, l.b, l.k]).sort(),
    screens: (graph.screens || []).map((s) => [s.id, s.file, s.behind.map((b) => b.id), s.nav?.gate ?? null]),
    health: (graph.health?.issues || []).map((i) => [i.id, i.kind, i.severity, i.items]),
    tour: graph.tour.map((t) => t.ref),
  };
}
