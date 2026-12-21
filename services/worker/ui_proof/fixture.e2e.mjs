// The UI proof driver end to end on the made-up shop in fixture/shop, with
// the packages the sandbox installs (CoderHelm's pinned Playwright and
// Chromium, the OCR, the video encoder). Not part of CI's unit run: it
// installs a browser. Run it by hand after changing driver.mjs or the
// config's shape:
//
//   UI_PROOF_DEPS=<a folder to install into> [UI_PROOF_RECORD=1] node --test fixture.e2e.mjs
//
// Cases: base and head on two addresses (as a preview and staging), the
// app started from its dev script with the port read from its ready line,
// a head that prints an email address (its frames are dropped), masked
// fields typed into (the frame is kept, the text isn't readable, the trace
// is dropped), and the budgets cut. UI_PROOF_RECORD=1 writes the first case's
// results.json to common/src/ui_proof/testdata, where the Rust tests read it.
import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { mkdirSync, readFileSync, writeFileSync, rmSync, existsSync, statSync, cpSync, readdirSync } from 'node:fs';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { readyPort } from './driver.mjs';

const here = dirname(fileURLToPath(import.meta.url));
const DEPS = process.env.UI_PROOF_DEPS;
if (!DEPS) throw new Error('set UI_PROOF_DEPS to a folder to install the driver\'s packages into');
const RECORD = process.env.UI_PROOF_RECORD === '1';
const golden = JSON.parse(readFileSync(join(here, 'fixture', 'config.shop.json'), 'utf8'));
const PLAYWRIGHT = process.env.UI_PROOF_PLAYWRIGHT || '1.49.1';
const PACKAGES = ['tesseract.js@7.0.0', '@tesseract.js-data/eng@1.0.0', '@ffmpeg-installer/ffmpeg@1.1.0'];

function install() {
  mkdirSync(DEPS, { recursive: true });
  if (!existsSync(join(DEPS, 'node_modules', 'playwright'))) {
    spawnSync('bash', ['-c', `npm init -y >/dev/null 2>&1; npm i --no-save --no-audit --no-fund playwright@${PLAYWRIGHT} ${PACKAGES.join(' ')}`], { cwd: DEPS, stdio: 'inherit' });
    spawnSync('npx', ['--no-install', 'playwright', 'install', 'chromium'], { cwd: DEPS, stdio: 'inherit' });
  }
  cpSync(join(here, 'driver.mjs'), join(DEPS, 'driver.mjs'));
}

const children = [];
function serve(variant, cwd = join(here, 'fixture', 'shop')) {
  return new Promise((resolve, reject) => {
    const c = spawn('node', ['server.mjs'], { cwd, env: { ...process.env, VARIANT: variant }, stdio: ['ignore', 'pipe', 'inherit'] });
    children.push(c);
    c.stdout.on('data', (b) => { for (const l of b.toString().split('\n')) { const p = readyPort(l); if (p) resolve(`http://localhost:${p}`); } });
    c.on('exit', () => reject(new Error(`the ${variant} shop stopped`)));
  });
}

function drive(cfg, bundle, name) {
  const out = join(DEPS, 'out', name);
  const media = join(DEPS, 'media', name);
  rmSync(out, { recursive: true, force: true });
  mkdirSync(out, { recursive: true });
  writeFileSync(join(out, 'config.json'), JSON.stringify({ ...cfg, base_ref: 'main' }));
  const r = spawnSync('node', ['driver.mjs'], {
    cwd: DEPS,
    env: { ...process.env, CODERHELM_OUT: out, UI_PROOF_CONFIG: join(out, 'config.json'), UI_PROOF_MEDIA: media, GH_TOKEN: JSON.stringify(bundle) },
    encoding: 'utf8',
    timeout: 15 * 60 * 1000,
  });
  if (r.status !== 0) console.error(r.stdout, r.stderr);
  const results = JSON.parse(readFileSync(join(out, 'results.json'), 'utf8'));
  const parts = readdirSync(out).filter((f) => f.startsWith('media.b64.')).sort();
  return { results, out, media, parts };
}

const sides = (head, base) => golden.sides.map((s) => ({ ...s, url: s.name === 'head' ? head : base, access: false }));
const leg = (r, i, side) => r.scenarios[i].sides[side];

test.before(install);
test.after(() => { for (const c of children) { try { c.kill(); } catch {} } });

test('base and head as a preview and staging: the change shows, frames, video, GIF kept; the typed password keeps the trace in', async () => {
  const [head, base] = await Promise.all([serve('head'), serve('base')]);
  const cfg = { ...golden, access_kind: 'none', sides: sides(head, base) };
  const { results, media, parts } = drive(cfg, { held: ['bypass-7f3a9c'] }, 'preview');
  assert.ok(!results.error, results.error);
  // The cart: one total line on the head, two on the base.
  const cartHead = leg(results, 0, 'head');
  const cartBase = leg(results, 0, 'base');
  assert.ok(cartHead.assertions.every((a) => a.passed === true), JSON.stringify(cartHead));
  assert.equal(cartBase.assertions.at(-1).passed, false, JSON.stringify(cartBase));
  for (const a of cartHead.assertions) {
    assert.ok(a.desktop && existsSync(join(media, a.desktop)), `desktop frame of ${a.says}`);
    assert.ok(a.phone && existsSync(join(media, a.phone)), `phone frame of ${a.says}`);
  }
  assert.ok(cartHead.video.endsWith('.mp4') && existsSync(join(media, cartHead.video)));
  assert.ok(cartHead.gif.endsWith('.gif'));
  assert.ok(statSync(join(media, cartHead.gif)).size <= golden.gif.max_bytes);
  assert.ok(cartHead.trace.endsWith('trace.zip'));
  // Checkout: Place order works on the head only.
  assert.ok(leg(results, 1, 'head').assertions.every((a) => a.passed === true));
  assert.equal(leg(results, 1, 'base').assertions[0].passed, false);
  // The password typed into a masked field is in the trace's actions, so
  // the trace never leaves; that is said.
  assert.equal(leg(results, 1, 'head').trace, '');
  assert.ok(results.dropped.some((d) => d.includes('trace') && d.includes('masked field')), JSON.stringify(results.dropped));
  assert.ok(parts.length >= 1, 'the media came back in parts');
  if (RECORD) {
    writeFileSync(join(here, '..', '..', 'common', 'src', 'ui_proof', 'testdata', 'results.json'), JSON.stringify(results, null, 2) + '\n');
    writeFileSync(join(DEPS, 'recorded-media.txt'), media);
  }
});

test('masked fields typed into: the frame is kept and what was typed is not readable in it', async () => {
  const [head, base] = await Promise.all([serve('head'), serve('base')]);
  const sc = {
    criterion: 'The checkout form takes a gift note',
    page: '/checkout',
    steps: [
      { do: 'goto', path: '/checkout' },
      { do: 'fill', target: { by: 'label', text: 'Password' }, value: 'made-up-pass-1' },
      { do: 'fill', target: { by: 'label', text: 'Gift note' }, value: 'Leave it with (555) 010-0199' },
      { do: 'expect', target: { by: 'role', role: 'button', name: 'Place order' }, says: 'The form is ready to send' },
    ],
  };
  const cfg = { ...golden, access_kind: 'none', scenarios: [sc], sides: sides(head, base) };
  const { results, media } = drive(cfg, { held: [] }, 'masked');
  const a = leg(results, 0, 'head').assertions[0];
  assert.equal(a.passed, true);
  // A phone number typed into a [data-private] field would drop the frame
  // if it showed; it is masked, so the frame is kept.
  assert.ok(a.desktop && existsSync(join(media, a.desktop)), JSON.stringify(results.dropped));
  const tess = await import(join(DEPS, 'node_modules', 'tesseract.js', 'src', 'index.js'));
  const createWorker = tess.createWorker || tess.default.createWorker;
  const w = await createWorker('eng', 1, { langPath: join(DEPS, 'node_modules', '@tesseract.js-data', 'eng', '4.0.0_best_int'), gzip: true, cacheMethod: 'none' });
  // The frame cut to the button and the whole page: neither shows what was typed.
  assert.ok(a.desktop_full && existsSync(join(media, a.desktop_full)));
  const crop = (await w.recognize(join(media, a.desktop))).data.text;
  const text = (await w.recognize(join(media, a.desktop_full))).data.text;
  await w.terminate();
  // The page still reads as a page: its heading and button are there.
  assert.ok(text.includes('Checkout') && (text.includes('Place order') || crop.includes('Place order')), text);
  for (const t of [crop, text]) assert.ok(!t.includes('010-0199') && !t.includes('Leave it'), t);
});

test('a head that prints an email address: its frames, video and GIF are dropped and named', async () => {
  const [head, base] = await Promise.all([serve('leak'), serve('base')]);
  const cfg = { ...golden, access_kind: 'none', scenarios: [golden.scenarios[0]], sides: sides(head, base) };
  const { results, media } = drive(cfg, { held: [] }, 'leak');
  const h = leg(results, 0, 'head');
  assert.ok(h.assertions.every((a) => a.passed === true));
  // Every whole page showed the address: dropped. A frame cut to an element
  // away from it is kept, and the OCR found nothing in it.
  assert.ok(h.assertions.every((a) => a.desktop_full === '' && a.phone_full === ''), JSON.stringify(h.assertions));
  assert.equal(h.video, '');
  assert.equal(h.gif, '');
  assert.ok(results.dropped.some((d) => d.includes('email address')), JSON.stringify(results.dropped));
  assert.ok(!readdirSync(join(media, 's0', 'head')).some((f) => f.endsWith('-full.png') || f.endsWith('.mp4') || f.endsWith('.gif')));
  // The base never printed it: its frames stay.
  assert.ok(leg(results, 0, 'base').assertions.some((a) => a.desktop !== ''));
});

test('the app started from its dev script: the port is read from its ready line', () => {
  const src = join(DEPS, 'src');
  rmSync(src, { recursive: true, force: true });
  for (const v of ['head', 'base']) {
    const d = join(src, v, 'shop');
    mkdirSync(d, { recursive: true });
    cpSync(join(here, 'fixture', 'shop'), d, { recursive: true });
    writeFileSync(join(d, 'variant.txt'), v);
    spawnSync('tar', ['czf', join(src, `${v}.tgz`), '-C', join(src, v), 'shop']);
  }
  const local = (source) => ({ dir: '', script: 'dev', manager: 'npm', source });
  const cfg = {
    ...golden,
    access_kind: 'none',
    sides: golden.sides.map((s) => ({ ...s, url: '', how: 'none', access: false, why: 'no preview for this head', local: local(s.name) })),
  };
  const { results } = drive(cfg, { held: [], sources: { head: `file://${join(src, 'head.tgz')}`, base: `file://${join(src, 'base.tgz')}` } }, 'local');
  assert.equal(results.sides.head.how, 'local_app', JSON.stringify(results.sides));
  assert.match(results.sides.head.local, /^npm run dev, port \d+$/);
  assert.ok(leg(results, 0, 'head').assertions.every((a) => a.passed === true));
  assert.equal(leg(results, 0, 'base').assertions.at(-1).passed, false);
});

test('budgets: a side that runs out says so, and scenarios past the total are cut', async () => {
  const [head, base] = await Promise.all([serve('head'), serve('base')]);
  const cfg = {
    ...golden,
    access_kind: 'none',
    sides: sides(head, base),
    budget: { ...golden.budget, side_ms: 1200, step_ms: 1000, total_ms: 4000 },
  };
  const { results } = drive(cfg, { held: [] }, 'budget');
  const all = results.scenarios.flatMap((s) => Object.values(s.sides));
  assert.ok(all.some((l) => (l.assertions || []).some((a) => a.passed === null && /budget/.test(a.error)) || /budget/.test(l.why)), JSON.stringify(results.scenarios));
  assert.ok(results.cut.some((c) => /budget/.test(c)), JSON.stringify(results.cut));
});
