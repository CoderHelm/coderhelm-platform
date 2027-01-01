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
// an email address in the page's text (painted over) and in a picture (its
// frames and video dropped), a sign-in, a page that keeps moving, masked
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
// Its own folder of browsers: an install into the shared one removes builds
// other checkouts on this machine use.
process.env.PLAYWRIGHT_BROWSERS_PATH = join(DEPS, 'browsers');
const RECORD = process.env.UI_PROOF_RECORD === '1';
const golden = JSON.parse(readFileSync(join(here, 'fixture', 'config.shop.json'), 'utf8'));
const PLAYWRIGHT = process.env.UI_PROOF_PLAYWRIGHT || '1.49.1';
const PACKAGES = ['tesseract.js@7.0.0', '@tesseract.js-data/eng@1.0.0', '@ffmpeg-installer/ffmpeg@1.1.0'];

function install() {
  mkdirSync(DEPS, { recursive: true });
  if (!existsSync(join(DEPS, 'browsers'))) {
    spawnSync('bash', ['-c', `npm init -y >/dev/null 2>&1; npm i --no-save --no-audit --no-fund --ignore-scripts playwright@${PLAYWRIGHT} ${PACKAGES.join(' ')} && chmod +x node_modules/@ffmpeg-installer/*/ffmpeg`], { cwd: DEPS, stdio: 'inherit' });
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

function drive(cfg, bundle, name, extra = {}) {
  const out = join(DEPS, 'out', name);
  const media = join(DEPS, 'media', name);
  rmSync(out, { recursive: true, force: true });
  mkdirSync(out, { recursive: true });
  writeFileSync(join(out, 'config.json'), JSON.stringify({ ...cfg, base_ref: 'main' }));
  const r = spawnSync('node', ['driver.mjs'], {
    cwd: DEPS,
    env: { ...process.env, CODERHELM_OUT: out, UI_PROOF_CONFIG: join(out, 'config.json'), UI_PROOF_MEDIA: media, GH_TOKEN: JSON.stringify(bundle), ...extra },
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

const FF = () => join(DEPS, 'node_modules', '@ffmpeg-installer', `${process.platform}-${process.arch}`, 'ffmpeg');

/** What the encoder says about a video: its length, size and chapters. */
function probe(file) {
  const t = spawnSync(FF(), ['-hide_banner', '-i', file], { encoding: 'utf8' }).stderr;
  const [, h, m, s] = t.match(/Duration: (\d+):(\d+):([\d.]+)/);
  return { secs: Number(h) * 3600 + Number(m) * 60 + Number(s), size: t.match(/Video: h264.*?, (\d+x\d+)/)?.[1], chapters: [...t.matchAll(/Chapter #0:\d+: start ([\d.]+), end ([\d.]+)[\s\S]*?title\s*: (.*)/g)].map((c) => ({ from: Number(c[1]), to: Number(c[2]), title: c[3].trim() })) };
}

async function reader() {
  const tess = await import(join(DEPS, 'node_modules', 'tesseract.js', 'src', 'index.js'));
  const createWorker = tess.createWorker || tess.default.createWorker;
  const w = await createWorker('eng', 1, { langPath: join(DEPS, 'node_modules', '@tesseract.js-data', 'eng', '4.0.0_best_int'), gzip: true, cacheMethod: 'none' });
  return { text: async (f) => (await w.recognize(f)).data.text, stop: () => w.terminate() };
}

/** Pictures of a video, `fps` a second. */
function pictures(file, fps, name) {
  const dir = join(DEPS, 'pictures', name);
  rmSync(dir, { recursive: true, force: true });
  mkdirSync(dir, { recursive: true });
  spawnSync(FF(), ['-hide_banner', '-loglevel', 'error', '-i', file, '-vf', `fps=${fps}`, join(dir, '%03d.png')]);
  return readdirSync(dir).sort().map((f) => join(dir, f));
}

test('base and head as a preview and staging: the change shows, frames kept, the marked flow filmed on both; the typed password keeps the trace in', async () => {
  const [head, base] = await Promise.all([serve('head'), serve('base')]);
  const cfg = { ...golden, access_kind: 'none', sides: sides(head, base) };
  const { results, media, parts } = drive(cfg, { held: ['bypass-7f3a9c'] }, 'preview');
  assert.ok(!results.error, results.error);
  // The cart: one total line on the head, two on the base. Not filmed.
  const cartHead = leg(results, 0, 'head');
  const cartBase = leg(results, 0, 'base');
  assert.ok(cartHead.assertions.every((a) => a.passed === true), JSON.stringify(cartHead));
  assert.equal(cartBase.assertions.at(-1).passed, false, JSON.stringify(cartBase));
  for (const a of cartHead.assertions) {
    assert.ok(a.desktop && existsSync(join(media, a.desktop)), `desktop frame of ${a.says}`);
    assert.ok(a.phone && existsSync(join(media, a.phone)), `phone frame of ${a.says}`);
  }
  assert.equal(cartHead.video, '');
  assert.ok(cartHead.trace.endsWith('trace.zip'));
  // Checkout: Place order works on the head only, and is filmed on both.
  const h = leg(results, 1, 'head');
  const b = leg(results, 1, 'base');
  assert.ok(h.assertions.every((a) => a.passed === true), JSON.stringify(h));
  assert.equal(b.assertions[0].passed, false);
  assert.equal(b.assertions[1].passed, null, 'what comes after a failed check was not checked');
  for (const l of [h, b]) {
    const file = join(media, l.video);
    assert.ok(l.video.endsWith('.mp4') && existsSync(file), JSON.stringify(results.cut));
    const p = probe(file);
    assert.equal(p.size, '1280x872');
    assert.ok(Math.abs(p.secs - l.film_secs) < 0.3 && p.secs < 25, `${p.secs} s, said ${l.film_secs}`);
    assert.ok(statSync(file).size < 3 * 1024 * 1024);
    const run = l.assertions.filter((a) => a.passed !== null);
    assert.deepEqual(p.chapters.map((c) => c.title), run.map((a) => a.says));
    run.forEach((a, i) => {
      assert.ok(Math.abs(p.chapters[i].from - a.film_from) < 0.15, 'a chapter starts where the page says');
      assert.ok(a.film_at > a.film_from && a.film_at <= p.chapters[i].to + 0.1, 'a check is inside its chapter');
    });
  }
  // The password typed into a masked field is in the trace's actions, so
  // the trace never leaves; that is said.
  assert.equal(h.trace, '');
  assert.ok(results.dropped.some((d) => d.includes('trace') && d.includes('masked field')), JSON.stringify(results.dropped));
  assert.ok(parts.length >= 1, 'the media came back in parts');
  assert.ok(!readdirSync(media, { recursive: true }).some((f) => String(f).includes('film-raw')), 'no raw picture is left');
  // Read the head's video as a person would: the steps, the result, and
  // nothing of what was typed in the masked fields.
  const w = await reader();
  let text = '';
  for (const f of pictures(join(media, h.video), 2, 'preview')) text += `${await w.text(f)}\n`;
  await w.stop();
  assert.ok(['Place order', 'Passed', 'The order is placed', 'This pull request'].every((t) => text.includes(t)), text.slice(0, 2000));
  assert.ok(!text.includes('made-up-pass-1'), 'the typed password never shows');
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
  const w = await reader();
  // The frame cut to the button and the whole page: neither shows what was typed.
  assert.ok(a.desktop_full && existsSync(join(media, a.desktop_full)));
  const crop = await w.text(join(media, a.desktop));
  const text = await w.text(join(media, a.desktop_full));
  await w.stop();
  // The page still reads as a page: its heading and button are there.
  assert.ok(text.includes('Checkout') && (text.includes('Place order') || crop.includes('Place order')), text);
  for (const t of [crop, text]) assert.ok(!t.includes('010-0199') && !t.includes('Leave it'), t);
});

const filmed = (i) => [{ ...golden.scenarios[i], film: true }];

test('an email address and a phone number in the page text are painted over, in the frames and the video, and nothing is lost', async () => {
  const [head, base] = await Promise.all([serve('leak'), serve('base')]);
  const cfg = { ...golden, access_kind: 'none', scenarios: filmed(0), words: [golden.words[0]], sides: sides(head, base) };
  const { results, media } = drive(cfg, { held: [] }, 'leak');
  const h = leg(results, 0, 'head');
  assert.ok(h.assertions.every((a) => a.passed === true && a.desktop_full && a.phone_full), JSON.stringify([h.assertions, results.dropped]));
  assert.ok(h.video, JSON.stringify([results.dropped, results.cut]));
  const w = await reader();
  let text = await w.text(join(media, h.assertions[0].desktop_full));
  assert.ok(text.includes('Questions about your order'), text);
  for (const f of pictures(join(media, h.video), 4, 'leak')) text += await w.text(f);
  await w.stop();
  assert.ok(!/shopmail|jane|0199/.test(text), text);
});

test('an email address only the OCR can find: the frames and the video that show it are dropped and named', async () => {
  const [head, base] = await Promise.all([serve('picture'), serve('base')]);
  const cfg = { ...golden, access_kind: 'none', scenarios: filmed(0), words: [golden.words[0]], sides: sides(head, base) };
  const { results, media } = drive(cfg, { held: [] }, 'picture');
  const h = leg(results, 0, 'head');
  assert.ok(h.assertions.every((a) => a.passed === true));
  assert.ok(h.assertions.every((a) => a.desktop_full === '' && a.phone_full === ''), JSON.stringify(h.assertions));
  assert.equal(h.video, '');
  assert.equal(h.film_secs, 0);
  assert.ok(results.dropped.some((d) => d.startsWith('the video of') && d.includes('email address')), JSON.stringify(results.dropped));
  assert.ok(!readdirSync(join(media, 's0', 'head')).some((f) => f.endsWith('-full.png') || f.endsWith('.mp4')));
  // The base never printed it: its frames and video stay.
  assert.ok(leg(results, 0, 'base').video);
});

const SIGN_IN = { page: '/signin', user_field: 'Work email', password_field: 'Your password', button: 'Continue', signed_in: 'Signed in as' };

test('a saved sign-in runs first, off camera; without one, a page that asks to sign in is "could not check", never "failed"', async () => {
  const site = await serve('members');
  const cfg = { ...golden, access_kind: 'none', scenarios: filmed(1), words: [golden.words[1]], sides: sides(site, site), sign_in: SIGN_IN };
  const account = { user: 'tester@shopmail.io', password: 'made-up-pass-9' };
  const { results, media } = drive(cfg, { held: [], account }, 'members');
  const h = leg(results, 0, 'head');
  assert.ok(h.assertions.every((a) => a.passed === true), JSON.stringify([h, results.sides]));
  assert.ok(h.video, JSON.stringify([results.dropped, results.cut]));
  assert.equal(h.trace, '', 'no trace of a run that is signed in');
  const w = await reader();
  let text = '';
  for (const f of pictures(join(media, h.video), 2, 'members')) text += await w.text(f);
  await w.stop();
  assert.ok(!/Your password|Work email/.test(text), 'the sign-in is not in the video');
  assert.ok(!/shopmail/.test(text), 'the test account\'s address is painted over like any other');
  assert.ok(!JSON.stringify(results).includes(account.password));
  // The wrong password: said, and every check is "could not check".
  const wrong = drive(cfg, { held: [], account: { ...account, password: 'not-the-password' } }, 'members-wrong').results;
  assert.match(leg(wrong, 0, 'head').why, /saved sign-in didn't work/);
  assert.ok(!JSON.stringify(wrong).includes('not-the-password'));
  // None saved.
  const none = drive({ ...cfg, sign_in: null }, { held: [] }, 'members-none').results;
  const n = leg(none, 0, 'head');
  assert.ok(n.assertions.every((a) => a.passed === null), JSON.stringify(n));
  assert.match(n.why, /asked to sign in/);
});

test('a page that keeps moving while it loads is played faster, not shown in full', async () => {
  const [head, base] = await Promise.all([serve('busy'), serve('base')]);
  const cfg = { ...golden, access_kind: 'none', scenarios: filmed(1), words: [golden.words[1]], sides: sides(head, base) };
  const { results, media } = drive(cfg, { held: [] }, 'busy');
  const h = leg(results, 0, 'head');
  assert.ok(h.assertions.every((a) => a.passed === true), JSON.stringify(h));
  assert.ok(h.secs > 11 && probe(join(media, h.video)).secs < 19, `${h.secs} s of run, ${h.film_secs} s of video`);
});

test('the app started from its dev script: the port is read from its ready line, and a limited network never stands in its way', () => {
  const src = join(DEPS, 'src');
  rmSync(src, { recursive: true, force: true });
  for (const v of ['head', 'base']) {
    const d = join(src, v, 'shop');
    mkdirSync(d, { recursive: true });
    cpSync(join(here, 'fixture', 'shop'), d, { recursive: true });
    writeFileSync(join(d, 'variant.txt'), v);
    spawnSync('tar', ['czf', join(src, `${v}.tgz`), '-C', join(src, v), 'shop']);
  }
  // A proxy that answers nothing: what the sandbox starts itself must be
  // reached without it.
  const NOWHERE = 'http://127.0.0.1:9';
  const local = (source) => ({ dir: '', script: 'dev', manager: 'npm', source });
  const cfg = {
    ...golden,
    access_kind: 'none',
    sides: golden.sides.map((s) => ({ ...s, url: '', how: 'none', access: false, why: 'no preview for this head', local: local(s.name) })),
  };
  const { results } = drive(cfg, { held: [], sources: { head: `file://${join(src, 'head.tgz')}`, base: `file://${join(src, 'base.tgz')}` } }, 'local', { HTTP_PROXY: NOWHERE, HTTPS_PROXY: NOWHERE });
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
