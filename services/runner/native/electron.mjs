// CoderHelm's desktop proof driver: runs each scenario on an Electron app's
// window with Playwright's Electron support, on the change (head) and on the
// base, and writes `results.json` in the web driver's shape
// (`common::ui_proof::driver::read` reads both).
//
// The runner writes `config.json` beside this file:
//   { scenarios, sides: [{ name, dir, entry, why }], masks, budget, size }
// and runs `node electron.mjs` with CoderHelm's own pinned Playwright in the
// folder's node_modules. The app's own Electron comes from the side's folder
// (its `node_modules/electron`). The model never drives the window and
// nothing it wrote runs as code: each step is one of the scenario's kinds,
// found through the accessibility tree only. The runner reads every frame
// and the video afterwards (OCR) before anything leaves the Mac.

import { createRequire } from 'node:module';
import { mkdirSync, writeFileSync, readFileSync, renameSync, rmSync, readdirSync, existsSync } from 'node:fs';
import { join, dirname } from 'node:path';
import { spawnSync } from 'node:child_process';

const now = () => Date.now();
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function locate(page, t) {
  switch (t.by) {
    case 'role': {
      const o = {};
      if (t.name) { o.name = t.name; o.exact = !!t.exact; }
      return page.getByRole(t.role, o);
    }
    case 'label': return page.getByLabel(t.text);
    case 'text': return page.getByText(t.text);
    case 'placeholder': return page.getByPlaceholder(t.text);
    case 'alt_text': return page.getByAltText(t.text);
    case 'title': return page.getByTitle(t.text);
    default: throw new Error(`unknown locator ${t.by}`);
  }
}

async function poll(check, timeout) {
  const end = now() + timeout;
  let last = '';
  for (;;) {
    try {
      const r = await check();
      if (r === true) return;
      last = r || last;
    } catch (e) { last = String(e.message || e).split('\n')[0]; }
    if (now() >= end) throw new Error(last || `not true in ${Math.round(timeout / 1000)} s`);
    await sleep(200);
  }
}

/** Runs one step; throws with a one-line reason when it fails. A path other
 *  than `/` can't be opened in a desktop window: it is said in `notes`. */
async function step(page, s, timeout, notes) {
  switch (s.do) {
    case 'goto':
      if (s.path !== '/') notes.push(`a desktop app has no address, so \`${s.path}\` was reached from its first window`);
      return page.waitForLoadState('domcontentloaded', { timeout });
    case 'click': return locate(page, s.target).first().click({ timeout });
    case 'fill': return locate(page, s.target).first().fill(s.value, { timeout });
    case 'select': {
      const l = locate(page, s.target).first();
      try { await l.selectOption({ label: s.option }, { timeout }); } catch { await l.selectOption(s.option, { timeout }); }
      return;
    }
    case 'check': return locate(page, s.target).first().check({ timeout });
    case 'press': return page.keyboard.press(s.key === 'Space' ? ' ' : s.key);
    case 'expect': {
      const l = locate(page, s.target);
      if ((s.state || 'visible') === 'hidden') {
        await poll(async () => ((await l.count()) === 0 || !(await l.first().isVisible())) || 'it is still visible', timeout);
        return;
      }
      await l.first().waitFor({ state: 'visible', timeout });
      if (s.text) {
        await poll(async () => {
          const n = await l.count();
          for (let i = 0; i < Math.min(n, 20); i++) {
            const txt = (await l.nth(i).innerText().catch(() => '')) || (await l.nth(i).inputValue().catch(() => ''));
            if (txt.includes(s.text)) return true;
          }
          return `no match holds "${s.text}"`;
        }, timeout);
      }
      return;
    }
    case 'expect_url': throw new Error('a desktop app has no address to check');
    default: throw new Error(`unknown step ${s.do}`);
  }
}

/** The element an assertion is about, as a person would look for it: the
 *  target itself; for a text not found, the longest start of it that is
 *  (the total's "$47.00" when "$47.00 with shipping" isn't there). */
async function targetOf(page, t) {
  if (!t) return null;
  const first = locate(page, t).first();
  if (await first.isVisible().catch(() => false)) return first;
  if (t.by === 'text' && t.text) {
    const words = t.text.split(/\s+/);
    for (let n = words.length - 1; n >= 1; n--) {
      const l = page.getByText(words.slice(0, n).join(' ')).first();
      if (await l.isVisible().catch(() => false)) return l;
    }
  }
  return null;
}

/** The region around an element worth showing: its closest landmark (a
 *  section, an aside, a form, a dialog, a labelled region) when that is
 *  smaller than most of the window, else the element. */
async function regionOf(page, el) {
  const box = await el.evaluate((node) => {
    const pick = node.closest('aside, section, form, dialog, [role=region], [role=dialog], [aria-label], article, li, tr') || node;
    const r = pick.getBoundingClientRect();
    return { x: r.x, y: r.y, width: r.width, height: r.height };
  }).catch(() => null);
  const vp = page.viewportSize() || { width: 1280, height: 800 };
  if (box && box.width * box.height < 0.6 * vp.width * vp.height) return box;
  return el.boundingBox({ timeout: 1000 }).catch(() => null);
}

/** The assertion's frames: the window cut to what it checks (its region,
 *  else the last region an assertion showed, else the window's content)
 *  and the whole window. Answers the region it used, for the next one. */
async function frames(page, s, dir, name, masks, last) {
  const out = {};
  const opts = { mask: masks.map((m) => page.locator(m)), maskColor: '#1f2937', animations: 'disabled' };
  const full = `${name}-full.png`;
  if (await page.screenshot({ path: join(dir, full), ...opts }).then(() => true, () => false)) out.full = full;
  const el = await targetOf(page, s.target);
  let box = el ? await regionOf(page, el) : null;
  if (!box) box = last;
  const vp = page.viewportSize() || { width: 1280, height: 800 };
  if (box) {
    out.region = box;
    const pad = 24;
    const x = Math.max(0, Math.floor(box.x - pad));
    const y = Math.max(0, Math.floor(box.y - pad));
    const width = Math.min(vp.width - x, Math.ceil(box.width + 2 * pad));
    const height = Math.min(vp.height - y, Math.ceil(box.height + 2 * pad));
    const cut = `${name}.png`;
    if (width > 40 && height > 40 && await page.screenshot({ path: join(dir, cut), clip: { x, y, width, height }, ...opts }).then(() => true, () => false)) out.cut = cut;
  }
  if (!out.cut && out.full) out.cut = out.full;
  return out;
}

function maskCss(selectors) {
  const list = selectors.join(',\n');
  const paint = 'background: #1f2937 !important; color: transparent !important; -webkit-text-fill-color: transparent !important; caret-color: transparent !important;';
  return `${list} { ${paint} }`;
}

function ffmpeg() {
  try { return createRequire(join(process.cwd(), 'package.json'))('@ffmpeg-installer/ffmpeg').path; } catch { return ''; }
}

async function runLeg(electron, cfg, sc, side, sidx) {
  const dir = join(process.cwd(), 'media', `s${sidx}`, side.name);
  mkdirSync(dir, { recursive: true });
  const prefix = `s${sidx}/${side.name}`;
  const started = now();
  const leg = { ran: false, why: '', assertions: [], video: '', gif: '', trace: '', console_errors: [], failed_requests: [], secs: 0 };
  const says = sc.steps.filter((s) => s.do === 'expect' || s.do === 'expect_url').map((s) => s.says);
  if (side.why && !side.entry) {
    leg.why = side.why;
    leg.assertions = says.map((x) => ({ says: x, passed: null, error: side.why, desktop: '', phone: '' }));
    return leg;
  }
  let app;
  let launchedAt = now();
  const notes = [];
  try {
    const req = createRequire(join(side.dir, 'package.json'));
    const exe = req('electron');
    // The app keeps its data in the leg's own folder, never the person's
    // (`--user-data-dir`), and never asks the keychain.
    const userData = join(process.cwd(), 'userdata', `s${sidx}-${side.name}`);
    launchedAt = now();
    app = await electron.launch({
      executablePath: typeof exe === 'string' ? exe : undefined,
      // In the cloud sandbox (Linux, as root, under xvfb) Chromium's own
      // sandbox can't start; the container is the sandbox there.
      args: [...(process.platform === 'linux' ? ['--no-sandbox'] : []), '--use-mock-keychain', '--password-store=basic', `--user-data-dir=${userData}`, side.entry],
      cwd: side.dir,
      env: { ...process.env, ELECTRON_DISABLE_SECURITY_WARNINGS: '1' },
      recordVideo: { dir: join(dir, 'raw'), size: { width: cfg.size[0], height: cfg.size[1] } },
      timeout: 30000,
    });
  } catch (e) {
    leg.why = `the app didn't open (${String(e.message || e).split('\n')[0]})`;
    leg.assertions = says.map((x) => ({ says: x, passed: null, error: leg.why, desktop: '', phone: '' }));
    return leg;
  }
  let page;
  try {
    page = await app.firstWindow({ timeout: 30000 });
  } catch (e) {
    await app.close().catch(() => {});
    leg.why = `the app opened no window (${String(e.message || e).split('\n')[0]})`;
    leg.assertions = says.map((x) => ({ says: x, passed: null, error: leg.why, desktop: '', phone: '' }));
    return leg;
  }
  await page.setViewportSize({ width: cfg.size[0], height: cfg.size[1] }).catch(() => {});
  page.on('console', (m) => { if (m.type() === 'error' && leg.console_errors.length < 20) leg.console_errors.push(m.text().slice(0, 300)); });
  // The masks, on this page and every page the window opens after it; the
  // video is kept from the moment they are painted.
  const css = maskCss(cfg.masks);
  await app.context().addInitScript((c) => {
    const add = () => { const st = document.createElement('style'); st.textContent = c; (document.head || document.documentElement).appendChild(st); };
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', add); else add();
  }, css).catch(() => {});
  await page.addStyleTag({ content: css }).catch(() => {});
  await page.waitForTimeout(300);
  const maskedAt = (now() - launchedAt) / 1000;
  const traced = await app.context().tracing.start({ screenshots: true, snapshots: true }).then(() => true, () => false);
  leg.ran = true;
  const end = started + cfg.budget.side_ms;
  let failed = '';
  let a = 0;
  let lastRegion = null;
  for (const s of sc.steps) {
    const isA = s.do === 'expect' || s.do === 'expect_url';
    if (failed || now() > end) {
      if (isA) leg.assertions.push({ says: s.says, passed: null, error: failed ? 'an earlier step failed' : 'the side\'s time ran out', desktop: '', phone: '' });
      if (isA) a++;
      continue;
    }
    const timeout = Math.max(1000, Math.min(cfg.budget.step_ms, end - now()));
    try {
      await step(page, s, timeout, notes);
      if (isA) {
        const f = await frames(page, s, dir, `a${a}`, cfg.masks, lastRegion);
        if (f.region) lastRegion = f.region;
        leg.assertions.push({ says: s.says, passed: true, error: '', desktop: f.cut ? `${prefix}/${f.cut}` : '', desktop_full: f.full ? `${prefix}/${f.full}` : '', phone: '' });
      }
    } catch (e) {
      const err = String(e.message || e).split('\n')[0].slice(0, 300);
      if (isA) {
        const f = await frames(page, s, dir, `a${a}-failed`, cfg.masks, lastRegion);
        leg.assertions.push({ says: s.says, passed: s.do === 'expect_url' ? null : false, error: err, desktop: f.cut ? `${prefix}/${f.cut}` : '', desktop_full: f.full ? `${prefix}/${f.full}` : '', phone: '' });
        if (s.do === 'expect_url') { a++; continue; }
      }
      failed = err;
    }
    if (isA) a++;
  }
  // A moment on the last screen, so the video ends where the proof did.
  await page.waitForTimeout(1200).catch(() => {});
  const video = page.video();
  if (traced) {
    const ok = await app.context().tracing.stop({ path: join(dir, 'trace.zip') }).then(() => true, () => false);
    if (ok) leg.trace = `${prefix}/trace.zip`;
  }
  await app.close().catch(() => {});
  try {
    const raw = video ? await video.path() : '';
    const bin = ffmpeg();
    if (raw && bin) {
      const r = spawnSync(bin, ['-hide_banner', '-loglevel', 'error', '-y', '-ss', maskedAt.toFixed(2), '-i', raw, '-c:v', 'libx264', '-pix_fmt', 'yuv420p', '-movflags', '+faststart', '-preset', 'veryfast', '-crf', '30', join(dir, 'video.mp4')], { timeout: 120000 });
      if (r.status === 0) leg.video = `${prefix}/video.mp4`;
    } else if (raw) {
      renameSync(raw, join(dir, 'video.webm'));
      leg.video = `${prefix}/video.webm`;
    }
  } catch {}
  try { rmSync(join(process.cwd(), 'userdata', `s${sidx}-${side.name}`), { recursive: true, force: true }); rmSync(join(dir, 'raw'), { recursive: true, force: true }); } catch {}
  if (notes.length) leg.why = notes.join('; ');
  leg.secs = (now() - started) / 1000;
  return leg;
}

// ── in the cloud sandbox ──────────────────────────────────────────────────
// With CODERHELM_OUT set the driver runs in CoderHelm's sandbox (Linux,
// under xvfb): each side's source comes from a one-time address in the
// secret (GH_TOKEN), its packages are installed from its lockfile, every
// frame and video is read by OCR (tesseract.js) before anything is written
// out, and the media leaves as base64 parts, as the web driver's does.

const EMAIL = /[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}/g;
const PHONE = /(?:\+\d{1,3}[ .-]?(?:\(?\d{1,4}\)?[ .-]?){2,5}\d{2,4})|(?:\(\d{3}\)[ .-]?\d{3}[ .-]\d{4})|(?:\b\d{3}[.-]\d{3}[.-]\d{4}\b)/;
const RESERVED = ['example.com', 'example.org', 'example.net', '.example', '.test', '.invalid', '.localhost'];

/** Why a frame's text must not leave, or ''. The runner's rules. */
export function hitsIn(text, held) {
  const squeezed = text.replace(/\s+/g, '');
  if (held.some((h) => h && (text.includes(h) || squeezed.includes(h)))) return 'a secret CoderHelm holds for the repository showed';
  for (const m of text.match(EMAIL) || []) {
    const d = m.split('@').pop().toLowerCase();
    if (!RESERVED.some((r) => (r.startsWith('.') ? d === r.slice(1) || d.endsWith(r) : d === r || d.endsWith(`.${r}`)))) return 'an email address showed';
  }
  if (PHONE.test(text)) return 'a phone number showed';
  return '';
}

function sh(cmd, opts = {}) {
  return spawnSync('bash', ['-c', cmd], { encoding: 'utf8', timeout: 900000, ...opts });
}

/** Fetches and installs each side whose source came as an address. */
function fetchSides(cfg, sources) {
  for (const side of cfg.sides) {
    if (side.dir || side.why) continue;
    const src = sources[side.name];
    if (!src) { side.why = 'no source archive was handed to the sandbox'; continue; }
    const root = `/tmp/ch-desktop-${side.name}`;
    rmSync(root, { recursive: true, force: true });
    mkdirSync(root, { recursive: true });
    const got = sh(`curl -sSfL "$SRC" | tar xz -C "${root}" --strip-components=1`, { env: { ...process.env, SRC: src } });
    if (got.status !== 0) { side.why = `the source couldn't be fetched (${(got.stderr || '').split('\n')[0].slice(0, 160)})`; continue; }
    const dir = join(root, side.app_dir || '');
    const lock = existsSync(join(dir, 'pnpm-lock.yaml')) ? 'corepack enable >/dev/null 2>&1; pnpm install --frozen-lockfile'
      : existsSync(join(dir, 'yarn.lock')) ? 'corepack enable >/dev/null 2>&1; yarn install --frozen-lockfile'
      : existsSync(join(dir, 'package-lock.json')) ? 'npm ci --no-audit --no-fund --foreground-scripts' : 'npm install --no-audit --no-fund --foreground-scripts';
    const inst = sh(lock, { cwd: dir });
    if (inst.status !== 0) { side.why = `the install failed (${(inst.stderr || inst.stdout || '').trim().split('\n').pop().slice(0, 160)})`; continue; }
    const pkg = JSON.parse(readFileSync(join(dir, 'package.json'), 'utf8'));
    if (pkg.scripts && pkg.scripts.build) {
      const b = sh('npm run build', { cwd: dir });
      if (b.status !== 0) { side.why = `\`npm run build\` failed (${(b.stderr || b.stdout || '').trim().split('\n').pop().slice(0, 160)})`; continue; }
    }
    side.dir = dir;
    side.entry = join(dir, pkg.main || '.');
  }
}

async function ocrReader() {
  try {
    const req = createRequire(join(process.cwd(), 'package.json'));
    const data = join(dirname(req.resolve('@tesseract.js-data/eng/package.json')), '4.0.0_best_int');
    const tess = await import(req.resolve('tesseract.js'));
    const createWorker = tess.createWorker || (tess.default && tess.default.createWorker);
    const w = await createWorker('eng', 1, { langPath: data, gzip: true, cachePath: '/tmp/ch-tess', cacheMethod: 'none' });
    return { read: async (f) => (await w.recognize(f)).data.text || '', stop: () => w.terminate() };
  } catch (e) {
    return { error: String(e.message || e).split('\n')[0].slice(0, 160) };
  }
}

/** Every frame and video read before it leaves; what shows a held value, an
 *  email address or a phone number, or couldn't be read, is dropped and named. */
async function redactAll(out, media, held) {
  const ocr = await ocrReader();
  const drop = (rel, what, why) => { rmSync(join(media, rel), { force: true }); out.dropped.push(`${what}: ${why}`); };
  const read = async (f) => (ocr.error ? `the OCR couldn't start (${ocr.error})` : hitsIn(await ocr.read(f).catch(() => ''), held));
  for (const sc of out.scenarios) {
    for (const [side, leg] of Object.entries(sc.sides)) {
      const where = `"${sc.criterion}" on the ${side}`;
      for (const a of leg.assertions || []) {
        for (const k of ['desktop', 'desktop_full']) {
          if (a[k]) { const h = await read(join(media, a[k])); if (h) { drop(a[k], `the frame of "${a.says}" (${where})`, h); a[k] = ''; } }
        }
      }
      if (leg.video) {
        const v = join(media, leg.video);
        const d = `${v}.frames`;
        mkdirSync(d, { recursive: true });
        const bin = ffmpeg();
        const r = bin ? spawnSync(bin, ['-hide_banner', '-loglevel', 'error', '-i', v, '-vf', 'fps=1', '-frames:v', '40', join(d, '%03d.png')]) : { status: 1 };
        let hit = r.status === 0 ? '' : 'its frames couldn\'t be read';
        for (const f of r.status === 0 ? readdirSync(d).sort() : []) { if (hit) break; hit = await read(join(d, f)); }
        rmSync(d, { recursive: true, force: true });
        if (hit) { drop(leg.video, `the video of ${where}`, hit); leg.video = ''; }
      }
      if (leg.trace) {
        const z = sh(`unzip -p "${join(media, leg.trace)}" | head -c 50000000`, { maxBuffer: 64 * 1024 * 1024 });
        const hit = z.status === 0 ? z.stdout.split('\n').filter((l) => l.length < 20000).map((l) => hitsIn(l, held)).find(Boolean) || '' : 'it couldn\'t be read';
        if (hit) { drop(leg.trace, `the trace of ${where}`, hit); leg.trace = ''; }
      }
    }
  }
  if (ocr.stop) await ocr.stop().catch(() => {});
}

// Playwright can reject a page's pending navigation as the window closes;
// that is the end of a leg, never the end of the proof.
process.on('unhandledRejection', () => {});

export async function main() {
  const outDir = process.env.CODERHELM_OUT || '';
  const cfg = JSON.parse(readFileSync(process.env.UI_PROOF_CONFIG || 'config.json', 'utf8'));
  let bundle = {};
  try { bundle = JSON.parse((process.env.GH_TOKEN || '').trim() || '{}'); } catch { bundle = {}; }
  delete process.env.GH_TOKEN; delete process.env.GITHUB_TOKEN;
  const held = (bundle.held || []).filter((h) => typeof h === 'string' && h.length >= 6);
  if (outDir) fetchSides(cfg, bundle.sources || {});
  const started = now();
  const out = { sides: {}, scenarios: [], cut: [], dropped: [], secs: 0, error: '' };
  let electron;
  try {
    electron = createRequire(join(process.cwd(), 'package.json'))('playwright')._electron;
  } catch (e) {
    out.error = `Playwright isn't installed for the driver (${String(e.message || e).split('\n')[0]})`;
    writeFileSync('results.json', JSON.stringify(out, null, 2));
    return;
  }
  for (const side of cfg.sides) out.sides[side.name] = { how: side.dir ? 'desktop_app' : 'none', why: side.why || '', local: '' };
  for (const [i, sc] of cfg.scenarios.entries()) {
    const r = { criterion: sc.criterion, sides: {} };
    for (const side of cfg.sides) {
      if (now() - started > cfg.budget.total_ms) {
        r.sides[side.name] = { ran: false, why: 'the proof\'s time ran out', assertions: [] };
        out.cut.push(`"${sc.criterion}" on the ${side.name}: the proof's time ran out`);
        continue;
      }
      r.sides[side.name] = await runLeg(electron, cfg, sc, side, i);
    }
    out.scenarios.push(r);
  }
  out.secs = (now() - started) / 1000;
  if (!outDir) {
    writeFileSync('results.json', JSON.stringify(out, null, 2));
    return;
  }
  const media = join(process.cwd(), 'media');
  for (const d of existsSync(media) ? readdirSync(media, { recursive: true }) : []) {
    if (String(d).endsWith('/raw') || String(d).includes('/raw/') || String(d).endsWith('.webm')) rmSync(join(media, String(d)), { recursive: true, force: true });
  }
  await redactAll(out, media, held);
  writeFileSync(join(outDir, 'results.json'), JSON.stringify(out));
  const tar = spawnSync('tar', ['czf', '-', '-C', media, '.'], { maxBuffer: 512 * 1024 * 1024 });
  if (tar.status === 0) {
    const b64 = tar.stdout.toString('base64');
    const size = cfg.part_chars || 4800000;
    for (let i = 0, n = 0; i < b64.length; i += size, n++) writeFileSync(join(outDir, `media.b64.${String(n).padStart(3, '0')}`), b64.slice(i, i + size));
  }
}

if (process.argv[1] && process.argv[1].endsWith('electron.mjs')) {
  main().catch((e) => {
    writeFileSync(join(process.env.CODERHELM_OUT || '.', 'results.json'), JSON.stringify({ error: String(e.message || e).split('\n')[0], scenarios: [], sides: {} }));
  });
}
