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
import { mkdirSync, writeFileSync, readFileSync, renameSync, rmSync } from 'node:fs';
import { join } from 'node:path';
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
        const shot = `a${a}.png`;
        await page.screenshot({ path: join(dir, shot), mask: cfg.masks.map((m) => page.locator(m)), animations: 'disabled' });
        leg.assertions.push({ says: s.says, passed: true, error: '', desktop: `${prefix}/${shot}`, phone: '' });
      }
    } catch (e) {
      const err = String(e.message || e).split('\n')[0].slice(0, 300);
      if (isA) {
        const shot = `a${a}-failed.png`;
        const ok = await page.screenshot({ path: join(dir, shot), mask: cfg.masks.map((m) => page.locator(m)) }).then(() => true, () => false);
        leg.assertions.push({ says: s.says, passed: s.do === 'expect_url' ? null : false, error: err, desktop: ok ? `${prefix}/${shot}` : '', phone: '' });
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

// Playwright can reject a page's pending navigation as the window closes;
// that is the end of a leg, never the end of the proof.
process.on('unhandledRejection', () => {});

export async function main() {
  const cfg = JSON.parse(readFileSync('config.json', 'utf8'));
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
  for (const side of cfg.sides) out.sides[side.name] = { how: 'desktop_app', why: side.why || '', local: '' };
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
  writeFileSync('results.json', JSON.stringify(out, null, 2));
}

if (process.argv[1] && process.argv[1].endsWith('electron.mjs')) {
  main().catch((e) => {
    writeFileSync('results.json', JSON.stringify({ error: String(e.message || e).split('\n')[0], scenarios: [], sides: {} }));
  });
}
