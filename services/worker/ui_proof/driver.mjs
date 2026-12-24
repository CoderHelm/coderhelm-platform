// CoderHelm's UI proof driver. It runs in the sandbox with CoderHelm's own
// pinned Playwright and Chromium (never the repository's), from two files
// the worker packs next to it:
//
// - config.json: the scenarios (data the model wrote, checked by
//   `common::ui_proof::scenario::check`), the two sides (head and base) and
//   how each is reached, the masks, the OCR patterns and the budgets;
// - the one-time secret (GH_TOKEN, the channel every sandbox script's secret
//   takes), JSON: the preview's access, the secret values to look for, and
//   the source archives' addresses when an app is started here. It is read
//   once and removed from the environment.
//
// A scenario is never run as code: each step is one of a few kinds, and each
// locator is built here from its fields through the accessibility tree
// (getByRole, getByLabel, ...). Every address is a path on the side's own
// host.
//
// What it writes to $CODERHELM_OUT: results.json (per scenario and side,
// every assertion's result, its frames, the video, the GIF, the trace, the
// console errors and failed requests; what a budget cut; what the redaction
// dropped) and the media as a base64 tar.gz in numbered parts
// (media.b64.000, ...). Nothing leaves before the redaction: masks on every
// page and frame, then OCR over every frame, video and GIF; a frame that
// still shows a held secret, an email address or a phone number is dropped
// and named.

import { readFileSync, writeFileSync, mkdirSync, existsSync, statSync, readdirSync, rmSync } from 'node:fs';
import { spawn, spawnSync } from 'node:child_process';
import { join, dirname } from 'node:path';
import { createRequire } from 'node:module';
import zlib from 'node:zlib';

const now = () => Date.now();
// The secret values, once read: every line written out is scrubbed of them.
let HELD = [];
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ── helpers (exported for driver.test.mjs) ─────────────────────────────────

const ANSI = /\u001b\[[0-9;]*[A-Za-z]/g;

/** The port a dev server's ready line names, or 0. Read from what the
 *  server prints (Vite's "Local: http://localhost:5173/", Next's "- Local:
 *  http://localhost:3000", "listening on port 8080"), never guessed. */
export function readyPort(line) {
  const t = String(line).replace(ANSI, '');
  const ways = [
    /https?:\/\/(?:localhost|127\.0\.0\.1|0\.0\.0\.0|\[::1?\]|\[::\]):(\d{2,5})/i,
    /\b(?:listening|running|started|ready|serving|server)\b[^\n]*?\bport\b\D{0,3}(\d{2,5})/i,
    /\b(?:listening|running|started|ready|serving)\b\s+(?:on|at)\s+:?(\d{2,5})\b/i,
  ];
  for (const re of ways) {
    const m = t.match(re);
    if (m) {
      const p = Number(m[1]);
      if (p >= 80 && p <= 65535) return p;
    }
  }
  return 0;
}

/** Whether an email address is on a domain reserved for examples. */
export function reservedEmail(email, reserved) {
  const d = String(email).split('@').pop().toLowerCase();
  return reserved.some((r) => (r.startsWith('.') ? d === r.slice(1) || d.endsWith(r) : d === r || d.endsWith('.' + r)));
}

/** Why a frame's text makes it be dropped, or '': a held value, an email
 *  address off the example domains, a phone number. The same rules as
 *  `common::ui_proof::redact::hit`. */
export function hitsIn(text, held, patterns) {
  const t = String(text || '');
  const squeezed = t.replace(/\s+/g, '');
  if ((held || []).some((h) => h && (t.includes(h) || squeezed.includes(h)))) {
    return 'a secret CoderHelm holds for the repository still showed';
  }
  const email = new RegExp(patterns.email, 'g');
  for (const m of t.matchAll(email)) {
    if (!reservedEmail(m[0], patterns.reserved || [])) return 'an email address still showed after masking';
  }
  if (new RegExp(patterns.phone).test(t)) return 'a phone number still showed after masking';
  return '';
}

/** Blanks held values, email addresses and phone numbers out of a line
 *  (console errors, failed requests) before it is written. */
export function scrub(text, held, patterns) {
  let t = String(text || '');
  for (const h of held || []) if (h) t = t.split(h).join('***');
  t = t.replace(new RegExp(patterns.email, 'g'), (m) => (reservedEmail(m, patterns.reserved || []) ? m : '[hidden]'));
  t = t.replace(new RegExp(patterns.phone, 'g'), '[hidden]');
  return t;
}

/** A failed request's address without its query or fragment. */
export function bareUrl(u) {
  try {
    const x = new URL(u);
    return x.origin + x.pathname;
  } catch {
    return String(u).split(/[?#]/)[0];
  }
}

/** The text entries of a zip (a Playwright trace), name and content, read
 *  with node's own inflate: images are left out. */
export function zipTexts(buf) {
  const out = [];
  let eocd = -1;
  for (let i = buf.length - 22; i >= Math.max(0, buf.length - 65557); i--) {
    if (buf.readUInt32LE(i) === 0x06054b50) { eocd = i; break; }
  }
  if (eocd < 0) return out;
  const count = buf.readUInt16LE(eocd + 10);
  let at = buf.readUInt32LE(eocd + 16);
  for (let n = 0; n < count && at + 46 <= buf.length; n++) {
    if (buf.readUInt32LE(at) !== 0x02014b50) break;
    const method = buf.readUInt16LE(at + 10);
    const csize = buf.readUInt32LE(at + 20);
    const nlen = buf.readUInt16LE(at + 28);
    const xlen = buf.readUInt16LE(at + 30);
    const clen = buf.readUInt16LE(at + 32);
    const local = buf.readUInt32LE(at + 42);
    const name = buf.slice(at + 46, at + 46 + nlen).toString('utf8');
    at += 46 + nlen + xlen + clen;
    if (/\.(png|jpe?g|webp|gif|woff2?|ttf|ico)$/i.test(name)) continue;
    if (local + 30 > buf.length) continue;
    const lnlen = buf.readUInt16LE(local + 26);
    const lxlen = buf.readUInt16LE(local + 28);
    const start = local + 30 + lnlen + lxlen;
    const data = buf.slice(start, start + csize);
    try {
      const raw = method === 8 ? zlib.inflateRawSync(data) : method === 0 ? data : null;
      if (raw) out.push([name, raw.toString('utf8')]);
    } catch { /* an entry that doesn't inflate is left out */ }
  }
  return out;
}

/** The style painted on every page: masked elements become solid blocks in
 *  the video and the trace too, not only in the frames Playwright masks. */
export function maskCss(selectors) {
  const list = selectors.join(',\n');
  const inner = selectors.map((s) => `${s} *`).join(',\n');
  // Painted over, never hidden: a masked field stays one a scenario can
  // fill or click (Playwright acts only on visible elements). A light
  // hatched box with a small "hidden" label, so the page still reads as a
  // page and a reader knows something was covered.
  const label = "url(\"data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='52' height='16'><text x='0' y='12' font-family='Arial,sans-serif' font-size='11' fill='%236b7280'>hidden</text></svg>\")";
  const hatch = 'repeating-linear-gradient(135deg, #f3f4f6 0 6px, #e5e7eb 6px 12px)';
  const paint = `background: ${label} no-repeat 8px 6px, ${hatch} !important; color: transparent !important; -webkit-text-fill-color: transparent !important; caret-color: transparent !important; text-shadow: none !important; border: 1px dashed #9ca3af !important; box-shadow: none !important; outline: none !important;`;
  const clear = 'background: transparent !important; color: transparent !important; -webkit-text-fill-color: transparent !important; caret-color: transparent !important; text-shadow: none !important; border-color: transparent !important; box-shadow: none !important; outline: none !important;';
  const media = selectors.map((s) => `${s} img, ${s} svg, ${s} video, ${s} canvas, ${s} picture`).join(',\n');
  const holders = selectors.map((s) => `${s}::placeholder, ${s} *::placeholder`).join(',\n');
  return `${list} { ${paint} }\n${inner} { ${clear} }\n${media} { opacity: 0 !important; }\n${holders} { color: transparent !important; }`;
}

/** Puts the mask style into every open shadow root too, where the page's
 *  own style doesn't reach. */
async function maskShadows(page, css) {
  await page.evaluate((c) => {
    const walk = (root) => {
      for (const el of root.querySelectorAll('*')) {
        if (el.shadowRoot && !el.shadowRoot.getElementById('__coderhelm_mask')) {
          const st = document.createElement('style');
          st.id = '__coderhelm_mask';
          st.textContent = c;
          el.shadowRoot.appendChild(st);
          walk(el.shadowRoot);
        }
      }
    };
    walk(document);
  }, css).catch(() => {});
}

/** A side in a person's words: this pull request, or the base branch by name. */
export function sideWords(cfg, name) {
  return name === 'head' ? 'this pull request' : cfg.base_ref || 'the base branch';
}

/** What is left of a budget that ends at `end`, never more than `cap`. */
export function left(end, cap) {
  return Math.max(0, Math.min(cap, end - now()));
}

/** The address a step opens: a path on the side's own host, or null. */
export function joinPath(base, path) {
  try {
    const b = new URL(base);
    const u = new URL(path, b.origin + b.pathname.replace(/\/$/, '') + '/');
    // A path is taken under the side's own path (a preview served at
    // /pr-12/ keeps it) and never on another host.
    const full = new URL(b.origin + b.pathname.replace(/\/$/, '') + path);
    if (full.host !== b.host || u.host !== b.host) return null;
    return full.toString();
  } catch {
    return null;
  }
}

/** The frame's focus: `box` (the element the assertion is about, or the
 *  page's content) grown by a margin, at least `minW` by `minH`, kept
 *  inside the viewport `vw` by `vh`. Whole pixels. */
export function focusClip(box, vw, vh, margin = 32, minW = 560, minH = 160) {
  let x = box.x - margin, y = box.y - margin, w = box.width + 2 * margin, h = box.height + 2 * margin;
  if (w < minW) { x -= (minW - w) / 2; w = minW; }
  if (h < minH) { y -= (minH - h) / 2; h = minH; }
  w = Math.min(w, vw); h = Math.min(h, vh);
  x = Math.max(0, Math.min(x, vw - w)); y = Math.max(0, Math.min(y, vh - h));
  const even = (n) => Math.max(2, Math.floor(n / 2) * 2);
  return { x: Math.floor(x), y: Math.floor(y), width: even(w), height: even(h) };
}

/** Splits a base64 text into parts of at most `size` characters. */
export function parts(text, size) {
  const out = [];
  for (let i = 0; i < text.length; i += size) out.push(text.slice(i, i + size));
  return out;
}

// ── the browser ───────────────────────────────────────────────────────────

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

/** Runs one step; throws with a one-line reason when it fails. */
async function step(page, s, base, timeout, wrap = (u) => u) {
  switch (s.do) {
    case 'goto': {
      const url = joinPath(base, s.path);
      if (!url) throw new Error(`\`${s.path}\` isn't a path on the side's own host`);
      const res = await page.goto(wrap(url), { waitUntil: 'load', timeout });
      if (res && res.status() >= 400) throw new Error(`the page answered ${res.status()}`);
      await page.waitForLoadState('networkidle', { timeout: Math.min(3000, timeout) }).catch(() => {});
      return;
    }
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
    case 'expect_url':
      return poll(async () => page.url().includes(s.contains) || `the address is ${bareUrl(page.url())}`, timeout);
    default: throw new Error(`unknown step ${s.do}`);
  }
}

async function matchesMask(page, s, masks) {
  if (s.do !== 'fill' || !s.target) return false;
  try {
    return await locate(page, s.target).first().evaluate(
      (el, sels) => sels.some((x) => { try { return el.matches(x) || !!el.closest('[data-private]'); } catch { return false; } }),
      masks,
    );
  } catch { return false; }
}

function contextOptions(side, access, viewport, video) {
  const o = { viewport: { width: viewport[0], height: viewport[1] } };
  if (video) o.recordVideo = { dir: video, size: o.viewport };
  if (access.kind === 'basic' && access.secret && side.access) {
    const i = access.secret.indexOf(':');
    o.httpCredentials = { username: access.secret.slice(0, i), password: access.secret.slice(i + 1), origin: new URL(side.url).origin };
  }
  return o;
}

async function guard(context, side, access) {
  const host = new URL(side.url).host;
  const headers = {};
  if (access.kind === 'header' && access.secret && side.access) {
    for (const line of access.secret.split('\n')) {
      const i = line.indexOf(':');
      if (i > 0) headers[line.slice(0, i).trim().toLowerCase()] = line.slice(i + 1).trim();
    }
  }
  if (Object.keys(headers).length) {
    // The secret goes to the side's own host only, never to a font, a
    // script or an image another host serves.
    await context.route('**/*', (route) => {
      const req = route.request();
      let h = '';
      try { h = new URL(req.url()).host; } catch {}
      if (h === host) route.continue({ headers: { ...req.headers(), ...headers } });
      else route.continue();
    });
  }
}

function withQuery(url, side, access) {
  if (access.kind !== 'query' || !access.secret || !side.access) return url;
  return url + (url.includes('?') ? '&' : '?') + access.secret;
}

/** What an assertion's frame is about, in viewport pixels: the element it
 *  checks when it is on screen, else the page's own content (its main
 *  landmark's visible parts, never the empty space around them). */
async function focusOf(page, s) {
  if (s.do === 'expect' && (s.state || 'visible') === 'visible') {
    try {
      const l = locate(page, s.target).first();
      if (await l.isVisible()) {
        await l.scrollIntoViewIfNeeded({ timeout: 1000 }).catch(() => {});
        const b = await l.boundingBox();
        if (b && b.width > 0 && b.height > 0) return b;
      }
    } catch {}
  }
  return page.evaluate(() => {
    const root = document.querySelector('main') || document.body;
    const vw = window.innerWidth, vh = window.innerHeight;
    let x1 = vw, y1 = vh, x2 = 0, y2 = 0;
    for (const e of root.querySelectorAll('*')) {
      const r = e.getBoundingClientRect();
      if (r.width < 1 || r.height < 1 || r.bottom < 0 || r.top > vh) continue;
      if (getComputedStyle(e).visibility === 'hidden') continue;
      x1 = Math.min(x1, r.left); y1 = Math.min(y1, r.top); x2 = Math.max(x2, r.right); y2 = Math.min(vh, Math.max(y2, r.bottom));
    }
    if (x2 <= x1 || y2 <= y1) return { x: 0, y: 0, width: vw, height: vh };
    return { x: x1, y: y1, width: x2 - x1, height: y2 - y1 };
  });
}

/** One run of a scenario on one side at one width. */
async function runOnce(env, sc, side, width, legEnd, rec, dir) {
  const { browser, cfg, access, held } = env;
  const viewport = width === 'phone' ? cfg.phone : cfg.desktop;
  const videoDir = rec ? join(dir, 'video-raw') : null;
  if (videoDir) mkdirSync(videoDir, { recursive: true });
  const context = await browser.newContext(contextOptions(side, access, viewport, videoDir));
  await context.addInitScript((css) => {
    // Before the page's own scripts, and again once its head exists: the
    // style never throws into the page's console.
    const put = () => {
      const root = document.head || document.documentElement;
      if (!root || document.getElementById('__coderhelm_mask')) return;
      const s = document.createElement('style');
      s.id = '__coderhelm_mask';
      s.textContent = css;
      root.appendChild(s);
    };
    document.addEventListener('DOMContentLoaded', put);
    try { put(); } catch {}
  }, maskCss(cfg.masks));
  await guard(context, side, access);
  if (rec) await context.tracing.start({ screenshots: true, snapshots: true });
  const page = await context.newPage();
  const consoleErrors = [];
  const failed = [];
  const pat = cfg.patterns;
  page.on('console', (m) => { if (m.type() === 'error' && consoleErrors.length < 20) consoleErrors.push(scrub(m.text(), held, pat).slice(0, 300)); });
  page.on('pageerror', (e) => { if (consoleErrors.length < 20) consoleErrors.push(scrub(String(e.message || e), held, pat).slice(0, 300)); });
  page.on('requestfailed', (r) => { if (failed.length < 20) failed.push(scrub(`${r.method()} ${bareUrl(r.url())}: ${(r.failure() || {}).errorText || 'failed'}`, held, pat)); });
  page.on('response', (r) => { if (r.status() >= 400 && failed.length < 20) failed.push(scrub(`${r.request().method()} ${bareUrl(r.url())}: ${r.status()}`, held, pat)); });
  const started = now();
  const asserts = [];
  const typed = [];
  let why = '';
  let stopped = '';
  const wrap = (u) => withQuery(u, side, access);
  for (let i = 0; i < sc.steps.length; i++) {
    const s = sc.steps[i];
    const isAssert = s.do === 'expect' || s.do === 'expect_url';
    if (stopped) {
      if (isAssert) asserts.push({ says: s.says, passed: null, error: stopped });
      continue;
    }
    const t = left(legEnd, cfg.budget.step_ms);
    if (t <= 0) {
      stopped = `the ${Math.round(cfg.budget.side_ms / 1000)} second budget for this side ran out`;
      why = stopped;
      if (isAssert) asserts.push({ says: s.says, passed: null, error: stopped });
      continue;
    }
    if (await matchesMask(page, s, cfg.masks)) typed.push(s.value);
    let err = '';
    try {
      // A goto adds the query secret to its own address only.
      await step(page, s, side.url, t, wrap);
    } catch (e) {
      err = scrub(String(e.message || e).split('\n')[0], held, pat).slice(0, 300);
    }
    if (isAssert) {
      const a = { says: s.says, passed: !err, error: err, at: now() - started, frame: '', full: '', clip: null };
      const base = `a${asserts.length}-${width}`;
      const shoot = {};
      await maskShadows(page, maskCss(cfg.masks));
      try {
        await page.screenshot({ path: join(dir, `${base}-full.png`), ...shoot });
        a.full = `${base}-full.png`;
        a.clip = focusClip(await focusOf(page, s), viewport[0], viewport[1]);
        await page.screenshot({ path: join(dir, `${base}.png`), clip: a.clip, ...shoot });
        a.frame = `${base}.png`;
      } catch {}
      asserts.push(a);
      if (err) stopped = 'an earlier assertion failed';
    } else if (err) {
      stopped = `step ${i + 1} (${s.do}) failed: ${err}`;
      why = stopped;
    }
  }
  // Hold on the result for a moment, so the video ends on what was
  // checked rather than cutting off the instant it passed.
  if (rec) await sleep(Math.min(1500, left(legEnd, 1500)));
  let trace = '';
  if (rec) {
    try { await context.tracing.stop({ path: join(dir, 'trace.zip') }); trace = 'trace.zip'; } catch {}
  }
  const video = page.video();
  await context.close();
  let webm = '';
  if (video) { try { webm = await video.path(); } catch {} }
  return { asserts, consoleErrors, failed, why, trace, webm, typed, secs: (now() - started) / 1000 };
}

function ffmpegPath() {
  try {
    const req = createRequire(join(process.cwd(), 'package.json'));
    return req('@ffmpeg-installer/ffmpeg').path;
  } catch { return ''; }
}

function ff(bin, args) {
  const r = spawnSync(bin, ['-hide_banner', '-loglevel', 'error', '-y', ...args], { encoding: 'utf8', timeout: 120000 });
  return r.status === 0 ? '' : (r.stderr || 'ffmpeg failed').split('\n')[0];
}

/** The MP4 of the run and the GIF of its decisive moment (`at` ms in). */
function encode(env, leg, webm, dir, at, clip) {
  const out = {};
  const bin = env.ffmpeg;
  if (!bin || !webm) { out.why = bin ? 'no video was recorded' : 'the video encoder isn\'t installed'; return out; }
  const mp4 = join(dir, 'video.mp4');
  const e = ff(bin, ['-i', webm, '-c:v', 'libx264', '-pix_fmt', 'yuv420p', '-movflags', '+faststart', '-preset', 'veryfast', '-crf', '30', mp4]);
  if (e) { out.why = `the video couldn't be encoded (${e})`; return out; }
  out.video = 'video.mp4';
  const start = Math.max(0, at / 1000 - 4);
  const gif = join(dir, 'moment.gif');
  // Cut to what the assertion is about, as its frame is, never the whole
  // mostly empty page. GitHub shows a GIF's first frame while it loads, so
  // the GIF opens on the result (a second held at the deciding moment), then
  // plays the steps that led there.
  const crop = clip ? `crop=${clip.width}:${clip.height}:${clip.x}:${clip.y},` : '';
  const at_s = (at / 1000).toFixed(2);
  for (const [fps, width] of [[8, env.cfg.gif.width], [6, 520], [4, 400]]) {
    const look = `${crop}fps=${fps},scale='min(${width},iw)':-2:flags=lanczos,setsar=1`;
    const g = ff(bin, [
      '-ss', at_s, '-t', '1', '-i', webm,
      '-ss', start.toFixed(2), '-t', '5', '-i', webm,
      '-filter_complex', `[0:v]${look}[r];[1:v]${look}[c];[r][c]concat=n=2:v=1[v];[v]split[a][b];[a]palettegen=max_colors=128[p];[b][p]paletteuse`,
      '-loop', '0', gif,
    ]);
    if (!g && existsSync(gif) && statSync(gif).size <= env.cfg.gif.max_bytes) { out.gif = 'moment.gif'; break; }
  }
  if (!out.gif) out.gifWhy = `the GIF of the decisive moment stayed over ${Math.round(env.cfg.gif.max_bytes / 1048576)} MB`;
  return out;
}

/** One scenario on one side: the desktop run with its video and trace,
 *  then the phone-width run for its frames, both inside the side's budget. */
async function runLeg(env, sc, side, sidx, totalEnd) {
  const { cfg } = env;
  const dir = join(env.media, `s${sidx}`, side.name);
  mkdirSync(dir, { recursive: true });
  const legEnd = Math.min(now() + cfg.budget.side_ms, totalEnd);
  const leg = { ran: true, why: '', assertions: [], video: '', gif: '', trace: '', console_errors: [], failed_requests: [], secs: 0 };
  let d;
  try {
    d = await runOnce(env, sc, side, 'desktop', legEnd, true, dir);
  } catch (e) {
    return { ...leg, ran: false, why: `the browser couldn't run it (${scrub(String(e.message || e).split('\n')[0], env.held, cfg.patterns).slice(0, 200)})` };
  }
  leg.why = d.why;
  leg.console_errors = d.consoleErrors;
  leg.failed_requests = d.failed;
  leg.secs = d.secs;
  env.typed.push(...d.typed);
  const rel = (f) => (f ? `s${sidx}/${side.name}/${f}` : '');
  leg.assertions = d.asserts.map((a) => ({ says: a.says, passed: a.passed, error: a.error || '', desktop: rel(a.frame), desktop_full: rel(a.full), phone: '', phone_full: '', phone_passed: null, dropped: '' }));
  if (d.trace) {
    const size = statSync(join(dir, d.trace)).size;
    if (size > cfg.trace_max) {
      rmSync(join(dir, d.trace));
      env.cut.push(`the trace of "${sc.criterion}" on ${sideWords(cfg, side.name)} was ${Math.round(size / 1048576)} MB, over the ${Math.round(cfg.trace_max / 1048576)} MB kept`);
    } else leg.trace = rel(d.trace);
  }
  const decisive = d.asserts.find((a) => a.passed === false) || d.asserts[d.asserts.length - 1];
  const enc = encode(env, leg, d.webm, dir, decisive ? decisive.at : 0, decisive && decisive.clip);
  leg.video = rel(enc.video);
  leg.gif = side.name === 'head' ? rel(enc.gif) : '';
  if (side.name === 'base' && enc.gif) rmSync(join(dir, enc.gif));
  if (enc.why) env.cut.push(`no video of "${sc.criterion}" on ${sideWords(cfg, side.name)}: ${enc.why}`);
  if (side.name === 'head' && enc.gifWhy) env.cut.push(`no GIF of "${sc.criterion}": ${enc.gifWhy}`);
  // The phone-width frames, in what is left of the side's budget.
  if (left(legEnd, cfg.budget.side_ms) > 2000) {
    try {
      const p = await runOnce(env, sc, side, 'phone', legEnd, false, dir);
      p.asserts.forEach((a, i) => {
        if (leg.assertions[i]) {
          leg.assertions[i].phone = rel(a.frame);
          leg.assertions[i].phone_full = rel(a.full);
          leg.assertions[i].phone_passed = a.passed;
        }
      });
      env.typed.push(...p.typed);
    } catch (e) {
      env.cut.push(`no phone frames of "${sc.criterion}" on ${sideWords(cfg, side.name)}: ${String(e.message || e).split('\n')[0].slice(0, 160)}`);
    }
  } else if (leg.assertions.length) {
    env.cut.push(`no phone frames of "${sc.criterion}" on ${sideWords(cfg, side.name)}: the ${Math.round(cfg.budget.side_ms / 1000)} second budget for the side ran out`);
  }
  return leg;
}

// ── the app started here ──────────────────────────────────────────────────

const INSTALL = {
  npm: 'npm ci --no-audit --no-fund || npm install --no-audit --no-fund',
  pnpm: 'corepack enable >/dev/null 2>&1; pnpm install --frozen-lockfile || pnpm install',
  yarn: 'corepack enable >/dev/null 2>&1; yarn install --frozen-lockfile || yarn install',
  bun: 'bun install',
};

/** Starts the repository's own serve script and reads its port from the
 *  line it prints when it is ready. */
async function startLocal(env, side) {
  const l = side.local;
  const src = (env.sources || {})[l.source || side.name];
  if (!src) return { why: 'no source archive was handed to the sandbox' };
  const root = `/tmp/ch-app-${side.name}`;
  rmSync(root, { recursive: true, force: true });
  mkdirSync(root, { recursive: true });
  const fetchIt = spawnSync('bash', ['-c', `curl -sSfL "$SRC" | tar xz -C "${root}" --strip-components=1`], { env: { ...process.env, SRC: src }, encoding: 'utf8', timeout: 180000 });
  if (fetchIt.status !== 0) return { why: `the source couldn't be fetched (${(fetchIt.stderr || '').split('\n')[0].slice(0, 160)})` };
  const install = spawnSync('bash', ['-c', INSTALL[l.manager] || INSTALL.npm], { cwd: root, encoding: 'utf8', timeout: 600000 });
  if (install.status !== 0) return { why: `the install failed (${(install.stderr || install.stdout || '').trim().split('\n').pop().slice(0, 160)})` };
  const cwd = join(root, l.dir || '');
  const child = spawn(l.manager || 'npm', ['run', l.script], { cwd, env: { ...process.env, BROWSER: 'none', CI: '1', FORCE_COLOR: '0' }, detached: true, stdio: ['ignore', 'pipe', 'pipe'] });
  env.children.push(child);
  let tail = '';
  const port = await new Promise((resolve) => {
    const done = (p) => { clearTimeout(timer); resolve(p); };
    const timer = setTimeout(() => done(0), env.cfg.ready_ms);
    const read = (b) => {
      const s = b.toString();
      tail = (tail + s).slice(-1500);
      for (const line of s.split('\n')) {
        const p = readyPort(line);
        if (p) return done(p);
      }
    };
    child.stdout.on('data', read);
    child.stderr.on('data', read);
    child.on('exit', () => done(0));
  });
  const words = `${l.manager || 'npm'} run ${l.script}`;
  if (!port) return { why: `\`${words}\` printed no address or port to read in ${Math.round(env.cfg.ready_ms / 1000)} s (${tail.replace(ANSI, '').trim().split('\n').pop() || 'no output'})` };
  const url = `http://localhost:${port}`;
  for (let i = 0; i < 60; i++) {
    try { await fetch(url, { redirect: 'manual' }); return { url, local: `${words}, port ${port}` }; } catch {}
    await sleep(1000);
  }
  return { why: `\`${words}\` named port ${port} but nothing answered there` };
}

// ── redaction ─────────────────────────────────────────────────────────────

export async function makeOcr() {
  try {
    const req = createRequire(join(process.cwd(), 'package.json'));
    const data = join(dirname(req.resolve('@tesseract.js-data/eng/package.json')), '4.0.0_best_int');
    const tess = await import(req.resolve('tesseract.js'));
    const createWorker = tess.createWorker || (tess.default && tess.default.createWorker);
    mkdirSync('/tmp/ch-tess', { recursive: true });
    const w = await createWorker('eng', 1, { langPath: data, gzip: true, cachePath: '/tmp/ch-tess', cacheMethod: 'none' });
    return { read: async (file) => (await w.recognize(file)).data.text || '', stop: () => w.terminate() };
  } catch (e) {
    return { error: String(e.message || e).split('\n')[0].slice(0, 160) };
  }
}

function sampleFrames(env, file, fps, max) {
  const dir = `${file}.frames`;
  mkdirSync(dir, { recursive: true });
  const e = ff(env.ffmpeg, ['-i', file, '-vf', `fps=${fps}`, '-frames:v', String(max), join(dir, '%03d.png')]);
  if (e) return { error: e };
  return { files: readdirSync(dir).sort().map((f) => join(dir, f)), dir };
}

/** The OCR over every frame, video and GIF, and the scan of every trace.
 *  What matches, or wasn't read in the budget, is deleted and named. */
async function redact(env, results) {
  const { cfg, held } = env;
  const pat = cfg.patterns;
  const end = now() + cfg.budget.ocr_ms;
  const ocr = await makeOcr();
  const drop = (rel, what, why) => {
    try { rmSync(join(env.media, rel), { force: true }); } catch {}
    env.dropped.push(`${what}: ${why}`);
  };
  const read = async (file) => {
    if (ocr.error) return { why: `the OCR couldn't start (${ocr.error}), so nothing it would read left the sandbox` };
    if (now() >= end) return { why: 'the OCR ran out of its time before reading it, so it was not kept' };
    try { return { text: await ocr.read(file) }; } catch (e) { return { why: `the OCR couldn't read it (${String(e.message || e).slice(0, 120)})` }; }
  };
  for (const sc of results.scenarios) {
    for (const sideName of ['head', 'base']) {
      const leg = sc.sides[sideName];
      if (!leg || !leg.ran) continue;
      const on = sideWords(cfg, sideName);
      const where = `"${sc.criterion}" on ${on}`;
      for (const a of leg.assertions) {
        for (const w of ['desktop', 'desktop_full', 'phone', 'phone_full']) {
          if (!a[w]) continue;
          const r = await read(join(env.media, a[w]));
          const hit = r.why || hitsIn(r.text, held, pat);
          if (hit) {
            const what = a.says === sc.criterion ? where : `"${a.says}" (${sc.criterion}) on ${on}`;
            drop(a[w], `the ${w.replace('_full', ' whole-page')} frame of ${what}`, hit);
            a[w] = '';
            if (!a.dropped) a.dropped = hit;
          }
        }
      }
      for (const [key, fps, max] of [['video', 1, 40], ['gif', 2, 12]]) {
        if (!leg[key]) continue;
        const s = env.ffmpeg ? sampleFrames(env, join(env.media, leg[key]), fps, max) : { error: 'no video encoder to sample it' };
        let hit = s.error ? `it couldn't be sampled for the OCR (${s.error})` : '';
        for (const f of s.files || []) {
          if (hit) break;
          const r = await read(f);
          hit = r.why || hitsIn(r.text, held, pat);
        }
        if (s.dir) rmSync(s.dir, { recursive: true, force: true });
        if (hit) {
          drop(leg[key], `the ${key === 'gif' ? 'GIF' : 'video'} of ${where}`, hit);
          leg[key] = '';
          if (key === 'video' && leg.gif) { drop(leg.gif, `the GIF of ${where}`, 'it is cut from a video that was dropped'); leg.gif = ''; }
        }
      }
      if (leg.trace) {
        const look = [...held, ...env.typed.filter((t) => t && t.length >= 4)];
        let hit = '';
        try {
          for (const [, text] of zipTexts(readFileSync(join(env.media, leg.trace)))) {
            if (look.some((h) => text.includes(h))) { hit = 'it holds a secret value or a value typed into a masked field'; break; }
          }
        } catch (e) { hit = `it couldn't be read for the scan (${String(e.message || e).slice(0, 120)})`; }
        if (hit) { drop(leg.trace, `the trace of ${where}`, hit); leg.trace = ''; }
      }
    }
  }
  if (ocr.stop) await ocr.stop().catch(() => {});
}

// ── the run ───────────────────────────────────────────────────────────────

export async function main() {
  const out = process.env.CODERHELM_OUT || '.';
  const cfg = JSON.parse(readFileSync(process.env.UI_PROOF_CONFIG || 'config.json', 'utf8'));
  let bundle = {};
  try { bundle = JSON.parse((process.env.GH_TOKEN || '').trim() || '{}'); } catch { bundle = {}; }
  delete process.env.GH_TOKEN; delete process.env.GITHUB_TOKEN;
  const held = (bundle.held || []).filter((h) => typeof h === 'string' && h.length >= 6);
  if (bundle.access) held.push(bundle.access);
  HELD = held;
  const access = { kind: cfg.access_kind || 'none', secret: bundle.access || '' };
  const media = process.env.UI_PROOF_MEDIA || '/tmp/ch-ui-proof';
  rmSync(media, { recursive: true, force: true });
  mkdirSync(media, { recursive: true });
  const env = { cfg, held, access, media, sources: bundle.sources || {}, children: [], cut: [], dropped: [], typed: [], ffmpeg: process.env.UI_PROOF_FFMPEG || ffmpegPath() };
  const t0 = now();
  const results = { sides: {}, scenarios: [], cut: env.cut, dropped: env.dropped, secs: 0 };
  // Each side: its address, or the app started here, or why it can't run.
  for (const side of cfg.sides) {
    const r = { how: side.how, why: side.why || '', local: '', url: side.url || '' };
    if (side.local && !side.url) {
      const got = await startLocal(env, side);
      if (got.url) { side.url = got.url; r.url = got.url; r.local = got.local; r.how = 'local_app'; }
      else { r.why = [r.why, got.why].filter(Boolean).join('; '); r.how = 'none'; }
    }
    results.sides[side.name] = { how: r.how, why: scrub(r.why, held, cfg.patterns), local: r.local };
  }
  const pw = await import(createRequire(join(process.cwd(), 'package.json')).resolve('playwright'));
  const chromium = pw.chromium || (pw.default && pw.default.chromium);
  env.browser = await chromium.launch();
  const totalEnd = now() + cfg.budget.total_ms;
  let totalCut = false;
  for (let i = 0; i < cfg.scenarios.length; i++) {
    const sc = cfg.scenarios[i];
    const entry = { criterion: sc.criterion, sides: {} };
    for (const side of cfg.sides) {
      const known = results.sides[side.name];
      if (!side.url) {
        entry.sides[side.name] = { ran: false, why: known.why || `the ${side.name} couldn't be reached`, assertions: [] };
        continue;
      }
      if (now() >= totalEnd) {
        if (!totalCut) env.cut.push(`the ${Math.round(cfg.budget.total_ms / 60000)} minute budget for every scenario ran out; what came after wasn't run`);
        totalCut = true;
        entry.sides[side.name] = { ran: false, why: `the ${Math.round(cfg.budget.total_ms / 60000)} minute budget ran out before it`, assertions: [] };
        continue;
      }
      entry.sides[side.name] = await runLeg(env, sc, side, i, totalEnd);
    }
    results.scenarios.push(entry);
  }
  await env.browser.close();
  for (const c of env.children) { try { process.kill(-c.pid); } catch {} }
  await redact(env, results);
  results.secs = (now() - t0) / 1000;
  // Raw videos never leave: only the encoded, checked ones.
  for (const d of readdirSync(media, { recursive: true })) {
    if (String(d).endsWith('.webm') || String(d).includes('video-raw')) rmSync(join(media, String(d)), { recursive: true, force: true });
  }
  writeFileSync(join(out, 'results.json'), JSON.stringify(results));
  const tar = spawnSync('tar', ['czf', '-', '-C', media, '.'], { maxBuffer: 512 * 1024 * 1024 });
  if (tar.status === 0) {
    parts(tar.stdout.toString('base64'), cfg.part_chars).forEach((p, i) => writeFileSync(join(out, `media.b64.${String(i).padStart(3, '0')}`), p));
  }
}

if (process.argv[1] && import.meta.url === new URL(`file://${process.argv[1]}`).href) {
  main().catch((e) => {
    const out = process.env.CODERHELM_OUT || '.';
    let msg = String(e.message || e).split('\n')[0].slice(0, 300);
    for (const h of HELD) if (h) msg = msg.split(h).join('***');
    writeFileSync(join(out, 'results.json'), JSON.stringify({ error: msg }));
    process.exitCode = 1;
  });
}
