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
// Every scenario is clicked and typed the way a person does it. The one or
// two marked `film` are also filmed: the page's own pictures (the DevTools
// screencast) with their times, drawn again on a blank page of the driver's
// own with a pointer, a ring on each click and a caption. Nothing is added to
// the page under test for the video's sake. A saved sign-in runs first, in a
// browser context that is never filmed.
//
// What it writes to $CODERHELM_OUT: results.json (per scenario and side,
// every assertion's result, its frames, the video, the trace, the
// console errors and failed requests; what a budget cut; what the redaction
// dropped) and the media as a base64 tar.gz in numbered parts
// (media.b64.000, ...). Nothing leaves before the redaction: masks on every
// page and frame, then OCR over every frame and video; a frame that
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
// The servers started here, stopped however the driver ends.
const CHILDREN = [];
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

/** The site a host belongs to: its last two names, or three under a
 *  country's own second level (`shop.co.uk`). */
export function siteOf(host) {
  const name = String(host || '').toLowerCase().replace(/:\d+$/, '');
  if (/^[\d.]+$/.test(name) || name.startsWith('[')) return name;
  const at = name.split('.');
  const second = at.length > 2 && at[at.length - 1].length === 2 && at[at.length - 2].length <= 3;
  return at.slice(second ? -3 : -2).join('.');
}

/** Whether a request the sandbox couldn't make is one the page under test
 *  can't do without: the page itself, or something on the app's own site.
 *  Another company's script (analytics, a chat) isn't. */
export function needsHost(host, page, sideHost) {
  return !!page || siteOf(host) === siteOf(sideHost);
}

/** What of a signed in session must never show: the values that read like a
 *  session's own (long, no spaces, letters and digits), out of its cookies
 *  and its stored entries, and out of the JSON those hold. */
export function sessionValues(session) {
  const out = new Set();
  const take = (v, deep = 0) => {
    if (v && typeof v === 'object') {
      if (deep < 6) Object.values(v).forEach((x) => take(x, deep + 1));
      return;
    }
    if (typeof v !== 'string') return;
    if (/^\s*[[{"]/.test(v)) {
      try { return take(JSON.parse(v), deep + 1); } catch {}
    }
    for (const one of [v, decoded(v)]) {
      if (one.length >= 16 && !/\s|:\/\//.test(one) && /\d/.test(one) && /[a-z]/i.test(one)) out.add(one);
    }
  };
  for (const c of (session && session.cookies) || []) take(c.value);
  for (const o of (session && session.origins) || []) for (const e of o.localStorage || []) take(e.value);
  return [...out];
}

function decoded(v) {
  try { return decodeURIComponent(v); } catch { return v; }
}

/** Whether a run keeps its trace: the filmed width's, and never one with a
 *  saved sign-in's session in it. */
export function keepsTrace(rec, session) {
  return !!rec && !session;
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

// ── the film's timing (pure) ───────────────────────────────────────────────

/** Pictures per second of the video. */
export const FPS = 20;
/** The longest a still page is held, in ms: what is left of a wait. */
export const STILL_MS = 1200;
/** The longest one chapter runs, in ms: a longer one is played faster. */
export const CHAPTER_MS = 9000;

/** Maps the run's clock to the video's. `times`: when anything changed
 *  (frames, pointer moves, step ends), in ms; `ends`: when each chapter
 *  ends. A stretch where nothing changes is held `STILL_MS` at most, and a
 *  chapter still longer than `CHAPTER_MS` (a page that keeps moving while it
 *  loads) is played faster. Returns `[run ms, video ms]` points in order. */
export function timeline(times, ends) {
  const all = [...new Set([...times, ...ends])].sort((a, b) => a - b);
  if (!all.length) return [];
  const kept = [[all[0], 0]];
  for (let i = 1; i < all.length; i++) {
    kept.push([all[i], kept[i - 1][1] + Math.min(all[i] - all[i - 1], STILL_MS)]);
  }
  const out = [[kept[0][0], 0]];
  const stops = [...new Set([...ends, all[all.length - 1]])].sort((a, b) => a - b);
  let from = 0;
  let base = 0;
  let k = 1;
  for (const stop of stops) {
    const to = onVideo(kept, stop);
    const speed = to - from > CHAPTER_MS ? CHAPTER_MS / (to - from) : 1;
    for (; k < kept.length && kept[k][0] <= stop; k++) out.push([kept[k][0], base + (kept[k][1] - from) * speed]);
    base += (to - from) * speed;
    from = to;
  }
  return out;
}

/** Where `t` (run ms) falls in the video, in ms. */
export function onVideo(map, t) {
  if (!map.length || t <= map[0][0]) return 0;
  for (let i = 1; i < map.length; i++) {
    const [t1, v1] = map[i];
    if (t <= t1) {
      const [t0, v0] = map[i - 1];
      return t1 === t0 ? v1 : v0 + ((v1 - v0) * (t - t0)) / (t1 - t0);
    }
  }
  return map[map.length - 1][1];
}

/** The chapters of a video as ffmpeg's metadata: one per check, titled with
 *  what it expects. `ends` in video ms. */
export function chapterFile(titles, ends) {
  const esc = (t) => String(t).replace(/([=;#\\\n])/g, '\\$1');
  let from = 0;
  let out = ';FFMETADATA1\n';
  titles.forEach((t, i) => {
    const to = Math.max(from + 1, Math.round(ends[i]));
    out += `[CHAPTER]\nTIMEBASE=1/1000\nSTART=${Math.round(from)}\nEND=${to}\ntitle=${esc(t)}\n`;
    from = to;
  });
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
  return `${list} { ${paint} }\n${inner} { ${clear} }\n${media} { opacity: 0 !important; }\n${holders} { color: transparent !important; }\n${PRIVATE_TEXT}`;
}

/** Email addresses and phone numbers in a page's text are marked through
 *  the CSS highlight registry, so the page's own elements never change, and
 *  painted over before the first picture of them is made. */
const PRIVATE_TEXT = '::highlight(coderhelm-private) { color: transparent; -webkit-text-fill-color: transparent; background-color: #d1d5db; text-shadow: none; }';

/** Runs in the page before its own scripts: marks what `PRIVATE_TEXT`
 *  paints over, and hides a field whose value is one. */
function markPrivate({ email, phone, reserved }) {
  if (typeof Highlight === 'undefined' || !CSS.highlights) return;
  const mark = new Highlight();
  const E = new RegExp(email, 'g');
  const P = new RegExp(phone, 'g');
  const ok = (m) => {
    const d = m.split('@').pop().toLowerCase();
    return reserved.some((r) => (r.startsWith('.') ? d === r.slice(1) || d.endsWith(r) : d === r || d.endsWith(`.${r}`)));
  };
  const held = new WeakMap();
  const text = (n) => {
    for (const r of held.get(n) || []) mark.delete(r);
    const t = n.nodeValue || '';
    const found = [];
    const add = (m) => {
      const r = new Range();
      r.setStart(n, m.index);
      r.setEnd(n, m.index + m[0].length);
      mark.add(r);
      found.push(r);
    };
    if (t.length > 6) {
      if (t.includes('@')) for (const m of t.matchAll(E)) if (!ok(m[0])) add(m);
      for (const m of t.matchAll(P)) add(m);
    }
    if (found.length) held.set(n, found);
    else held.delete(n);
  };
  const field = (el) => {
    const v = el.value || '';
    const hit = [...v.matchAll(E)].some((m) => !ok(m[0])) || v.search(P) >= 0;
    if (hit) el.style.setProperty('-webkit-text-security', 'square', 'important');
    else if (el.style.getPropertyValue('-webkit-text-security')) el.style.removeProperty('-webkit-text-security');
  };
  const walk = (root) => {
    if (root.nodeType === 3) return text(root);
    if (root.nodeType !== 1 && root.nodeType !== 9) return;
    const w = document.createTreeWalker(root, 4);
    for (let n = w.nextNode(); n; n = w.nextNode()) text(n);
    if (root.matches && root.matches('input,textarea')) field(root);
    root.querySelectorAll('input,textarea').forEach(field);
  };
  new MutationObserver((list) => {
    for (const m of list) {
      if (m.type === 'characterData') text(m.target);
      else for (const n of m.addedNodes) walk(n);
    }
  }).observe(document, { subtree: true, childList: true, characterData: true });
  document.addEventListener('input', (e) => { const t = e.target; if (t && t.matches && t.matches('input,textarea')) field(t); }, true);
  // A value a script sets fires no event: looked at again before a picture.
  document.addEventListener('__coderhelm_look', () => document.querySelectorAll('input,textarea').forEach(field));
  CSS.highlights.set('coderhelm-private', mark);
  walk(document);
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

/** A hand nobody films: no pauses. */
const QUIET = { move() {}, press() {}, travel: 0, key: 0 };

/** Brings the pointer to an element the way a hand does, told to `hand`
 *  (the film). */
async function reach(page, l, timeout, hand) {
  await l.waitFor({ state: 'visible', timeout });
  await l.scrollIntoViewIfNeeded({ timeout }).catch(() => {});
  const b = await l.boundingBox();
  if (!b) return;
  const x = b.x + b.width / 2, y = b.y + b.height / 2;
  hand.move(x, y);
  await page.mouse.move(x, y, { steps: 4 });
  await sleep(hand.travel);
  hand.press(x, y);
}

/** Types into a field key by key, after clearing it. A field that takes no
 *  typed text (a date, a colour, a range) is filled in one go. */
async function type(page, l, value, timeout, hand) {
  await reach(page, l, timeout, hand);
  const kind = await l.evaluate((e) => (e.tagName === 'INPUT' ? e.type : '')).catch(() => '');
  if (/^(date|time|datetime-local|month|week|color|range)$/.test(kind)) return l.fill(value, { timeout });
  await l.click({ timeout });
  await l.fill('', { timeout });
  await l.pressSequentially(value, { delay: hand.key, timeout });
}

/** Runs one step; throws with a one-line reason when it fails. */
async function step(page, s, base, timeout, wrap = (u) => u, hand = QUIET) {
  switch (s.do) {
    case 'goto': {
      const url = joinPath(base, s.path);
      if (!url) throw new Error(`\`${s.path}\` isn't a path on the side's own host`);
      const res = await page.goto(wrap(url), { waitUntil: 'load', timeout });
      if (res && res.status() >= 400) throw new Error(`the page answered ${res.status()}`);
      await page.waitForLoadState('networkidle', { timeout: Math.min(3000, timeout) }).catch(() => {});
      return;
    }
    case 'click': {
      const l = locate(page, s.target).first();
      await reach(page, l, timeout, hand);
      return l.click({ timeout });
    }
    case 'fill': return type(page, locate(page, s.target).first(), s.value, timeout, hand);
    case 'select': {
      const l = locate(page, s.target).first();
      await reach(page, l, timeout, hand);
      try { await l.selectOption({ label: s.option }, { timeout }); } catch { await l.selectOption(s.option, { timeout }); }
      return;
    }
    case 'check': {
      const l = locate(page, s.target).first();
      await reach(page, l, timeout, hand);
      return l.check({ timeout });
    }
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

function contextOptions(side, access, viewport, session) {
  const o = { viewport: { width: viewport[0], height: viewport[1] } };
  if (session) o.storageState = session;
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

/** A browser context for one side: its access, its session when a sign-in
 *  was saved, and what is private painted over from the first picture. */
async function open(env, side, viewport, session) {
  const { browser, cfg, access } = env;
  const context = await browser.newContext(contextOptions(side, access, viewport, session));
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
  await context.addInitScript(markPrivate, cfg.patterns);
  await guard(context, side, access);
  return context;
}

/** The page's own pictures while a scenario runs, each with its time, and
 *  where the pointer went. */
async function startFilm(context, page, viewport, dir) {
  mkdirSync(dir, { recursive: true });
  const cdp = await context.newCDPSession(page);
  const film = { frames: [], hand: [], travel: 420, key: 45 };
  cdp.on('Page.screencastFrame', (f) => {
    const file = join(dir, `${String(film.frames.length).padStart(5, '0')}.jpg`);
    try {
      writeFileSync(file, Buffer.from(f.data, 'base64'));
      film.frames.push({ t: (f.metadata.timestamp || now() / 1000) * 1000, file });
    } catch {}
    cdp.send('Page.screencastFrameAck', { sessionId: f.sessionId }).catch(() => {});
  });
  film.move = (x, y) => film.hand.push({ t: now(), x, y, what: 'move' });
  film.press = (x, y) => film.hand.push({ t: now(), x, y, what: 'press' });
  film.stop = () => cdp.send('Page.stopScreencast').catch(() => {});
  await cdp.send('Page.startScreencast', { format: 'jpeg', quality: 92, maxWidth: viewport[0], maxHeight: viewport[1], everyNthFrame: 1 });
  return film;
}

/** Why a failed step says nothing about the change, or '': the page itself
 *  or the app's own host couldn't be reached from the sandbox, it went to
 *  another site, or it asked to sign in. Then the check couldn't be made;
 *  it didn't fail. */
async function notTheChange(page, sc, side, blocked, sentTo) {
  if (blocked.size) return `the page needs ${[...blocked].slice(0, 3).join(', ')}, which the sandbox couldn't reach; add it to the hosts the sandbox may reach`;
  try {
    const at = new URL(page.url());
    if (/^https?:$/.test(at.protocol) && at.host !== new URL(side.url).host) return `the page went to ${at.host}, outside the site under test`;
  } catch {}
  const fills = sc.steps.some((s) => s.do === 'fill' && /pass/i.test(JSON.stringify(s.target)));
  // A flow that types a password of its own still counts as asked to sign in
  // when opening its page led somewhere else and it is still there.
  const sent = sentTo !== '' && page.url().split(/[?#]/)[0] === sentTo;
  // Some ask for the name first and the password on the next page.
  const named = sent && /(^|[/_-])(sign-?in|log-?in|auth|sso)([/_-]|$)/i.test(new URL(sentTo).pathname);
  if (named || ((!fills || sent) && (await page.locator('input[type="password"]').first().isVisible().catch(() => false)))) {
    return 'the page asked to sign in; save a test account in Preview access';
  }
  return '';
}

/** One run of a scenario on one side at one width. */
async function runOnce(env, sc, side, width, legEnd, rec, dir) {
  const { cfg, held, access } = env;
  const session = env.sessions[side.name];
  const trace = keepsTrace(rec, session);
  const viewport = width === 'phone' ? cfg.phone : cfg.desktop;
  const context = await open(env, side, viewport, session);
  if (trace) await context.tracing.start({ screenshots: true, snapshots: true });
  const page = await context.newPage();
  const consoleErrors = [];
  const failed = [];
  const blocked = new Set();
  // Other companies' hosts it couldn't reach: said beside a failure, never
  // in its place.
  const beside = new Set();
  const pat = cfg.patterns;
  page.on('console', (m) => { if (m.type() === 'error' && consoleErrors.length < 20) consoleErrors.push(scrub(m.text(), held, pat).slice(0, 300)); });
  page.on('pageerror', (e) => { if (consoleErrors.length < 20) consoleErrors.push(scrub(String(e.message || e), held, pat).slice(0, 300)); });
  page.on('requestfailed', (r) => {
    const why = (r.failure() || {}).errorText || 'failed';
    if (/ERR_TUNNEL_CONNECTION_FAILED|ERR_PROXY/.test(why) && /^(document|script|xhr|fetch)$/.test(r.resourceType())) {
      try {
        const host = new URL(r.url()).host;
        const page = r.isNavigationRequest() && !r.frame().parentFrame();
        (needsHost(host, page, new URL(side.url).host) ? blocked : beside).add(host);
      } catch {}
    }
    if (failed.length < 20) failed.push(scrub(`${r.method()} ${bareUrl(r.url())}: ${why}`, held, pat));
  });
  page.on('response', (r) => { if (r.status() >= 400 && failed.length < 20) failed.push(scrub(`${r.request().method()} ${bareUrl(r.url())}: ${r.status()}`, held, pat)); });
  const film = rec && sc.film ? await startFilm(context, page, viewport, join(dir, 'film-raw')) : null;
  const hand = film || QUIET;
  const started = now();
  const asserts = [];
  const typed = [];
  // What the caption says when: each step, and each check with its result.
  const said = [];
  let why = '';
  let stopped = '';
  // Where opening a page led when that isn't the page that was asked for.
  let sentTo = '';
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
    const from = now();
    let err = '';
    try {
      // A goto adds the query secret to its own address only.
      await step(page, s, side.url, t, wrap, hand);
      if (s.do === 'goto') {
        const at = page.url().split(/[?#]/)[0];
        const end = (u) => new URL(u, side.url).pathname.replace(/\/$/, '');
        sentTo = end(at) === end(s.path) ? '' : at;
      }
    } catch (e) {
      err = scrub(String(e.message || e).split('\n')[0], held, pat).slice(0, 300);
    }
    const other = err ? await notTheChange(page, sc, side, blocked, sentTo) : '';
    if (err && !other && beside.size) err += ` (the sandbox couldn't reach ${[...beside].slice(0, 3).join(', ')}, which the page also asks)`;
    if (isAssert) {
      const a = { says: s.says, passed: err ? (other ? null : false) : true, error: other || err, at: now(), end: 0, frame: '', full: '', clip: null };
      const base = `a${asserts.length}-${width}`;
      await maskShadows(page, maskCss(cfg.masks));
      await page.evaluate(() => document.dispatchEvent(new Event('__coderhelm_look'))).catch(() => {});
      try {
        const box = await focusOf(page, s);
        a.clip = focusClip(box, viewport[0], viewport[1]);
        if (film) {
          // Long enough to read what was checked and its result.
          await sleep(left(legEnd, 1100));
          const ring = s.do === 'expect' && !err && (s.state || 'visible') === 'visible';
          said.push({ i, from, to: now(), check: { passed: a.passed, box: ring ? box : null, at: a.at } });
        }
        a.end = now();
        await page.screenshot({ path: join(dir, `${base}-full.png`) });
        a.full = `${base}-full.png`;
        await page.screenshot({ path: join(dir, `${base}.png`), clip: a.clip });
        a.frame = `${base}.png`;
      } catch {}
      asserts.push(a);
      if (err) stopped = other || 'an earlier check failed';
      if (other) why = other;
    } else {
      if (film) {
        await sleep(left(legEnd, 350));
        said.push({ i, from, to: now(), check: null });
      }
      if (err) {
        stopped = other || `step ${i + 1} (${s.do}) failed: ${err}`;
        why = stopped;
      }
    }
  }
  const ended = now();
  if (film) await film.stop();
  let kept = '';
  if (trace) {
    try { await context.tracing.stop({ path: join(dir, 'trace.zip') }); kept = 'trace.zip'; } catch {}
  }
  await context.close();
  return { asserts, consoleErrors, failed, why, trace: kept, film, said, started, ended, typed, secs: (ended - started) / 1000 };
}

// ── the saved sign-in ─────────────────────────────────────────────────────

/** Signs in once per side with the team's saved steps and test account, in
 *  a context that is never filmed, traced or photographed. The session is
 *  used by every scenario on that side. Returns why it didn't work, or ''. */
async function signIn(env, side) {
  const { cfg, account } = env;
  const how = cfg.sign_in;
  const end = now() + 45000;
  const host = new URL(side.url).host;
  const context = await open(env, side, cfg.desktop, null);
  try {
    const page = await context.newPage();
    const t = () => Math.max(1, Math.min(cfg.budget.step_ms, end - now()));
    // The account is only ever typed on the site under test.
    const away = () => {
      const at = new URL(page.url()).host;
      return at === host ? '' : `the sign-in page went to ${at}, and the test account is only typed on the site itself`;
    };
    const url = joinPath(side.url, how.page);
    if (!url) return `the saved sign-in page \`${how.page}\` isn't a path on the site`;
    await page.goto(withQuery(url, side, env.access), { waitUntil: 'load', timeout: t() });
    if (away()) return away();
    await type(page, page.getByLabel(how.user_field).first(), account.user, t(), QUIET);
    const pass = page.getByLabel(how.password_field).first();
    const button = page.getByRole('button', { name: how.button }).first();
    // A page that asks for the password after the name: go on to it.
    if (!(await pass.isVisible().catch(() => false))) {
      await button.click({ timeout: t() });
      await pass.waitFor({ state: 'visible', timeout: t() });
      if (away()) return away();
    }
    await type(page, pass, account.password, t(), QUIET);
    await button.click({ timeout: t() });
    await page.getByText(how.signed_in).first().waitFor({ state: 'visible', timeout: t() });
    const session = await context.storageState();
    // Held like the password is: looked for in every picture and line.
    env.held.push(...sessionValues(session).filter((v) => !env.held.includes(v)));
    env.sessions[side.name] = session;
    return '';
  } catch (e) {
    return `the saved sign-in didn't work (${scrub(String(e.message || e).split('\n')[0], [...env.held, account.user], cfg.patterns).slice(0, 160)})`;
  } finally {
    await context.close().catch(() => {});
  }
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

/** Draws one picture of the video: the page, the ring around what a check
 *  is about, the pointer, and the caption under it. Runs on a blank page of
 *  the driver's own. */
function studio({ w, h, bar }) {
  const c = document.createElement('canvas');
  c.width = w;
  c.height = h + bar;
  const g = c.getContext('2d');
  const font = (px, weight = 500) => `${weight} ${px}px "Liberation Sans", "Helvetica Neue", Arial, "DejaVu Sans", sans-serif`;
  const COLORS = { passed: '#16a34a', failed: '#dc2626', unchecked: '#b45309' };
  let img = null;
  const fit = (t, max) => {
    if (g.measureText(t).width <= max) return t;
    let s = t;
    while (s.length > 1 && g.measureText(`${s}...`).width > max) s = s.slice(0, -1);
    return `${s.trimEnd()}...`;
  };
  const pill = (t, x, mid, color) => {
    const wide = g.measureText(t).width + 28;
    g.fillStyle = color;
    g.beginPath();
    g.roundRect(x, mid - 18, wide, 36, 18);
    g.fill();
    g.fillStyle = '#ffffff';
    g.fillText(t, x + 14, mid + 1);
    return wide;
  };
  window.__page = async (b64) => {
    const i = new Image();
    i.src = `data:image/jpeg;base64,${b64}`;
    await i.decode();
    img = i;
  };
  window.__draw = (d) => {
    const color = COLORS[d.how] || '#2563eb';
    g.fillStyle = '#ffffff';
    g.fillRect(0, 0, w, h);
    if (img) g.drawImage(img, 0, 0, w, h);
    if (d.box) {
      const p = 8;
      const x = Math.max(2, d.box.x - p), y = Math.max(2, d.box.y - p);
      g.lineWidth = 4;
      g.strokeStyle = color;
      g.globalAlpha = d.fade;
      g.beginPath();
      g.roundRect(x, y, Math.min(w - 2 - x, d.box.width + 2 * p), Math.min(h - 2 - y, d.box.height + 2 * p), 8);
      g.stroke();
      g.globalAlpha = 1;
    }
    if (d.ripple >= 0) {
      g.globalAlpha = 1 - d.ripple;
      g.lineWidth = 5;
      g.strokeStyle = '#2563eb';
      g.fillStyle = 'rgba(37,99,235,.25)';
      g.beginPath();
      g.arc(d.x, d.y, 8 + 26 * d.ripple, 0, 7);
      g.fill();
      g.stroke();
      g.globalAlpha = 1;
    }
    if (d.x !== null) {
      g.save();
      g.translate(d.x, d.y);
      g.scale(1.5, 1.5);
      g.beginPath();
      [[0, 0], [0, 17], [4, 13.2], [6.8, 19.6], [9.6, 18.4], [6.9, 12.2], [12, 12]].forEach(([px, py], i) => (i ? g.lineTo(px, py) : g.moveTo(px, py)));
      g.closePath();
      g.shadowColor = 'rgba(0,0,0,.35)';
      g.shadowBlur = 4;
      g.fillStyle = '#111827';
      g.fill();
      g.shadowBlur = 0;
      g.lineWidth = 1.2;
      g.strokeStyle = '#ffffff';
      g.stroke();
      g.restore();
    }
    g.fillStyle = '#111827';
    g.fillRect(0, h, w, bar);
    g.fillStyle = '#374151';
    g.fillRect(0, h, w, 4);
    g.fillStyle = '#60a5fa';
    g.fillRect(0, h, Math.round(w * d.done), 4);
    g.textBaseline = 'middle';
    const mid = h + bar / 2 + 2;
    g.font = font(20, 600);
    const side = fit(d.side, 260);
    const right = w - 24 - (g.measureText(side).width + 28);
    pill(side, right, mid, '#374151');
    const x = d.word ? 24 + pill(d.word, 24, mid, color) + 14 : 24;
    g.font = font(26);
    g.fillStyle = '#ffffff';
    g.fillText(fit(d.text, right - 20 - x), x, mid + 1);
    return c.toDataURL('image/jpeg', 0.93).slice(23);
  };
}

const HOW = (p) => (p === true ? ['passed', 'Passed'] : p === false ? ['failed', 'Failed'] : ['unchecked', "Couldn't check"]);

/** The height of the caption under the page. */
const BAR = 72;

/** The video of a filmed run: still time cut, a pointer and a ring on each
 *  click, a caption for each step, chapters that match the checks. Sets
 *  where each check is in the video (`film_from`, `film_at`, seconds). */
async function makeVideo(env, run, side, words, dir) {
  const { film, said, asserts, started, ended } = run;
  const [w, h] = env.cfg.desktop;
  if (!env.ffmpeg) return { why: "the video encoder isn't installed" };
  if (!film.frames.length) return { why: 'the page gave no picture' };
  const inRun = (t) => Math.max(started, Math.min(ended, t));
  const done = asserts.filter((a) => a.end);
  const map = timeline(
    [started, ended, ...film.frames.map((f) => inRun(f.t)), ...film.hand.map((p) => p.t), ...said.flatMap((l) => [l.from, l.to]), ...done.map((a) => a.at)],
    done.map((a) => a.end),
  );
  const v = (t) => onVideo(map, t);
  const total = map[map.length - 1][1];
  const ends = done.map((a) => v(a.end));
  if (ends.length) ends[ends.length - 1] = total;
  const mp4 = join(dir, 'video.mp4');
  const meta = join(dir, 'chapters.txt');
  writeFileSync(meta, chapterFile(done.map((a) => a.says), ends));
  const enc = spawn(env.ffmpeg, ['-hide_banner', '-loglevel', 'error', '-y', '-f', 'image2pipe', '-framerate', String(FPS), '-c:v', 'mjpeg', '-i', '-', '-i', meta, '-map', '0:v', '-map_metadata', '1',
    '-c:v', 'libx264', '-pix_fmt', 'yuv420p', '-preset', 'veryfast', '-crf', '24', '-movflags', '+faststart', mp4], { stdio: ['pipe', 'ignore', 'pipe'] });
  let bad = '';
  enc.stderr.on('data', (b) => { bad = (bad + b).slice(0, 400); });
  enc.stdin.on('error', () => {});
  const closed = new Promise((ok) => { enc.on('close', ok); enc.on('error', () => ok(-1)); });
  const page = await env.studio(w, h);
  const shots = film.frames.map((f) => ({ v: v(inRun(f.t)), file: f.file }));
  const hand = film.hand.map((p) => ({ ...p, v: v(p.t) }));
  const lines = said.map((l) => ({ ...l, to: v(l.to), hit: l.check ? v(l.check.at) : 0 }));
  let shown = -1;
  let key = '';
  let picture = null;
  let late = false;
  for (let n = 0; n <= Math.ceil((total / 1000) * FPS); n++) {
    if (env.late()) { late = true; break; }
    const at = (n * 1000) / FPS;
    let k = Math.max(0, shown);
    while (k + 1 < shots.length && shots[k + 1].v <= at) k++;
    if (k !== shown) {
      await page.evaluate((b) => window.__page(b), readFileSync(shots[k].file).toString('base64'));
      shown = k;
    }
    // The pointer, easing to each place it was sent.
    let x = null, y = null, ripple = -1;
    let rest = { x: w * 0.5, y: h * 0.62 };
    for (const p of hand) {
      if (p.v > at) break;
      if (p.what === 'move') {
        const f = 1 - (1 - Math.min(1, (at - p.v) / (film.travel * 0.9))) ** 3;
        x = rest.x + (p.x - rest.x) * f;
        y = rest.y + (p.y - rest.y) * f;
        rest = p;
      } else {
        x = p.x;
        y = p.y;
        const f = (at - p.v) / 450;
        ripple = f < 1 ? f : -1;
      }
    }
    const line = lines.find((l) => at < l.to) || lines[lines.length - 1];
    const result = line && line.check && at >= line.hit ? HOW(line.check.passed) : null;
    const round = (q, by) => (q === null ? null : Math.round(q * by) / by);
    const d = {
      x: round(x, 2), y: round(y, 2), ripple: round(ripple, 20),
      box: result ? line.check.box : null, fade: result ? round(Math.min(1, (at - line.hit + 50) / 200), 5) : 0,
      how: result ? result[0] : '', word: result ? result[1] : line && line.check ? 'Checking' : '',
      text: line ? String(words[line.i] || '').replace(/^Expect: /, '').replace(/`/g, '') : '', side, done: round(at / total, 200),
    };
    const next = `${shown}|${JSON.stringify(d)}`;
    if (next !== key) {
      picture = Buffer.from(await page.evaluate((q) => window.__draw(q), d), 'base64');
      key = next;
    }
    if (!enc.stdin.write(picture)) await Promise.race([new Promise((ok) => enc.stdin.once('drain', ok)), closed]);
  }
  if (late) enc.kill();
  else enc.stdin.end();
  const code = await closed;
  rmSync(meta, { force: true });
  if (late || code !== 0) {
    rmSync(mp4, { force: true });
    return { why: late ? 'the time for the whole proof ran out while it was being made' : `it couldn't be encoded (${bad.split('\n')[0] || 'the encoder stopped'})` };
  }
  done.forEach((a, i) => {
    a.film_from = (i ? ends[i - 1] : 0) / 1000;
    a.film_at = Math.min(total, v(a.at) + 300) / 1000;
  });
  return { video: 'video.mp4', secs: total / 1000 };
}

/** One scenario on one side: the desktop run with its video and trace,
 *  then the phone-width run for its frames, both inside the side's budget. */
async function runLeg(env, sc, side, sidx, totalEnd) {
  const { cfg } = env;
  const dir = join(env.media, `s${sidx}`, side.name);
  mkdirSync(dir, { recursive: true });
  const legEnd = Math.min(now() + cfg.budget.side_ms, totalEnd);
  const leg = { ran: true, why: '', assertions: [], video: '', film_secs: 0, trace: '', console_errors: [], failed_requests: [], secs: 0 };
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
  leg.assertions = d.asserts.map((a) => ({ says: a.says, passed: a.passed, error: a.error || '', desktop: rel(a.frame), desktop_full: rel(a.full), phone: '', phone_full: '', phone_passed: null, dropped: '', film_from: 0, film_at: 0 }));
  if (d.trace) {
    const size = statSync(join(dir, d.trace)).size;
    if (size > cfg.trace_max) {
      rmSync(join(dir, d.trace));
      env.cut.push(`the trace of "${sc.criterion}" on ${sideWords(cfg, side.name)} was ${Math.round(size / 1048576)} MB, over the ${Math.round(cfg.trace_max / 1048576)} MB kept`);
    } else leg.trace = rel(d.trace);
  }
  // The same flow passing on the base shows nothing the head's video doesn't.
  if (d.film && side.name === 'base' && !d.asserts.some((a) => a.passed === false)) {
    rmSync(join(dir, 'film-raw'), { recursive: true, force: true });
  } else if (d.film) {
    let made;
    try {
      made = await makeVideo(env, d, side.name === 'head' ? 'This pull request' : cfg.base_ref || 'Before', (cfg.words || [])[sidx] || [], dir);
    } catch (e) { made = { why: `it couldn't be made (${scrub(String(e.message || e).split('\n')[0], env.held, cfg.patterns).slice(0, 160)})` }; }
    rmSync(join(dir, 'film-raw'), { recursive: true, force: true });
    if (made.video) {
      const tenth = (n) => Math.round((n || 0) * 10) / 10;
      leg.video = rel(made.video);
      leg.film_secs = tenth(made.secs);
      d.asserts.forEach((a, i) => { leg.assertions[i].film_from = tenth(a.film_from); leg.assertions[i].film_at = tenth(a.film_at); });
    } else env.cut.push(`no video of "${sc.criterion}" on ${sideWords(cfg, side.name)}: ${made.why}`);
  }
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
      env.cut.push(`no phone frames of "${sc.criterion}" on ${sideWords(cfg, side.name)}: ${scrub(String(e.message || e).split('\n')[0], env.held, cfg.patterns).slice(0, 160)}`);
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
  const fetchIt = spawnSync('bash', ['-c', `curl -sSfL --noproxy "*" "$SRC" | tar xz -C "${root}" --strip-components=1`], { env: { ...process.env, SRC: src }, encoding: 'utf8', timeout: Math.max(1000, left(env.end, 180000)) });
  if (fetchIt.status !== 0) return { why: `the source couldn't be fetched (${(fetchIt.stderr || '').split('\n')[0].slice(0, 160)})` };
  const install = spawnSync('bash', ['-c', INSTALL[l.manager] || INSTALL.npm], { cwd: root, encoding: 'utf8', timeout: Math.max(1000, left(env.end, 300000)) });
  if (install.status !== 0) return { why: `the install failed (${(install.stderr || install.stdout || '').trim().split('\n').pop().slice(0, 160)})` };
  const cwd = join(root, l.dir || '');
  const child = spawn(l.manager || 'npm', ['run', l.script], { cwd, env: { ...process.env, BROWSER: 'none', CI: '1', FORCE_COLOR: '0' }, detached: true, stdio: ['ignore', 'pipe', 'pipe'] });
  env.children.push(child);
  let tail = '';
  const port = await new Promise((resolve) => {
    const done = (p) => { clearTimeout(timer); resolve(p); };
    const timer = setTimeout(() => done(0), left(env.end, env.cfg.ready_ms));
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
  for (let i = 0; i < 60 && !env.late(); i++) {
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

/** The OCR over every frame and video, and the scan of every trace.
 *  What matches, or wasn't read in the budget, is deleted and named. */
async function redact(env, results) {
  const { cfg, held } = env;
  const pat = cfg.patterns;
  const end = Math.min(now() + cfg.budget.ocr_ms, env.last);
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
      if (leg.video) {
        // Twice a second: a check's result stays up longer than that.
        const s = env.ffmpeg ? sampleFrames(env, join(env.media, leg.video), 2, 240) : { error: 'no video encoder to sample it' };
        let hit = s.error ? `it couldn't be sampled for the OCR (${s.error})` : '';
        for (const f of s.files || []) {
          if (hit) break;
          const r = await read(f);
          hit = r.why || hitsIn(r.text, held, pat);
        }
        if (s.dir) rmSync(s.dir, { recursive: true, force: true });
        if (hit) {
          drop(leg.video, `the video of ${where}`, hit);
          leg.video = '';
          leg.film_secs = 0;
          for (const a of leg.assertions) { a.film_from = 0; a.film_at = 0; }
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
  // The saved test account: its password is held like any secret; its own
  // address may show, since it is nobody's.
  const account = cfg.sign_in && bundle.account && bundle.account.user && bundle.account.password ? bundle.account : null;
  if (account) held.push(account.password);
  const access = { kind: cfg.access_kind || 'none', secret: bundle.access || '' };
  const media = process.env.UI_PROOF_MEDIA || '/tmp/ch-ui-proof';
  rmSync(media, { recursive: true, force: true });
  mkdirSync(media, { recursive: true });
  const t0 = now();
  const env = { cfg, held, access, media, account, sessions: {}, sources: bundle.sources || {}, children: CHILDREN, cut: [], dropped: [], typed: [], ffmpeg: process.env.UI_PROOF_FFMPEG || ffmpegPath() };
  // Everything ends inside the build's own time, and the scenarios early
  // enough for the redaction to read what they made: nothing unread leaves.
  env.last = t0 + cfg.budget.wall_ms;
  env.end = env.last - Math.min(cfg.budget.ocr_ms, cfg.budget.wall_ms / 3);
  env.late = () => now() >= env.end;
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
  // A limited sandbox network is a proxy: the browser goes through it like
  // every other tool, and an app started here is reached directly.
  const proxy = process.env.HTTPS_PROXY || process.env.https_proxy || '';
  // Without this, Playwright sends the sandbox's own addresses to the proxy
  // too, which refuses them, whatever `bypass` says.
  process.env.PLAYWRIGHT_DISABLE_FORCED_CHROMIUM_PROXIED_LOOPBACK = '1';
  env.browser = await chromium.launch(proxy ? { proxy: { server: proxy, bypass: 'localhost,127.0.0.1' } } : {});
  env.studio = async (w, h) => {
    if (!env.drawing) {
      env.drawing = await (await env.browser.newContext()).newPage();
      await env.drawing.evaluate(studio, { w, h, bar: BAR });
    }
    return env.drawing;
  };
  for (const side of cfg.sides) {
    if (!side.url || !account) continue;
    const why = await signIn(env, side);
    if (why) {
      side.url = '';
      Object.assign(results.sides[side.name], { how: 'none', why });
    }
  }
  const totalEnd = Math.min(now() + cfg.budget.total_ms, env.end);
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
  await redact(env, results);
  results.secs = (now() - t0) / 1000;
  // The film's raw pictures never leave: only the encoded, checked video.
  for (const d of readdirSync(media, { recursive: true })) {
    if (String(d).includes('film-raw')) rmSync(join(media, String(d)), { recursive: true, force: true });
  }
  writeFileSync(join(out, 'results.json'), JSON.stringify(results));
  const tar = spawnSync('tar', ['czf', '-', '-C', media, '.'], { maxBuffer: 512 * 1024 * 1024 });
  if (tar.status === 0) {
    parts(tar.stdout.toString('base64'), cfg.part_chars).forEach((p, i) => writeFileSync(join(out, `media.b64.${String(i).padStart(3, '0')}`), p));
  }
}

if (process.argv[1] && import.meta.url === new URL(`file://${process.argv[1]}`).href) {
  main().then(() => 0, (e) => {
    const out = process.env.CODERHELM_OUT || '.';
    let msg = String(e.message || e).split('\n')[0].slice(0, 300);
    for (const h of HELD) if (h) msg = msg.split(h).join('***');
    writeFileSync(join(out, 'results.json'), JSON.stringify({ error: msg }));
    return 1;
  }).then((code) => {
    // A server or a browser still open would keep this process, and the
    // build that waits for it, alive until its time limit.
    for (const c of CHILDREN) { try { process.kill(-c.pid); } catch {} }
    process.exit(code);
  });
}
