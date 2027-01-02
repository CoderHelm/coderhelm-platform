// CoderHelm's UI proof driver for Expo apps. It runs in the sandbox, from
// files the worker packs next to it, and drives an iOS simulator Expo hosts
// (EAS Simulators) through CoderHelm's own pinned eas-cli and agent-device:
//
// - config.json: the scenarios (data the model wrote, checked by
//   `common::ui_proof::expo`), the budgets, the OCR patterns, and under
//   `expo` the project, its update branches and the setup steps;
// - driver.mjs: the web driver, for its redaction rules;
// - the one-time secret (GH_TOKEN), JSON: the Expo token, the test account
//   and the values no frame may show. Read once, removed from the
//   environment; the token is given to eas-cli only.
//
// Nothing is built. The pull request's EAS Update and the base branch's are
// each opened by link on the same finished development build, in one
// session: the pull request first, then the base when the team wants a
// frame from before the change (`before`). Every session is stopped
// when the driver ends, and has a time limit of its own should the driver be
// cut off.
//
// What it writes to $CODERHELM_OUT is the web driver's contract:
// results.json and the media in numbered parts. A frame that shows a held
// value, an email address or a phone number is deleted and named.

import { readFileSync, writeFileSync, mkdirSync, rmSync, existsSync } from 'node:fs';
import { spawn, spawnSync } from 'node:child_process';
import { inflateSync } from 'node:zlib';
import { join, dirname } from 'node:path';
import { hitsIn, scrub, parts, sideWords, makeOcr, heldBy, UNREAL } from './driver.mjs';

const now = () => Date.now();
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const DEVICE_VERSION = '0.22.9';
const TAG = 'coderhelm-ui-proof';
// Updates whose commit is looked up, newest first.
const MAX_VIEWS = 5;
// Closing the app, ending the session and packing the frames.
const CLOSE_MS = 30_000;
// Fewer minutes than this show nothing: the session's start takes one.
const MIN_SESSION = 3;

// ── helpers (exported for expo.test.mjs) ───────────────────────────────────

/** The variables of a dotenv file eas-cli wrote. */
export function parseEnv(text) {
  const out = {};
  for (const line of String(text).split('\n')) {
    const m = line.match(/^\s*(?:export\s+)?([A-Z][A-Z0-9_]*)=(.*)$/);
    if (!m) continue;
    let v = m[2].trim();
    if (/^".*"$/.test(v)) {
      try { v = JSON.parse(v); } catch { v = v.slice(1, -1); }
    } else if (/^'.*'$/.test(v)) v = v.slice(1, -1);
    out[m[1]] = v;
  }
  return out;
}

/** The JSON eas-cli printed, whatever it wrote around it, or null. */
export function jsonOf(text) {
  const t = String(text);
  for (const open of ['{', '[']) {
    const i = t.search(open === '{' ? /^\{/m : /^\[/m);
    if (i < 0) continue;
    try { return JSON.parse(t.slice(i, t.lastIndexOf(open === '{' ? '}' : ']') + 1)); } catch { /* the other form */ }
  }
  return null;
}

const iosOf = (list) => ((list && list.currentPage) || []).filter((u) => /\bios\b/.test(String(u.platforms)) && !u.isRollBackToEmbedded);
const noneOn = (branch) => `no iOS update is published on the EAS Update branch \`${branch}\``;

/** The pull request's update: the newest published from its head commit (an
 *  older one would prove another change). `view` reads the commit Expo keeps
 *  with a group. A workflow on `pull_request` publishes from GitHub's test
 *  merge, so that commit counts too, and so does a message naming the head:
 *  GitHub makes the merge again when the base moves. Returns { group,
 *  runtime }, or { why, missing } when none is published yet. */
export async function pickHead(list, branch, { head, commits = [] }, view) {
  const all = iosOf(list);
  if (!all.length) return { why: noneOn(branch), missing: true };
  const short = head.slice(0, 7);
  for (const u of all.slice(0, MAX_VIEWS)) {
    const named = String(u.message).includes(short);
    const from = named ? [] : [].concat(await view(u.group)).map((x) => x && x.gitCommitHash);
    if (named || from.some((c) => c && commits.includes(c))) return { group: u.group, runtime: u.runtimeVersion };
  }
  return { why: `no update on \`${branch}\` was published from the commit \`${short}\``, missing: true };
}

/** The base's update: its newest on the pull request's runtime. */
export function pickBase(list, branch, runtime) {
  const all = iosOf(list);
  if (!all.length) return { why: noneOn(branch) };
  const got = all.find((u) => u.runtimeVersion === runtime);
  if (got) return { group: got.group, runtime };
  return { why: `no update on \`${branch}\` runs on the pull request's runtime ${runtime}` };
}

/** What the session may use of the time left before the sandbox stops, in
 *  whole minutes: the frames' reading and the way out are kept back. 0 when
 *  too little is left to show anything. */
export function sessionMinutes(left, minutes, ocrMs) {
  const m = Math.min(minutes, Math.floor((left - ocrMs - CLOSE_MS) / 60_000));
  return m >= MIN_SESSION ? m : 0;
}

/** The link that opens an update in a development build. */
export function updateLink(x, group) {
  return `${x.scheme}://expo-development-client/?url=${encodeURIComponent(`https://u.expo.dev/${x.project_id}/group/${group}`)}`;
}

const norm = (s) => String(s ?? '').replace(/\s+/g, ' ').trim().toLowerCase();
const names = (n) => [n.label, n.value, n.placeholder, n.identifier].map(norm).filter(Boolean);
const area = (n) => (n.rect ? n.rect.width * n.rect.height : Infinity);

const KINDS = {
  button: ['button'],
  link: ['link', 'button'],
  tab: ['tab', 'button'],
  heading: ['heading', 'header', 'text'],
  img: ['image'],
  textbox: ['text-field', 'secure-text-field', 'text-view', 'search-field'],
  searchbox: ['search-field', 'text-field'],
  switch: ['switch'],
  checkbox: ['checkbox', 'switch', 'button'],
  radio: ['radio', 'button'],
  alert: ['alert'],
  dialog: ['alert', 'sheet'],
};

/** Whether any of a node is on the screen. */
export function onScreen(n, screen) {
  const r = n.rect;
  if (!r || !screen) return true;
  return r.width > 0 && r.height > 0 && r.x < screen.width && r.y < screen.height && r.x + r.width > 0 && r.y + r.height > 0;
}

/** The nodes a step's target names, best first: an exact name before one
 *  that holds it, the kind the role asks for before another (many apps draw
 *  a button as a plain view), then the smallest. */
export function find(nodes, target) {
  const root = nodes.find((n) => n.kind === 'application');
  const screen = root && root.rect;
  const want = norm(target.by === 'role' ? target.name : target.text);
  const kinds = target.by === 'role' ? KINDS[target.role] || [target.role] : [];
  const out = [];
  for (const n of nodes) {
    if (n === root || !onScreen(n, screen)) continue;
    const kind = kinds.length === 0 || kinds.includes(n.kind);
    if (!want) {
      if (kinds.length && kind) out.push([0, n]);
      continue;
    }
    const all = names(n);
    const exact = all.includes(want);
    if (!exact && (target.exact || !all.some((x) => x.includes(want)))) continue;
    out.push([(exact ? 0 : 2) + (kind ? 0 : 1), n]);
  }
  return out.sort((a, b) => a[0] - b[0] || area(a[1]) - area(b[1])).map(([, n]) => n);
}

/** Whether a node, or anything inside it, holds a text. */
export function holds(nodes, node, text) {
  const want = norm(text);
  const inside = new Set([node.index]);
  for (const n of nodes) {
    if (inside.has(n.parentIndex)) inside.add(n.index);
    if (inside.has(n.index) && names(n).some((x) => x.includes(want))) return true;
  }
  return false;
}

/** The "Open" button of iOS's own question before an app's first link. */
export function openPrompt(nodes) {
  const asks = nodes.some((n) => n.kind === 'alert' && /^open in\b/i.test(n.label || ''));
  return asks ? nodes.find((n) => n.kind === 'button' && norm(n.label) === 'open') || null : null;
}

/** Everything the screen says, for the redaction and to see it settle. */
export function textOf(nodes) {
  return nodes.flatMap((n) => [n.label, n.value]).filter(Boolean).join('\n');
}

/** Whether a PNG shows anything below the status bar: an app's elements can
 *  be there, and be read, behind a splash screen that never left. */
export function drawn(png) {
  const width = png.readUInt32BE(16);
  const height = png.readUInt32BE(20);
  const channels = { 0: 1, 2: 3, 4: 2, 6: 4 }[png[25]];
  // A form this doesn't read is left to the OCR.
  if (!channels || png[24] !== 8 || png[28] !== 0) return true;
  const data = [];
  for (let at = 8; at < png.length; ) {
    const size = png.readUInt32BE(at);
    if (png.toString('latin1', at + 4, at + 8) === 'IDAT') data.push(png.subarray(at + 8, at + 8 + size));
    at += 12 + size;
  }
  const raw = inflateSync(Buffer.concat(data));
  const row = width * channels;
  let above = Buffer.alloc(row);
  const seen = new Map();
  let total = 0;
  for (let y = 0; y < height; y++) {
    const start = y * (row + 1);
    const filter = raw[start];
    const line = raw.subarray(start + 1, start + 1 + row);
    for (let i = 0; i < row; i++) {
      const a = i >= channels ? line[i - channels] : 0;
      const b = above[i];
      const c = i >= channels ? above[i - channels] : 0;
      let add = 0;
      if (filter === 1) add = a;
      else if (filter === 2) add = b;
      else if (filter === 3) add = (a + b) >> 1;
      else if (filter === 4) {
        const [pa, pb, pc] = [Math.abs(b - c), Math.abs(a - c), Math.abs(a + b - 2 * c)];
        add = pa <= pb && pa <= pc ? a : pb <= pc ? b : c;
      }
      line[i] = (line[i] + add) & 255;
    }
    above = line;
    if (y < height * 0.1 || y % 2) continue;
    for (let x = 0; x < width; x += 2) {
      let k = 0;
      for (let j = 0; j < Math.min(channels, 3); j++) k = k * 256 + line[x * channels + j];
      seen.set(k, (seen.get(k) || 0) + 1);
      total += 1;
    }
  }
  return total === 0 || Math.max(...seen.values()) / total < 0.998;
}

/** A setup value with the test account filled in. */
export function fillIn(value, secret) {
  return String(value).split('{email}').join(secret.email || '').split('{password}').join(secret.password || '');
}

/** A target in words, for a failure's line. */
export function words(t) {
  return t.by === 'role' ? `the ${t.role}${t.name ? ` "${t.name}"` : ''}` : `"${t.text}"`;
}

// ── commands ──────────────────────────────────────────────────────────────

/** Runs a command, never through a shell. */
function run(file, args, { env, cwd, timeout, input } = {}) {
  return new Promise((resolve) => {
    const child = spawn(file, args, { env, cwd, stdio: ['pipe', 'pipe', 'pipe'] });
    let out = '';
    let err = '';
    const timer = setTimeout(() => child.kill('SIGKILL'), Math.max(1000, timeout || 60_000));
    child.stdout.on('data', (b) => { out += b; });
    child.stderr.on('data', (b) => { err += b; });
    child.stdin.on('error', () => {});
    child.on('error', (e) => { clearTimeout(timer); resolve({ code: 1, out, err: String(e.message) }); });
    child.on('close', (code) => { clearTimeout(timer); resolve({ code: code ?? 1, out, err }); });
    child.stdin.end(input || '');
  });
}

/** eas-cli, the only command that gets the Expo token. */
async function eas(env, args, timeout = 90_000) {
  const r = await run(process.execPath, [env.easBin, ...args], {
    cwd: env.project,
    timeout,
    env: { ...process.env, ...(env.token ? { EXPO_TOKEN: env.token } : {}), CI: '1', EAS_NO_VCS: '1' },
  });
  const json = jsonOf(r.out);
  if (r.code !== 0 || !json) {
    const last = (r.err || r.out).trim().split('\n').filter((l) => !/command failed\.?$/.test(l)).pop() || 'no answer';
    throw new Error(`Expo said: ${last.trim().slice(0, 200)}`);
  }
  return json;
}

/** One agent-device command on the session's simulator. */
async function device(env, args, { timeout = 30_000, input } = {}) {
  const r = await run(process.execPath, [env.deviceBin, ...args, ...env.deviceArgs, '--json'], {
    timeout, input, cwd: env.project, env: { ...process.env, ...env.deviceEnv },
  });
  const json = jsonOf(r.out);
  if (!json || !json.success) {
    const why = (json && json.error && json.error.message) || (r.err || 'no answer').trim().split('\n').pop();
    throw new Error(String(why).split('\n')[0].slice(0, 200));
  }
  return json.data || {};
}

async function snapshot(env) {
  return (await device(env, ['snapshot'])).nodes || [];
}

// ── the steps ─────────────────────────────────────────────────────────────

/** Looks until `check` gives something, scrolling down for it once half the
 *  time is gone when `scroll` says so. */
async function until(env, check, timeout, scroll = false) {
  const start = now();
  let last = '';
  let scrolls = 0;
  for (;;) {
    try {
      const got = check(await snapshot(env));
      if (got) return got;
      last = '';
    } catch (e) { last = String(e.message || e); }
    if (now() - start >= timeout) throw new Error(last || 'timed out');
    if (scroll && scrolls < 4 && now() - start > timeout / 3) {
      scrolls += 1;
      await device(env, ['scroll', 'down']).catch(() => {});
    } else await sleep(400);
  }
}

async function locate(env, target, timeout, scroll = true) {
  return until(env, (nodes) => find(nodes, target)[0], timeout, scroll).catch((e) => {
    throw new Error(e.message === 'timed out' ? `${words(target)} isn't on the screen` : e.message);
  });
}

async function act(env, s, timeout, secret = {}) {
  switch (s.do) {
    case 'click':
    case 'check': {
      const n = await locate(env, s.target, timeout);
      await device(env, ['press', `@${n.ref}`]);
      return;
    }
    case 'fill': {
      const n = await locate(env, s.target, timeout);
      // Through stdin: a password is never in a process's arguments.
      await device(env, ['fill', `@${n.ref}`, '--text-stdin'], { input: fillIn(s.value, secret) });
      await device(env, ['keyboard', 'dismiss']).catch(() => {});
      return;
    }
    case 'expect': {
      if ((s.state || 'visible') === 'hidden') {
        await until(env, (nodes) => nodes.length > 1 && !find(nodes, s.target).length, timeout).catch((e) => {
          throw new Error(e.message === 'timed out' ? `${words(s.target)} is still on the screen` : e.message);
        });
        return;
      }
      await locate(env, s.target, timeout);
      if (s.text) {
        await until(env, (nodes) => find(nodes, s.target).some((n) => holds(nodes, n, s.text)), timeout).catch((e) => {
          throw new Error(e.message === 'timed out' ? `${words(s.target)} doesn't hold "${s.text}"` : e.message);
        });
      }
      return;
    }
    default: throw new Error(`an app can't take the step ${s.do}`);
  }
}

/** Takes the screen into `file`; whether anything is drawn on it. */
async function shoot(env, file) {
  await device(env, ['screenshot', file, '--pixel-density', '2']);
  return drawn(readFileSync(file));
}

/** Opens an update from a closed app (one opened over another can stay
 *  behind its splash screen) and waits until its first screen is drawn and
 *  stops changing. */
async function openApp(env, link, timeout) {
  const end = now() + timeout;
  let failed = '';
  // The command can wait on iOS's question; the loop below answers it.
  const opening = device(env, ['open', env.app, link, ...env.openArgs, '--relaunch', '--no-snapshot'], { timeout: Math.min(timeout, 60_000) })
    .catch((e) => { failed = String(e.message || e); });
  if (!env.prompted) await Promise.race([opening, sleep(6000)]);
  else await opening;
  let last = '';
  let same = 0;
  let blind = 0;
  let seen = '';
  while (now() < end) {
    let nodes = [];
    try { nodes = await snapshot(env); } catch (e) {
      seen = String(e.message || e);
      // Neither the link nor the screen answers: waiting only spends minutes.
      blind += 1;
      if (failed && blind >= 3) break;
      await sleep(1000);
      continue;
    }
    blind = 0;
    const ask = openPrompt(nodes);
    if (ask) {
      await device(env, ['press', `@${ask.ref}`]).catch(() => {});
      failed = '';
      await sleep(1500);
      continue;
    }
    env.prompted = true;
    const text = textOf(nodes);
    same = text && text === last && !/\b(downloading|bundling)\b/i.test(text) ? same + 1 : 0;
    last = text;
    if (same >= 2) {
      const look = join(`${env.media}-look`, 'open.png');
      if (await shoot(env, look).catch(() => false)) return;
      seen = 'its screen stayed blank';
    }
    await sleep(1200);
  }
  throw new Error(`the app didn't open (${failed || seen || 'its first screen never settled'})`);
}

/** Closes the welcome screens and signs in: once per side. */
async function setup(env, x, timeout) {
  for (const [i, s] of (x.setup || []).entries()) {
    try { await act(env, s, s.optional ? Math.min(4000, timeout) : timeout, env.secret); } catch (e) {
      if (!s.optional) throw new Error(`setup step ${i + 1} failed: ${e.message}`);
    }
  }
}

/** A frame of the screen, or '' when none may be kept. The screen's own
 *  text is read first: the OCR later only adds to it. */
async function frame(env, rel, what) {
  const file = join(env.media, rel);
  mkdirSync(dirname(file), { recursive: true });
  let text = '';
  try {
    text = textOf(await snapshot(env));
    const end = now() + 6000;
    // A screen on its way in is drawn a moment after its elements are there.
    while (!(await shoot(env, file))) {
      if (now() >= end) {
        rmSync(file, { force: true });
        return { rel: '', dropped: 'the screen was blank', blank: true };
      }
      await sleep(700);
    }
  } catch (e) { return { rel: '', dropped: `it couldn't be taken (${e.message})` }; }
  const hit = hitsIn(text, env.held, env.cfg.patterns);
  if (!hit) return { rel, dropped: '' };
  rmSync(file, { force: true });
  env.dropped.push(`the frame of ${what}: ${hit}`);
  return { rel: '', dropped: hit };
}

async function runLeg(env, sc, side, i, link, end) {
  const { cfg } = env;
  const t0 = now();
  const leg = { ran: true, why: '', assertions: [], video: '', gif: '', trace: '', console_errors: [], failed_requests: [], secs: 0 };
  let stopped = '';
  for (const s of sc.steps) {
    const isAssert = s.do === 'expect';
    if (!stopped && now() >= end) {
      stopped = `the ${Math.round(cfg.budget.side_ms / 1000)} second budget for this side ran out`;
      env.cut.push(`"${sc.criterion}" on ${sideWords(cfg, side)}: ${stopped}`);
    }
    if (stopped) {
      if (isAssert) leg.assertions.push({ says: s.says, passed: null, error: stopped });
      continue;
    }
    const timeout = Math.max(1000, Math.min(cfg.budget.step_ms, end - now()));
    let err = '';
    try {
      if (s.do === 'goto') leg.opened = false;
      if (s.do === 'goto') await openApp(env, link, Math.max(1000, Math.min(60_000, end - now())));
      else await act(env, s, timeout);
      if (s.do === 'goto') leg.opened = true;
    } catch (e) { err = scrub(String(e.message || e), env.held, cfg.patterns); }
    if (isAssert) {
      const n = leg.assertions.length;
      const f = await frame(env, `s${i}/${side}/a${n}.png`, `"${s.says}" on ${sideWords(cfg, side)}`);
      // What nobody could see isn't shown, whatever the elements say.
      const held = heldBy(sc, n, s, 0, !err);
      const passed = f.blank || (err && !held) ? null : !err;
      if (f.blank) err = f.dropped;
      else if (err && !held) err = UNREAL;
      leg.assertions.push({ says: s.says, held, passed, error: err, desktop: f.rel, dropped: f.dropped });
      if (err) stopped = 'an earlier check failed';
    } else if (err) {
      // The way to the check broke, which says nothing on the check itself.
      stopped = `the step before it couldn't be done (${err})`;
      leg.why = stopped;
    }
  }
  leg.secs = (now() - t0) / 1000;
  return leg;
}

// ── the session ───────────────────────────────────────────────────────────

/** Both sides' updates and the build they run on, read before any session
 *  is started: a missing one costs no simulator minutes. */
async function resolveSides(env, x) {
  const list = (branch) => eas(env, ['update:list', '--branch', branch, '--limit', '25', '--json', '--non-interactive']);
  const view = (group) => eas(env, ['update:view', group, '--json']);
  const read = async (branch, pick) => {
    try { return await pick(await list(branch)); } catch (e) { return { why: `\`${branch}\` couldn't be read (${e.message})` }; }
  };
  const head = await read(x.head_branch, (l) => pickHead(l, x.head_branch, x, view));
  if (head.why) return { head, base: { why: 'the pull request has no update to compare it with' } };
  const base = !x.before ? { skipped: true } : await read(x.base_branch, (l) => pickBase(l, x.base_branch, head.runtime));
  const builds = await eas(env, ['build:list', '--platform', 'ios', '--build-profile', x.build_profile, '--runtime-version', head.runtime, '--status', 'finished', '--limit', '5', '--json', '--non-interactive']);
  const build = builds.find((b) => b.isForIosSimulator && b.appIdentifier);
  if (!build) return { head: { why: `no finished \`${x.build_profile}\` build for the simulator runs on the runtime ${head.runtime}` }, base };
  return { head, base, build: build.id, app: build.appIdentifier };
}

async function startSession(env, x, build, minutes) {
  env.started = true;
  const session = await eas(env, ['simulator:start', '--platform', 'ios', '--type', 'agent-device', '--package-version', DEVICE_VERSION, '--build-id', build,
    '--name', x.session, '--tag', TAG, '--max-duration-minutes', String(minutes), '--max-idle-time-minutes', '3', '--json', '--non-interactive'], 240_000);
  env.session = String(session.deviceRunSessionUrl || '');
  env.deviceEnv = { ...env.deviceEnv, ...parseEnv(readFileSync(join(env.project, '.env.eas-simulator'), 'utf8')) };
}

async function stopSession(env) {
  if (!env.started) return;
  env.started = false;
  for (let i = 0; i < 2; i++) {
    const r = await run(process.execPath, [env.easBin, 'simulator:stop', '--non-interactive'], {
      cwd: env.project, timeout: 45_000, env: { ...process.env, EXPO_TOKEN: env.token || '', CI: '1', EAS_NO_VCS: '1' },
    });
    if (r.code === 0) return;
  }
  env.cut.push('the simulator session could not be stopped; it ends by itself at its time limit');
}

/** The OCR over every frame kept: what matches, or wasn't read, is deleted. */
async function redact(env, results) {
  const files = [];
  for (const sc of results.scenarios) {
    for (const side of ['head', 'base']) {
      for (const a of (sc.sides[side] || {}).assertions || []) if (a.desktop) files.push([a, side]);
    }
  }
  if (!files.length) return;
  const end = Math.min(now() + env.cfg.budget.ocr_ms, env.endsAt - CLOSE_MS / 2);
  const ocr = await makeOcr();
  for (const [a, side] of files) {
    let hit = '';
    if (ocr.error) hit = `the OCR couldn't start (${ocr.error})`;
    else if (now() >= end) hit = 'the OCR ran out of its time before reading it';
    else {
      try { hit = hitsIn(await ocr.read(join(env.media, a.desktop)), env.held, env.cfg.patterns); } catch (e) { hit = `the OCR couldn't read it (${String(e.message || e).slice(0, 120)})`; }
    }
    if (!hit) continue;
    rmSync(join(env.media, a.desktop), { force: true });
    env.dropped.push(`the frame of "${a.says}" on ${sideWords(env.cfg, side)}: ${hit}`);
    a.desktop = '';
    a.dropped = hit;
  }
  if (ocr.stop) await ocr.stop().catch(() => {});
}

export async function main() {
  const out = process.env.CODERHELM_OUT || '.';
  const cfg = JSON.parse(readFileSync(process.env.UI_PROOF_CONFIG || 'config.json', 'utf8'));
  const x = cfg.expo;
  let secret = {};
  try { secret = JSON.parse((process.env.GH_TOKEN || '').trim() || '{}'); } catch { secret = {}; }
  delete process.env.GH_TOKEN; delete process.env.GITHUB_TOKEN;
  const media = process.env.UI_PROOF_MEDIA || '/tmp/ch-expo-proof';
  rmSync(media, { recursive: true, force: true });
  mkdirSync(media, { recursive: true });
  // Frames looked at and never kept.
  mkdirSync(`${media}-look`, { recursive: true });
  // eas-cli reads the project from a folder: this one names it and nothing else.
  const project = `${media}-project`;
  rmSync(project, { recursive: true, force: true });
  mkdirSync(project, { recursive: true });
  writeFileSync(join(project, 'package.json'), JSON.stringify({ name: 'proof', version: '1.0.0', private: true }));
  writeFileSync(join(project, 'app.json'), JSON.stringify({ expo: { name: 'proof', slug: x.slug, extra: { eas: { projectId: x.project_id } } } }));
  const mods = join(process.cwd(), 'node_modules');
  // A simulator of the person's own Mac, to run the driver without a session.
  const local = process.env.EXPO_PROOF_UDID || '';
  const env = {
    cfg, media, project, secret, token: secret.expo_token || '',
    held: (secret.held || []).filter((h) => typeof h === 'string' && h.length >= 6),
    easBin: join(mods, 'eas-cli', 'bin', 'run'),
    deviceBin: join(mods, 'agent-device', 'bin', 'agent-device.mjs'),
    deviceArgs: ['--session', 'coderhelm'],
    openArgs: ['--platform', 'ios', ...(local ? ['--udid', local] : [])],
    deviceEnv: { AGENT_DEVICE_STATE_DIR: `${media}-state` },
    cut: [], dropped: [], session: '', started: false, prompted: false,
    // Everything ends by then, the install before this driver included.
    endsAt: x.ends_at || Infinity,
  };
  const t0 = now();
  const results = { sides: {}, scenarios: cfg.scenarios.map((s) => ({ criterion: s.criterion, sides: {} })), cut: env.cut, dropped: env.dropped, secs: 0 };
  const onEnd = () => { stopSession(env).finally(() => process.exit(1)); };
  process.once('SIGTERM', onEnd);
  process.once('SIGINT', onEnd);
  try {
    const at = await resolveSides(env, x);
    const not = (side, why) => {
      results.sides[side] = { how: 'none', why: scrub(why, env.held, cfg.patterns) };
      for (const sc of results.scenarios) if (!sc.sides[side]) sc.sides[side] = { ran: false, why: results.sides[side].why, assertions: [] };
    };
    // Left out on purpose, which is no gap in the proof.
    const skip = (side) => {
      results.sides[side] = { how: 'none', why: '' };
      for (const sc of results.scenarios) sc.sides[side] = { ran: false, skipped: true, why: '', assertions: [] };
    };
    const minutes = sessionMinutes(env.endsAt - now(), x.minutes, cfg.budget.ocr_ms);
    if (at.head.why) {
      if (at.head.missing) results.missing = true;
      not('head', at.head.why);
      not('base', at.base.why || 'the pull request could not be run');
    } else if (!minutes) {
      for (const side of ['head', 'base']) not(side, 'too little of the sandbox\'s time was left for a simulator session');
    } else {
      env.app = at.app;
      if (minutes < x.minutes) env.cut.push(`the session had ${minutes} of its ${x.minutes} minutes: the sandbox's time ran short`);
      const opened = now();
      if (!local) await startSession(env, x, at.build, minutes);
      // The session's own limit counts from its start.
      const total = Math.min(now() + cfg.budget.total_ms, opened + minutes * 60_000 - 5_000);
      const half = now() + (total - now()) / 2;
      for (const side of ['head', 'base']) {
        if (at[side].why) { not(side, at[side].why); continue; }
        if (at[side].skipped) { skip(side); continue; }
        const end = side === 'head' && at.base.group ? half : total;
        const link = updateLink(x, at[side].group);
        try {
          await openApp(env, link, Math.min(90_000, Math.max(1000, end - now())));
          await setup(env, x, cfg.budget.step_ms);
        } catch (e) { not(side, String(e.message || e)); continue; }
        results.sides[side] = { how: 'simulator', why: '' };
        for (const [i, sc] of cfg.scenarios.entries()) {
          results.scenarios[i].sides[side] = now() >= end
            ? { ran: false, why: 'the simulator minutes ran out before it', assertions: [] }
            : await runLeg(env, sc, side, i, link, end);
        }
      }
    }
  } finally {
    await device(env, ['close'], { timeout: 10_000 }).catch(() => {});
    await stopSession(env);
  }
  await redact(env, results);
  results.secs = (now() - t0) / 1000;
  results.session = env.session;
  writeFileSync(join(out, 'results.json'), JSON.stringify(results));
  const tar = spawnSync('tar', ['czf', '-', '-C', media, '.'], { maxBuffer: 512 * 1024 * 1024 });
  if (tar.status === 0) {
    parts(tar.stdout.toString('base64'), cfg.part_chars).forEach((p, i) => writeFileSync(join(out, `media.b64.${String(i).padStart(3, '0')}`), p));
  }
}

if (process.argv[1] && existsSync(process.argv[1]) && import.meta.url === new URL(`file://${process.argv[1]}`).href) {
  let held = [];
  try { held = JSON.parse(process.env.GH_TOKEN || '{}').held || []; } catch { held = []; }
  main().then(() => process.exit(0), (e) => {
    let msg = String(e.message || e).split('\n')[0].slice(0, 300);
    for (const h of held) if (h) msg = msg.split(h).join('***');
    writeFileSync(join(process.env.CODERHELM_OUT || '.', 'results.json'), JSON.stringify({ error: msg }));
    process.exit(1);
  });
}
