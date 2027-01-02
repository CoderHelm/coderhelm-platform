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
import { join, dirname, relative } from 'node:path';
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

/** What a page draws with. A beacon or a report it only sends isn't. */
const DRAWS = /^(document|script|stylesheet|image|media|font|xhr|fetch|eventsource|websocket)$/;
/** What the sandbox's proxy puts on an answer that is its own refusal and no
 *  site's (`egress_proxy.py`). */
const REFUSAL = 'x-coderhelm-egress';
/** The browser's network codes for a host it never got an answer from: the
 *  proxy of a limited network refused it, or nothing answered there. */
const PROXY = /^net::ERR_(TUNNEL_CONNECTION_FAILED|PROXY_|NO_SUPPORTED_PROXIES|SOCKS_)/;
const NO_ANSWER = /^net::ERR_(NAME_|CONNECTION_|ADDRESS_|INTERNET_DISCONNECTED|NETWORK_|TIMED_OUT|EMPTY_RESPONSE)/;
/** How long a request may go unanswered before it counts the same, in ms. */
export const UNANSWERED_MS = 3000;
/** What the browser says of the proxy's refusal when it hides the answer
 *  from the page: one it may not read, or may not draw. */
const HIDDEN = /^net::ERR_(FAILED|BLOCKED_BY_ORB)$/;

/** The host a request shows the sandbox couldn't reach, or ''. `r`: its
 *  address, what it is for (Playwright's resource type), the browser's
 *  network code when it failed, or how long it has gone unanswered;
 *  `refused`: the answer is the proxy's own; `proxied`: a plain http request
 *  that went through the proxy, whose refusal looks like a site's answer. The
 *  app's own host counts only when the proxy refused it: anything else it
 *  does may be the change's doing. */
export function unreachedHost(r, sideHost) {
  if (!DRAWS.test(r.type)) return '';
  let host = '';
  try { host = new URL(r.url).host; } catch { return ''; }
  const code = (/net::ERR_[A-Z_]+/.exec(r.code || '') || [''])[0];
  if (r.refused || PROXY.test(code)) return host;
  if (host === sideHost) return '';
  return NO_ANSWER.test(code) || (r.waited || 0) >= UNANSWERED_MS || (r.proxied && HIDDEN.test(code)) ? host : '';
}

/** A request as it is compared and named: `GET /api/carts/:id`. What is made
 *  up at run time (an id, a number) is left out of its path. */
export function askedOf(method, url) {
  let path = '';
  try { path = new URL(url).pathname; } catch { return ''; }
  const parts = path.split('/').map((s) => (/^(\d+|[0-9a-f]{8}-[0-9a-f-]{27}|(?=.*\d)[0-9a-z_-]{16,})$/i.test(s) ? ':id' : s));
  return `${method} ${parts.join('/')}`.slice(0, 160);
}

/** Tells each error of a side's own server by what the other side's answered
 *  to the same request at the same step: `same` (an error too), `fine`, or
 *  `unknown`. `answers`: `step request` and its status. */
export function compareBroke(broke, answers) {
  return broke.map((b) => {
    const there = answers ? answers.get(`${b.step} ${b.asked}`) : undefined;
    return { ...b, other: there === undefined ? 'unknown' : there >= 500 ? 'same' : 'fine' };
  });
}

/** Why a check that missed proves nothing about the change, or '': the same
 *  evidence as `common::ui_proof::Failure::of` asks for, in its order. */
export function unproven(leg, a) {
  if (!leg.opened) return "the page wasn't seen to open";
  if ((leg.unreached || []).length) return missingWords(leg.unreached);
  if ((leg.waiting || []).length) return `the app had not answered \`${leg.waiting[0]}\` yet, so it was still building the page`;
  const b = (leg.broke || []).find((x) => x.other !== 'fine');
  if (b) return `the app's own server answered ${b.status} to \`${b.asked}\`${b.other === 'same' ? " on both sides, so the change isn't what broke it" : ', and nothing shows whether it did so before the change'}`;
  return a.held ? '' : UNREAL;
}

/** Whether a criterion has a verdict from its run on the pull request: it
 *  failed with its evidence, or every check passed. The same as
 *  `common::ui_proof`'s, held together by fixture/verdicts.json. */
export function hasVerdict(leg) {
  const all = (leg && leg.ran && leg.assertions) || [];
  const missed = all.find((a) => a.passed === false);
  if (missed) return !unproven(leg, missed);
  return all.length > 0 && all.every((a) => a.passed === true);
}

const SIGN_IN_PATH = /(^|[/_-])(sign-?in|log-?[io]n|auth|oauth2?|sso)([/_-]|$)/i;

/** A button that says it signs in, one that could be anything's, and one of
 *  another way in ("Continue with ..."). Any other says what it does, and
 *  that is no sign-in: "Place order", "Create account", "Save". */
const SIGNS_IN = /\b(sign|log)[ -]?(in|on)\b|\blogin\b/i;
const ANYTHING = /^\W*(continue|next|go( on)?|submit|enter|ok(ay)?|proceed|unlock|confirm)?\W*$/i;
const OTHER_WAY = /\b(continue|sign ?in|log ?in) (with|using)\b/i;
const ASIDE = /\b(show|hide|forgot|forgotten|reset|cancel|back|close|dismiss|help)\b/i;

/** The kinds of form, the one that says most of the page first. */
const KINDS = ['sign_in', 'unsure', 'app', 'own_act', 'name'];
/** The kinds that may be how a page asks who is there. */
const WHO = ['sign_in', 'unsure', 'name'];

/** What the fields on a page say it is: 'sign_in'; 'app', a page of the app
 *  with a password of its own (it makes an account, changes a password, asks
 *  for more); 'own_act', its button does something else; 'unsure'; 'name', it
 *  asks for a name and its button could be anything's; or 'none'.
 *  `seen`: what [`fieldsShown`] read. */
export function formKind(seen) {
  const titled = SIGNS_IN.test(seen.title) || SIGNS_IN.test(seen.heading);
  const known = !seen.lang || /^en\b/i.test(seen.lang);
  // A name asked for at the edge of a page (a newsletter in its footer) is
  // never how the page itself asks who is there.
  const kinds = seen.groups.filter((g) => g.passwords || (g.names && !g.aside)).map((g) => {
    if (g.fresh || g.passwords > 1 || g.others) return 'app';
    const says = g.says.filter((t) => !ASIDE.test(t));
    if (says.some((t) => SIGNS_IN.test(t))) return 'sign_in';
    // What a button in another language does isn't known.
    const does = says.some((t) => !ANYTHING.test(t) && !OTHER_WAY.test(t));
    if (does && known) return 'own_act';
    if (titled || says.some((t) => OTHER_WAY.test(t))) return 'sign_in';
    if (g.passwords) return 'unsure';
    // In another language, the one thing a page asks for may be who is there.
    return does && seen.groups.length === 1 ? 'unsure' : 'name';
  });
  // A sign-in beside the page's own form is an offer, unless the page is
  // named after it.
  if (kinds.includes('app') && !titled) return 'app';
  for (const k of KINDS) if (kinds.includes(k)) return k;
  return titled && seen.ways ? 'sign_in' : 'none';
}

/** The same for a page with something drawn over it (`front`: what isn't under
 *  that). Both are read: a sign-in is one beneath a cookie banner, and one on
 *  top of a checkout. */
export function kindOf(seen) {
  const both = [formKind(seen), ...(seen.front ? [formKind({ ...seen, ...seen.front })] : [])];
  return KINDS.find((k) => both.includes(k)) || 'none';
}

/** Whether a page asks to sign in: 'yes', 'unsure' or 'no'. The one rule for
 *  a scenario and for a look: unsure, a scenario's check couldn't be made and
 *  a look isn't kept. `asked`: the path that was to open; `at`: where the page
 *  is; `sent`: opening it led somewhere else, and it is still there; `status`:
 *  what the page itself was answered with; `form`: [`formKind`]; `passed`:
 *  where the last check of the same scenario passed, and the form that was
 *  there then; `own`: the scenario signs in by itself ([`signsInItself`]). */
export function asksToSignIn({ asked, at, sent = false, status = 0, form = 'none', passed = null, own = false }) {
  const auth = at !== asked && SIGN_IN_PATH.test(at);
  const refused = status === 401 || status === 403;
  // Where a check passed is the page under test, for as long as the same is
  // on it: a sign-in drawn there since is not. Nor is one the browser was
  // sent to, whatever could be read on it.
  const same = !!passed && passed.at === at && passed.form === form;
  if (same && !(sent && (auth || refused || WHO.includes(form)))) return 'no';
  if (own && !sent && !auth) return 'no';
  if (refused || auth) return 'yes';
  // A sign-in page that was asked for is the page under test.
  if (!sent && at === asked && SIGN_IN_PATH.test(asked)) return 'no';
  // A page below the one that was asked for (`/checkout/contact`) is still
  // that one: an email it asks for isn't who is there.
  const below = asked !== '/' && at.startsWith(`${asked}/`);
  if (form === 'own_act' || form === 'name') return sent && !below ? 'unsure' : 'no';
  return form === 'sign_in' ? 'yes' : form === 'unsure' ? 'unsure' : 'no';
}

/** Whether a scenario signs in by itself, after one more of its steps: it
 *  filled in the sign-in that was there. An email typed into a checkout is
 *  none, and once a check passed on a page without a sign-in, one that comes
 *  later isn't its own. `did`: 'fill' or 'pass'; `form`: what is on the page. */
export function signsInItself(was, did, target, form) {
  const asks = WHO.includes(form);
  if (did === 'pass') return was && asks;
  return was || (asks && /pass|user|e-?mail|log.?in|sign.?in/i.test(JSON.stringify(target || '')));
}

/** Why a check that didn't pass says nothing about the change, from the
 *  hosts the sandbox couldn't reach; '' when it reached them all. */
export function missingWords(hosts) {
  const all = [...hosts];
  if (!all.length) return '';
  const named = `${all.slice(0, 3).join(', ')}${all.length > 3 ? ` and ${all.length - 3} more` : ''}`;
  const away = all.some((h) => !/^(localhost|127\.|\[::1\])/.test(h));
  return `the page asks ${named}, which the sandbox couldn't reach${away ? '; add it to the hosts the sandbox may reach' : ''}`;
}

/** Said of a check that looks for something nobody has seen. */
export const UNREAL = 'what it looks for is neither in the code nor on the page';

/** Where what check `n` of a scenario looks for was found: 'code' (the code
 *  of the side it ran on), 'page' or ''. `there`: the elements the page has
 *  for it; `passed`: it was seen; `head`: for the base, the checks' results
 *  on the pull request, where what was seen is real. */
export function heldBy(sc, n, s, there, passed, head = null) {
  if (((head ? sc.in_base : sc.in_code) || [])[n]) return 'code';
  if (passed || (head && head[n] && head[n].passed === true)) return 'page';
  if (s.do !== 'expect') return '';
  return s.state === 'hidden' || (there > 0 && !s.text) ? 'page' : '';
}

/** Where two sides of a page differ, as the elements' places in it: the
 *  first on the pull request that isn't on the base as it is there, and its
 *  place (or the nearest around it) on the base; an element the pull request
 *  took out the other way round. '' for a side means its whole page. Each
 *  side: `[place, what it looks like]` in the page's order. */
export function changedAt(head, base) {
  const h = new Map(head || []);
  const b = new Map(base || []);
  if (!h.size || !b.size) return { head: '', base: '' };
  const near = (place, all) => {
    let p = place;
    while (p && !all.has(p)) p = p.includes('>') ? p.slice(0, p.lastIndexOf('>')) : '';
    return p === 'body' ? '' : p;
  };
  for (const [p, look] of h) if (p !== 'body' && b.get(p) !== look) return { head: p, base: near(p, b) };
  for (const p of b.keys()) if (!h.has(p)) return { head: near(p, h), base: p };
  return { head: '', base: '' };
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
export const STILL_MS = 1600;
/** The longest one chapter runs, in ms: a longer one is played faster. */
export const CHAPTER_MS = 9000;

/** A video shorter than this shows nothing a person can follow. */
export const MIN_FILM_MS = 2000;

/** Why a video isn't kept, or '': `total` ms long, `blank` of them with
 *  nothing on the page. */
export function noFilm(total, blank) {
  if (blank >= total / 2) return 'the page stayed blank';
  if (total < MIN_FILM_MS) return 'the page was up for less than 2 seconds';
  return '';
}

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

/** Runs in the page: puts the mask style into every open shadow root too,
 *  where the page's own style doesn't reach, and has the fields looked at
 *  again. */
function maskIn(css) {
  const walk = (root) => {
    for (const el of root.querySelectorAll('*')) {
      if (!el.shadowRoot) continue;
      if (!el.shadowRoot.getElementById('__coderhelm_mask')) {
        const st = document.createElement('style');
        st.id = '__coderhelm_mask';
        st.textContent = css;
        el.shadowRoot.appendChild(st);
      }
      walk(el.shadowRoot);
    }
  };
  walk(document);
  document.dispatchEvent(new Event('__coderhelm_look'));
}

/** Paints over what is private as the page is now: before every picture. */
async function hide(page, masks) {
  await page.evaluate(maskIn, maskCss(masks)).catch(() => {});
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

/** Presses `l`, and tells whether the press got there: `act.sent` is set just
 *  before it, and from then on it is never made again. What may still be in
 *  the way is found by a try without the press. The navigation it starts is
 *  waited for by [`landed`], not here: a page that takes its time isn't a
 *  press that failed. */
async function press(l, timeout, act) {
  const end = now() + timeout;
  await l.click({ trial: true, timeout });
  const got = await l.evaluateHandle((el) => {
    const seen = { it: false };
    // On the document, so that a page that draws the button again in between
    // isn't missed; what comes in the way is held back before it.
    for (const e of ['pointerdown', 'mousedown', 'click']) el.ownerDocument.addEventListener(e, (x) => { seen.it = seen.it || x.isTrusted; }, { capture: true, once: true });
    return seen;
  });
  act.sent = true;
  // Made once, so it has time enough even when the try took nearly all.
  await l.click({ noWaitAfter: true, timeout: Math.max(2000, end - now()) });
  // A page on its way out may not answer any more: then it got there.
  const there = await Promise.race([got.evaluate((x) => x.it).catch(() => true), sleep(1000).then(() => true)]);
  if (!there) throw new Error('something came in the way of the press');
}

/** Waits for the page a press leads to, if it leads to one. */
async function landed(page, net, ms) {
  const end = now() + ms;
  // A link or a form goes on its way in a task of its own.
  await sleep(100);
  if (!net.moving()) return;
  while (net.moving()) {
    if (now() >= end) throw new Error('the page it leads to had not come yet');
    await sleep(100);
  }
  await page.waitForLoadState('domcontentloaded', { timeout: Math.max(1, end - now()) }).catch(() => {});
}

/** Runs a step, or goes on with one that was begun (`act`, kept between the
 *  two): '' or why it failed. Opening a page and looking at it are done
 *  again, and a field is filled again while it is the same one. A press that
 *  was made is not: only what it started is waited for. */
export async function attempt({ page, net, s, act, base, time, wrap, hand }) {
  const end = now() + time;
  try {
    if (act.failed) throw act.failed;
    if (!act.sent) {
      try {
        await step(page, s, base, time, wrap, hand, act);
      } catch (e) {
        if (act.sent) act.failed = e;
        throw e;
      }
    }
    if (act.sent) await landed(page, net, end - now());
    return '';
  } catch (e) { return String(e.message || e).split('\n')[0]; }
}

/** Runs one step; throws with a one-line reason when it fails. `act`: what of
 *  it was done, so that no press is made twice ([`attempt`]). */
async function step(page, s, base, timeout, wrap = (u) => u, hand = QUIET, act = {}) {
  switch (s.do) {
    case 'goto': {
      const url = joinPath(base, s.path);
      if (!url) throw new Error(`\`${s.path}\` isn't a path on the side's own host`);
      const end = now() + timeout;
      // A page that came and still gets the rest of itself isn't asked for
      // again: that would start it from the top.
      if (!act.came) {
        const res = await page.goto(wrap(url), { waitUntil: 'commit', timeout });
        if (res && res.status() >= 400) throw new Error(`the page answered ${res.status()}`);
        act.came = true;
      }
      await page.waitForLoadState('domcontentloaded', { timeout: Math.max(1, end - now()) });
      // An image that never comes doesn't keep the page from being read.
      await page.waitForLoadState('load', { timeout: Math.max(1, end - now()) }).catch(() => {});
      await page.waitForLoadState('networkidle', { timeout: Math.min(3000, timeout) }).catch(() => {});
      return;
    }
    case 'click': {
      const l = locate(page, s.target).first();
      await reach(page, l, timeout, hand);
      return press(l, timeout, act);
    }
    case 'fill': {
      const l = locate(page, s.target).first();
      const field = await l.elementHandle({ timeout });
      if (act.field && !(await field.evaluate((a, b) => a === b, act.field).catch(() => false))) throw new Error('the field it was typing into is gone');
      act.field = field;
      return type(page, l, s.value, timeout, hand);
    }
    case 'select': {
      const l = locate(page, s.target).first();
      await reach(page, l, timeout, hand);
      let index = -1;
      await poll(async () => {
        index = await l.evaluate((el, want) => {
          const all = [...(el.options || (el.control && el.control.options) || [])];
          const said = all.findIndex((o) => (o.label || o.text).trim() === want.trim());
          return said < 0 ? all.findIndex((o) => o.value === want) : said;
        }, s.option);
        return index >= 0 || `it has no option "${s.option}"`;
      }, timeout);
      act.sent = true;
      await l.selectOption({ index }, { timeout });
      return;
    }
    case 'check': {
      const l = locate(page, s.target).first();
      await reach(page, l, timeout, hand);
      await l.check({ trial: true, timeout });
      act.sent = true;
      return l.check({ timeout });
    }
    case 'press':
      act.sent = true;
      return page.keyboard.press(s.key === 'Space' ? ' ' : s.key);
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
    // A part with a style of its own has the masks from the moment it is
    // made, a closed one too. They come last in its own list of styles, and
    // stay there when the page puts another in its place. What fails here is
    // ours alone: the page's own call goes through and gives what it gives.
    let sheet = null;
    try { sheet = new CSSStyleSheet(); sheet.replaceSync(css); } catch {}
    const list = Object.getOwnPropertyDescriptor(ShadowRoot.prototype, 'adoptedStyleSheets');
    if (!sheet || !list || !list.set) return;
    const paint = (root) => {
      try {
        const others = [...list.get.call(root)].filter((x) => x !== sheet);
        list.set.call(root, [...others, sheet]);
      } catch {}
    };
    const attach = Element.prototype.attachShadow;
    Element.prototype.attachShadow = function attachShadow(...how) {
      const root = attach.apply(this, how);
      paint(root);
      return root;
    };
    Object.defineProperty(ShadowRoot.prototype, 'adoptedStyleSheets', {
      ...list,
      set(styles) {
        list.set.call(this, styles);
        paint(this);
      },
    });
  }, maskCss(cfg.masks));
  await context.addInitScript(markPrivate, cfg.patterns);
  await guard(context, side, access);
  return context;
}

/** The page's own pictures while a scenario runs, each with its time, and
 *  where the pointer went. */
async function startFilm(context, page, viewport, dir, masks) {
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
  // What is private is painted over all along: a part of the page that comes
  // later gets its masks before the next picture.
  let on = true;
  // Sent past the trace, which would keep a copy of the page for each.
  const paint = `(${maskIn})(${JSON.stringify(maskCss(masks))})`;
  const keep = (async () => {
    while (on && !page.isClosed()) {
      await cdp.send('Runtime.evaluate', { expression: paint }).catch(() => {});
      await sleep(50);
    }
  })();
  film.stop = async () => {
    on = false;
    await cdp.send('Page.stopScreencast').catch(() => {});
    await keep;
  };
  await cdp.send('Page.startScreencast', { format: 'jpeg', quality: 92, maxWidth: viewport[0], maxHeight: viewport[1], everyNthFrame: 1 });
  return film;
}

/** Runs in a frame: the fields a person sees for a name or a password, form by
 *  form, with the other fields and the buttons beside them. */
function fieldsShown() {
  const WHO = /\b(user ?(name|id)?|e-?mail|login|account|phone|member(ship)? (number|id))\b/i;
  const all = (root, sel) => {
    const out = [...root.querySelectorAll(sel)];
    for (const el of root.querySelectorAll('*')) if (el.shadowRoot) out.push(...all(el.shadowRoot, sel));
    return out;
  };
  const shows = (el) => {
    const r = el.getBoundingClientRect();
    return r.width > 0 && r.height > 0 && getComputedStyle(el).visibility !== 'hidden';
  };
  const text = (el) => (el.innerText || el.value || el.getAttribute('aria-label') || '').trim().slice(0, 200);
  // Under a box drawn over the page: nobody can use it.
  const covered = (el) => {
    const r = el.getBoundingClientRect();
    const x = r.left + r.width / 2, y = r.top + r.height / 2;
    if (x < 0 || y < 0 || x >= innerWidth || y >= innerHeight) return false;
    let top = document.elementFromPoint(x, y);
    while (top && top.shadowRoot) {
      const in_ = top.shadowRoot.elementFromPoint(x, y);
      if (!in_ || in_ === top) break;
      top = in_;
    }
    if (!top || top === el || el.contains(top) || top.contains(el)) return false;
    // Its own label, an icon in it, or anything else of its form isn't.
    const near = el.form || (el.parentElement && el.parentElement.parentElement);
    return !(near && near !== document.body && near.contains(top)) && ![...(el.labels || [])].some((l) => l.contains(top));
  };
  const fields = all(document, 'input,select,textarea').filter(shows)
    .filter((f) => !/^(hidden|submit|button|image|reset|search|checkbox|radio)$/i.test(f.getAttribute('type') || 'text'));
  const buttons = all(document, 'button,[role="button"],input[type="submit"],input[type="button"],input[type="image"]').filter(shows);
  const headings = all(document, 'h1,[role="heading"][aria-level="1"],:is(dialog,[role="dialog"]) :is(h2,h3)').filter(shows);
  // The forms and the heading of what `takes` lets through.
  const read = (takes) => {
    const groups = new Map();
    const group = (el) => {
      const key = el.form || el.closest('form,dialog,[role="dialog"]') || el.getRootNode();
      if (!groups.has(key)) groups.set(key, { passwords: 0, fresh: false, names: 0, others: 0, says: [], aside: !!el.closest('header,nav,footer,aside') });
      return groups.get(key);
    };
    for (const f of fields.filter(takes)) {
      const type = (f.getAttribute('type') || 'text').toLowerCase();
      const g = group(f);
      const is = [f.name, f.id, f.placeholder, f.getAttribute('aria-label') || '', ...[...(f.labels || [])].map(text)].join(' ').replace(/[_-]/g, ' ');
      if (type === 'password') {
        g.passwords += 1;
        if (/new-password/.test(f.autocomplete || '')) g.fresh = true;
      } else if (/^(text|email|tel)$/.test(type) && (type === 'email' || /\b(username|webauthn)\b/.test(f.autocomplete || '') || WHO.test(is))) g.names += 1;
      else g.others += 1;
    }
    // A "Log in" at the top of every page is no form's button.
    for (const b of buttons.filter(takes)) if (b.form || !b.closest('header,nav,footer')) group(b).says.push(text(b));
    return { groups: [...groups.values()], heading: headings.filter(takes).map(text).join(' ') };
  };
  const under = new Set([...fields, ...buttons, ...headings].filter(covered));
  const ways = all(document, 'a,button,[role="button"]').some((b) => shows(b) && /\b(continue|sign ?in|log ?in) (with|using)\b/i.test(text(b)));
  return {
    title: document.title,
    ...read(() => true),
    front: under.size ? read((el) => !under.has(el)) : null,
    lang: document.documentElement.lang || '',
    ways,
    size: innerWidth * innerHeight,
  };
}

const SIGN_IN = {
  yes: 'the page asked to sign in; save a test account in Preview access',
  unsure: 'the page seems to have asked to sign in; save a test account in Preview access',
  no: '',
};

/** What the page's fields say it is; null while it can't be read (the page is
 *  on its way to another). A small frame in it isn't the page. */
async function formOn(page) {
  const main = page.mainFrame();
  const all = await Promise.all(page.frames().map(async (f) => ({ main: f === main, seen: await f.evaluate(fieldsShown).catch(() => null) })));
  const own = all.find((f) => f.main);
  if (!own || !own.seen) return null;
  const kinds = all.filter((f) => f.main || (f.seen && f.seen.size * 4 >= own.seen.size)).map((f) => kindOf(f.seen));
  return KINDS.find((k) => kinds.includes(k)) || 'none';
}

/** Why the page isn't the one that was asked for, or '' (`why`): it went to
 *  another site, it asks to sign in, or it keeps going on to another one; and
 *  why no picture of it is kept, or '' (`hide`): it may ask who is there, a
 *  check that passed on it or not. `asked`: the path that was to open;
 *  `more`: what a scenario knows beside it ([`asksToSignIn`]). */
async function strayed(page, side, net, asked, more = null) {
  const end = (u) => new URL(u, side.url).pathname.replace(/\/$/, '') || '/';
  for (let i = 0; i < 3; i++) {
    const form = await formOn(page);
    let at;
    try { at = new URL(page.url()); } catch { return { why: 'the page has no address', hide: '' }; }
    if (/^https?:$/.test(at.protocol) && at.host !== new URL(side.url).host) {
      const why = `the page went to ${at.host}, outside the site under test`;
      return { why, hide: !form || WHO.includes(form) || SIGN_IN_PATH.test(at.pathname) ? why : '' };
    }
    if (form) {
      const to = end(joinPath(side.url, asked) || asked);
      const here = end(at.href);
      const facts = { asked: to, at: here, status: net.status(), form, sent: here !== to, ...(more ? more(here) : {}) };
      return { why: SIGN_IN[asksToSignIn(facts)], hide: unseen(SIGN_IN[asksToSignIn({ ...facts, passed: null })]) };
    }
    await page.waitForLoadState('domcontentloaded', { timeout: 3000 }).catch(() => {});
  }
  const why = 'the page kept going on to another one';
  return { why, hide: why };
}

/** Why a failed step says nothing about the change, or '': the page asks
 *  hosts the sandbox couldn't reach, the app was still building what it
 *  shows, or it isn't the page that was asked for (`where`, [`strayed`]).
 *  Then the check couldn't be made; it didn't fail. */
function notTheChange(net, waiting, where) {
  return missingWords(net.unreached()) || (waiting.length ? unproven({ opened: true, waiting }, {}) : '') || where.why;
}

/** What is said in the place of a picture or a video that was let go. */
const unseen = (why) => why.split(';')[0];

/** Follows what a page asks of the network: which hosts never answered, what
 *  the app's own host still owes it, and what that one answered with an error
 *  of its own. Requests the page makes, its event streams and its sockets.
 *  `known`: what another run waited for in vain ([`settle`]). */
export async function watchNetwork(context, page, side, known = new Set()) {
  const own = new URL(side.url);
  const open = new Map();
  const gone = new Set();
  // Sockets still without an answer to their handshake. One of another host
  // that ended so never reached it, whatever the browser's words for it are
  // (`lost`), unless another socket of that host did (`met`).
  const sockets = new Map();
  const lost = new Set();
  const met = new Set();
  // What the app's own host answered: by step and request, and each
  // request's last answer.
  const answers = new Map();
  const last = new Map();
  let step = 0;
  // What the page itself was answered with.
  let status = 0;
  // The page the browser is on its way to, and when anything last came of an
  // address.
  let going = null;
  const came = new Map();
  const mainOf = (r) => { try { return r.frame() === page.mainFrame(); } catch { return false; } };
  const hostOf = (u) => { try { return new URL(u).host; } catch { return ''; } };
  // The browser's proxy is the sandbox's (`main`), and the app started here
  // isn't asked through it.
  const through = (u) => /^http:/.test(u) && !!(process.env.HTTPS_PROXY || process.env.https_proxy) && !(side.local && hostOf(u) === own.host);
  const proxied = (u) => own.protocol === 'http:' && through(u);
  const miss = (r) => { const at = unreachedHost(r, own.host); if (at) gone.add(at); };
  const answer = (asked, status, at) => {
    answers.set(`${at} ${asked}`, status);
    last.set(asked, { asked, status, step: at });
  };
  page.on('request', (r) => {
    const asked = askedOf(r.method(), r.url());
    open.set(r, { at: now(), step, url: r.url(), type: r.resourceType(), asked, heard: 0, again: last.has(asked) });
    if (r.resourceType() === 'document' && mainOf(r)) going = { r, heard: 0 };
  });
  page.on('requestfinished', (r) => open.delete(r));
  page.on('framenavigated', (f) => { if (f === page.mainFrame() && going && going.heard) going = null; });
  page.on('requestfailed', (r) => {
    open.delete(r);
    if (going && going.r === r) going = null;
    miss({ url: r.url(), type: r.resourceType(), code: (r.failure() || {}).errorText || '', proxied: proxied(r.url()) });
  });
  page.on('response', (r) => {
    const q = open.get(r.request());
    const type = r.request().resourceType();
    const headers = r.headers();
    if (type === 'document' && mainOf(r.request())) status = r.status();
    if (going && going.r === r.request()) going.heard = now();
    // Only a plain http answer can be the proxy's: https goes through it
    // closed, so there the mark would be the site's own.
    if (headers[REFUSAL] && through(r.url())) miss({ url: r.url(), type, refused: true });
    if (q) {
      q.heard = now();
      if (/text\/event-stream/i.test(headers['content-type'] || '')) q.stream = true;
      if (DRAWS.test(type) && hostOf(r.url()) === own.host) answer(q.asked, r.status(), q.step);
    }
  });
  // Playwright tells of a socket only once its handshake is sent, and one the
  // proxy turns away never sends it.
  const listen = async (target) => {
    const cdp = await context.newCDPSession(target);
    cdp.on('Network.webSocketCreated', (e) => sockets.set(e.requestId, { url: e.url, at: now(), step }));
    cdp.on('Network.webSocketHandshakeResponseReceived', (e) => {
      const s = sockets.get(e.requestId);
      sockets.delete(e.requestId);
      if (s) met.add(hostOf(s.url));
      if (s && hostOf(s.url) === own.host) answer(askedOf('WS', s.url), e.response.status, s.step);
    });
    cdp.on('Network.webSocketFrameError', (e) => {
      const s = sockets.get(e.requestId);
      if (!s) return;
      const status = Number((/response code: (\d{3})/.exec(e.errorMessage || '') || [])[1]);
      if (hostOf(s.url) !== own.host) {
        // A handshake that went wrong was answered.
        if (status || /during WebSocket handshake:/.test(e.errorMessage || '')) met.add(hostOf(s.url));
        else lost.add(hostOf(s.url));
      } else if (status) answer(askedOf('WS', s.url), status, s.step);
      else miss({ url: s.url, type: 'websocket', code: e.errorMessage });
      sockets.delete(e.requestId);
    });
    const names = new Map();
    cdp.on('Network.requestWillBeSent', (e) => names.set(e.requestId, e.request.url));
    cdp.on('Network.dataReceived', (e) => { if (names.has(e.requestId)) came.set(names.get(e.requestId), now()); });
    cdp.on('Network.loadingFinished', (e) => names.delete(e.requestId));
    cdp.on('Network.loadingFailed', (e) => names.delete(e.requestId));
    cdp.on('Network.webSocketClosed', (e) => {
      const s = sockets.get(e.requestId);
      sockets.delete(e.requestId);
      if (s && hostOf(s.url) !== own.host) lost.add(hostOf(s.url));
    });
    await cdp.send('Network.enable');
  };
  await listen(page);
  // Another site's frame is a target of its own; any other throws here.
  page.on('framenavigated', (f) => { if (f !== page.mainFrame()) listen(f).catch(() => {}); });
  // What the app still owes the page, as far as it is asked of its own host.
  const owed = () => [...open.values()].filter((q) => DRAWS.test(q.type) && hostOf(q.url) === own.host);
  // An answer that began and went quiet may be one a page keeps open for as
  // long as it likes, or one whose rest is still being made. What a script
  // asked for is the first only once it was waited for; the page itself and
  // its scripts never are.
  const quiet = (q) => q.heard && !/^(document|script)$/.test(q.type)
    && now() - Math.max(q.heard, came.get(q.url) || 0) >= UNANSWERED_MS
    && (!/^(fetch|xhr)$/.test(q.type) || q.waited || known.has(q.asked));
  return {
    answers,
    step: (i) => { step = i; },
    status: () => status,
    unreached: () => {
      const waits = [...[...open.values()].filter((q) => !q.heard), ...[...sockets.values()].map((s) => ({ ...s, type: 'websocket' }))];
      return new Set([...gone, ...[...lost].filter((h) => h && !met.has(h)), ...waits.map((q) => unreachedHost({ url: q.url, type: q.type, waited: now() - q.at }, own.host)).filter(Boolean)]);
    },
    // What the app still builds for the page. A film or a sound is never
    // that, and nor is an answer gone quiet. One the app answered before is
    // asked again and again by a page that looks for news: it counts only
    // once it is late.
    waiting: () => owed()
      .filter((q) => !/^(eventsource|media)$/.test(q.type) && !q.stream && !quiet(q))
      .filter((q) => !q.again || now() - q.at >= UNANSWERED_MS)
      .map((q) => q.asked),
    // The scripts the page doesn't have yet: without them a press is lost.
    scripts: () => owed().filter((q) => q.type === 'script').map((q) => q.asked),
    // The long wait was made for all that is owed now.
    waited: () => owed().forEach((q) => { q.waited = true; }),
    // The browser is on its way to another page. One that answered and never
    // came (a download) is no page.
    moving: () => !!going && (!going.heard || now() - going.heard < 1000),
    broke: () => [...last.values()].filter((a) => a.status >= 500),
  };
}

/** Waits until the app's own host owes the page nothing for a moment (`owes`:
 *  what it does). `known`: requests a long wait was spent on before, in vain:
 *  they aren't waited for again. `long`: this is such a wait. */
async function settle(net, owes, ms, known, long) {
  const end = now() + ms;
  for (let calm = 0; calm < 3 && now() < end;) {
    calm = owes().some((w) => !known.has(w)) ? 0 : calm + 1;
    await sleep(250);
  }
  if (!long || now() < end) return;
  owes().forEach((w) => known.add(w));
  net.waited();
}

/** How long a run may wait for the app's own server, in ms: never into the
 *  time of the runs after it. `until`: where this one's share of what was
 *  left ends. */
export function longerWait(until, step, most) {
  return Math.max(0, Math.min(most, until - now() - step));
}

/** Where a run's share of what is left ends, with `runs` still to come, this
 *  one included. */
export function shareEnd(totalEnd, runs) {
  return now() + Math.max(0, totalEnd - now()) / Math.max(1, runs);
}

/** One run of a scenario on one side at one width. `head`: for the base, the
 *  checks' results on the pull request. */
async function runOnce(env, sc, side, width, { legEnd, totalEnd, share, head }, rec, dir) {
  const { cfg, held, access } = env;
  const session = env.sessions[side.name];
  const trace = keepsTrace(rec, session);
  const viewport = width === 'phone' ? cfg.phone : cfg.desktop;
  const context = await open(env, side, viewport, session);
  if (trace) await context.tracing.start({ screenshots: true, snapshots: true });
  const page = await context.newPage();
  const consoleErrors = [];
  const failed = [];
  const net = await watchNetwork(context, page, side, env.slow[side.name]);
  const pat = cfg.patterns;
  page.on('console', (m) => { if (m.type() === 'error' && consoleErrors.length < 20) consoleErrors.push(scrub(m.text(), held, pat).slice(0, 300)); });
  page.on('pageerror', (e) => { if (consoleErrors.length < 20) consoleErrors.push(scrub(String(e.message || e), held, pat).slice(0, 300)); });
  page.on('requestfailed', (r) => {
    const why = (r.failure() || {}).errorText || 'failed';
    if (failed.length < 20) failed.push(scrub(`${r.method()} ${bareUrl(r.url())}: ${why}`, held, pat));
  });
  page.on('response', (r) => { if (r.status() >= 400 && failed.length < 20) failed.push(scrub(`${r.request().method()} ${bareUrl(r.url())}: ${r.status()}`, held, pat)); });
  const film = rec && sc.film ? await startFilm(context, page, viewport, join(dir, 'film-raw'), cfg.masks) : null;
  const hand = film || QUIET;
  const started = now();
  const asserts = [];
  const typed = [];
  // What the caption says when: each step, and each check with its result.
  const said = [];
  let why = '';
  let stopped = '';
  // Where opening a page led when that isn't the page that was asked for.
  const went = { asked: '/', sentTo: '', passed: null, own: false };
  const where = () => strayed(page, side, net, went.asked, (at) => ({ sent: at === went.sentTo, passed: went.passed, own: went.own }));
  // Why no video and no trace of this run is kept: it came to a page that may
  // ask who is there, if only on its way.
  let hidden = '';
  const pathOf = (u) => new URL(u, side.url).pathname.replace(/\/$/, '') || '/';
  let opened = false;
  // What was missing when the first step failed.
  let lacks = null;
  // The app's own server gets one longer wait, inside the whole's time.
  let waited = false;
  const wrap = (u) => withQuery(u, side, access);
  // Waits for what `owes` tells inside this run's share, and gives the side
  // the time back; whether there was any.
  const longer = async (owes, from) => {
    const most = side.local ? cfg.warm_ms : 2 * cfg.budget.step_ms;
    const room = longerWait(Math.min(share, totalEnd), cfg.budget.step_ms, most);
    if (room <= 0) return false;
    await settle(net, owes, room, env.slow[side.name], room >= Math.min(most, 2 * cfg.budget.step_ms));
    legEnd = Math.max(legEnd, Math.min(totalEnd, share, legEnd + (now() - from)));
    return true;
  };
  const isNew = (w) => !env.slow[side.name].has(w);
  // The scripts of this page that hadn't come when something was pressed: the
  // press may have met nothing.
  let early = [];
  for (let i = 0; i < sc.steps.length; i++) {
    const s = sc.steps[i];
    const isAssert = s.do === 'expect' || s.do === 'expect_url';
    if (stopped) {
      if (isAssert) asserts.push({ says: s.says, passed: null, error: stopped });
      continue;
    }
    if (!isAssert && s.do !== 'goto' && net.scripts().length) {
      if (net.scripts().some(isNew)) await longer(net.scripts, now());
      early = [...early, ...net.scripts()];
    } else if (s.do === 'goto') early = [];
    const t = left(legEnd, cfg.budget.step_ms);
    if (t <= 0) {
      stopped = `the ${Math.round(cfg.budget.side_ms / 1000)} second budget for this side ran out`;
      why = stopped;
      if (isAssert) asserts.push({ says: s.says, passed: null, error: stopped });
      continue;
    }
    if (await matchesMask(page, s, cfg.masks)) typed.push(s.value);
    const from = now();
    // What is asked while a check waits is still the last step's doing.
    if (!isAssert) net.step(i);
    const act = {};
    const go = async (time) => {
      if (s.do === 'goto') opened = false;
      // A goto adds the query secret to its own address only.
      const e = await attempt({ page, net, s, act, base: side.url, time, wrap, hand });
      if (!e && s.do === 'goto') {
        opened = true;
        const at = pathOf(page.url());
        Object.assign(went, { asked: s.path, sentTo: at === pathOf(joinPath(side.url, s.path)) ? '' : at, passed: null, own: false });
      }
      return scrub(e, held, pat).slice(0, 300);
    };
    let err = await go(t);
    if (err && !act.failed && !waited && net.waiting().some(isNew)) {
      // A development server builds what a click asks for, and a limit that
      // ends before it is done says nothing: it is waited for, then the step
      // goes on.
      waited = await longer(net.waiting, from);
      const more = waited ? left(legEnd, cfg.budget.step_ms) : 0;
      if (more > 0) err = await go(more);
    }
    if (!err && s.do === 'fill') went.own = signsInItself(went.own, 'fill', s.target, await formOn(page));
    const waiting = err ? [...new Set([...net.waiting(), ...early])] : [];
    if (err && !lacks) lacks = { unreached: [...net.unreached()], waiting, broke: net.broke() };
    // Asked after every step: a sign-in that is only passed through is on the
    // film too.
    const at = await where();
    if (at.hide) hidden = at.hide;
    if (isAssert && !err) {
      const form = await formOn(page);
      try { went.passed = { at: pathOf(page.url()), form }; } catch {}
      went.own = signsInItself(went.own, 'pass', null, form);
    }
    let other = err ? scrub(notTheChange(net, waiting, at), held, pat) : '';
    if (isAssert) {
      const holds = heldBy(sc, asserts.length, s, err ? await locate(page, s.target || { by: 'text', text: '' }).count().catch(() => 0) : 1, !err, side.name === 'base' ? head || [] : null);
      if (err && !other && !holds) other = UNREAL;
      const a = { says: s.says, held: holds, passed: err ? (other ? null : false) : true, error: other || err, at: now(), end: 0, frame: '', full: '', dropped: '', clip: null };
      const base = `a${asserts.length}-${width}`;
      await hide(page, cfg.masks);
      try {
        const box = await focusOf(page, s);
        a.clip = focusClip(box, viewport[0], viewport[1]);
        if (film) {
          // Long enough to read what was checked and its result.
          await sleep(left(legEnd, STILL_MS));
          const ring = s.do === 'expect' && !err && (s.state || 'visible') === 'visible';
          said.push({ i, from, to: now(), check: { passed: a.passed, box: ring ? box : null, at: a.at } });
        }
        a.end = now();
        if (!at.hide) {
          await page.screenshot({ path: join(dir, `${base}-full.png`) });
          a.full = `${base}-full.png`;
          await page.screenshot({ path: join(dir, `${base}.png`), clip: a.clip });
          a.frame = `${base}.png`;
        }
      } catch {}
      // A sign-in may have come between the check and its picture.
      const then = at.hide ? at : await where();
      if (then.hide) {
        hidden = then.hide;
        if (a.passed === false && then.why) {
          other = scrub(then.why, held, pat);
          Object.assign(a, { passed: null, error: other });
        }
        for (const f of [`${base}-full.png`, `${base}.png`]) rmSync(join(dir, f), { force: true });
        Object.assign(a, { frame: '', full: '', dropped: then.hide });
      }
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
  if (rec && !hidden) {
    hidden = (await where()).hide;
  }
  if (film) await film.stop();
  let kept = '';
  if (trace) {
    try {
      await context.tracing.stop(hidden ? {} : { path: join(dir, 'trace.zip') });
      if (!hidden) kept = 'trace.zip';
    } catch {}
  }
  await context.close();
  return { asserts, opened, lacks: lacks || { unreached: [], waiting: [], broke: [] }, answers: net.answers, legEnd, consoleErrors, failed, why, hidden, trace: kept, film, said, started, ended, typed, secs: (ended - started) / 1000 };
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
    // One colour from edge to edge: nothing is on the page.
    const small = document.createElement('canvas');
    small.width = 160;
    small.height = 100;
    const s = small.getContext('2d', { willReadFrequently: true });
    s.drawImage(i, 0, 0, 160, 100);
    const px = s.getImageData(0, 0, 160, 100).data;
    let lo = 765, hi = 0;
    for (let k = 0; k < px.length; k += 4) {
      const v = px[k] + px[k + 1] + px[k + 2];
      if (v < lo) lo = v;
      if (v > hi) hi = v;
    }
    return hi - lo < 24;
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
  const page = await env.studio(w, h);
  const blankIn = (file) => page.evaluate((b) => window.__page(b), readFileSync(file).toString('base64'));
  // It starts with the first picture that has something on it: the white
  // before a page opens is no part of it.
  while (film.frames.length && !env.late() && await blankIn(film.frames[0].file)) film.frames.shift();
  if (!film.frames.length) return { why: noFilm(0, 0) };
  const from = Math.max(started, Math.min(ended, film.frames[0].t));
  const inRun = (t) => Math.max(from, Math.min(ended, t));
  const done = asserts.filter((a) => a.end);
  const map = timeline(
    [from, ended, ...film.frames.map((f) => inRun(f.t)), ...film.hand.map((p) => inRun(p.t)), ...said.flatMap((l) => [inRun(l.from), inRun(l.to)]), ...done.map((a) => inRun(a.at))],
    done.map((a) => inRun(a.end)),
  );
  const v = (t) => onVideo(map, t);
  const total = map[map.length - 1][1];
  if (total < MIN_FILM_MS) return { why: noFilm(total, 0) };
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
  const shots = film.frames.map((f) => ({ v: v(inRun(f.t)), file: f.file }));
  const hand = film.hand.map((p) => ({ ...p, v: v(p.t) }));
  const lines = said.map((l) => ({ ...l, to: v(l.to), hit: l.check ? v(l.check.at) : 0 }));
  let shown = -1;
  let key = '';
  let picture = null;
  let late = false;
  let blank = false;
  let blanks = 0;
  for (let n = 0; n <= Math.ceil((total / 1000) * FPS); n++) {
    if (env.late()) { late = true; break; }
    const at = (n * 1000) / FPS;
    let k = Math.max(0, shown);
    while (k + 1 < shots.length && shots[k + 1].v <= at) k++;
    if (k !== shown) {
      blank = await blankIn(shots[k].file);
      shown = k;
    }
    if (blank) blanks += 1000 / FPS;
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
  const empty = noFilm(total, blanks);
  if (late || code !== 0 || empty) {
    rmSync(mp4, { force: true });
    if (empty && !late) return { why: empty };
    return { why: late ? 'the time for the whole proof ran out while it was being made' : `it couldn't be encoded (${bad.split('\n')[0] || 'the encoder stopped'})` };
  }
  done.forEach((a, i) => {
    a.film_from = (i ? ends[i - 1] : 0) / 1000;
    a.film_at = Math.min(total, v(a.at) + 300) / 1000;
  });
  return { video: 'video.mp4', secs: total / 1000 };
}

// ── a look at the page ────────────────────────────────────────────────────

/** Opens a page of a side the way `step` does and waits until it is quiet;
 *  why it says nothing, or ''. */
async function arrive(page, side, net, path, timeout, env) {
  try {
    await step(page, { do: 'goto', path }, side.url, timeout, (u) => withQuery(u, side, env.access));
  } catch (e) {
    const why = missingWords(net.unreached()) || String(e.message || e).split('\n')[0];
    return scrub(`the page didn't open: ${why}`, env.held, env.cfg.patterns).slice(0, 300);
  }
  return stayed(page, side, net, path);
}

/** The same for a page that is only looked at. */
async function stayed(page, side, net, path) {
  return (await strayed(page, side, net, path)).why;
}

/** Opens each page once on an app started here, unrecorded and with time to
 *  spare: a development server builds a page when it is first asked for. What
 *  didn't open is kept in `env.cold`. */
async function warm(env, side, paths, session) {
  const context = await open(env, side, env.cfg.desktop, session);
  try {
    for (const path of new Set(paths)) {
      if (!joinPath(side.url, path) || env.cold[side.name].has(path)) continue;
      const limit = warmTime(env, env.cfg.warm_ms);
      // Not opened ahead is not "doesn't open": its own run waits for it.
      if (limit < 1000) return;
      if (!(await build(env, context, side, path, limit))) {
        // Cut short by the others' time, it may still open.
        if (limit < env.cfg.warm_ms) return;
        env.cold[side.name].set(path, `\`${path}\` didn't open in ${Math.round(limit / 1000)} seconds in the app started in the sandbox`);
      }
    }
  } finally { await context.close().catch(() => {}); }
}

/** How long a page may be built ahead, in ms: half of the time for the
 *  scenarios is always theirs. */
export function warmTime(env, most) {
  return left(env.end - env.cfg.budget.total_ms / 2, most);
}

/** Opens a page once, and `then` looks at it; whether it opened. */
async function build(env, context, side, path, limit, then = null) {
  const key = `${side.name} ${path}`;
  if (env.warmed.has(key) && !then) return true;
  const page = await context.newPage();
  try {
    await page.goto(joinPath(side.url, path), { waitUntil: 'domcontentloaded', timeout: limit });
    await page.waitForLoadState('load', { timeout: Math.min(limit, 15000) }).catch(() => {});
    await page.waitForLoadState('networkidle', { timeout: 5000 }).catch(() => {});
    env.warmed.add(key);
    if (then) await then(page);
    return true;
  } catch { return false; } finally { await page.close().catch(() => {}); }
}

/** Where an element leads when it is clicked: its link's address, or its
 *  form's. */
function leadsTo(el) {
  const a = el.closest('a[href]');
  if (a) return a.href;
  const b = el.closest('button,input');
  return b && b.form && /^(submit|image)$/.test(b.type) ? b.form.action : '';
}

/** A name in an address for what works once: a token, a code, a signature. */
const ONCE = /(^|[_-])(token|code|otp|nonce|ticket|sig|signature|key|secret|invite|invitation|magic|state)$/i;

/** The path of an address on the side's own host that can be opened ahead of
 *  the click, or '': never one that signs out, or that may work only once. */
export function aheadOf(address, base) {
  try {
    const at = new URL(address, base);
    const own = new URL(base);
    const root = own.pathname.replace(/\/$/, '');
    if (at.host !== own.host || !at.pathname.startsWith(root) || /(log|sign)-?(out|off)/i.test(at.pathname)) return '';
    // `inviteToken` and `invite_token` are the same.
    if ([...at.searchParams.keys()].some((k) => ONCE.test(k.replace(/([a-z])([A-Z])/g, '$1_$2')))) return '';
    return at.pathname.slice(root.length) || '/';
  } catch { return ''; }
}

/** Builds the pages a scenario reaches by a click, where their path can be
 *  read: the link's or the form's on the page before, and the address a check
 *  names. One that doesn't open is left: the run waits for it again. */
async function warmThrough(env, side, sc, session) {
  const TIME = 30000;
  const context = await open(env, side, env.cfg.desktop, session);
  const some = () => warmTime(env, TIME) >= 1000;
  const ahead = (path, then) => build(env, context, side, path, warmTime(env, TIME), then);
  try {
    let at = '';
    for (const s of sc.steps) {
      if (s.do === 'goto') at = s.path;
      if (s.do === 'expect_url' && s.contains.startsWith('/') && some()) await ahead(s.contains);
      if (s.do !== 'click' || !at || !some()) continue;
      let next = '';
      await ahead(at, async (page) => {
        const l = locate(page, s.target).first();
        if (await l.count()) next = aheadOf(await l.evaluate(leadsTo), side.url);
      });
      if (next && next !== at && some() && await ahead(next)) at = next;
    }
  } catch {} finally { await context.close().catch(() => {}); }
}

/** Runs in the page: every element a person sees, as its place and what it
 *  looks like. Nothing of it is written out. */
function placesOf() {
  const KEEP = ['color', 'backgroundColor', 'backgroundImage', 'border', 'borderRadius', 'padding', 'margin', 'boxShadow', 'display', 'flexDirection', 'gridTemplateColumns', 'gap', 'fontFamily', 'fontSize', 'fontWeight', 'textAlign', 'opacity'];
  const out = [];
  const walk = (el, place) => {
    if (out.length >= 4000 || /^(SCRIPT|STYLE|NOSCRIPT|TEMPLATE|LINK|META)$/.test(el.tagName)) return;
    const r = el.getBoundingClientRect();
    const c = getComputedStyle(el);
    if (c.display === 'none' || c.visibility === 'hidden') return;
    if (r.width > 0 && r.height > 0) {
      const text = [...el.childNodes].filter((n) => n.nodeType === 3).map((n) => n.nodeValue.trim()).join(' ').slice(0, 200);
      out.push([place, [el.tagName, text, el.getAttribute('alt') || '', ...KEEP.map((k) => c[k])].join('|')]);
    }
    [...el.children].forEach((k, i) => walk(k, `${place}>:nth-child(${i + 1})`));
  };
  walk(document.body, 'body');
  return out;
}

/** Where the media of one scenario, or of the look, on one side go, and the
 *  names they are known by. */
function spot(env, what, side) {
  const at = `${env.cfg.take || ''}${what}/${side.name}`;
  const dir = join(env.media, at);
  mkdirSync(dir, { recursive: true });
  return { dir, rel: (f) => (f ? `${at}/${f}` : '') };
}

/** Films one side of a look: the page opens, then is slowly scrolled to
 *  `place`, or through the whole of it. */
async function lookAt(env, side, path, place) {
  const { cfg } = env;
  const { dir, rel } = spot(env, 'look', side);
  const leg = { ran: true, why: '', assertions: [], video: '', film_secs: 0, trace: '', console_errors: [], failed_requests: [], secs: 0 };
  const context = await open(env, side, cfg.desktop, env.sessions[side.name]);
  let film = null;
  // Nothing of a page that turns out to ask who is there is kept.
  const none = (why) => {
    rmSync(dir, { recursive: true, force: true });
    return { ...leg, ran: false, why };
  };
  try {
    const page = await context.newPage();
    const started = now();
    const net = await watchNetwork(context, page, side);
    film = await startFilm(context, page, cfg.desktop, join(dir, 'film-raw'), cfg.masks);
    let why = await arrive(page, side, net, path, cfg.budget.step_ms, env);
    if (why) return none(why);
    await sleep(STILL_MS);
    // A page may ask only once its own code has run.
    why = await stayed(page, side, net, path);
    if (why) return none(why);
    const opened = now();
    const top = await page.evaluate((p) => {
      const end = Math.max(0, document.documentElement.scrollHeight - innerHeight);
      const el = p ? document.querySelector(p) : null;
      if (!el) return end;
      const r = el.getBoundingClientRect();
      return Math.max(0, Math.min(end, r.top + scrollY - Math.max(40, (innerHeight - r.height) / 2)));
    }, place).catch(() => 0);
    const steps = Math.ceil(Math.min(7000, Math.max(600, top * 3)) / 40);
    for (let i = 1; i <= steps && top > 0; i++) {
      // A page that goes on to another meanwhile is told of below.
      await page.evaluate((y) => scrollTo({ top: y, behavior: 'instant' }), (top * i) / steps).catch(() => {});
      await hide(page, cfg.masks);
      await sleep(40);
    }
    why = await stayed(page, side, net, path);
    if (why) return none(why);
    const there = now();
    await sleep(STILL_MS);
    const ended = now();
    await film.stop();
    const shot = 'look.png';
    await hide(page, cfg.masks);
    await page.screenshot({ path: join(dir, shot) });
    why = await stayed(page, side, net, path);
    if (why) return none(why);
    const marks = [{ says: 'The page opens', at: started, end: opened }, { says: 'What changed', at: there, end: ended }];
    const words = [`Open \`${path}\``, place ? 'Scroll to what changed' : 'Scroll through the page'];
    const said = [{ i: 0, from: started, to: opened, check: null }, { i: 1, from: opened, to: ended, check: null }];
    const made = await makeVideo(env, { film, said, asserts: marks, started, ended }, side.name === 'head' ? 'This pull request' : cfg.base_ref || 'Before', words, dir);
    leg.secs = (ended - started) / 1000;
    leg.assertions = [{ says: words[1], passed: null, error: '', desktop: rel(shot), desktop_full: '', phone: '', phone_full: '', phone_passed: null, dropped: '', film_from: 0, film_at: 0 }];
    if (made.video) {
      leg.video = rel(made.video);
      leg.film_secs = Math.round(made.secs * 10) / 10;
    } else leg.no_video = made.why;
    return leg;
  } catch (e) {
    return none(`the browser couldn't film it (${scrub(String(e.message || e).split('\n')[0], env.held, cfg.patterns).slice(0, 160)})`);
  } finally {
    if (film) await film.stop();
    rmSync(join(dir, 'film-raw'), { recursive: true, force: true });
    await context.close().catch(() => {});
  }
}

/** The look at the page a person asked a video of, when nothing on it could
 *  be checked: both sides opened, compared, and scrolled to where they
 *  differ. It is no check, and nothing in it passes or fails. */
async function look(env, known) {
  const path = env.cfg.look.page;
  const out = { criterion: `The look at ${path}`, sides: {} };
  const seen = {};
  const sides = env.cfg.sides.filter((side) => {
    const why = side.url ? env.cold[side.name].get(path) : known[side.name].why || `the ${side.name} couldn't be reached`;
    if (why) out.sides[side.name] = { ran: false, why, assertions: [] };
    return !why;
  });
  for (const side of sides) {
    const context = await open(env, side, env.cfg.desktop, env.sessions[side.name]);
    try {
      const page = await context.newPage();
      const net = await watchNetwork(context, page, side);
      if (!(await arrive(page, side, net, path, env.cfg.budget.step_ms, env))) seen[side.name] = await page.evaluate(placesOf);
    } catch {} finally { await context.close().catch(() => {}); }
  }
  const at = changedAt(seen.head, seen.base);
  for (const side of sides) {
    out.sides[side.name] = env.late()
      ? { ran: false, why: 'the time for the whole proof ran out before it', assertions: [] }
      : await lookAt(env, side, path, at[side.name]);
  }
  return out;
}

/** One scenario on one side: the desktop run with its trace, then the
 *  phone-width run for its frames, both inside the side's budget. `head`:
 *  for the base, the pull request's. Its result, the run itself, and how its
 *  video is made once both sides ran and what failed is known to be proven. */
export async function runLeg(env, sc, side, sidx, { totalEnd, share }, head) {
  const { cfg } = env;
  const { dir, rel } = spot(env, `s${sidx}`, side);
  const time = { legEnd: Math.min(now() + cfg.budget.side_ms, totalEnd), totalEnd, share, head: head && head.run ? head.run.asserts : [] };
  const leg = { ran: true, why: '', assertions: [], video: '', film_secs: 0, trace: '', console_errors: [], failed_requests: [], secs: 0 };
  let d;
  try {
    d = await runOnce(env, sc, side, 'desktop', time, true, dir);
  } catch (e) {
    return { leg: { ...leg, ran: false, why: `the browser couldn't run it (${scrub(String(e.message || e).split('\n')[0], env.held, cfg.patterns).slice(0, 200)})` } };
  }
  const legEnd = d.legEnd;
  leg.why = d.why;
  leg.opened = d.opened;
  const clean = (t) => scrub(t, env.held, cfg.patterns);
  leg.unreached = d.lacks.unreached.map(clean);
  leg.waiting = d.lacks.waiting.slice(0, 10).map(clean);
  leg.broke = d.lacks.broke.slice(0, 20);
  leg.console_errors = d.consoleErrors;
  leg.failed_requests = d.failed;
  leg.secs = d.secs;
  env.typed.push(...d.typed);
  leg.assertions = d.asserts.map((a) => ({ says: a.says, held: a.held || '', passed: a.passed, error: a.error || '', desktop: rel(a.frame), desktop_full: rel(a.full), phone: '', phone_full: '', phone_passed: null, dropped: a.dropped || '', film_from: 0, film_at: 0 }));
  if (d.hidden) env.dropped.push(`the recording of "${sc.criterion}" on ${sideWords(cfg, side.name)}: ${d.hidden}, so it wasn't kept`);
  if (d.trace) {
    const size = statSync(join(dir, d.trace)).size;
    if (size > cfg.trace_max) {
      rmSync(join(dir, d.trace));
      env.cut.push(`the trace of "${sc.criterion}" on ${sideWords(cfg, side.name)} was ${Math.round(size / 1048576)} MB, over the ${Math.round(cfg.trace_max / 1048576)} MB kept`);
    } else leg.trace = rel(d.trace);
  }
  // The phone-width frames, in what is left of the side's budget.
  if (left(legEnd, cfg.budget.side_ms) > 2000) {
    try {
      const p = await runOnce(env, sc, side, 'phone', { ...time, legEnd }, false, dir);
      // What its server broke on is compared on the desktop run only.
      for (const a of p.asserts) if (a.passed === false && p.lacks.broke.length) a.passed = null;
      p.asserts.forEach((a, i) => {
        if (leg.assertions[i]) {
          leg.assertions[i].phone = rel(a.frame);
          leg.assertions[i].phone_full = rel(a.full);
          leg.assertions[i].phone_passed = a.passed;
          leg.assertions[i].dropped = leg.assertions[i].dropped || a.dropped;
        }
      });
      env.typed.push(...p.typed);
    } catch (e) {
      env.cut.push(`no phone frames of "${sc.criterion}" on ${sideWords(cfg, side.name)}: ${scrub(String(e.message || e).split('\n')[0], env.held, cfg.patterns).slice(0, 160)}`);
    }
  } else if (leg.assertions.length) {
    env.cut.push(`no phone frames of "${sc.criterion}" on ${sideWords(cfg, side.name)}: the ${Math.round(cfg.budget.side_ms / 1000)} second budget for the side ran out`);
  }
  const film = async () => {
    if (sc.film && !d.film) leg.no_video = "the browser's pictures couldn't be recorded";
    if (d.film && d.hidden) {
      leg.no_video = `${d.hidden}, so what was recorded wasn't kept`;
      rmSync(join(dir, 'film-raw'), { recursive: true, force: true });
      return;
    }
    // The same flow passing on the base shows nothing the head's video doesn't.
    if (d.film && side.name === 'base' && d.asserts.length && d.asserts.every((a) => a.passed === true)) {
      leg.no_video = 'it went the same way there as on the pull request, whose video shows it';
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
      } else leg.no_video = made.why;
      if (!made.video) env.cut.push(`no video of "${sc.criterion}" on ${sideWords(cfg, side.name)}: ${made.why}`);
    }
  };
  return { leg, run: d, film };
}

/** Settles what both sides' runs found: an error of the app's own server is
 *  told by what the other side's answered, and a check without its evidence
 *  isn't a failure, in the result and in the video. */
function judge(both) {
  for (const [one, other] of [[both.head, both.base], [both.base, both.head]]) {
    if (!one || !one.run) continue;
    const { leg, run } = one;
    leg.broke = compareBroke(leg.broke, other && other.run ? other.run.answers : null);
    leg.assertions.forEach((a, i) => {
      const why = a.passed === false ? unproven(leg, a) : '';
      if (!why) return;
      Object.assign(a, { passed: null, error: why });
      if (a.phone_passed === false) a.phone_passed = null;
      run.asserts[i].passed = null;
      for (const l of run.said) if (l.check && l.check.at === run.asserts[i].at) l.check.passed = null;
      leg.why = leg.why || why;
    });
  }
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
  for (const sc of [...results.scenarios, results.look].filter(Boolean)) {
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
          leg.no_video = hit;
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

/** Every medium the results still name once they were read for what is
 *  private. */
export function namedMedia(results) {
  const out = new Set();
  for (const sc of [...(results.scenarios || []), results.look].filter(Boolean)) {
    for (const leg of Object.values(sc.sides || {})) {
      for (const a of leg.assertions || []) for (const w of ['desktop', 'desktop_full', 'phone', 'phone_full']) out.add(a[w]);
      for (const w of ['video', 'gif', 'trace']) out.add(leg[w]);
    }
  }
  out.delete('');
  out.delete(undefined);
  return out;
}

/** Hands the media out of the sandbox: what the results name, and nothing
 *  else. What was dropped, never read or left behind by a run that stopped
 *  is deleted here. */
export function handOut(media, results, size, out) {
  const named = namedMedia(results);
  for (const f of readdirSync(media, { recursive: true, withFileTypes: true })) {
    const at = join(f.parentPath || f.path, f.name);
    if (!f.isDirectory() && !named.has(relative(media, at))) rmSync(at, { force: true });
  }
  const files = [...named].filter((f) => existsSync(join(media, f)));
  if (!files.length) return;
  const tar = spawnSync('tar', ['czf', '-', '-C', media, '--', ...files], { maxBuffer: 512 * 1024 * 1024 });
  if (tar.status === 0) {
    parts(tar.stdout.toString('base64'), size).forEach((p, i) => writeFileSync(join(out, `media.b64.${String(i).padStart(3, '0')}`), p));
  }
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
  const env = { cfg, held, access, media, account, sessions: {}, sources: bundle.sources || {}, children: CHILDREN, cut: [], dropped: [], typed: [], cold: { head: new Map(), base: new Map() }, warmed: new Set(), slow: { head: new Set(), base: new Set() }, ffmpeg: process.env.UI_PROOF_FFMPEG || ffmpegPath() };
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
  const pages = [...cfg.scenarios.flatMap((s) => s.steps.filter((x) => x.do === 'goto').map((x) => x.path)), ...(cfg.look ? [cfg.look.page] : [])];
  const here = (side) => results.sides[side.name].how === 'local_app';
  for (const side of cfg.sides) {
    if (!side.url || !account) continue;
    if (here(side)) await warm(env, side, [cfg.sign_in.page], null);
    const why = await signIn(env, side);
    if (why) {
      side.url = '';
      Object.assign(results.sides[side.name], { how: 'none', why });
    }
  }
  // What an app started here builds on the first visit is neither filmed nor
  // counted: the time for the scenarios starts after it.
  for (const side of cfg.sides) {
    if (!side.url || !here(side)) continue;
    await warm(env, side, pages, env.sessions[side.name]);
    for (const sc of cfg.scenarios) await warmThrough(env, side, sc, env.sessions[side.name]);
  }
  const totalEnd = Math.min(now() + cfg.budget.total_ms, env.end);
  let totalCut = false;
  let runs = cfg.scenarios.length * cfg.sides.filter((side) => side.url).length;
  for (let i = 0; i < cfg.scenarios.length; i++) {
    const sc = cfg.scenarios[i];
    const entry = { criterion: sc.criterion, sides: {} };
    const both = {};
    for (const side of cfg.sides) {
      const known = results.sides[side.name];
      if (!side.url) {
        entry.sides[side.name] = { ran: false, why: known.why || `the ${side.name} couldn't be reached`, assertions: [] };
        continue;
      }
      runs -= 1;
      const cold = sc.steps.map((s) => s.do === 'goto' && env.cold[side.name].get(s.path)).find(Boolean);
      if (cold) {
        entry.sides[side.name] = { ran: false, why: cold, assertions: [] };
        continue;
      }
      if (now() >= totalEnd) {
        if (!totalCut) env.cut.push(`the ${Math.round(cfg.budget.total_ms / 60000)} minute budget for every scenario ran out; what came after wasn't run`);
        totalCut = true;
        entry.sides[side.name] = { ran: false, why: `the ${Math.round(cfg.budget.total_ms / 60000)} minute budget ran out before it`, assertions: [] };
        continue;
      }
      both[side.name] = await runLeg(env, sc, side, i, { totalEnd, share: shareEnd(totalEnd, runs + 1) }, both.head);
      entry.sides[side.name] = both[side.name].leg;
    }
    judge(both);
    for (const one of Object.values(both)) if (one.film) await one.film();
    results.scenarios.push(entry);
  }
  const checked = results.scenarios.some((s) => hasVerdict(s.sides.head));
  if (cfg.look && !checked) results.look = await look(env, results.sides);
  await env.browser.close();
  await redact(env, results);
  results.secs = (now() - t0) / 1000;
  writeFileSync(join(out, 'results.json'), JSON.stringify(results));
  handOut(media, results, cfg.part_chars, out);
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
