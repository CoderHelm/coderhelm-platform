// The UI proof driver's own rules, without a browser: the port read from a
// dev server's ready line, the redaction's patterns, the trace scan, the
// paths a scenario may open and the media split into parts. The browser
// run itself is fixture.e2e.mjs, on the made-up shop in fixture/shop.
import test from 'node:test';
import assert from 'node:assert/strict';
import zlib from 'node:zlib';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { spawnSync } from 'node:child_process';
import { EventEmitter } from 'node:events';
import { readyPort, hitsIn, scrub, bareUrl, zipTexts, maskCss, joinPath, parts, reservedEmail, timeline, onVideo, chapterFile, STILL_MS, CHAPTER_MS, unreachedHost, missingWords, UNANSWERED_MS, changedAt, noFilm, MIN_FILM_MS, sessionValues, keepsTrace, heldBy, askedOf, compareBroke, unproven, hasVerdict, asksToSignIn, formKind, aheadOf, handOut, watchNetwork } from './driver.mjs';

const patterns = {
  email: String.raw`[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}`,
  phone: String.raw`(?:\+\d{1,3}[ .-]?(?:\(?\d{1,4}\)?[ .-]?){2,5}\d{2,4})|(?:\(\d{3}\)[ .-]?\d{3}[ .-]\d{4})|(?:\b\d{3}[.-]\d{3}[.-]\d{4}\b)`,
  reserved: ['example.com', 'example.org', 'example.net', '.example', '.test', '.invalid', '.localhost'],
};

test('the port comes from the ready line, never a guess', () => {
  assert.equal(readyPort('  \u001b[32mLocal\u001b[39m:   http://localhost:5173/'), 5173);
  assert.equal(readyPort('   - Local:        http://localhost:3000'), 3000);
  assert.equal(readyPort('Server listening on port 8080'), 8080);
  assert.equal(readyPort('ready - started server on 0.0.0.0:4000, url: http://localhost:4000'), 4000);
  assert.equal(readyPort('Compiling the shop...'), 0);
  assert.equal(readyPort('built in 1200ms'), 0);
});

test('a frame is dropped for a held value, a real email or a phone number', () => {
  const held = ['bypass-7f3a9c'];
  assert.match(hitsIn('Token: bypass-7f3a9c', held, patterns), /secret/);
  assert.match(hitsIn('Token: bypass - 7f3a9c'.replace(/ - /, '-'), held, patterns), /secret/);
  assert.match(hitsIn('Signed in as jane.doe@shopmail.io', [], patterns), /email/);
  assert.equal(hitsIn('Signed in as buyer@example.com', [], patterns), '');
  assert.match(hitsIn('Call us on (555) 010-0199', [], patterns), /phone/);
  assert.match(hitsIn('Call +44 20 7946 0958', [], patterns), /phone/);
  assert.equal(hitsIn('Total $1,234.56 on 2026-12-20 at 10:45', [], patterns), '');
  assert.ok(reservedEmail('a@shop.test', patterns.reserved));
  assert.ok(!reservedEmail('a@shop.io', patterns.reserved));
});

test('lines written out are scrubbed, and failed requests lose their query', () => {
  assert.equal(scrub('fetch failed for jane@shopmail.io with bypass-7f3a9c', ['bypass-7f3a9c'], patterns), 'fetch failed for [hidden] with ***');
  assert.equal(bareUrl('https://pr-3.preview.example/api/cart?token=abc#x'), 'https://pr-3.preview.example/api/cart');
});

test('a scenario opens paths on its own host only, under its own path', () => {
  assert.equal(joinPath('https://pr-3.preview.example', '/cart'), 'https://pr-3.preview.example/cart');
  assert.equal(joinPath('https://host.example/pr-12/', '/cart'), 'https://host.example/pr-12/cart');
  assert.equal(joinPath('https://pr-3.preview.example', '//evil.example/x'), null);
  assert.equal(joinPath('http://localhost:5173', '/checkout?step=2'), 'http://localhost:5173/checkout?step=2');
});

test('the trace scan reads a zip with node alone', () => {
  // A zip of one deflated entry, built by hand.
  const name = Buffer.from('trace.trace');
  const body = Buffer.from('{"type":"action","params":{"value":"hunter2-secret"}}');
  const comp = zlib.deflateRawSync(body);
  const local = Buffer.alloc(30); local.writeUInt32LE(0x04034b50, 0); local.writeUInt16LE(8, 8); local.writeUInt32LE(comp.length, 18); local.writeUInt32LE(body.length, 22); local.writeUInt16LE(name.length, 26);
  const cd = Buffer.alloc(46); cd.writeUInt32LE(0x02014b50, 0); cd.writeUInt16LE(8, 10); cd.writeUInt32LE(comp.length, 20); cd.writeUInt32LE(body.length, 24); cd.writeUInt16LE(name.length, 28); cd.writeUInt32LE(0, 42);
  const cdAt = local.length + name.length + comp.length;
  const eocd = Buffer.alloc(22); eocd.writeUInt32LE(0x06054b50, 0); eocd.writeUInt16LE(1, 8); eocd.writeUInt16LE(1, 10); eocd.writeUInt32LE(cd.length + name.length, 12); eocd.writeUInt32LE(cdAt, 16);
  const zip = Buffer.concat([local, name, comp, cd, name, eocd]);
  const texts = zipTexts(zip);
  assert.equal(texts.length, 1);
  assert.equal(texts[0][0], 'trace.trace');
  assert.ok(texts[0][1].includes('hunter2-secret'));
});

test('masked elements are painted over in the page itself, so the video never shows them', () => {
  const css = maskCss(['input[type="password" i]', '[data-private]']);
  assert.ok(css.includes('[data-private] *'));
  assert.ok(css.includes('color: transparent'));
});

test('media goes out in parts the sandbox brings back', () => {
  assert.deepEqual(parts('abcdefg', 3), ['abc', 'def', 'g']);
});

test('a frame is cut to what its assertion is about, inside the viewport', async () => {
  const { focusClip } = await import('./driver.mjs');
  // A small total line: grown to a readable strip around it.
  assert.deepEqual(focusClip({ x: 280, y: 300, width: 140, height: 28 }, 1280, 800), { x: 70, y: 234, width: 560, height: 160 });
  // An element near the edge stays inside the viewport.
  const c = focusClip({ x: 1200, y: 760, width: 70, height: 30 }, 1280, 800);
  assert.ok(c.x + c.width <= 1280 && c.y + c.height <= 800);
  // Never wider than the phone's viewport.
  assert.equal(focusClip({ x: 0, y: 0, width: 390, height: 50 }, 390, 844).width, 390);
});

test('the video holds a still page a moment, keeps what happened after it, and plays a long chapter faster', () => {
  // A page opens, nothing changes for ten seconds, then a check fails and is shown for a second.
  const m = timeline([0, 300, 10300, 11300], [11300]);
  assert.equal(onVideo(m, 300), 300);
  assert.equal(onVideo(m, 10300), 300 + STILL_MS);
  assert.equal(onVideo(m, 11300), 300 + STILL_MS + 1000, 'the result stays up as long as it did');
  // A page that moves all the time for half a minute: one chapter's length.
  const busy = Array.from({ length: 301 }, (_, i) => i * 100);
  const b = timeline([...busy, 31000], [30000, 31000]);
  assert.ok(Math.abs(onVideo(b, 30000) - CHAPTER_MS) < 1);
  assert.ok(Math.abs(onVideo(b, 31000) - CHAPTER_MS - 1000) < 1, 'the next chapter runs at its own speed');
  // Never backwards.
  for (let i = 1; i < b.length; i++) assert.ok(b[i][0] >= b[i - 1][0] && b[i][1] >= b[i - 1][1]);
  assert.deepEqual(timeline([], []), []);
});

test('chapters are named after the checks, and nothing in a name breaks the file', () => {
  const f = chapterFile(['The cart opens', 'Total = $42; #1'], [1500, 4000]);
  assert.ok(f.startsWith(';FFMETADATA1\n'));
  assert.ok(f.includes('START=0\nEND=1500\ntitle=The cart opens\n'));
  assert.ok(f.includes('START=1500\nEND=4000\ntitle=Total \\= $42\\; \\#1\n'));
});

test('a host the sandbox never got an answer from is told from what the page asked of it, whatever the page does with it', () => {
  const side = 'pr-7.preview.fernway.example';
  const ask = (host, type, code, waited) => unreachedHost({ url: `https://${host}/x?token=1`, type, code, waited }, side);
  const REFUSED = 'net::ERR_TUNNEL_CONNECTION_FAILED';
  // Its pictures, an embedded form, a script: each may be what a check looks for.
  for (const type of ['image', 'document', 'script', 'stylesheet', 'font', 'xhr']) {
    assert.equal(ask('pictures.example', type, REFUSED), 'pictures.example', type);
  }
  assert.equal(ask('forms.example', 'document', 'net::ERR_NAME_NOT_RESOLVED'), 'forms.example');
  assert.equal(ask('localhost:4000', 'fetch', 'net::ERR_CONNECTION_REFUSED'), 'localhost:4000');
  // Not answered yet, for a while.
  assert.equal(ask('pictures.example', 'image', '', UNANSWERED_MS), 'pictures.example');
  assert.equal(ask('pictures.example', 'image', '', 200), '');
  // What a page only sends draws nothing; a request the page gave up, or a
  // refusal by the browser's own rules, says nothing on the host.
  assert.equal(ask('counting.example', 'ping', REFUSED), '');
  assert.equal(ask('pictures.example', 'image', 'net::ERR_ABORTED'), '');
  assert.equal(ask('pictures.example', 'image', 'net::ERR_BLOCKED_BY_ORB'), '');
  // The app's own host: only the proxy's refusal. A server the change broke
  // is the change's.
  assert.equal(ask(side, 'document', REFUSED), side);
  assert.equal(ask(side, 'fetch', 'net::ERR_CONNECTION_REFUSED'), '');
  assert.equal(ask(side, 'document', '', 60000), '');
  // The reason names them.
  assert.equal(missingWords([]), '');
  assert.match(missingWords(['pictures.example', 'forms.example']), /asks pictures\.example, forms\.example, which the sandbox couldn't reach; add it/);
  assert.match(missingWords(['a.example', 'b.example', 'c.example', 'd.example']), /and 1 more/);
  assert.ok(!missingWords(['localhost:4000']).includes('add it'));
});

test("the proxy's own refusal of a plain http host is told from a site's answer", () => {
  const side = 'localhost:5173';
  const ask = (host, more) => unreachedHost({ url: `http://${host}/x`, type: 'fetch', ...more }, side);
  // Marked by the proxy, or hidden from the page by the browser.
  assert.equal(ask('stock.example', { refused: true }), 'stock.example');
  for (const code of ['net::ERR_FAILED', 'net::ERR_BLOCKED_BY_ORB']) {
    assert.equal(ask('stock.example', { code, proxied: true }), 'stock.example', code);
    assert.equal(ask('stock.example', { code }), '', 'no proxy is in between');
    assert.equal(ask(side, { code, proxied: true }), '', "the app's own answer");
  }
  // A 403 or 502 of the site's own has no mark, and isn't said here at all.
  assert.equal(ask('stock.example', {}), '');
  // A socket and an event stream are what a page draws with too. Chrome
  // wraps the code of a socket in words.
  const refused = 'Error in connection establishment: net::ERR_TUNNEL_CONNECTION_FAILED';
  assert.equal(unreachedHost({ url: 'wss://live.example/a', type: 'websocket', code: refused }, side), 'live.example');
  assert.equal(unreachedHost({ url: 'wss://live.example/a', type: 'websocket', waited: UNANSWERED_MS }, side), 'live.example');
  assert.equal(unreachedHost({ url: 'https://news.example/a', type: 'eventsource', code: 'net::ERR_TUNNEL_CONNECTION_FAILED' }, side), 'news.example');
});

test("an error of the app's own server is the change's only when the other side answered well", () => {
  assert.equal(askedOf('GET', 'http://localhost:5173/api/carts/48213/lines?token=a'), 'GET /api/carts/:id/lines');
  assert.equal(askedOf('GET', 'http://localhost:5173/o/7d9f2c4e-1a2b-4c3d-8e9f-0a1b2c3d4e5f'), 'GET /o/:id');
  const broke = [{ asked: 'GET /api/cart', status: 500, step: 2 }];
  const told = (answers) => compareBroke(broke, answers && new Map(answers))[0].other;
  assert.equal(told([['2 GET /api/cart', 200]]), 'fine');
  assert.equal(told([['2 GET /api/cart', 404]]), 'fine');
  assert.equal(told([['2 GET /api/cart', 502]]), 'same');
  assert.equal(told([['1 GET /api/cart', 200]]), 'unknown', 'at another step');
  assert.equal(told(null), 'unknown', 'the other side was not run');
  const missed = { passed: false, held: 'code' };
  const leg = (more) => ({ ran: true, opened: true, assertions: [missed], ...more });
  assert.equal(unproven(leg({ broke: [{ asked: 'GET /a', status: 500, other: 'fine' }] }), missed), '');
  assert.match(unproven(leg({ broke: [{ asked: 'GET /a', status: 502, other: 'same' }] }), missed), /502 to `GET \/a` on both sides/);
  assert.match(unproven(leg({ waiting: ['GET /data.json'] }), missed), /still building/);
});

test('what a page asks is followed as it happens: refusals, sockets, errors and answers still owed', async () => {
  const was = process.env.HTTPS_PROXY;
  process.env.HTTPS_PROXY = 'http://127.0.0.1:3128';
  try {
    const page = Object.assign(new EventEmitter(), { mainFrame: () => null });
    const cdp = Object.assign(new EventEmitter(), { send: async () => {} });
    const own = 'http://localhost:5173';
    const net = await watchNetwork({ newCDPSession: async () => cdp }, page, { url: own, local: true });
    const ask = (url, type = 'fetch', code = '') => {
      const r = { url: () => url, resourceType: () => type, method: () => 'GET', failure: () => ({ errorText: code }) };
      page.emit('request', r);
      return r;
    };
    const answer = (r, status, headers = {}) => page.emit('response', { request: () => r, url: r.url, headers: () => headers, status: () => status });
    // A mark counts only on a host asked through the proxy.
    answer(ask('http://stock.example/a'), 403, { 'x-coderhelm-egress': 'blocked' });
    answer(ask('http://plain.example/a'), 403);
    answer(ask('https://closed.example/a'), 403, { 'x-coderhelm-egress': 'blocked' });
    answer(ask(`${own}/made-up`), 403, { 'x-coderhelm-egress': 'blocked' });
    page.emit('requestfailed', ask('http://shelf.example/a.png', 'image', 'net::ERR_BLOCKED_BY_ORB'));
    cdp.emit('Network.webSocketCreated', { requestId: '1', url: 'wss://live.example/a' });
    cdp.emit('Network.webSocketFrameError', { requestId: '1', errorMessage: 'Error in connection establishment: net::ERR_TUNNEL_CONNECTION_FAILED' });
    assert.deepEqual([...net.unreached()].sort(), ['live.example', 'shelf.example', 'stock.example']);
    // The app's own host: an error by step and request, its socket's too.
    net.step(2);
    const cart = ask(`${own}/api/cart?x=1`);
    page.emit('requestfinished', ask(`${own}/style.css`, 'stylesheet'));
    answer(cart, 502);
    page.emit('requestfinished', cart);
    cdp.emit('Network.webSocketCreated', { requestId: '2', url: 'ws://localhost:5173/live' });
    cdp.emit('Network.webSocketFrameError', { requestId: '2', errorMessage: 'Error during WebSocket handshake: Unexpected response code: 500' });
    assert.deepEqual(net.broke().map((b) => [b.asked, b.status, b.step]), [['GET /api/cart', 502, 2], ['WS /live', 500, 2]]);
    assert.equal(net.answers.get('2 GET /api/cart'), 502);
    // Owed: a request with no answer. Not owed: an event stream, and one the
    // page asks again and again.
    const before = net.waiting().length;
    const slow = ask(`${own}/data/guide.json`);
    ask(`${own}/events`, 'eventsource');
    ask(`${own}/api/cart`);
    assert.deepEqual(net.waiting().slice(before), ['GET /data/guide.json']);
    answer(slow, 200);
    page.emit('requestfinished', slow);
    assert.equal(net.waiting().length, before);
  } finally {
    if (was === undefined) delete process.env.HTTPS_PROXY; else process.env.HTTPS_PROXY = was;
  }
});

test('the driver and the decision agree on what has a verdict', () => {
  const cases = JSON.parse(readFileSync(new URL('./fixture/verdicts.json', import.meta.url), 'utf8'));
  for (const c of cases) assert.equal(hasVerdict(c.head), c.verdict, c.name);
});

test('what the fields on a page say it is', () => {
  const g = (more) => ({ passwords: 0, fresh: false, names: 0, others: 0, says: [], ...more });
  const kind = (groups, more) => formKind({ title: 'Fernway', heading: '', lang: 'en', ways: false, groups, ...more });
  const signIn = { heading: 'Sign in to your account' };
  // A sign-in: in one step, by name first, by password after it, in a box
  // over another page, or through somebody else.
  assert.equal(kind([g({ names: 1, passwords: 1, says: ['Show password', 'Log in', 'Forgot password?'] })]), 'sign_in');
  assert.equal(kind([g({ names: 1, says: ['Continue'] })], signIn), 'sign_in');
  assert.equal(kind([g({ passwords: 1, says: ['Next'] })], signIn), 'sign_in');
  assert.equal(kind([g({ names: 1, says: ['Continue with Oakmail'] })]), 'sign_in');
  assert.equal(kind([], { ...signIn, ways: true }), 'sign_in');
  // One password and nothing that says what it is for.
  assert.equal(kind([g({ passwords: 1, says: ['Go on'] })]), 'unsure');
  assert.equal(kind([g({ passwords: 1 })]), 'unsure');
  assert.equal(kind([g({ names: 1, passwords: 1, says: ['Anmelden'] })], { lang: 'de' }), 'unsure');
  // Pages of the app that have a password: a checkout that makes an account,
  // a registration, a changed password, and a sign-in offered beside them.
  assert.equal(kind([g({ names: 1, passwords: 1, others: 1, says: ['Place order'] })]), 'app');
  assert.equal(kind([g({ names: 1, passwords: 1, says: ['Place order'] })]), 'own_act');
  assert.equal(kind([g({ names: 1, passwords: 1, says: ['Create account'] })]), 'own_act');
  assert.equal(kind([g({ names: 1, passwords: 1, fresh: true, says: ['Continue'] })]), 'app');
  assert.equal(kind([g({ passwords: 3, says: ['Save'] })]), 'app');
  assert.equal(kind([g({ names: 1, passwords: 1, says: ['Log in'] }), g({ names: 1, passwords: 1, others: 4, says: ['Pay'] })]), 'app');
  // No sign-in at all.
  assert.equal(kind([g({ names: 1, says: ['Subscribe'] })]), 'own_act');
  assert.equal(kind([g({ names: 1, says: ['Continue'] })]), 'none');
  assert.equal(kind([]), 'none');
});

test('one rule says whether a page asks to sign in, for a scenario and for a look', () => {
  const ask = (more) => asksToSignIn({ asked: '/cart', at: '/cart', ...more });
  assert.equal(ask({}), 'no');
  // Drawn on the page that was asked for, and after going elsewhere.
  assert.equal(ask({ form: 'sign_in' }), 'yes');
  assert.equal(ask({ form: 'unsure' }), 'unsure');
  assert.equal(ask({ at: '/welcome', sent: true, form: 'sign_in' }), 'yes');
  assert.equal(ask({ at: '/auth/login', sent: true }), 'yes', 'nothing drawn yet');
  assert.equal(ask({ status: 401 }), 'yes');
  assert.equal(ask({ status: 403 }), 'yes');
  // The app's own pages with a password.
  assert.equal(ask({ form: 'app' }), 'no');
  assert.equal(ask({ form: 'own_act' }), 'no');
  assert.equal(ask({ at: '/hello', sent: true, form: 'own_act' }), 'unsure', 'sent there, and it says something else');
  assert.equal(ask({ at: '/cart/summary', sent: true }), 'no');
  // Where a check of the scenario passed, it is the page, until it moves.
  assert.equal(ask({ form: 'sign_in', settled: true }), 'no');
  assert.equal(ask({ at: '/login', form: 'sign_in' }), 'yes');
  // A sign-in page that was asked for is the page under test.
  assert.equal(ask({ asked: '/login', at: '/login', form: 'sign_in' }), 'no');
  assert.equal(ask({ asked: '/login', at: '/welcome', sent: true, form: 'sign_in' }), 'yes');
  // A scenario that signs in by itself is asked only where it was sent.
  assert.equal(ask({ form: 'sign_in', own: true }), 'no');
  assert.equal(ask({ at: '/welcome', form: 'sign_in', own: true, sent: true }), 'yes');
});

test('a page is opened ahead of a click only on the same site, and never one that signs out', () => {
  const at = (to, base = 'http://localhost:5173') => aheadOf(to, base);
  assert.equal(at('http://localhost:5173/guide?x=1'), '/guide');
  assert.equal(at('https://other.example/guide'), '');
  assert.equal(at('http://localhost:5173/account/sign-out'), '');
  assert.equal(at('http://localhost:5173/logout'), '');
  assert.equal(at('https://host.example/pr-12/cart', 'https://host.example/pr-12/'), '/cart');
  assert.equal(at('https://host.example/other', 'https://host.example/pr-12/'), '');
  assert.equal(at('mailto:a@b.example'), '');
});

test('only media the results name leave the sandbox', () => {
  const root = mkdtempSync(join(tmpdir(), 'hand-out-'));
  try {
    const media = join(root, 'media');
    const put = (f) => { mkdirSync(join(media, f, '..'), { recursive: true }); writeFileSync(join(media, f), f); };
    // A look's own film beside a scenario's, a frame that was never read, and
    // what a run that stopped left behind.
    const keep = ['m2-look/head/video.mp4', 'm2-s0/head/a0-desktop.png', 'm2-s0/head/video.mp4'];
    [...keep, 'm2-s0/head/a1-desktop.png', 'm2-s0/base/film-raw/00001.jpg'].forEach(put);
    const a = { desktop: keep[1], desktop_full: '', phone: '', phone_full: '' };
    const results = {
      scenarios: [{ sides: { head: { ran: true, assertions: [a], video: keep[2], trace: 'm2-s0/head/gone.zip' }, base: { ran: false } } }],
      look: { sides: { head: { ran: true, assertions: [], video: keep[0] } } },
    };
    handOut(media, results, 1000000, root);
    const tar = readdirSync(root).filter((f) => f.startsWith('media.b64.')).sort().map((f) => readFileSync(join(root, f), 'utf8')).join('');
    const listed = spawnSync('tar', ['tzf', '-'], { input: Buffer.from(tar, 'base64') }).stdout.toString().trim().split('\n');
    assert.deepEqual(listed.sort(), keep);
    const left = readdirSync(media, { recursive: true }).filter((f) => /\.\w+$/.test(f)).sort();
    assert.deepEqual(left, keep);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test('a video is kept only when there is something to see in it', () => {
  assert.equal(noFilm(MIN_FILM_MS, 0), '');
  assert.match(noFilm(MIN_FILM_MS - 1, 0), /less than 2 seconds/);
  assert.match(noFilm(8000, 5000), /blank/);
  assert.match(noFilm(0, 0), /blank/);
  assert.equal(noFilm(8000, 500), '');
});

test('a look goes to the first place the two sides differ', () => {
  const base = [['body', 'x'], ['body>:nth-child(1)', 'title'], ['body>:nth-child(2)', 'card'], ['body>:nth-child(2)>:nth-child(1)', 'price']];
  const styled = base.map(([p, l]) => [p, p.endsWith('(2)') ? 'card, rounded' : l]);
  assert.deepEqual(changedAt(styled, base), { head: 'body>:nth-child(2)', base: 'body>:nth-child(2)' });
  // Added: the base is shown where it would be.
  const added = [...base, ['body>:nth-child(2)>:nth-child(2)', 'note']];
  assert.deepEqual(changedAt(added, base), { head: 'body>:nth-child(2)>:nth-child(2)', base: 'body>:nth-child(2)' });
  // Taken out: the other way round.
  assert.deepEqual(changedAt(base, added), { head: 'body>:nth-child(2)', base: 'body>:nth-child(2)>:nth-child(2)' });
  // The same, or only one side to read: the whole page.
  assert.deepEqual(changedAt(base, base), { head: '', base: '' });
  assert.deepEqual(changedAt(base, undefined), { head: '', base: '' });
});

test('a run with a saved sign-in keeps no trace, and its session is hidden like a password', () => {
  const session = {
    cookies: [{ name: 'sid', value: 'a1b2c3d4e5f6a7b8c9' }, { name: 'theme', value: 'dark' }],
    origins: [{ origin: 'https://fernway.example', localStorage: [
      { name: 'auth', value: '{"user":{"token":"eyJ0.made9up.token1value"},"home":"https://fernway.example/a1"}' },
      { name: 'note', value: 'a longer note with 3 spaces' },
    ] }],
  };
  assert.ok(keepsTrace(true, undefined));
  assert.ok(!keepsTrace(true, session) && !keepsTrace(false, undefined));
  const values = sessionValues(session);
  assert.deepEqual(values.sort(), ['a1b2c3d4e5f6a7b8c9', 'eyJ0.made9up.token1value']);
  assert.ok(!scrub('401 for a1b2c3d4e5f6a7b8c9', values, patterns).includes('a1b2c3'));
  assert.match(hitsIn('token eyJ0.made9up.token1value', values, patterns), /secret/);
  assert.deepEqual(sessionValues(null), []);
});

test('what a check looks for is real when the code or the page holds it', () => {
  const sc = { in_code: [true, false] };
  const see = { do: 'expect', target: { by: 'text', text: 'Total' } };
  assert.equal(heldBy(sc, 0, see, 0, false), 'code');
  assert.equal(heldBy(sc, 1, see, 0, false), '', 'nobody has seen it');
  assert.equal(heldBy({}, 0, see, 0, false), '');
  assert.equal(heldBy(sc, 1, see, 0, true), 'page');
  assert.equal(heldBy(sc, 1, see, 2, false), 'page', 'there, and not shown');
  assert.equal(heldBy(sc, 1, { ...see, text: 'made up' }, 2, false), '');
  assert.equal(heldBy(sc, 1, { ...see, state: 'hidden' }, 1, false), 'page', 'still there');
  assert.equal(heldBy(sc, 1, { do: 'expect_url', contains: '/orders/' }, 0, false), '');
  // The base has its own code, and what was seen on the pull request is real.
  const two = { in_code: [true, false], in_base: [false, true] };
  assert.equal(heldBy(two, 0, see, 0, false, []), '', "on the head's code alone");
  assert.equal(heldBy(two, 1, see, 0, false, []), 'code');
  assert.equal(heldBy(two, 0, see, 0, false, [{ passed: true }]), 'page');
  assert.equal(heldBy(two, 0, see, 0, false, [{ passed: null }]), '');
});
