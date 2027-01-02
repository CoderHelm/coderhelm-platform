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
import { readyPort, hitsIn, scrub, bareUrl, zipTexts, maskCss, joinPath, parts, reservedEmail, timeline, onVideo, chapterFile, STILL_MS, CHAPTER_MS, unreachedHost, missingWords, UNANSWERED_MS, changedAt, noFilm, MIN_FILM_MS, sessionValues, keepsTrace, heldBy, askedOf, compareBroke, unproven, hasVerdict, asksToSignIn, formKind, aheadOf, handOut, watchNetwork, signsInItself, attempt, longerWait, shareEnd, warmTime, runLeg, kindOf } from './driver.mjs';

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

test('a film, an answer gone quiet and a wait made before hold no check up', async () => {
  const made = madeUp({});
  const net = await watchNetwork(made.context, made.page, { url: made.own, local: true });
  const real = Date.now;
  try {
    made.begin('/tour.mp4', 'media');
    assert.deepEqual(net.waiting(), [], 'a film plays for as long as it likes');
    const feed = made.begin('/feed', 'fetch');
    assert.deepEqual(net.waiting(), ['GET /feed']);
    made.page.emit('response', { request: () => feed, url: feed.url, headers: () => ({}), status: () => 200 });
    assert.deepEqual(net.waiting(), ['GET /feed'], 'it just began');
    // The page itself and a script of it, begun and gone quiet.
    for (const [path, type] of [['/news', 'document'], ['/app.js', 'script']]) {
      const r = made.begin(path, type);
      made.page.emit('response', { request: () => r, url: r.url, headers: () => ({}), status: () => 200 });
    }
    Date.now = () => real() + UNANSWERED_MS + 1;
    // The rest of it may still be made: it is waited for once.
    assert.deepEqual(net.waiting(), ['GET /feed', 'GET /news', 'GET /app.js']);
    net.waited();
    assert.deepEqual(net.waiting(), ['GET /news', 'GET /app.js']);
    assert.deepEqual(net.scripts(), ['GET /app.js']);
    made.page.emit('requestfinished', made.begin('/other.js', 'script'));
    assert.equal(net.scripts().length, 1);
    made.begin('/data.json', 'fetch');
    assert.deepEqual(net.waiting().slice(2), ['GET /data.json'], 'never answered: still being built');
  } finally { Date.now = real; }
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
  assert.equal(kind([g({ names: 1, says: ['Continue'] })]), 'name');
  assert.equal(kind([g({ names: 1, aside: true, says: ['Go'] })]), 'none', 'a newsletter in the footer');
  // Another language: one name and nothing else may be who is there.
  assert.equal(kind([g({ names: 1, says: ['Weiter'] })], { lang: 'de' }), 'unsure');
  assert.equal(kind([g({ names: 1, says: ['Abonnieren'] }), g({ others: 3, says: ['Kaufen'] })], { lang: 'de' }), 'name');
  assert.equal(kind([]), 'none');
});

test('what is drawn over a page hides no sign-in, and a sign-in over a page is one', () => {
  const g = (more) => ({ passwords: 0, fresh: false, names: 0, others: 0, aside: false, says: [], ...more });
  const page = (groups, front) => kindOf({ title: 'Fernway', heading: '', lang: 'en', ways: false, groups, front: front && { heading: '', groups: front } });
  const login = g({ names: 1, passwords: 1, says: ['Sign in'] });
  const checkout = g({ names: 1, others: 3, says: ['Pay'] });
  // Under a cookie banner, and under a newsletter that asks for an email.
  assert.equal(page([login, g({ says: ['Accept'] })], [g({ says: ['Accept'] })]), 'sign_in');
  assert.equal(page([login, g({ names: 1, says: ['Subscribe'] })], [g({ names: 1, says: ['Subscribe'] })]), 'sign_in');
  assert.equal(page([checkout, login], [login]), 'sign_in', 'over a checkout');
  assert.equal(page([checkout, login]), 'app', 'beside it, it is an offer');
  assert.equal(page([checkout], [g({ says: ['Accept'] })]), 'app');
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
  // By name alone: in doubt only where the browser was sent.
  assert.equal(ask({ form: 'name' }), 'no');
  assert.equal(ask({ at: '/hello', sent: true, form: 'name' }), 'unsure');
  // A page below the one that was asked for is still that one.
  assert.equal(ask({ at: '/cart/contact', sent: true, form: 'name' }), 'no');
  assert.equal(ask({ at: '/cart/contact', sent: true, form: 'own_act' }), 'no');
  assert.equal(ask({ at: '/cart/contact', sent: true, form: 'sign_in' }), 'yes');
  assert.equal(ask({ at: '/cart/contact', sent: true, form: 'unsure' }), 'unsure');
  assert.equal(ask({ at: '/cartons', sent: true, form: 'name' }), 'unsure');
  assert.equal(ask({ asked: '/', at: '/hello', sent: true, form: 'name' }), 'unsure', 'everything is below the first page');
  // Where a check of the scenario passed, it is the page, until it moves or
  // a sign-in is drawn on it.
  const passed = (form) => ({ at: '/cart', form });
  assert.equal(ask({ form: 'sign_in', passed: passed('sign_in') }), 'no');
  assert.equal(ask({ form: 'sign_in', passed: passed('none') }), 'yes', 'a box over the page');
  assert.equal(ask({ form: 'sign_in', passed: passed('app') }), 'yes');
  assert.equal(ask({ form: 'unsure', passed: passed('none') }), 'unsure');
  assert.equal(ask({ form: 'app', passed: passed('none') }), 'no');
  assert.equal(ask({ at: '/login', form: 'sign_in', passed: passed('none') }), 'yes');
  assert.equal(ask({ at: '/login', form: 'sign_in', passed: { at: '/login', form: 'sign_in' } }), 'no', 'the scenario went there');
  // Something may well be read on a sign-in the browser was sent to.
  assert.equal(ask({ at: '/welcome', sent: true, form: 'sign_in', passed: { at: '/welcome', form: 'sign_in' } }), 'yes');
  // A sign-in page that was asked for is the page under test.
  assert.equal(ask({ asked: '/login', at: '/login', form: 'sign_in' }), 'no');
  assert.equal(ask({ asked: '/login', at: '/welcome', sent: true, form: 'sign_in' }), 'yes');
  // A scenario that signs in by itself is asked only where it was sent.
  assert.equal(ask({ form: 'sign_in', own: true }), 'no');
  assert.equal(ask({ at: '/welcome', form: 'sign_in', own: true, sent: true }), 'yes');
});

test("a scenario signs in by itself only when it fills in the sign-in that is there", () => {
  const email = { by: 'label', text: 'Email' };
  assert.equal(signsInItself(false, 'fill', email, 'sign_in'), true);
  assert.equal(signsInItself(false, 'fill', email, 'name'), true);
  // A checkout's email is no sign-in, whatever comes after it.
  assert.equal(signsInItself(false, 'fill', email, 'app'), false);
  assert.equal(signsInItself(false, 'fill', email, 'own_act'), false);
  assert.equal(signsInItself(false, 'fill', { by: 'label', text: 'Gift note' }, 'sign_in'), false);
  assert.equal(signsInItself(true, 'pass', null, 'sign_in'), true, 'the password is still to come');
  assert.equal(signsInItself(true, 'pass', null, 'none'), false, 'it is in');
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
  // What may work only once is left for the click.
  for (const once of ['token=ab12', 'invite_token=x', 'inviteToken=x', 'code=7', 'x-signature=1']) assert.equal(at(`http://localhost:5173/join?${once}`), '', once);
  assert.equal(at('http://localhost:5173/list?sort=code&country=es'), '/list');
});

test("waiting for the app's server never takes another run's time, nor warming the scenarios'", () => {
  const real = Date.now;
  Date.now = () => 1000000;
  try {
    const t = 1000000;
    // Six runs and six minutes: one each.
    const end = shareEnd(t + 360000, 6);
    assert.equal(end, t + 60000);
    assert.equal(longerWait(end, 10000, 90000), 50000);
    assert.equal(longerWait(t + 300000, 10000, 90000), 90000, 'never longer than a page may take');
    assert.equal(longerWait(t + 5000, 10000, 90000), 0);
    const env = (left) => ({ end: t + left, cfg: { budget: { total_ms: 360000 } } });
    assert.equal(warmTime(env(360000), 90000), 90000);
    assert.equal(warmTime(env(200000), 90000), 20000);
    assert.equal(warmTime(env(180000), 90000), 0);
  } finally { Date.now = real; }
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

/** A browser with no pictures: pages are kept as what is on them, and a press
 *  does what the page says. `site`: each path's page: its `form`, `texts`,
 *  `buttons` (what a press does to the page) and how its answer comes. */
function madeUp(site, slowTry = 0) {
  const pressed = [];
  // How each press, and each try before it, was asked for.
  const tries = [];
  const scripts = [];
  const own = 'http://localhost:5173';
  const context = {
    addInitScript: async (f, arg) => { scripts.push([f, arg]); },
    route: async () => {},
    close: async () => {},
    newCDPSession: async () => Object.assign(new EventEmitter(), { send: async () => {} }),
    tracing: { start: async () => {}, stop: async (o) => { if (o.path) writeFileSync(o.path, 'a trace'); } },
  };
  const page = new EventEmitter();
  page.setMaxListeners(50);
  const frame = {};
  let on = { texts: [], buttons: {} };
  let url = 'about:blank';
  const begin = (path, type = 'document') => {
    const r = { url: () => own + path, resourceType: () => type, method: () => 'GET', failure: () => null, frame: () => frame };
    page.emit('request', r);
    return r;
  };
  const answer = (r) => {
    page.emit('response', { request: () => r, url: r.url, headers: () => ({}), status: () => 200 });
    page.emit('requestfinished', r);
  };
  const show = (path) => {
    on = structuredClone({ texts: [], buttons: {}, ...site[path], buttons: {} });
    on.buttons = (site[path] || {}).buttons || {};
    url = own + path;
  };
  const go = (path, after = 0) => {
    const r = begin(path);
    const come = () => { answer(r); show(path); page.emit('framenavigated', frame); };
    if (after) setTimeout(come, after); else come();
  };
  const there = (t) => on.texts.includes(t) || t in on.buttons;
  const locator = (name) => {
    const l = {
      first: () => l,
      count: async () => (there(name) ? 1 : 0),
      isVisible: async () => there(name),
      waitFor: async () => { if (!there(name)) throw new Error(`waiting for ${name}: timed out`); },
      scrollIntoViewIfNeeded: async () => {},
      boundingBox: async () => ({ x: 10, y: 10, width: 100, height: 20 }),
      evaluateHandle: async () => ({ evaluate: async () => true }),
      elementHandle: async () => ({ evaluate: async () => true }),
      evaluate: async () => '',
      fill: async () => {},
      pressSequentially: async () => {},
      click: async (o = {}) => {
        tries.push(o);
        if (o.trial && slowTry) await new Promise((ok) => setTimeout(ok, slowTry));
        if (!there(name)) throw new Error(`waiting for ${name}: timed out`);
        if (o.trial || !on.buttons[name]) return;
        pressed.push(`${name} on ${url.slice(own.length)}`);
        on.buttons[name]({ go, draw: (more) => Object.assign(on, more) });
      },
    };
    return l;
  };
  Object.assign(page, {
    mouse: { move: async () => {} },
    url: () => url,
    mainFrame: () => frame,
    frames: () => [frame],
    isClosed: () => false,
    close: async () => {},
    goto: async (u) => { go(new URL(u).pathname); return { status: () => 200 }; },
    waitForLoadState: async () => {},
    getByRole: (_, o) => locator(o.name),
    getByText: locator,
    getByLabel: locator,
    evaluate: async () => ({ x: 0, y: 0, width: 100, height: 100 }),
    screenshot: async ({ path }) => writeFileSync(path, 'a picture'),
  });
  frame.evaluate = async () => ({ title: 'Fernway', heading: '', lang: 'en', ways: false, size: 1, groups: on.form ? [on.form] : [] });
  context.newPage = async () => page;
  return { context, page, pressed, tries, scripts, begin, answer, show, own };
}

const LOGIN = { passwords: 1, fresh: false, names: 1, others: 0, aside: false, says: ['Sign in'] };
const sees = (text) => ({ do: 'expect', target: { by: 'text', text }, says: `${text} shows` });
const click = (name) => ({ do: 'click', target: { by: 'role', role: 'button', name } });

/** One side's run of `steps` in the made-up browser, with a film wanted, and
 *  every file it left. */
async function ranOn(site, steps, before = () => {}) {
  const media = mkdtempSync(join(tmpdir(), 'ui-run-'));
  const made = madeUp(site);
  const env = {
    browser: { newContext: async () => made.context }, access: { kind: 'none' }, held: [], typed: [], cut: [], dropped: [], sessions: {}, media,
    slow: { head: new Set(), base: new Set() },
    cfg: { masks: ['[data-private]'], patterns, desktop: [1280, 800], phone: [390, 844], trace_max: 1e6, warm_ms: 1000, budget: { step_ms: 400, side_ms: 60000, total_ms: 60000 } },
  };
  before(made, env);
  try {
    const sc = { criterion: 'The order is placed', film: true, in_code: steps.map(() => true), steps };
    const end = Date.now() + 60000;
    const { leg, film } = await runLeg(env, sc, { name: 'head', url: made.own, local: {} }, 0, { totalEnd: end, share: end }, null);
    await film();
    const files = readdirSync(media, { recursive: true }).filter((f) => /\.\w+$/.test(f)).sort();
    return { leg, files, env, pressed: made.pressed, scripts: made.scripts };
  } finally { rmSync(media, { recursive: true, force: true }); }
}

test('a press whose next page is slow is made once, and the page is waited for', async () => {
  const site = {
    '/one': { texts: ['Step one'], buttons: { Continue: ({ go }) => go('/two', 900) } },
    // Pressed again here, the order would be thrown away.
    '/two': { texts: ['Step two'], buttons: { Continue: ({ go }) => go('/empty') } },
    '/empty': { texts: ['Nothing was chosen'] },
  };
  const { leg, pressed } = await ranOn(site, [{ do: 'goto', path: '/one' }, click('Continue'), sees('Step two')]);
  assert.deepEqual(pressed, ['Continue on /one', 'Continue on /one'], 'once at each width');
  assert.equal(leg.assertions[0].passed, true, JSON.stringify(leg));
});

test('what was begun is never begun again, whatever it came to', async () => {
  const made = madeUp({ '/one': { texts: [], buttons: { Continue: () => { throw new Error('it broke after the press'); } } } });
  const net = await watchNetwork(made.context, made.page, { url: made.own, local: true });
  await made.page.goto(`${made.own}/one`);
  const go = (act) => attempt({ page: made.page, net, s: click('Continue'), act, base: made.own, time: 300 });
  const act = {};
  assert.match(await go(act), /broke after the press/);
  assert.match(await go(act), /broke after the press/);
  assert.equal(made.pressed.length, 1);
  // One that never got there may be tried again.
  const other = {};
  const gone = { do: 'click', target: { by: 'role', role: 'button', name: 'Not here' } };
  assert.match(await attempt({ page: made.page, net, s: gone, act: other, base: made.own, time: 300 }), /timed out/);
  assert.ok(!other.sent && !other.failed);
});

test('a sign-in drawn over a page that was fine a moment ago is no failure, and nothing of it is kept', async () => {
  const basket = (form) => ({ '/basket': { texts: ['Your basket'], ...(form ? { form } : {}), buttons: { 'Check out': ({ draw }) => draw({ form: LOGIN }) } } });
  const steps = [{ do: 'goto', path: '/basket' }, sees('Your basket'), click('Check out'), sees('Choose a day')];
  const r = await ranOn(basket(), steps);
  const [fine, missed] = r.leg.assertions;
  assert.equal(fine.passed, true);
  assert.ok(fine.desktop && fine.phone);
  assert.equal(missed.passed, null);
  assert.match(missed.error, /asked to sign in/);
  for (const w of ['desktop', 'desktop_full', 'phone', 'phone_full']) assert.equal(missed[w], '', w);
  assert.match(missed.dropped, /asked to sign in/);
  assert.equal(r.leg.no_video, "the page asked to sign in, so what was recorded wasn't kept");
  assert.equal(r.leg.video + r.leg.trace, '');
  assert.ok(r.env.dropped.some((d) => /asked to sign in/.test(d)));
  assert.ok(r.files.length === 4 && r.files.every((f) => /a0-/.test(f)), r.files.join());
  // The checkout's own email is no sign-in of the scenario's.
  const own = { ...LOGIN, others: 2, says: ['Check out'] };
  const filled = await ranOn(basket(own), [steps[0], steps[1], { do: 'fill', target: { by: 'text', text: 'Your basket' }, value: 'a@b.example' }, { ...steps[2] }, steps[3]]);
  assert.equal(filled.leg.assertions[1].passed, null);
  // The same button doing nothing is the change's, and is shown.
  const dead = await ranOn({ '/basket': { texts: ['Your basket'], buttons: { 'Check out': () => {} } } }, steps);
  assert.equal(dead.leg.assertions[1].passed, false);
  assert.ok(dead.leg.assertions[1].desktop && dead.leg.trace);
});

test('one request that is never answered costs one long wait, not one in each run', async () => {
  const site = { '/one': { texts: ['Step one'] } };
  const hang = (made, env) => { env.cfg.warm_ms = 3000; const { goto } = made.page; made.page.goto = async (u) => { const r = await goto(u); made.begin('/updates', 'fetch'); return r; }; };
  const from = Date.now();
  const { leg, env } = await ranOn(site, [{ do: 'goto', path: '/one' }, sees('Step two')], hang);
  assert.ok(env.slow.head.has('GET /updates'));
  assert.ok(Date.now() - from < 6000, 'the second width waited too');
  // Nothing shows whether it was still being built: no failure.
  assert.equal(leg.assertions[0].passed, null);
});

test('the masks stay on a part with a style of its own, a closed one too, and never break the page', async () => {
  const { scripts } = await ranOn({ '/one': { texts: ['Step one'] } }, [{ do: 'goto', path: '/one' }, sees('Step one')]);
  const [put, css] = scripts[0];
  const real = {};
  for (const k of ['document', 'CSSStyleSheet', 'ShadowRoot', 'Element']) real[k] = globalThis[k];
  let refuse = false;
  class ShadowRoot {
    #styles = [];
    get adoptedStyleSheets() { return this.#styles; }
    set adoptedStyleSheets(v) { if (refuse) throw new Error('not allowed here'); this.#styles = [...v]; }
  }
  class Element { attachShadow(how) { if (!how) throw new TypeError('a mode is needed'); return new ShadowRoot(); } }
  Object.assign(globalThis, { ShadowRoot, Element, CSSStyleSheet: class { replaceSync(t) { this.text = t; } }, document: { addEventListener() {}, getElementById: () => null, createElement: () => ({}), head: { appendChild() {} } } });
  try {
    put(css);
    const root = new Element().attachShadow({ mode: 'closed' });
    const last = () => root.adoptedStyleSheets.at(-1).text;
    assert.equal(last(), css);
    root.adoptedStyleSheets = ['its own'];
    assert.ok(root.adoptedStyleSheets.length === 2 && last() === css);
    root.adoptedStyleSheets = [...root.adoptedStyleSheets, 'another'];
    assert.ok(root.adoptedStyleSheets.length === 3 && last() === css);
    refuse = true;
    assert.ok(new Element().attachShadow({ mode: 'open' }) instanceof ShadowRoot);
    assert.throws(() => new Element().attachShadow(), /a mode is needed/, "the page's own mistake is its own");
  } finally { Object.assign(globalThis, real); }
});

test('a socket that ended with no answer to its handshake never reached its host, in any words', async () => {
  const made = madeUp({});
  const cdp = Object.assign(new EventEmitter(), { send: async () => {} });
  made.context.newCDPSession = async () => cdp;
  const net = await watchNetwork(made.context, made.page, { url: made.own, local: true });
  let id = 0;
  const socket = (host) => { cdp.emit('Network.webSocketCreated', { requestId: `${++id}`, url: `wss://${host}/a` }); return `${id}`; };
  const fails = (requestId, errorMessage) => {
    cdp.emit('Network.webSocketFrameError', { requestId, errorMessage });
    cdp.emit('Network.webSocketClosed', { requestId });
  };
  fails(socket('live.example'), 'Establishing a tunnel via proxy server failed.');
  fails(socket('other.example'), 'Words nobody knows yet');
  cdp.emit('Network.webSocketClosed', { requestId: socket('silent.example') });
  // Answered, if not as the page wanted.
  fails(socket('refuses.example'), 'Error during WebSocket handshake: Unexpected response code: 403');
  fails(socket('odd.example'), "Error during WebSocket handshake: 'Upgrade' header is missing");
  const talks = socket('talks.example');
  cdp.emit('Network.webSocketHandshakeResponseReceived', { requestId: talks, response: { status: 101 } });
  fails(talks, 'It broke later');
  // A page that closes its first socket at once and opens another.
  fails(socket('twice.example'), 'WebSocket is closed before the connection is established.');
  cdp.emit('Network.webSocketHandshakeResponseReceived', { requestId: socket('twice.example'), response: { status: 101 } });
  // The app's own is the app's doing.
  fails(socket('localhost:5173'), 'Establishing a tunnel via proxy server failed.');
  assert.deepEqual([...net.unreached()].sort(), ['live.example', 'other.example', 'silent.example']);
});

test('the rest of a page that comes late is waited for', async () => {
  const late = (made, env) => {
    env.cfg.warm_ms = 9000;
    const { goto } = made.page;
    made.page.goto = async (u) => {
      const r = await goto(u);
      const rest = made.begin('/orders.json', 'fetch');
      made.page.emit('response', { request: () => rest, url: rest.url, headers: () => ({}), status: () => 200 });
      // Well past the time after which an answer counts as quiet.
      setTimeout(() => { made.show('/orders/all'); made.page.emit('requestfinished', rest); }, UNANSWERED_MS + 2500);
      return r;
    };
  };
  const site = { '/orders': { texts: ['Your orders'] }, '/orders/all': { texts: ['Teapot'] } };
  const { leg } = await ranOn(site, [{ do: 'goto', path: '/orders' }, sees('Teapot')], late);
  assert.equal(leg.assertions[0].passed, true, JSON.stringify(leg));
  assert.equal(leg.assertions[0].phone_passed, true);
});

test('a sign-in a scenario only passes through is on no video, and what comes after it has its picture', async () => {
  const site = {
    '/checkout': { texts: ['Who is there?'], form: LOGIN, buttons: { 'Continue as guest': ({ go }) => go('/checkout/day') } },
    '/checkout/day': { texts: ['Choose a day'] },
  };
  const { leg, files } = await ranOn(site, [{ do: 'goto', path: '/checkout' }, click('Continue as guest'), sees('Choose a day')]);
  const [day] = leg.assertions;
  assert.equal(day.passed, true, JSON.stringify(leg));
  assert.ok(day.desktop && day.phone && !day.dropped);
  assert.match(leg.no_video, /asked to sign in/);
  assert.equal(leg.video + leg.trace, '');
  assert.ok(files.length === 4 && files.every((f) => /a0-/.test(f)), files.join());
  // A check that passes on the sign-in itself has no picture of it.
  const on = await ranOn(site, [{ do: 'goto', path: '/checkout' }, sees('Who is there?'), sees('Who is there?')]);
  for (const a of on.leg.assertions) assert.ok(a.passed && !a.desktop && !a.phone && /asked to sign in/.test(a.dropped), JSON.stringify(a));
  assert.deepEqual(on.files, []);
});

test('a press waits for the scripts of the page, and one made without them proves nothing', async () => {
  const steps = [{ do: 'goto', path: '/one' }, click('Add'), sees('It is added')];
  const page = (comes) => {
    let ready = false;
    let come = () => {};
    const site = { '/one': { texts: [], buttons: { Add: ({ draw }) => (ready ? draw({ texts: ['It is added'] }) : come()) } } };
    return ranOn(site, steps, (made, env) => {
      env.cfg.warm_ms = 2000;
      const { goto } = made.page;
      made.page.goto = async (u) => {
        ready = false;
        const r = await goto(u);
        const script = made.begin('/app.js', 'script');
        come = () => { ready = true; made.answer(script); };
        if (comes) setTimeout(come, comes);
        return r;
      };
    });
  };
  const late = await page(900);
  assert.equal(late.leg.assertions[0].passed, true, JSON.stringify(late.leg));
  assert.equal(late.pressed.length, 2);
  // Here it only comes once the press was made.
  const never = await page(0);
  assert.equal(never.leg.assertions[0].passed, null, JSON.stringify(never.leg));
  assert.deepEqual(never.leg.waiting, ['GET /app.js']);
});

test('the press itself has time enough, whatever the try before it took', async () => {
  const made = madeUp({ '/one': { texts: [], buttons: { Continue: () => {} } } }, 250);
  const net = await watchNetwork(made.context, made.page, { url: made.own, local: true });
  await made.page.goto(`${made.own}/one`);
  assert.equal(await attempt({ page: made.page, net, s: click('Continue'), act: {}, base: made.own, time: 260 }), '');
  const [tried, done] = made.tries;
  assert.ok(tried.trial && !done.trial && done.timeout >= 2000, JSON.stringify(made.tries));
});

test('a page that came and still gets its rest is not asked for again', async () => {
  const made = madeUp({ '/news': { texts: ['News'] } });
  const net = await watchNetwork(made.context, made.page, { url: made.own, local: true });
  let asked = 0;
  let whole = false;
  const { goto } = made.page;
  made.page.goto = async (u) => { asked += 1; return goto(u); };
  made.page.waitForLoadState = async () => { if (!whole) throw new Error('Timeout 100ms exceeded.'); };
  const act = {};
  const go = () => attempt({ page: made.page, net, s: { do: 'goto', path: '/news' }, act, base: made.own, time: 100 });
  assert.match(await go(), /Timeout/);
  whole = true;
  assert.equal(await go(), '');
  assert.equal(asked, 1);
});
