// The UI proof driver's own rules, without a browser: the port read from a
// dev server's ready line, the redaction's patterns, the trace scan, the
// paths a scenario may open and the media split into parts. The browser
// run itself is fixture.e2e.mjs, on the made-up shop in fixture/shop.
import test from 'node:test';
import assert from 'node:assert/strict';
import zlib from 'node:zlib';
import { readyPort, hitsIn, scrub, bareUrl, zipTexts, maskCss, joinPath, parts, reservedEmail, timeline, onVideo, chapterFile, STILL_MS, CHAPTER_MS, unreachedHost, missingWords, UNANSWERED_MS, changedAt, noFilm, MIN_FILM_MS, sessionValues, keepsTrace, heldBy } from './driver.mjs';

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
});
