// The Expo driver's own rules, with no simulator and no network.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { deflateSync } from 'node:zlib';
import { drawn, find, fillIn, holds, jsonOf, openPrompt, parseEnv, pickBase, pickHead, sessionMinutes, textOf, updateLink } from './expo.mjs';

const rect = (x, y, width, height) => ({ x, y, width, height });
// A made-up shop's cart, in the shape the device client returns.
const cart = [
  { index: 0, kind: 'application', label: 'Shop', ref: 'e1', rect: rect(0, 0, 400, 800) },
  { index: 1, parentIndex: 0, kind: 'other', label: 'cartScreen', identifier: 'cartScreen', ref: 'e2', rect: rect(0, 0, 400, 800) },
  { index: 2, parentIndex: 1, kind: 'text', label: 'Your cart', ref: 'e3', rect: rect(20, 60, 200, 30) },
  { index: 3, parentIndex: 1, kind: 'other', label: 'placeOrderButton', identifier: 'placeOrderButton', ref: 'e4', rect: rect(20, 700, 360, 50) },
  { index: 4, parentIndex: 1, kind: 'other', label: 'totalRow', ref: 'e5', rect: rect(20, 300, 360, 40) },
  { index: 5, parentIndex: 4, kind: 'text', label: 'Total $42.00', ref: 'e6', rect: rect(300, 300, 80, 40) },
  { index: 6, parentIndex: 1, kind: 'button', label: 'Cart', ref: 'e7', rect: rect(300, 740, 50, 50) },
  { index: 7, parentIndex: 1, kind: 'text', label: 'Terms', ref: 'e8', rect: rect(20, 1200, 200, 30) },
];
const refs = (t) => find(cart, t).map((n) => n.ref);

test('a target is found the way a person reads the screen', () => {
  assert.equal(refs({ by: 'text', text: 'your cart' })[0], 'e3');
  // The exact name wins over a longer one that holds it.
  assert.equal(refs({ by: 'text', text: 'Cart' })[0], 'e7');
  // A button an app draws as a plain view is still found by its name.
  assert.equal(refs({ by: 'role', role: 'button', name: 'placeOrderButton' })[0], 'e4');
  assert.equal(refs({ by: 'role', role: 'button', name: 'Cart' })[0], 'e7');
  assert.deepEqual(refs({ by: 'text', text: 'Checkout' }), []);
  assert.deepEqual(refs({ by: 'role', role: 'button', name: 'Place', exact: true }), []);
});

test('what is below the fold is not on the screen', () => {
  assert.deepEqual(refs({ by: 'text', text: 'Terms' }), []);
});

test('an element holds the text of what is inside it, and only that', () => {
  assert.equal(holds(cart, cart[4], '$42.00'), true);
  assert.equal(holds(cart, cart[2], '$42.00'), false);
  assert.match(textOf(cart), /Total \$42\.00/);
});

test("iOS's question before the first link is answered, and nothing else is", () => {
  const ask = [
    { index: 0, kind: 'alert', label: 'Open in “Shop”?', ref: 'e1' },
    { index: 1, kind: 'button', label: 'Cancel', ref: 'e2' },
    { index: 2, kind: 'button', label: 'Open', ref: 'e3' },
  ];
  assert.equal(openPrompt(ask).ref, 'e3');
  assert.equal(openPrompt([{ index: 0, kind: 'alert', label: 'Delete your account?' }, ask[2]]), null);
  assert.equal(openPrompt(cart), null);
});

test("the pull request's update is of its head, the base's of the same runtime", async () => {
  const list = { currentPage: [
    { message: '"PR #7 (bbbbbbb)"', group: 'g3', platforms: 'android', runtimeVersion: '2' },
    { message: '"PR #7 (bbbbbbb)"', group: 'g2', platforms: 'android, ios', runtimeVersion: '2' },
    { message: '"PR #7 (aaaaaaa)"', group: 'g1', platforms: 'ios', runtimeVersion: '1' },
  ] };
  // What Expo keeps with each group: one entry a platform.
  const commit = { g1: 'eeeeeee1111', g2: 'fffffff2222' };
  const view = async (g) => [{ platform: 'ios', gitCommitHash: commit[g] }];
  const pick = (head, merge = '') => pickHead(list, 'pr-7', { head, commits: [head, merge].filter(Boolean) }, view);
  // From the head itself, from GitHub's test merge, and by its message.
  assert.deepEqual(await pick('eeeeeee1111'), { group: 'g1', runtime: '1' });
  assert.deepEqual(await pick('ddddddd0000', 'fffffff2222'), { group: 'g2', runtime: '2' });
  assert.deepEqual(await pick('bbbbbbbcccc'), { group: 'g2', runtime: '2' });
  const none = await pick('ddddddd0000');
  assert.match(none.why, /from the commit `ddddddd`/);
  assert.equal(none.missing, true);
  assert.equal((await pickHead({ currentPage: [] }, 'pr-7', { head: 'a' }, view)).missing, true);
  assert.deepEqual(pickBase(list, 'staging', '1'), { group: 'g1', runtime: '1' });
  assert.match(pickBase(list, 'staging', '9').why, /runtime 9/);
  assert.match(pickBase({ currentPage: [] }, 'staging', '1').why, /no iOS update/);
});

test('the session fits in what the install left of the sandbox', () => {
  const min = 60_000;
  assert.equal(sessionMinutes(Infinity, 7, min), 7);
  assert.equal(sessionMinutes(10 * min, 7, min), 7);
  assert.equal(sessionMinutes(6 * min, 7, min), 4);
  assert.equal(sessionMinutes(4 * min, 7, min), 0);
});

test('the answers of the command line are read past what surrounds them', () => {
  assert.deepEqual(jsonOf('a warning\n{"a": 1}\n'), { a: 1 });
  assert.deepEqual(jsonOf('[{"id": "b"}]'), [{ id: 'b' }]);
  assert.equal(jsonOf('not found'), null);
  assert.deepEqual(parseEnv('# note\nA_URL="https://x.example/a=b"\nB=2\n'), { A_URL: 'https://x.example/a=b', B: '2' });
});

test('an update opens by link, and the account is filled in only here', () => {
  assert.equal(
    updateLink({ scheme: 'exp+shop', project_id: 'p1' }, 'g1'),
    'exp+shop://expo-development-client/?url=https%3A%2F%2Fu.expo.dev%2Fp1%2Fgroup%2Fg1',
  );
  assert.equal(fillIn('{email}', { email: 'a@example.com' }), 'a@example.com');
});

/** A PNG of 8-bit RGB rows, with `filter` said on each. */
function png(width, height, pixel, filter = 0) {
  const rows = [];
  for (let y = 0; y < height; y++) {
    const line = [filter];
    for (let x = 0; x < width; x++) {
      const v = pixel(x, y);
      const up = filter === 2 && y > 0 ? pixel(x, y - 1) : 0;
      line.push((v - up) & 255, (v - up) & 255, (v - up) & 255);
    }
    rows.push(Buffer.from(line));
  }
  const chunk = (name, body) => {
    const size = Buffer.alloc(4);
    size.writeUInt32BE(body.length);
    return Buffer.concat([size, Buffer.from(name, 'latin1'), body, Buffer.alloc(4)]);
  };
  const head = Buffer.alloc(13);
  head.writeUInt32BE(width, 0);
  head.writeUInt32BE(height, 4);
  head[8] = 8;
  head[9] = 2;
  return Buffer.concat([Buffer.alloc(8), chunk('IHDR', head), chunk('IDAT', deflateSync(Buffer.concat(rows))), chunk('IEND', Buffer.alloc(0))]);
}

test('a blank screen under a status bar is not a drawn one', () => {
  for (const filter of [0, 2]) {
    const bar = (x, y) => (y < 8 && x < 30 ? 0 : 255);
    assert.equal(drawn(png(100, 200, bar, filter)), false);
    assert.equal(drawn(png(100, 200, (x, y) => (y > 90 && y < 100 && x > 20 && x < 80 ? 30 : bar(x, y)), filter)), true);
  }
});
