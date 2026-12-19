// CoderHelm's Floorplan driver on the made-up fernway app in fixtures/fernway
// (a web app and an API in two repositories), with the vendored release:
// - a first map, given the architecture and description answers the worker's
//   model jobs would send, builds clean;
// - the screen leads to the endpoint in the other repository and the outside
//   service behind it (Floorplan's own request matching and screens);
// - a refresh with nothing changed carries every description over, and a
//   full scan of a map made by another extractor keeps them too;
// - CoderHelm's detectors (coderhelm/) add mobile screens, outside services,
//   calls, infra, webhooks and data links, each with its evidence;
// - journeys kept from the last map are re-checked and drawn, and a large
//   output comes back in parts the worker joins;
// - fixtures/fernway-graph.json (what the Rust adapter's tests read) still has
//   the shape this release writes, so a bump that changes the format fails
//   here (regenerate with make-fixture.mjs, then fix the adapter);
// - on the made-up library website in fixtures/library, each page its catch-all
//   route dispatches to by type is a screen with its URL and its renderer,
//   and a journey runs through them (fixtures/library-graph.json likewise);
// - on the made-up gallery website in fixtures/gallery, whose catch-all loads
//   each kind of page with a function of its own, each kind's screen shows
//   what its own branch renders and loads (its blocks, its query, the content
//   store), and its journeys go through that branch, stored ones included; a
//   kind whose view only falls back for the front page's own route is folded
//   into that route's screen, which shows what the front page loads.
//
//   node --test services/worker/floorplan/
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { drive, galleryAnswers, fernwayAnswers, libraryAnswers, output, read, run, shape, workdir } from './harness.mjs';
import * as flows from './coderhelm/flows.mjs';

test('a first map builds, and the screen reaches the endpoint and the service behind it', () => {
  const dir = workdir(fernwayAnswers(), 'start');
  const { result, graph } = drive(dir);
  assert.equal(result.build.ok, true, JSON.stringify(result.build.errors));
  assert.equal(result.build.descriptions.complete, true);
  assert.equal(graph.schema, 'floorplan/graph@1');
  assert.ok(graph.links.some((l) => l.k === 'http' && l.a === 'f:fernway-web/lib/products.ts' && l.b === 'f:fernway-api/src/reservations.js'));
  const screen = graph.screens.find((s) => s.url === '/products/:id');
  const behind = screen.behind.map((b) => b.id);
  assert.ok(behind.includes('f:fernway-api/src/reservations.js'), behind.join(', '));
  assert.ok(graph.links.some((l) => l.a === 'f:fernway-api/src/billing.js' && l.b === 'n:stripe'));
  assert.equal(graph.routes[0].name, 'Reserve a product');
  assert.ok(fs.existsSync(path.join(dir, 'out', 'state.b64')));
  assert.deepEqual(shape(read('fixtures/fernway-graph.json')), shape(graph));
});

test("CoderHelm's detectors add screens, services, calls, infra, webhooks and data links", () => {
  const { result, graph } = drive(workdir(fernwayAnswers(), 'start'));
  assert.equal(result.coderhelm.ok, true, result.coderhelm.error);
  const link = (k, a, b) => graph.links.find((l) => l.k === k && l.a === a && l.b === b);
  const added = (l) => l && l.evidence?.length && typeof l.inferred === 'boolean' && l.evidence.every((e) => e.file && e.line && ['code', 'inferred'].includes(e.how) && e.confidence > 0);
  // every node has a level
  assert.ok(graph.nodes.every((n) => ['system', 'part', 'code'].includes(n.level)));
  // screens: React Navigation in an app/ folder, with sign-in gates; Floorplan's fake Expo screens are gone
  const mobile = graph.screens.filter((s) => s.app === 'mobile');
  assert.deepEqual(mobile.map((s) => [s.url, s.nav.gate]).sort(), [['/(Stack)/ProductDetail', 'signed_in'], ['/(Stack)/Products', 'signed_in'], ['/(Stack)/SignIn', 'signed_out']]);
  assert.ok(!graph.screens.some((s) => s.fw === 'expo'), 'fake expo screens');
  assert.ok(mobile.every((s) => s.nav.evidence[0].file === 'fernway-mobile/app/navigation/RootNavigator.tsx'));
  // Floorplan's own buildScreens filled what is behind the screen: the request, the server code, Stripe
  const detail = mobile.find((s) => s.url.endsWith('/ProductDetail'));
  for (const id of ['f:fernway-mobile/app/lib/api.ts', 'f:fernway-api/src/reservations.js', 'n:stripe']) assert.ok(detail.behind.some((b) => b.id === id), id);
  assert.ok(added(link('nav', 'f:fernway-mobile/app/screens/Products.tsx', 'f:fernway-mobile/app/screens/ProductDetail.tsx')));
  // calls through a wrapper reach the endpoint in the other repository
  assert.ok(link('http', 'f:fernway-mobile/app/screens/ProductDetail.tsx', 'f:fernway-api/src/reservations.js'));
  // outside services: the architecture's Stripe gains its evidence; an env-only service is named; AWS SDK found
  const node = (id) => graph.nodes.find((n) => n.id === id);
  assert.equal(node('stripe').how, 'catalog');
  assert.equal(node('ext-parcelway').how, 'env');
  assert.equal(node('ext-parcelway').inferred, true);
  assert.equal(node('ext-s3').how, 'sdk');
  assert.ok(!graph.nodes.some((n) => /fernway/i.test(n.vendor || '')), 'the team\'s own endpoint is not an outside service');
  assert.ok(added(link('http', 'f:fernway-api/src/parcels.js', 'n:ext-parcelway')));
  // infra joined to code: the bucket triggers the function's code; the function deploys from its folder and workflow
  assert.equal(node('infra-fernway-receipts-function').parent, 'cloud');
  const trig = link('trigger', 'n:infra-bucket-uploads', 'f:fernway-api/src/receipts/index.js');
  assert.ok(added(trig));
  assert.equal(trig.inferred, false);
  const dep = link('deploy', 'n:infra-fernway-receipts-function', 'f:fernway-api/src/receipts/index.js');
  assert.ok(added(dep));
  assert.ok(dep.evidence.some((e) => e.file === 'fernway-api/.github/workflows/deploy-receipts.yml'));
  // a vendor's callback and a nightly load into a table an entity holds
  const hook = link('webhook', 'n:stripe', 'f:fernway-api/src/webhooks.js');
  assert.ok(added(hook));
  assert.deepEqual(hook.labels, ['POST /webhooks/stripe']);
  assert.ok(added(link('data', 'f:fernway-infra/dags/nightly_products.py', 'f:fernway-api/src/entities/product.entity.ts')));
  // nothing added comes from a test file
  assert.ok(graph.links.filter((l) => l.evidence).every((l) => l.evidence.every((e) => !/(^|\/)(tests?|__tests__)\/|\.(test|spec)\./.test(e.file))));
});

test('a first run with no architecture scans and asks for one', () => {
  const { result, graph } = drive(workdir({}, 'start'));
  assert.equal(result.scan.ok, true);
  assert.match(result.scan.summary, /fernway-api/);
  assert.equal(result.build, undefined);
  assert.equal(graph, null);
});

test('a refresh with nothing changed carries every description over', () => {
  const first = workdir(fernwayAnswers(), 'start');
  drive(first);
  // The next run starts from the state the first one handed back.
  const second = workdir({}, 'refresh');
  fs.writeFileSync(path.join(second, 'state.tgz'), Buffer.from(fs.readFileSync(path.join(first, 'out', 'state.b64'), 'utf8'), 'base64'));
  assert.equal(spawnSync('tar', ['xzf', 'state.tgz', '-C', 'root'], { cwd: second }).status, 0);
  const { result, graph } = drive(second);
  assert.equal(result.refresh.ok, true, JSON.stringify(result.refresh.errors));
  assert.equal(result.build.descriptions.complete, true);
  assert.equal(graph.routes[0].name, 'Reserve a product');
});

test("a map made by another extractor is scanned again in full, keeping the parts and descriptions", () => {
  const first = workdir(fernwayAnswers(), 'start');
  drive(first);
  // The worker's `scan` mode, from the state the last map handed back: a
  // whole new scan (not Floorplan's refresh), and nothing for the model.
  const again = workdir({}, 'scan');
  fs.writeFileSync(path.join(again, 'state.tgz'), Buffer.from(fs.readFileSync(path.join(first, 'out', 'state.b64'), 'utf8'), 'base64'));
  assert.equal(spawnSync('tar', ['xzf', 'state.tgz', '-C', 'root'], { cwd: again }).status, 0);
  const { result, graph } = drive(again);
  assert.equal(result.refresh, undefined);
  assert.equal(result.scan.ok, true, JSON.stringify(result.scan.errors));
  assert.equal(result.build.ok, true, JSON.stringify(result.build.errors));
  assert.equal(result.build.descriptions.complete, true);
  assert.equal(result.coderhelm.ok, true, result.coderhelm.error);
  assert.equal(graph.routes[0].name, 'Reserve a product');
  assert.ok(graph.screens.some((s) => s.app === 'mobile'));
});

test("answers can only become the map's own files", () => {
  const r = run(workdir({ '../driver.mjs': {} }, 'start'));
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /refusing to write/);
});

test('journeys kept from the last map are re-checked and drawn on it', () => {
  const first = workdir(fernwayAnswers(), 'start');
  const { result, graph } = drive(first);
  // The mobile app's sign-in screen (from the detectors) starts a journey,
  // and so does the product screen, whose own code reserves a product: the model is
  // asked about both, with the candidates around each.
  assert.deepEqual(result.flows.todo.entries.map((e) => e.key), ['screen:mobile:/(Stack)/SignIn', 'screen:mobile:/(Stack)/ProductDetail'], JSON.stringify(result.flows.report));
  assert.deepEqual(result.flows.todo.groups.map((g) => [g.family, g.app]), [["sign-in", "mobile"], ["booking", "mobile"]]);
  // One navigation hop: the screen it lands on, not the reservation further on.
  assert.match(result.flows.todo.groups[0].list, /screen mobile \/\(Stack\)\/Products/);
  assert.doesNotMatch(result.flows.todo.groups[0].list, /reservations/);
  assert.ok(result.flows.report.candidates >= 3);
  // A journey as the worker's model step would have stored it.
  const c = flows.candidates(graph, flows.reader(path.join(first, 'root')));
  const step = (key, note) => { const x = c.list.find((y) => y.key === key); assert.ok(x, key); return { key, kind: x.kind, view: x.view, note, evidence: x.evidence, linked: true }; };
  const request = c.list.find((x) => x.kind === 'request');
  const store = { schema: flows.SCHEMA, asked: {}, flows: [{ id: 'reserve-a-product', title: 'Reserve a product', entry: 'screen:web:/products/:id', origin: 'model', steps: [
    step('screen:web:/products/:id', 'The shopper opens a product.'),
    step(request.key, 'The page asks the API to reserve it.'),
    step('n:stripe', 'Stripe charges the card.'),
  ] }] };
  const second = workdir({}, 'refresh', { flows: 'visible' });
  fs.writeFileSync(path.join(second, 'state.tgz'), output(first, 'state.b64'));
  assert.equal(spawnSync('tar', ['xzf', 'state.tgz', '-C', 'root'], { cwd: second }).status, 0);
  fs.mkdirSync(path.join(second, 'root', 'floorplan', 'coderhelm'), { recursive: true });
  fs.writeFileSync(path.join(second, 'root', flows.STORE), JSON.stringify(store));
  // Parts: every output larger than 2,000 characters comes back split.
  const again = drive(second, { CODERHELM_OUT_PART: '2000' });
  assert.ok(fs.readdirSync(path.join(second, 'out')).includes('graph.b64.000'));
  const drawn = again.graph.flows.find((f) => f.id === 'reserve-a-product');
  assert.deepEqual(drawn.steps.map((s) => s.ref), ['f:fernway-web/app/products/[id]/page.tsx', 'r:0', 'n:stripe']);
  // The request cites a call site and the handler that answers it.
  assert.equal(drawn.steps[1].evidence[1].file, 'fernway-api/src/reservations.js');
  assert.equal(again.result.flows.kept.length, 1);
  // Hidden (the default): kept and re-checked, not drawn.
  const third = workdir({}, 'refresh');
  fs.writeFileSync(path.join(third, 'state.tgz'), output(second, 'state.b64'));
  assert.equal(spawnSync('tar', ['xzf', 'state.tgz', '-C', 'root'], { cwd: third }).status, 0);
  const hidden = drive(third);
  assert.equal(hidden.result.flows.kept.length, 1);
  assert.ok(!(hidden.graph.flows || []).some((f) => f.coderhelm));
});

test('the pages a catch-all route dispatches to by type are screens, and a journey runs through them', () => {
  const first = workdir(libraryAnswers(), 'start', {}, 'library');
  const { result, graph } = drive(first);
  assert.equal(result.build.ok, true, JSON.stringify(result.build.errors));
  assert.equal(result.coderhelm.ok, true, result.coderhelm.error);
  assert.deepEqual(shape(read('fixtures/library-graph.json')), shape(graph));
  const dispatched = graph.screens.filter((s) => s.fw === 'dispatch');
  assert.deepEqual(dispatched.map((s) => [s.name, s.url, s.nav.renderer]).sort(), [
    ['Member checkout', '/members/checkout', 'MemberCheckoutRenderer'],
    ['Member signup', '/members/join', 'MemberSignupRenderer'],
    ['Notice page', '/(notice)/*', 'NoticeRenderer'],
    ['Shelf list', '/(shelf-index)/*', 'ShelfListRenderer'],
    ['Shelf page', '/shelves/:segment2', 'ShelfRenderer'],
  ]);
  // the catch-all route itself stays a screen
  assert.ok(graph.screens.some((s) => s.url === '/*' && s.fw === 'next-app'));
  const signup = dispatched.find((s) => s.url === '/members/join');
  assert.equal(signup.file, 'library-web/lib/renderers.tsx');
  assert.deepEqual(signup.nav.evidence.map((e) => [e.file, e.line]), [['library-web/lib/renderers.tsx', 19], ['library-web/app/[...slug]/page.tsx', 10], ['library-web/lib/resolve.ts', 13]]);
  // what is behind it is what its renderer uses, not every renderer in the file; the screen itself is its renderer's own card
  assert.deepEqual(signup.behind.map((b) => b.id), ['s:library-web/lib/renderers.tsx#2', 'f:library-web/components/SignupForm.tsx', 'f:library-web/app/[...slug]/page.tsx', 'r:1', 'f:library-web/app/api/members/route.ts']);
  // journeys start at the dispatched sign-up page, and the form there goes on to the checkout page
  const keys = result.flows.todo.entries.map((e) => e.key);
  assert.ok(keys.includes('screen:site:/members/join'), keys.join(', '));
  const c = flows.candidates(graph, flows.reader(path.join(first, 'root')));
  const at = (key) => c.list.find((x) => x.key === key) || assert.fail(key);
  const join = at('screen:site:/members/join');
  const checkout = at('screen:site:/members/checkout');
  assert.ok(c.edges.get(join.id)?.has(checkout.id) || [...(c.edges.get(join.id)?.keys() || [])].some((k) => c.list.find((x) => x.id === k)?.key === checkout.key), 'the sign-up form goes on to the checkout page');
  assert.deepEqual(join.span, [19, 23]);
  // a journey through both, as the worker would store it, is drawn with each step on its own screen
  const step = (key, note) => { const x = at(key); return { key, kind: x.kind, view: x.view, note, evidence: x.evidence, linked: true }; };
  const member = c.list.find((x) => x.kind === 'request' && x.key.includes('/api/members'));
  const store = { schema: flows.SCHEMA, asked: {}, flows: [{ id: 'join-the-library', title: 'Join the library', entry: 'screen:site:/members/join', origin: 'model', steps: [
    step('screen:site:/members/join', 'The guest fills in the sign-up form.'),
    step(member.key, 'The form saves the new member.'),
    step('screen:site:/members/checkout', 'The guest pays for the year.'),
  ] }] };
  const second = workdir({}, 'refresh', { flows: 'visible' }, 'library');
  fs.writeFileSync(path.join(second, 'state.tgz'), output(first, 'state.b64'));
  assert.equal(spawnSync('tar', ['xzf', 'state.tgz', '-C', 'root'], { cwd: second }).status, 0);
  fs.mkdirSync(path.join(second, 'root', 'floorplan', 'coderhelm'), { recursive: true });
  fs.writeFileSync(path.join(second, 'root', flows.STORE), JSON.stringify(store));
  const again = drive(second);
  assert.equal(again.result.flows.kept.length, 1, JSON.stringify(again.result.flows.report));
  const drawn = again.graph.flows.find((f) => f.id === 'join-the-library');
  assert.deepEqual(drawn.steps.map((s) => [s.ref, s.screen || null]), [
    ['s:library-web/lib/renderers.tsx#2', 'screen:site:/members/join'],
    ['r:1', null],
    ['s:library-web/lib/renderers.tsx#3', 'screen:site:/members/checkout'],
  ]);
});

test('each page a catch-all picks by type shows what its own branch renders and loads, and its journeys go through it', () => {
  const first = workdir(galleryAnswers(), 'start', {}, 'gallery');
  const { result, graph } = drive(first);
  assert.equal(result.build.ok, true, JSON.stringify(result.build.errors));
  assert.equal(result.coderhelm.ok, true, result.coderhelm.error);
  const V = 'gallery-web/lib/views.tsx';
  const R = 'gallery-web/lib/router.ts';
  const Q = 'gallery-web/lib/cms/queries.ts';
  const C = 'gallery-web/lib/cms/client.ts';
  const ROUTE = 'gallery-web/app/[...slug]/page.tsx';
  const comp = (n) => `f:gallery-web/components/${n}.tsx`;
  const sym = (file, name) => `s:${file}#${graph.files.find((f) => f.p === file).s.findIndex((x) => x[0] === name)}`;
  const typed = graph.screens.filter((s) => s.fw === 'dispatch');
  const at = (url) => typed.find((s) => s.url === url) || assert.fail(url);
  // each kind's view, and the resolver's function that loads it; the front page kind is not one:
  // its view only falls back, and its document lives at the root, which a route of its own serves
  assert.deepEqual(typed.map((s) => [s.url, s.nav.renderer, s.nav.loader?.symbol]).sort(), [
    ['/(event)/*', 'EventView', 'loadEvent'],
    ['/(room)/*', 'RoomView', 'loadRoom'],
  ]);
  // that route's screen knows the kind, and shows what the front page loads: the page builder and
  // its blocks, the query it asks for, the content store's client and the store
  const front = graph.screens.find((s) => s.url === '/');
  assert.deepEqual(front.byType.map((b) => [b.type, b.renderer, b.loader?.symbol, b.fallback, b.was]), [['home', 'HomeView', 'loadHome', true, 'screen:site:/(home)/*']]);
  assert.deepEqual(front.byType[0].evidence.map((e) => e.file), [V, R]);
  const ids = front.behind.map((b) => b.id);
  for (const id of ['f:gallery-web/app/page.tsx', comp('Blocks'), comp('blocks/Hero'), comp('blocks/ArtworkGrid'), sym(Q, 'homeQuery'), 'f:' + C, 'n:ext-contentful']) assert.ok(ids.includes(id), `${id} in ${ids}`);
  const tickets = graph.routes.findIndex((r) => r.p === '/api/tickets');
  // the screen is its view's own card; behind it, the components it renders, the function that
  // loads it, the query it asks for, the content store's client and the store
  // a component its view draws through a helper of its own file (RoomBody) is on it too
  assert.deepEqual(at('/(room)/*').behind.map((b) => b.id), [sym(V, 'RoomView'), comp('RoomLayout'), comp('Blocks'), comp('OpeningHours'), comp('blocks/Hero'), comp('blocks/ArtworkGrid'), 'f:' + R, sym(Q, 'roomQuery'), 'f:' + C, 'f:' + ROUTE, 'n:ext-contentful']);
  assert.deepEqual(at('/(event)/*').behind.map((b) => b.id), [sym(V, 'EventView'), comp('TicketForm'), 'f:' + R, sym(Q, 'eventQuery'), 'f:' + C, 'f:' + ROUTE, 'r:' + tickets, 'f:gallery-web/app/api/tickets/route.ts', 'n:ext-contentful']);
  assert.equal(at('/(room)/*').behind.find((b) => b.id === 'f:' + R).note, 'Loads what this page shows');
  assert.equal(at('/(room)/*').behind.find((b) => b.id === sym(Q, 'roomQuery')).note, 'What this page asks for');

  // journeys: each kind's screen stands on its view's card and reaches what its own branch loads and sends
  const c = flows.candidates(graph, flows.reader(path.join(first, 'root')));
  const cand = (url) => c.list.find((x) => x.kind === 'screen' && x.url === url) || assert.fail(url);
  const next = (x) => [...(c.edges.get(x.id) || [])].map(([b, e]) => [c.list.find((y) => y.id === b).key, e.why]);
  const room = cand('/(room)/*');
  const event = cand('/(event)/*');
  assert.equal(room.view, sym(V, 'RoomView'));
  assert.deepEqual(room.loader, { file: R, symbol: 'loadRoom' });
  assert.deepEqual(next(room), [['n:ext-contentful', 'the page loads its content from it']]);
  assert.deepEqual(next(event).sort(), [['n:ext-contentful', 'the page loads its content from it'], ['req:POST /api/tickets', 'the screen makes this request']]);
  // the front page's journeys start on its route, which reaches the content store
  const home = c.list.find((x) => x.key === 'screen:site:/');
  assert.ok(next(home).some(([k]) => k === 'n:ext-contentful'), JSON.stringify(next(home)));
  assert.equal(c.byKey.get('screen:site:/(home)/*'), home);

  // a journey stored before this release stands on the shared file: the next build moves its
  // steps onto the event view's card, with no new trace
  const lines = fs.readFileSync(path.join(first, 'root', V), 'utf8').split('\n');
  const formLine = lines.findIndex((l) => l.includes('<TicketForm')) + 1;
  const request = c.list.find((x) => x.key === 'req:POST /api/tickets');
  const store = { schema: flows.SCHEMA, asked: {}, flows: [{ id: 'book-a-seat', title: 'Book a seat', entry: event.key, origin: 'trace', steps: [
    { key: event.key, kind: 'screen', view: 'f:' + V, note: 'The visitor opens the event.', evidence: event.evidence, linked: true },
    { key: `code:${V}#TicketForm`, kind: 'screen', view: 'f:' + V, note: 'The event shows the booking form.', evidence: [{ file: V, line: formLine, token: 'TicketForm' }], linked: true },
    { key: request.key, kind: 'request', view: request.view, note: 'The form books the seat.', evidence: request.evidence, linked: true },
  ] }] };
  const second = workdir({}, 'refresh', { flows: 'visible' }, 'gallery');
  fs.writeFileSync(path.join(second, 'state.tgz'), output(first, 'state.b64'));
  assert.equal(spawnSync('tar', ['xzf', 'state.tgz', '-C', 'root'], { cwd: second }).status, 0);
  fs.mkdirSync(path.join(second, 'root', 'floorplan', 'coderhelm'), { recursive: true });
  fs.writeFileSync(path.join(second, 'root', flows.STORE), JSON.stringify(store));
  // and one stored on the front page kind's old screen moves to the front page route
  const outside = c.list.find((x) => x.key === 'n:ext-contentful');
  store.flows.push({ id: 'see-the-front-page', title: 'See the front page', entry: 'screen:site:/(home)/*', origin: 'trace', steps: [
    { key: 'screen:site:/(home)/*', kind: 'screen', view: 'f:' + V, note: 'The visitor opens the front page.', evidence: [{ file: V, line: lines.findIndex((l) => l.includes('function HomeView')) + 1, token: 'HomeView' }], linked: true },
    { key: outside.key, kind: 'outside', view: outside.view, note: 'Its blocks come from the content store.', evidence: outside.evidence, linked: true },
    { key: room.key, kind: 'screen', view: room.view, note: 'The visitor opens a room.', evidence: room.evidence, linked: true },
  ] });
  fs.writeFileSync(path.join(second, 'root', flows.STORE), JSON.stringify(store));
  const again = drive(second);
  assert.equal(again.result.flows.kept.length, 2, JSON.stringify(again.result.flows.report));
  assert.deepEqual(again.graph.flows.find((f) => f.id === 'book-a-seat').steps.map((s) => s.ref), [sym(V, 'EventView'), sym(V, 'EventView'), 'r:' + tickets]);
  const moved = again.result.flows.kept.find((f) => f.title === 'See the front page');
  assert.deepEqual([moved.entry, moved.steps[0].key, moved.steps[0].view], ['screen:site:/', 'screen:site:/', 'f:gallery-web/app/page.tsx']);
});
