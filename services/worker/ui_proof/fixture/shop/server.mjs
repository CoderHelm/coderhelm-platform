// A made-up shop for the UI proof driver's end-to-end test. Three versions:
// `base` (the cart shows two total lines, Place order does nothing), `head`
// (one total line, Place order opens the order), `leak` (the head, with a
// real-looking email address in the cart page's text), `picture` (the same
// address inside an image, where only the OCR can find it), `members` (the
// head behind a sign-in, its shopper's address in the header), `busy`
// (the head, with a spinner that turns for ten seconds before the order),
// and three for the whole proof in a real browser (the Rust test
// common/src/ui_proof/browser.rs): `old`, `new` and `broken`. Their cart is a
// long page with a picture and a form from other hosts, and its delivery note
// is a rounded card in `new` and `broken`; Place order works only in `new`.
// Like a development server, they build a few pages (the cart, the checkout)
// for twelve seconds when each is first asked for. Their other pages (`PAGES`) each have
// one thing a sandbox or a browser gets in the way of. The version comes
// from VARIANT, else ./variant.txt. It listens on a free port and prints it
// the way dev servers do, so the driver reads the port from that line.
import { createServer } from 'node:http';
import { readFileSync, existsSync } from 'node:fs';

const variant = process.env.VARIANT || (existsSync('variant.txt') ? readFileSync('variant.txt', 'utf8').trim() : 'head');

const FULL = ['old', 'new', 'broken'].includes(variant);

const page = (title, body) => `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>${title}</title>
<style>body{font:16px/1.5 system-ui,sans-serif;margin:0;color:#111}main{max-width:720px;margin:0 auto;padding:24px}
h1{font-size:28px;margin:0 0 16px}ul{padding:0;list-style:none}li{display:flex;justify-content:space-between;border-bottom:1px solid #ddd;padding:8px 0}
.total{font-weight:700;font-size:20px;margin-top:12px}label{display:block;margin-top:12px}input,textarea{display:block;width:100%;padding:8px;font-size:16px;box-sizing:border-box}
button{margin-top:16px;padding:10px 16px;font-size:16px;background:#0b5;color:#fff;border:0;border-radius:6px}.note{margin-top:16px;padding:12px;background:#f4f4f4}</style></head>
<body><main>${body}</main></body></html>`;

function cart() {
  const lines = variant === 'base'
    ? '<p class="total">Subtotal $42.00</p><p class="total">Total $42.00</p>'
    : '<p class="total">Total $42.00</p>';
  const leak = variant === 'leak' ? '<p>Questions about your order? Write to jane.doe@shopmail.io or call (555) 010-0199</p>'
    : variant === 'picture' ? `<img alt="Contact" width="520" height="60" src="data:image/svg+xml,${encodeURIComponent("<svg xmlns='http://www.w3.org/2000/svg' width='520' height='60'><text x='0' y='38' font-family='Arial' font-size='28'>jane.doe@shopmail.io</text></svg>")}">` : '';
  if (FULL) {
    const rows = (from) => Array.from({ length: 30 }, (_, i) => `<p>Row ${from + i} of the cart</p>`).join('');
    const card = variant === 'old' ? '' : ' style="border:2px solid #0b5;border-radius:16px;padding:24px"';
    return page('Your cart', `<h1>Your cart</h1>${lines}<img alt="A blue mug" src="https://pictures.fernway.example/mug.png"><iframe title="Get our newsletter" src="https://forms.fernway.example/newsletter"></iframe>${rows(1)}<section${card}>Delivery is free over $40</section>${rows(31)}`);
  }
  return page('Your cart', `<h1>Your cart</h1><ul aria-label="Cart items"><li><span>Blue mug</span><span>$12.00</span></li><li><span>Tea sampler</span><span>$30.00</span></li></ul>${lines}${leak}<a href="/checkout">Go to checkout</a>`);
}

function checkout() {
  const dead = ['base', 'old', 'broken'].includes(variant);
  const action = dead ? '#' : '/orders/1001';
  return page('Checkout', `<h1>Checkout</h1><form method="get" action="${action}">
<label for="email">Email</label><input id="email" name="email" type="email">
<label for="password">Password</label><input id="password" name="password" type="password">
<div class="note" data-private><label for="gift">Gift note</label><textarea id="gift" name="gift_note"></textarea></div>
<button type="${dead ? 'button' : 'submit'}">Place order</button></form>`);
}

const signIn = (step) => page('Sign in', `<h1>Sign in</h1><form method="post" action="/signin">
${step === 1 ? '<label for="user">Work email</label><input id="user" name="user" type="text"><button type="submit">Continue</button>'
    : '<label for="pw">Your password</label><input id="pw" name="pw" type="password"><button type="submit">Continue</button>'}</form>`);

// Pages only `old`, `new` and `broken` have. Each text a check looks for is
// put there by a script, once it has what it asked for.
const says = (id) => `const say = (t) => { document.querySelector('#${id}').textContent = t; };`;
const PAGES = {
  // Nothing missing, nothing slow.
  '/about': () => page('About', '<h1>About the shop</h1><a href="/guide" id="go">See the guide</a><p id="guide"></p><script>'
    // A click that asks for the next page's data, built when it is first asked for.
    + `${says('guide')}document.querySelector('#go').addEventListener('click', (e) => { e.preventDefault(); history.pushState({}, '', '/guide'); fetch('/data/guide.json').then((r) => r.json()).then(() => say('How to brew tea')); });</script>`),
  '/guide': () => page('The guide', '<h1>The guide</h1>'),
  // Hosts asked over plain http: a fetch, a picture, a frame.
  '/stock': () => page('Stock', `<h1>Stock</h1><p id="s"></p><img alt="A shelf" src="http://shelf.fernway.example/a.png"><iframe title="Map" src="http://map.fernway.example/"></iframe><script>${says('s')}fetch('http://stock.fernway.example/today').then(() => say('In stock today'));</script>`),
  // Its backend isn't there, with or without the change.
  '/delivery': () => page('Delivery', `<h1>Delivery</h1><p id="s"></p><script>${says('s')}fetch('/api/delivery').then((r) => r.ok && say('Arrives tomorrow'));</script>`),
  // `broken` breaks what answered before.
  '/gifts': () => page('Gifts', `<h1>Gifts</h1><p id="s"></p><script>${says('s')}fetch('/api/gifts').then((r) => r.ok && say('Wrapped for free'));</script>`),
  // A socket and an event stream of other hosts.
  '/live': () => page('Live', `<h1>Live</h1><p id="s"></p><script>${says('s')}new WebSocket('wss://live.fernway.example/prices').onmessage = () => say('Prices are live'); new EventSource('https://news.fernway.example/').onmessage = () => say('Prices are live');</script>`),
  // Three ways to be asked who is there: by name on another page, on the very
  // page that was asked for, and by leaving it after a while.
  '/welcome': () => page('Welcome', '<h1>Sign in to your account</h1><p hidden>Your address book</p><form><label for="who">Work email</label><input id="who" type="text"><button type="submit">Continue</button></form>'),
  '/orders': () => page('Your orders', `<h1>Your orders</h1><div id="s"></div><script>const first = { name: 'Teapot, sent on Monday' };setTimeout(() => { document.querySelector('#s').innerHTML = '<label for="pw">Password</label><input id="pw" type="password"><button>Go on</button>'; }, 2500);</script>`),
  // A press whose next page is slow, and has a button of the same name that
  // throws the order away.
  '/size': () => page('Pick a size', `<h1>Pick a size</h1><button onclick="location.href='/colour'">Continue</button>`),
  '/colour': () => page('Pick a colour', `<h1>Pick a colour</h1><button onclick="location.href='/empty'">Continue</button>`),
  '/empty': () => page('Nothing chosen', '<h1>Nothing chosen</h1>'),
  // A page that is fine until a press draws the sign-in over it.
  '/basket': () => page('Your basket', `<h1>Your basket</h1><button id="out">Check out</button><dialog id="who"><h2>Sign in</h2><form method="dialog"><label for="mail">Email</label><input id="mail" type="email"><label for="pw">Password</label><input id="pw" type="password"><button>Sign in</button></form></dialog><p hidden>Choose a delivery day</p><script>document.querySelector('#out').addEventListener('click', () => document.querySelector('#who').showModal());</script>`),
  // A film that never ends, beside a button that does nothing in `broken`.
  '/tour': () => page('The tour', `<h1>The tour</h1><video src="/media/tour.mp4" autoplay muted preload="auto"></video><button id="add">Add the tour</button><p id="s"></p><script>${says('s')}document.querySelector('#add').addEventListener('click', () => { ${variant === 'broken' ? '' : "say('The tour is added');"} });</script>`),
  // Its one link leads to a page that is built when it is first asked for.
  '/recipes': () => page('Recipes', '<h1>Recipes</h1><a href="/recipes/tea">Iced tea</a>'),
  '/recipes/tea': () => page('Iced tea', '<h1>Steep it cold</h1>'),
  // What shows comes from an answer that begins at once and ends much later.
  '/feed': () => page('From the shop', `<h1>From the shop</h1><p id="s"></p><script>${says('s')}fetch('/data/feed.json').then((r) => r.json()).then(() => say('The kettles are back'));</script>`),
  // Nothing happens on a press before the page's script is there.
  '/teas': () => page('Teas', '<h1>Teas</h1><button id="add">Add the tea</button><p id="s"></p><script async src="/teas.js"></script>'),
  // A sign-in beneath a box about cookies, and one that can be passed by.
  '/hello': () => page('Hello', '<h1>Hello</h1><p hidden>Your last visits</p><form><label for="mail">Email</label><input id="mail" type="email"><label for="pw">Password</label><input id="pw" type="password"><button>Sign in</button></form><div style="position:fixed;inset:0;background:#fff;padding:80px"><p>We use cookies</p><button>Accept</button></div>'),
  '/who': () => page('Who is it', '<h1>Who is it</h1><form><label for="mail">Email</label><input id="mail" type="email"><label for="pw">Password</label><input id="pw" type="password"><button>Sign in</button></form><a href="/pickup/day">Continue as guest</a>'),
  '/pickup/day': () => page('Pick up', '<h1>Pick a day</h1>'),
  // A page of the shop with passwords of its own, whose button does nothing.
  '/password': () => page('Your password', `<h1>Change your password</h1><form><label for="now">Current password</label><input id="now" type="password"><label for="next">New password</label><input id="next" type="password" autocomplete="new-password"><button type="button">Save</button></form>${variant === 'saved' ? '<p>Your password is changed</p>' : ''}`),
  '/returns': () => page('Returns', `<h1>Returns</h1>${'<p>How to send it back</p>'.repeat(60)}<script>setTimeout(() => { location.href = '/welcome'; }, 3000);</script>`),
  // What is private: in the text, in a field, in a part that comes later and
  // has a style of its own, in a closed part that sets its styles itself, and
  // a secret in a marked block.
  '/profile': () => page('Profile', `<h1>Your profile</h1><div id="card"></div><script>{
    const part = document.querySelector('#card').attachShadow({ mode: 'closed' });
    const own = new CSSStyleSheet();
    own.replaceSync('p{color:#222;font-size:22px}');
    part.adoptedStyleSheets = [own];
    part.innerHTML = '<p>Member card</p><p data-private>KELP4821MOSS</p>';
  }</script><p>Written to jane.doe@shopmail.io</p><label for="f">Contact</label><input id="f" value="jane.doe@shopmail.io"><p data-private>${process.env.SHOP_SECRET || 'KELP4821MOSS'}</p>${'<p>A line of the page</p>'.repeat(50)}<div id="late"></div><script>setTimeout(() => { document.querySelector('#late').attachShadow({ mode: 'open' }).innerHTML = '<p data-private>KELP4821MOSS</p>'; }, 2500);</script>`),
};

const built = new Map();
const server = createServer(async (req, res) => {
  const path = new URL(req.url, 'http://x').pathname;
  if (FULL && path === '/media/tour.mp4') {
    res.writeHead(200, { 'content-type': 'video/mp4' });
    return res.write(Buffer.alloc(64));
  }
  if (FULL && ['/cart', '/checkout', '/colour', '/recipes/tea'].includes(path)) {
    if (!built.has(path)) built.set(path, new Promise((ok) => setTimeout(ok, 12000)));
    await built.get(path);
  }
  if (FULL && path === '/data/guide.json') {
    if (!built.has(path)) built.set(path, new Promise((ok) => setTimeout(ok, 14000)));
    await built.get(path);
    res.writeHead(200, { 'content-type': 'application/json' });
    return res.end('{}');
  }
  if (FULL && path.startsWith('/api/')) {
    const code = path === '/api/delivery' ? 502 : path === '/api/gifts' && variant === 'broken' ? 500 : 200;
    res.writeHead(code, { 'content-type': 'application/json' });
    return res.end('{}');
  }
  // The first of it at once and the rest `secs` later, every time. The driver
  // gives a page's load ten seconds and a quiet network three, and a check
  // ten. So the feed's answer comes once its check has missed, and the teas'
  // script after the press would have been made but before its check is over.
  const late = (secs, type, first, rest) => {
    res.writeHead(200, { 'content-type': type });
    res.write(first);
    setTimeout(() => res.end(rest), secs * 1000);
  };
  if (FULL && path === '/news') {
    const [first, rest] = page('News', '<h1>The news</h1><!--rest--><p>A new tea is in</p>').split('<!--rest-->');
    return late(12, 'text/html; charset=utf-8', first, rest);
  }
  if (FULL && path === '/data/feed.json') return late(20, 'application/json', '{', '}');
  if (FULL && path === '/teas.js') return late(18, 'text/javascript', '/* the teas */', "document.querySelector('#add').addEventListener('click', () => { document.querySelector('#s').textContent = 'The tea is added'; });");
  if (FULL && (path === '/visits' || path === '/pickup')) { res.writeHead(302, { location: path === '/visits' ? '/hello' : '/who' }); return res.end(); }
  if (FULL && path === '/account') { res.writeHead(302, { location: '/welcome' }); return res.end(); }
  const cookie = req.headers.cookie || '';
  const send = (code, html, headers = {}) => {
    const who = variant === 'members' && cookie.includes('in=yes') ? '<p>Signed in as tester@shopmail.io</p>' : '';
    res.writeHead(code, { 'content-type': 'text/html; charset=utf-8', ...headers });
    res.end(html.replace('<main>', `<main>${who}`));
  };
  if (path === '/signin' && req.method === 'POST') {
    let body = '';
    req.on('data', (b) => { body += b; });
    req.on('end', () => {
      const f = new URLSearchParams(body);
      if (f.get('user') === 'tester@shopmail.io') return send(200, signIn(2), { 'set-cookie': 'user=ok; Path=/' });
      if (cookie.includes('user=ok') && f.get('pw') === 'made-up-pass-9') { res.writeHead(303, { location: '/cart', 'set-cookie': 'in=yes; Path=/' }); return res.end(); }
      send(200, signIn(1));
    });
    return;
  }
  if (path === '/signin') return send(200, signIn(1));
  if (variant === 'members' && !cookie.includes('in=yes')) { res.writeHead(302, { location: '/signin' }); return res.end(); }
  if (variant === 'busy' && path.startsWith('/orders/') && !req.url.includes('ready')) {
    return send(200, page('Placing your order', `<style>i{display:block;width:60px;height:60px;border:8px solid #ddd;border-top-color:#0b5;border-radius:50%;animation:t 1s linear infinite}@keyframes t{to{transform:rotate(1turn)}}</style><h1>Placing your order</h1><i></i><script>setTimeout(()=>{location.href='/orders/1001?ready'},7000)</script>`));
  }
  if (FULL && PAGES[path]) return send(200, PAGES[path]());
  if (path === '/' || path === '/cart') return send(200, cart());
  if (path === '/checkout') return send(200, checkout());
  if (path.startsWith('/orders/')) return send(200, page('Order placed', '<h1>Order placed</h1><p>Thank you. Your order number is 1001.</p>'));
  send(404, page('Not found', '<h1>Not found</h1>'));
});

const port = Number(process.env.FIXTURE_PORT || 0);
server.listen(port, '127.0.0.1', () => {
  const p = server.address().port;
  setTimeout(() => console.log(`\n  shop dev server (${variant})\n\n  Local:   http://localhost:${p}/\n`), 300);
});
