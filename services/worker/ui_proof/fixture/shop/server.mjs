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
// Like a development server, they build the cart and the checkout for twelve
// seconds when each is first asked for. The version comes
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

const built = new Map();
const server = createServer(async (req, res) => {
  const path = new URL(req.url, 'http://x').pathname;
  if (FULL && (path === '/cart' || path === '/checkout')) {
    if (!built.has(path)) built.set(path, new Promise((ok) => setTimeout(ok, 12000)));
    await built.get(path);
  }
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
