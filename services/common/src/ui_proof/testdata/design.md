# Design: one total line on the cart

The cart repeats its total as a subtotal; checkout's Place order does nothing.

## Criteria map
- The cart shows one total line | page: /cart | e2e: e2e/cart.spec.ts › one total line | asserts: "Total $42.00" shows once and no "Subtotal" line | code: apps/shop/src/cart/Totals.tsx
- Place order opens the order page | page: /checkout | e2e: e2e/checkout.spec.ts › place order | asserts: the heading "Order placed" | code: apps/shop/src/checkout/Form.tsx
- The order email is sent once | page: none | e2e: none: a mail job, no page | asserts: one mail queued | code: apps/shop/src/mail/order.ts

## Steps
1. Drop the subtotal line.
