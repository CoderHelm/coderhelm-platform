"""Tests for billing_stripe_setup.py with an in-memory Stripe (no network).

    python3 -m unittest discover -s scripts -p 'test_billing_*.py'
"""

import io
import os
import sys
import unittest
from contextlib import redirect_stderr, redirect_stdout

sys.path.insert(0, os.path.dirname(__file__))
import billing_stripe_setup as setup  # noqa: E402

TEST_KEY = "sk_" + "test_" + "FAKE_FOR_TESTS_ONLY"
LIVE_KEY = "sk_" + "live_" + "FAKE_FOR_TESTS_ONLY"


class FakeStripe:
    def __init__(self, key):
        self.key = key
        self.products = []
        self.prices = []
        self.hooks = []
        self.posts = []

    def call(self, method, path, params=None, idempotency_key=None):
        params = params or {}
        if method == "POST":
            self.posts.append((path, idempotency_key))
        if path == "/v1/products" and method == "GET":
            return {"data": self.products}
        if path == "/v1/products":
            p = {"id": f"prod_TEST_{len(self.products)}", **params}
            self.products.append(p)
            return p
        if path == "/v1/prices" and method == "GET":
            return {"data": [p for p in self.prices if p["lookup_key"] in params["lookup_keys"]]}
        if path == "/v1/prices":
            p = {"id": f"price_TEST_{len(self.prices)}", "active": True, **params}
            self.prices.append(p)
            return p
        if path == "/v1/webhook_endpoints" and method == "GET":
            return {"data": self.hooks}
        if path == "/v1/webhook_endpoints":
            h = {"id": f"we_TEST_{len(self.hooks)}", "secret": "whsec_example_shown_once", **params}
            self.hooks.append(h)
            return h
        if path.startswith("/v1/webhook_endpoints/"):
            return {}
        raise AssertionError(f"unexpected call {method} {path}")


def run(argv, env, fake=None):
    made = []

    def factory(key):
        f = fake or FakeStripe(key)
        made.append(f)
        return f

    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        code = setup.main(argv, environ=env, stripe_factory=factory)
    return code, out.getvalue(), err.getvalue(), (made[0] if made else None)


class SetupTests(unittest.TestCase):
    def test_refuses_a_live_key_without_the_flag(self):
        code, out, err, made = run([], {"STRIPE_SECRET_KEY": LIVE_KEY})
        self.assertEqual(code, 2)
        self.assertIsNone(made, "nothing was called")
        self.assertIn("--live", err)
        self.assertNotIn("FAKE_FOR_TESTS_ONLY", err + out)

    def test_refuses_a_missing_or_odd_key_and_live_flag_with_a_test_key(self):
        self.assertEqual(run([], {})[0], 2)
        self.assertEqual(run([], {"STRIPE_SECRET_KEY": "pk_test_x"})[0], 2)
        self.assertEqual(run(["--live"], {"STRIPE_SECRET_KEY": TEST_KEY})[0], 2)

    def test_live_with_the_flag_runs(self):
        code, out, _, _ = run(["--live"], {"STRIPE_SECRET_KEY": LIVE_KEY})
        self.assertEqual(code, 0)
        self.assertIn("mode: live", out)

    def test_creates_the_four_prices_with_the_public_amounts(self):
        code, out, _, f = run([], {"STRIPE_SECRET_KEY": TEST_KEY})
        self.assertEqual(code, 0)
        self.assertIn("mode: test", out)
        got = {p["lookup_key"]: (p["unit_amount"], p["recurring"]["interval"], p["tax_behavior"]) for p in f.prices}
        self.assertEqual(got, {
            "team_month": (9900, "month", "exclusive"), "team_year": (94800, "year", "exclusive"),
            "relay_month": (1900, "month", "exclusive"), "relay_year": (19000, "year", "exclusive"),
        })
        self.assertTrue(all(p["tax_code"] == "txcd_10103001" for p in f.products))
        self.assertTrue(all(k for _, k in f.posts), "every POST has an idempotency key")
        for k in setup.PRICES:
            self.assertIn(f"stripe_price_{k}: ", out)

    def test_a_second_run_creates_nothing(self):
        f = FakeStripe(TEST_KEY)
        run([], {"STRIPE_SECRET_KEY": TEST_KEY}, f)
        posts = len(f.posts)
        code, out, _, _ = run([], {"STRIPE_SECRET_KEY": TEST_KEY}, f)
        self.assertEqual(code, 0)
        self.assertEqual(len(f.posts), posts)
        self.assertEqual(len(f.prices), 4)

    def test_a_price_with_another_amount_is_refused(self):
        f = FakeStripe(TEST_KEY)
        f.prices.append({"id": "price_TEST_X", "lookup_key": "team_month", "unit_amount": 100,
                         "tax_behavior": "exclusive", "active": True})
        code, _, err, _ = run([], {"STRIPE_SECRET_KEY": TEST_KEY}, f)
        self.assertEqual(code, 2)
        self.assertIn("team_month", err)

    def test_the_webhook_secret_is_never_printed(self):
        f = FakeStripe(TEST_KEY)
        url = "https://api.example.com/webhooks/stripe"
        _, out, _, _ = run(["--webhook-url", url], {"STRIPE_SECRET_KEY": TEST_KEY}, f)
        self.assertNotIn("whsec_", out)
        self.assertIn("webhook endpoint created", out)
        self.assertEqual(f.hooks[0]["enabled_events"], setup.EVENTS)
        _, out, _, _ = run(["--webhook-url", url], {"STRIPE_SECRET_KEY": TEST_KEY}, f)
        self.assertNotIn("whsec_", out)
        self.assertEqual(len(f.hooks), 1)

    def test_the_client_never_shows_its_key(self):
        self.assertNotIn("FAKE", repr(setup.Stripe(TEST_KEY)))

    def test_form_encoding(self):
        self.assertEqual(
            setup.encode({"recurring": {"interval": "month"}, "lookup_keys": ["a", "b"], "x": True}),
            [("recurring[interval]", "month"), ("lookup_keys[0]", "a"), ("lookup_keys[1]", "b"), ("x", "true")],
        )

    def test_events_match_the_webhook(self):
        here = os.path.dirname(__file__)
        src = open(os.path.join(here, "..", "services", "common", "src", "billing", "webhook.rs")).read()
        block = src[src.index("pub const EVENTS"):src.index("];", src.index("pub const EVENTS"))]
        rust = [line.strip().strip('",') for line in block.splitlines()[1:] if line.strip().startswith('"')]
        self.assertEqual(rust, setup.EVENTS)


if __name__ == "__main__":
    unittest.main()
