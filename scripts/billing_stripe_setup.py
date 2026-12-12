#!/usr/bin/env python3
"""Billing Stripe setup: the Products and Prices CoderHelm sells, and the
webhook endpoint, created in one Stripe mode.

Run by a person with the key in the environment (never on the command line
and never in a file):

    STRIPE_SECRET_KEY=... python3 scripts/billing_stripe_setup.py [--webhook-url URL]

* Test mode by default. A live key is refused unless `--live` is passed
  (live objects are created only on the owner's go-ahead).
* Idempotent: Prices are found by `lookup_key` (team_month, team_year,
  relay_month, relay_year) and Products by `metadata.coderhelm_product`, so
  a second run creates nothing and prints the same ids.
* Prints only object ids, for the deployment's secret fields
  (`stripe_price_team_month` and so on). With `--webhook-url`, the endpoint
  is created with the events billing reads; its signing secret is never
  printed (reveal it in the Dashboard for the secret's `stripe_webhook_secret`).
"""

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

API = "https://api.stripe.com"
# The pinned version (common::billing::stripe::STRIPE_API_VERSION).
API_VERSION = "2026-11-18.endive"
TAX_CODE = "txcd_10103001"

PRODUCTS = {
    "team": "CoderHelm Team",
    "relay": "CoderHelm Relay",
}

# lookup_key: (product, amount in cents, interval)
PRICES = {
    "team_month": ("team", 9900, "month"),
    "team_year": ("team", 94800, "year"),
    "relay_month": ("relay", 1900, "month"),
    "relay_year": ("relay", 19000, "year"),
}

# The events common::billing::webhook::EVENTS subscribes to.
EVENTS = [
    "customer.subscription.created", "customer.subscription.updated",
    "customer.subscription.deleted", "customer.subscription.pending_update_applied",
    "customer.subscription.pending_update_expired", "invoice.created", "invoice.finalized",
    "invoice.paid", "invoice.payment_failed", "invoice.payment_action_required",
    "invoice.upcoming", "invoice.marked_uncollectible", "invoice.voided", "invoice.updated",
    "payment_method.attached", "payment_method.detached",
    "payment_method.automatically_updated", "payment_method.updated", "customer.updated",
    "customer.tax_id.created", "customer.tax_id.updated", "customer.tax_id.deleted",
    "charge.refunded", "credit_note.created", "charge.dispute.created",
    "charge.dispute.updated", "charge.dispute.closed", "charge.dispute.funds_withdrawn",
    "charge.dispute.funds_reinstated", "subscription_schedule.updated",
    "subscription_schedule.released", "subscription_schedule.completed",
    "subscription_schedule.canceled", "setup_intent.setup_failed",
]


class Refused(Exception):
    pass


def key_mode(key):
    if key.startswith(("sk_test_", "rk_test_")):
        return "test"
    if key.startswith(("sk_live_", "rk_live_")):
        return "live"
    return None


def check_key(key, live):
    """The mode to run in, or Refused (the message never holds the key)."""
    if not key:
        raise Refused("STRIPE_SECRET_KEY is not set")
    mode = key_mode(key)
    if mode is None:
        raise Refused("STRIPE_SECRET_KEY is not a Stripe secret key")
    if mode == "live" and not live:
        raise Refused("a live key needs --live (live objects need the owner's go-ahead)")
    if mode == "test" and live:
        raise Refused("--live was passed with a test key")
    return mode


def encode(params, prefix=""):
    out = []
    if isinstance(params, dict):
        for k, v in params.items():
            out += encode(v, f"{prefix}[{k}]" if prefix else k)
    elif isinstance(params, list):
        for i, v in enumerate(params):
            out += encode(v, f"{prefix}[{i}]")
    elif isinstance(params, bool):
        out.append((prefix, "true" if params else "false"))
    else:
        out.append((prefix, str(params)))
    return out


class Stripe:
    def __init__(self, key, opener=urllib.request.urlopen):
        self._key = key
        self._open = opener

    def __repr__(self):
        return "Stripe(sk_***)"

    def call(self, method, path, params=None, idempotency_key=None):
        data = urllib.parse.urlencode(encode(params or {}))
        url = API + path
        body = None
        if method == "GET":
            url += ("?" + data) if data else ""
        else:
            body = data.encode()
        req = urllib.request.Request(url, data=body, method=method)
        req.add_header("Authorization", "Bearer " + self._key)
        req.add_header("Stripe-Version", API_VERSION)
        if idempotency_key:
            req.add_header("Idempotency-Key", idempotency_key)
        try:
            with self._open(req) as r:
                return json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            # The error's own text, never the request (it holds the key).
            try:
                err = json.loads(e.read().decode()).get("error", {})
            except Exception:
                err = {}
            raise Refused(f"Stripe answered {e.code}: {err.get('code') or err.get('type') or 'error'}") from None


def find_product(s, kind):
    r = s.call("GET", "/v1/products", {"limit": 100, "active": "true"})
    for p in r.get("data", []):
        if p.get("metadata", {}).get("coderhelm_product") == kind:
            return p["id"]
    return None


def ensure(s, tax_behavior="exclusive"):
    """Products and Prices, found or created. Returns {lookup_key: price id}."""
    products = {}
    for kind, name in PRODUCTS.items():
        pid = find_product(s, kind)
        if pid is None:
            pid = s.call("POST", "/v1/products", {
                "name": name, "tax_code": TAX_CODE,
                "metadata": {"coderhelm_product": kind},
            }, idempotency_key=f"setup:product:{kind}")["id"]
        products[kind] = pid
    existing = s.call("GET", "/v1/prices", {"lookup_keys": list(PRICES), "limit": 10})
    by_key = {p["lookup_key"]: p for p in existing.get("data", []) if p.get("active", True)}
    out = {}
    for key, (kind, amount, interval) in PRICES.items():
        p = by_key.get(key)
        if p is not None:
            if p.get("unit_amount") != amount or p.get("tax_behavior") != tax_behavior:
                raise Refused(f"the {key} price exists with another amount or tax behavior; fix it in the Dashboard")
            out[key] = p["id"]
            continue
        out[key] = s.call("POST", "/v1/prices", {
            "product": products[kind], "currency": "usd", "unit_amount": amount,
            "recurring": {"interval": interval}, "tax_behavior": tax_behavior,
            "lookup_key": key, "metadata": {"coderhelm_product": kind},
        }, idempotency_key=f"setup:price:{key}:{tax_behavior}")["id"]
    return out


def ensure_webhook(s, url):
    """The endpoint for `url`, and whether it was created now. Its signing
    secret is never printed: a person reveals it in the Dashboard."""
    r = s.call("GET", "/v1/webhook_endpoints", {"limit": 100})
    for e in r.get("data", []):
        if e.get("url") == url:
            missing = sorted(set(EVENTS) - set(e.get("enabled_events", [])))
            if missing:
                s.call("POST", f"/v1/webhook_endpoints/{e['id']}", {"enabled_events": EVENTS})
            return e["id"], False
    e = s.call("POST", "/v1/webhook_endpoints", {
        "url": url, "enabled_events": EVENTS, "api_version": API_VERSION,
        "description": "CoderHelm billing",
    }, idempotency_key=f"setup:webhook:{url}")
    return e["id"], True


def main(argv, environ=os.environ, stripe_factory=Stripe):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--live", action="store_true", help="allow a live key")
    ap.add_argument("--webhook-url", help="create or update the webhook endpoint at this URL")
    ap.add_argument("--tax-behavior", choices=["exclusive", "inclusive"], default="exclusive")
    a = ap.parse_args(argv)
    key = environ.get("STRIPE_SECRET_KEY", "")
    try:
        mode = check_key(key, a.live)
        s = stripe_factory(key)
        prices = ensure(s, a.tax_behavior)
        print(f"mode: {mode}")
        for k, v in prices.items():
            print(f"stripe_price_{k}: {v}")
        if a.webhook_url:
            wid, created = ensure_webhook(s, a.webhook_url)
            print(f"webhook endpoint: {wid}")
            if created:
                print("webhook endpoint created: reveal its signing secret in the Stripe "
                      "Dashboard (Developers, Webhooks) and store it as stripe_webhook_secret")
            else:
                print("webhook endpoint existed: keep the stored signing secret")
    except Refused as e:
        print(f"refused: {e}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
