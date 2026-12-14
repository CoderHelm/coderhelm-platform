//! The billing API's routes without HTTP (spec 15.1 and 15.3): what each
//! route does against the billing table and Stripe. The gateway wraps them
//! in handlers (session, permissions, headers); the clock suite
//! (`tests/stripe_clock`) calls them directly against the CI Stripe test
//! account.

pub mod ctx;
pub mod error;
pub mod relay;
pub mod staff;
pub mod team;
