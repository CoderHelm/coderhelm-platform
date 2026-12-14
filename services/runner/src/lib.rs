//! The CoderHelm runner: takes the tickets CoderHelm offers this machine
//! and works them with the person's own Claude Code under a locked profile.
//! It never listens on a TCP port, never pushes, and keeps the run token out
//! of Claude's reach.

pub mod api;
pub mod claude;
pub mod crypto;
pub mod git;
pub mod home;
pub mod keystore;
pub mod log;
pub mod outbox;
pub mod profile;
pub mod prompt;
pub mod stream;
