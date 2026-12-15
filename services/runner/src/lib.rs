//! The CoderHelm runner: takes the tickets CoderHelm offers this machine
//! and works them with the person's own Claude Code under a locked profile.
//! It never listens on a TCP port, never pushes, and keeps the run token out
//! of Claude's reach.

pub mod api;
pub mod claude;
pub mod cli;
pub mod crypto;
pub mod daemon;
pub mod diagnose;
pub mod evidence;
pub mod git;
pub mod home;
pub mod keystore;
pub mod log;
pub mod mcp;
pub mod notify;
pub mod outbox;
pub mod own_evidence;
pub mod preflight;
pub mod profile;
pub mod prompt;
pub mod repro;
pub mod review;
pub mod run;
pub mod setup;
pub mod stream;
pub mod unit;
pub mod update;
pub mod upload;
pub mod wipe;
