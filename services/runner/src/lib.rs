//! The CoderHelm runner: takes the tickets CoderHelm offers this machine
//! and works them with the person's own Claude Code under a locked profile.
//! It never listens on a TCP port, never pushes, and keeps the run token out
//! of Claude's reach.

pub mod again;
pub mod api;
pub mod asks;
pub mod asks_json;
pub mod awake;
pub mod brain_prompt;
pub mod checkpoint;
pub mod claude;
pub mod cli;
pub mod completion;
pub mod conflict;
pub mod copies;
pub mod crypto;
pub mod daemon;
pub mod diagnose;
pub mod evidence;
pub mod facts;
pub mod field;
pub mod folder_access;
pub mod follow;
pub mod form;
pub mod git;
pub mod give;
pub mod goes_on;
pub mod handover;
pub mod home;
pub mod kept;
pub mod keystore;
#[cfg(test)]
mod live_claude;
pub mod log;
pub mod mainline;
pub mod mcp;
pub mod mcp_kept;
pub mod models;
pub mod moves;
pub mod my_mcp;
pub mod mydb;
pub mod nested;
pub mod notify;
pub mod now;
pub mod one;
pub mod onpath;
pub mod orders;
pub mod outbox;
pub mod own_evidence;
pub mod own_mcp;
pub mod own_tickets;
pub mod owner;
pub mod parts;
pub mod permission;
pub mod plain;
pub mod plan_review;
pub mod plan_space;
pub mod preflight;
pub mod prodguard;
pub mod profile;
pub mod project;
pub mod project_cli;
pub mod prompt;
pub mod recheck;
pub mod renew;
pub mod repos_cli;
pub mod repro;
pub mod review;
pub mod run;
pub mod runlog;
pub mod runs;
pub mod screen;
pub mod secrets;
pub mod sent;
pub mod services;
pub mod setup;
pub mod setup_show;
pub mod setup_steps;
pub mod signin;
pub mod sqlcheck;
#[cfg(test)]
mod started_in;
pub mod steer_cli;
pub mod steer_io;
pub mod stream;
pub mod style;
pub mod suggest;
pub mod take_session;
pub mod talk;
pub mod term;
pub mod tickets_view;
pub mod unit;
pub mod unknown;
pub mod update;
pub mod upload;
pub mod view;
pub mod watch;
pub mod window;
pub mod wipe;
pub mod work;

/// At most `max_bytes` of `s`, on a character boundary (the server's
/// `common::truncate_str`, which the compiled-in redaction rules use).
pub fn truncate_str(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}
