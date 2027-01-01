//! Tab completion for zsh, bash and fish: `coderhelm completion <shell>`
//! prints the script, and `coderhelm completion --install` (the installer,
//! and `coderhelm setup` when one is missing) writes each where its shell
//! loads it by itself:
//!
//! - zsh: `~/.coderhelm/completions/_coderhelm`, a folder `~/.coderhelm/env`
//!   puts on `fpath` (it is read from `.zshenv`, before `compinit`);
//! - bash: `~/.local/share/bash-completion/completions/coderhelm`, which
//!   bash-completion 2 loads the first time `coderhelm` is completed;
//! - fish: `~/.config/fish/completions/coderhelm.fish`.
//!
//! Repo names and setting names complete from this machine's own files
//! (`coderhelm __complete repos`), never over the network.

use std::path::PathBuf;

use crate::{home, project};

/// Every command, with a few words for shells that show them.
pub const COMMANDS: &[(&str, &str)] = &[
    ("setup", "connect this machine and choose what runs here"),
    ("status", "this machine's state"),
    ("repos", "the repos that run here, and clones found"),
    ("add", "run a repo here (the folder you're in by default)"),
    ("remove", "stop running a repo here"),
    ("settings", "show or change how runs use this machine"),
    ("runs", "what runs here, what waits, what ran"),
    ("logs", "a run's log, or the runner's own"),
    ("watch", "every run here, live"),
    ("start", "start a ticket on this machine"),
    ("tickets", "your own tickets, to work on one yourself"),
    ("asks", "what runs are asking you to allow"),
    ("allow", "answer a run's ask: once, always or deny"),
    ("say", "tell a run what to do differently"),
    ("talk", "what was said and done on a run"),
    ("attach", "look inside a run and talk to it"),
    ("interrupt", "stop a run where it is; it waits for you"),
    ("continue", "let an interrupted run go on"),
    ("diff", "what a run changed so far"),
    ("retry", "try a run again"),
    (
        "show",
        "one run: its state, plan, questions and changed files",
    ),
    ("answer", "answer what a run asked; it goes on"),
    ("wait", "wait until a run ends or needs you"),
    ("cancel", "end a run"),
    ("takeover", "take your run over on this machine"),
    ("giveback", "give a run you took over back to CoderHelm"),
    (
        "move",
        "move a run to this machine (or the cloud) before coding starts",
    ),
    ("pause", "take no new tickets here"),
    ("resume", "take tickets again"),
    ("fix", "each problem with its fix"),
    ("diagnose", "a report for support"),
    ("update", "check and apply a verified update"),
    ("project", "how each repo runs here"),
    ("safe", "mark a production-looking setting safe"),
    ("data", "your own dev database"),
    ("notifications", "whether macOS shows them; test; fix"),
    ("notify", "test notifications"),
    ("claude-login", "sign in Claude for runs again"),
    (
        "claude-tools",
        "your tickets in your own Claude Code; on, off",
    ),
    ("completion", "print or install tab completion"),
    ("uninstall", "take CoderHelm off this machine"),
    ("help", "every command"),
];

const PROJECT: &[&str] = &["show", "scan", "link", "use", "clean"];
const SETTINGS_SUB: &[&str] = &["set", "get", "mcp"];
const DATA: &[&str] = &["add", "show", "test", "remove"];
const NOTIFICATIONS: &[&str] = &["test", "fix"];
const SHELLS: &[&str] = &["zsh", "bash", "fish"];
const ALLOW: &[&str] = &["once", "always", "deny"];

/// The setting names, for `coderhelm settings set <TAB>`.
fn setting_keys() -> Vec<&'static str> {
    runner_api::choices::SETTINGS
        .iter()
        .map(|s| s.key)
        .collect()
}

/// The zsh script.
pub fn zsh() -> String {
    let cmds: Vec<String> = COMMANDS
        .iter()
        .map(|(c, h)| format!("'{c}:{}'", h.replace('\'', "")))
        .collect();
    format!(
        r#"#compdef coderhelm
# Tab completion for coderhelm (written by coderhelm completion --install).
_coderhelm() {{
  local -a cmds
  cmds=({cmds})
  if (( CURRENT == 2 )); then
    _describe 'command' cmds
    return
  fi
  case "${{words[2]}}" in
    add) _files -/ ;;
    remove|unlink) compadd -- ${{(f)"$(coderhelm __complete repos 2>/dev/null)"}} ;;
    project) (( CURRENT == 3 )) && compadd {project} ;;
    data) (( CURRENT == 3 )) && compadd {data} ;;
    notifications) (( CURRENT == 3 )) && compadd {notifications} ;;
    completion) (( CURRENT == 3 )) && compadd {shells} ;;
    allow) (( CURRENT == 4 )) && compadd {allow} ;;
    settings)
      if (( CURRENT == 3 )); then compadd {settings}
      elif (( CURRENT == 4 )); then compadd {keys}
      fi ;;
    status|runs|repos) compadd -- --json ;;
  esac
}}
_coderhelm "$@"
"#,
        cmds = cmds.join(" "),
        project = PROJECT.join(" "),
        data = DATA.join(" "),
        notifications = NOTIFICATIONS.join(" "),
        shells = SHELLS.join(" "),
        allow = ALLOW.join(" "),
        settings = SETTINGS_SUB.join(" "),
        keys = setting_keys().join(" "),
    )
}

/// The bash script.
pub fn bash() -> String {
    let cmds: Vec<&str> = COMMANDS.iter().map(|(c, _)| *c).collect();
    format!(
        r#"# Tab completion for coderhelm (written by coderhelm completion --install).
_coderhelm() {{
  local cur=${{COMP_WORDS[COMP_CWORD]}}
  if [ "$COMP_CWORD" -eq 1 ]; then
    COMPREPLY=($(compgen -W "{cmds}" -- "$cur"))
    return
  fi
  case "${{COMP_WORDS[1]}}" in
    add) COMPREPLY=($(compgen -d -- "$cur")) ;;
    remove|unlink) COMPREPLY=($(compgen -W "$(coderhelm __complete repos 2>/dev/null)" -- "$cur")) ;;
    project) [ "$COMP_CWORD" -eq 2 ] && COMPREPLY=($(compgen -W "{project}" -- "$cur")) ;;
    data) [ "$COMP_CWORD" -eq 2 ] && COMPREPLY=($(compgen -W "{data}" -- "$cur")) ;;
    notifications) [ "$COMP_CWORD" -eq 2 ] && COMPREPLY=($(compgen -W "{notifications}" -- "$cur")) ;;
    completion) [ "$COMP_CWORD" -eq 2 ] && COMPREPLY=($(compgen -W "{shells}" -- "$cur")) ;;
    allow) [ "$COMP_CWORD" -eq 3 ] && COMPREPLY=($(compgen -W "{allow}" -- "$cur")) ;;
    settings)
      if [ "$COMP_CWORD" -eq 2 ]; then COMPREPLY=($(compgen -W "{settings}" -- "$cur"))
      elif [ "$COMP_CWORD" -eq 3 ]; then COMPREPLY=($(compgen -W "{keys}" -- "$cur"))
      fi ;;
    status|runs|repos) COMPREPLY=($(compgen -W "--json" -- "$cur")) ;;
  esac
}}
complete -o default -F _coderhelm coderhelm
"#,
        cmds = cmds.join(" "),
        project = PROJECT.join(" "),
        data = DATA.join(" "),
        notifications = NOTIFICATIONS.join(" "),
        shells = SHELLS.join(" "),
        allow = ALLOW.join(" "),
        settings = SETTINGS_SUB.join(" "),
        keys = setting_keys().join(" "),
    )
}

/// The fish script.
pub fn fish() -> String {
    let mut s = String::from(
        "# Tab completion for coderhelm (written by coderhelm completion --install).\ncomplete -c coderhelm -f\n",
    );
    for (c, h) in COMMANDS {
        s.push_str(&format!(
            "complete -c coderhelm -n __fish_use_subcommand -a {c} -d '{}'\n",
            h.replace('\'', "")
        ));
    }
    let sub = |s: &mut String, cmd: &str, words: &[&str]| {
        s.push_str(&format!(
            "complete -c coderhelm -n '__fish_seen_subcommand_from {cmd}' -a '{}'\n",
            words.join(" ")
        ));
    };
    sub(&mut s, "project", PROJECT);
    sub(&mut s, "data", DATA);
    sub(&mut s, "notifications", NOTIFICATIONS);
    sub(&mut s, "completion", SHELLS);
    sub(&mut s, "allow", ALLOW);
    sub(&mut s, "settings", SETTINGS_SUB);
    s.push_str(&format!(
        "complete -c coderhelm -n '__fish_seen_subcommand_from set get' -a '{}'\n",
        setting_keys().join(" ")
    ));
    s.push_str("complete -c coderhelm -n '__fish_seen_subcommand_from remove unlink' -a '(coderhelm __complete repos 2>/dev/null)'\n");
    s.push_str("complete -c coderhelm -n '__fish_seen_subcommand_from add' -F\n");
    s.push_str("complete -c coderhelm -n '__fish_seen_subcommand_from status runs repos settings' -l json\n");
    s
}

/// Where each shell's file goes.
pub fn targets(user_home: &std::path::Path) -> Vec<(&'static str, PathBuf)> {
    let data = std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| user_home.join(".local/share"));
    let config = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| user_home.join(".config"));
    vec![
        ("zsh", home::root().join("completions/_coderhelm")),
        ("bash", data.join("bash-completion/completions/coderhelm")),
        ("fish", config.join("fish/completions/coderhelm.fish")),
    ]
}

fn script(shell: &str) -> Option<String> {
    match shell {
        "zsh" => Some(zsh()),
        "bash" => Some(bash()),
        "fish" => Some(fish()),
        _ => None,
    }
}

/// Writes each shell's file when it is missing or older; the files
/// written.
pub fn install() -> Vec<PathBuf> {
    let mut wrote = Vec::new();
    for (shell, path) in targets(&home::user_home()) {
        let Some(text) = script(shell) else { continue };
        if std::fs::read_to_string(&path).is_ok_and(|t| t == text) {
            continue;
        }
        // Never over a file someone else wrote.
        if std::fs::read_to_string(&path)
            .is_ok_and(|t| !t.contains("written by coderhelm completion"))
        {
            continue;
        }
        if let Some(dir) = path.parent() {
            if std::fs::create_dir_all(dir).is_err() {
                continue;
            }
        }
        if std::fs::write(&path, text).is_ok() {
            wrote.push(path);
        }
    }
    wrote
}

/// Takes the files out again (`coderhelm uninstall`).
pub fn uninstall() {
    for (_, path) in targets(&home::user_home()) {
        if std::fs::read_to_string(&path)
            .is_ok_and(|t| t.contains("written by coderhelm completion"))
        {
            home::remove(&path);
        }
    }
}

/// `coderhelm completion <zsh|bash|fish> | --install`.
pub fn run(args: &[String]) -> i32 {
    if args.iter().any(|a| a == "--install") {
        let wrote = install();
        if wrote.is_empty() {
            println!("Tab completion is already in place for zsh, bash and fish.");
        } else {
            for p in &wrote {
                println!("Wrote {}", project::label(p));
            }
            println!("Open a new terminal, then type coderhelm and press Tab.");
        }
        return 0;
    }
    match args.first().map(String::as_str).and_then(script) {
        Some(s) => {
            print!("{s}");
            0
        }
        None => {
            eprintln!("coderhelm completion zsh, bash or fish prints the script; coderhelm completion --install puts all three in place.");
            2
        }
    }
}

/// `coderhelm __complete repos`: repo names this machine knows, for the
/// scripts (no network).
pub fn complete(args: &[String]) -> i32 {
    if args.first().map(String::as_str) != Some("repos") {
        return 0;
    }
    let mut names: Vec<String> = Vec::new();
    let st = project::LocalState::load();
    for r in st
        .found
        .repos
        .iter()
        .map(|f| f.repo.clone())
        .chain(st.chosen.keys().cloned())
    {
        if !names.contains(&r) {
            names.push(r);
        }
    }
    for r in project::Links::load().links.into_keys() {
        if !names.contains(&r) {
            names.push(r);
        }
    }
    for n in names {
        println!("{n}");
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_script_names_every_command_and_setting() {
        for (shell, s) in [("zsh", zsh()), ("bash", bash()), ("fish", fish())] {
            for (c, _) in COMMANDS {
                assert!(s.contains(c), "{shell} lacks {c}");
            }
            for k in setting_keys() {
                assert!(s.contains(k), "{shell} lacks {k}");
            }
            assert!(s.contains("written by coderhelm completion"));
        }
        assert!(zsh().starts_with("#compdef coderhelm\n"));
        assert!(bash().contains("complete -o default -F _coderhelm coderhelm"));
    }

    #[test]
    fn the_scripts_parse_in_their_shells() {
        for (shell, text) in [("zsh", zsh()), ("bash", bash()), ("fish", fish())] {
            let Some(bin) = ["/bin", "/usr/bin", "/opt/homebrew/bin", "/usr/local/bin"]
                .iter()
                .map(|d| std::path::Path::new(d).join(shell))
                .find(|p| p.is_file())
            else {
                continue;
            };
            let f = std::env::temp_dir().join(format!(
                "coderhelm-completion-{shell}-{:08x}",
                rand::random::<u32>()
            ));
            std::fs::write(&f, &text).unwrap();
            let out = std::process::Command::new(&bin)
                .arg("-n")
                .arg(&f)
                .output()
                .unwrap();
            let _ = std::fs::remove_file(&f);
            assert!(
                out.status.success(),
                "{shell}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
    }
}
