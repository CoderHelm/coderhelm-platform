use coderhelm_runner::{asks, cli, daemon, follow, mcp, preflight, runs};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cmd = args.first().map(String::as_str).unwrap_or("");
    let rest = if args.is_empty() { &[][..] } else { &args[1..] };
    if !cfg!(unix) {
        eprintln!("CoderHelm runs need WSL2 on Windows. Run: wsl --install, then the same command inside WSL.");
        std::process::exit(1);
    }
    // Before anything else: a question about a command never runs it.
    if let Some(words) = cli::help_asked(cmd, rest) {
        print!("{words}");
        return;
    }
    if preflight::is_root()
        && !matches!(cmd, "help" | "--help" | "-h" | "completion" | "__complete")
    {
        eprintln!("Run CoderHelm as your own user, not root.");
        std::process::exit(1);
    }
    // The login item's PATH was fixed at setup: add the tool folders that
    // exist now, before any thread starts, so a tool the terminal finds
    // isn't "missing" in the background (or in `coderhelm fix`).
    let path = std::env::var("PATH").unwrap_or_default();
    let wide =
        coderhelm_runner::unknown::widened_path(&path, &coderhelm_runner::home::user_home(), |p| {
            p.exists()
        });
    if wide != path {
        std::env::set_var("PATH", &wide);
    }
    if !matches!(
        cmd,
        "daemon" | "mcp" | "completion" | "__complete" | "__renew"
    ) {
        coderhelm_runner::window::note_terminal();
    }
    coderhelm_runner::renew::apart();
    let code = match cmd {
        "" => coderhelm_runner::repos_cli::bare(),
        "setup" => cli::setup(rest),
        "add" | "link" => coderhelm_runner::repos_cli::add(rest),
        // `remove` was a hidden word for `uninstall`; it now removes one
        // repo, and says how to uninstall when given none.
        "remove" | "unlink" => coderhelm_runner::repos_cli::remove(rest),
        "repos" => coderhelm_runner::repos_cli::repos(rest),
        "settings" => coderhelm_runner::repos_cli::settings(rest),
        "completion" => coderhelm_runner::completion::run(rest),
        "__complete" => coderhelm_runner::completion::complete(rest),
        "status" if rest.iter().any(|a| a == "--json") => follow::run(rest),
        "status" => cli::status(),
        "pause" => cli::pause(true),
        "resume" => cli::pause(false),
        "start" => cli::start(rest),
        // What a window the run page opened runs.
        "takeover" if rest.len() == 1 && rest[0] == "--asked" => {
            coderhelm_runner::window::cmd_asked()
        }
        "takeover" => coderhelm_runner::handover::cmd_takeover(rest),
        "giveback" | "give-back" => coderhelm_runner::handover::cmd_giveback(rest),
        "move" => coderhelm_runner::moves::cmd_move(rest),
        "run" if rest.first().map(String::as_str) == Some("move") => {
            coderhelm_runner::moves::cmd_move(&rest[1..])
        }
        "logs" => match rest.first().filter(|a| !a.starts_with('-')) {
            Some(key) => runs::cmd_logs(key, &rest[1..]),
            None => cli::logs(),
        },
        "runs" => coderhelm_runner::steer_cli::cmd_runs(rest),
        "say" => coderhelm_runner::steer_cli::cmd_say(rest),
        "talk" => coderhelm_runner::talk::cmd_talk(rest),
        "cancel" => coderhelm_runner::steer_cli::cmd_cancel(rest),
        "interrupt" => coderhelm_runner::steer_cli::cmd_interrupt(rest),
        "continue" => coderhelm_runner::steer_cli::cmd_continue(rest),
        "retry" => coderhelm_runner::steer_cli::cmd_retry(rest),
        "show" => coderhelm_runner::one::cmd_show(rest),
        "answer" => coderhelm_runner::one::cmd_answer(rest),
        "wait" => coderhelm_runner::one::cmd_wait(rest),
        "diff" => coderhelm_runner::steer_cli::cmd_diff(rest),
        "stop" => coderhelm_runner::steer_cli::cmd_stop(rest),
        "attach" => coderhelm_runner::steer_cli::cmd_attach(rest),
        "asks" => asks::list_cmd(rest),
        "allow" => asks::allow_cmd(rest),
        "watch" => runs::cmd_watch(rest),
        "diagnose" | "doctor" | "report" => cli::diagnose(rest),
        "uninstall" => cli::uninstall(rest),
        "fix" => cli::fix(),
        "notify" => cli::notify_cmd(rest),
        "notifications" => cli::notifications_cmd(rest),
        "claude-login" => cli::claude_login(),
        "update" => cli::update_cmd(rest),
        "data" => cli::data(rest),
        "project" | "projects" => coderhelm_runner::project_cli::run(rest),
        "safe" => cli::safe(rest),
        coderhelm_runner::renew::COMMAND => coderhelm_runner::renew::cmd(rest),
        "daemon" => daemon::daemon(rest.iter().any(|a| a == "--once")),
        "tickets" => coderhelm_runner::own_tickets::cmd(rest),
        "claude-tools" => coderhelm_runner::my_mcp::cmd(rest),
        "mcp" if rest.iter().any(|a| a == "--mine") => coderhelm_runner::my_mcp::serve(),
        "mcp" => {
            let get = |n: &str| {
                rest.iter()
                    .position(|a| a == n)
                    .and_then(|i| rest.get(i + 1))
                    .cloned()
                    .unwrap_or_default()
            };
            mcp::child(&get("--run"), &get("--nonce"), &get("--socket"))
        }
        "--version" | "version" => {
            println!("coderhelm {}", coderhelm_runner::home::VERSION);
            0
        }
        "help" | "--help" | "-h" => {
            print!("{}", cli::HELP);
            0
        }
        other => {
            eprintln!("{}", cli::unknown_command(other));
            2
        }
    };
    std::process::exit(code);
}
