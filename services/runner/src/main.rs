use coderhelm_runner::{asks, cli, daemon, follow, mcp, preflight, runs};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cmd = args.first().map(String::as_str).unwrap_or("help");
    let rest = if args.is_empty() { &[][..] } else { &args[1..] };
    if !cfg!(unix) {
        eprintln!("CoderHelm runs need WSL2 on Windows. Run: wsl --install, then the same command inside WSL.");
        std::process::exit(1);
    }
    if preflight::is_root() && cmd != "help" {
        eprintln!("Run CoderHelm as your own user, not root.");
        std::process::exit(1);
    }
    let code = match cmd {
        "setup" => cli::setup(rest),
        "status" if rest.iter().any(|a| a == "--json") => follow::run(rest),
        "status" => cli::status(),
        "pause" => cli::pause(true),
        "resume" => cli::pause(false),
        "start" => cli::start(rest),
        "takeover" => coderhelm_runner::handover::cmd_takeover(rest),
        "giveback" | "give-back" => coderhelm_runner::handover::cmd_giveback(rest),
        "logs" => match rest.first().filter(|a| !a.starts_with('-')) {
            Some(key) => runs::cmd_logs(key, &rest[1..]),
            None => cli::logs(),
        },
        "runs" => runs::cmd_runs(rest),
        "asks" => asks::list_cmd(),
        "allow" => asks::allow_cmd(rest),
        "watch" => runs::cmd_watch(rest),
        "diagnose" | "report" => cli::diagnose(rest),
        "uninstall" | "remove" => cli::uninstall(),
        "fix" => cli::fix(),
        "notify" => cli::notify_cmd(rest),
        "claude-login" => cli::claude_login(),
        "update" => cli::update_cmd(rest),
        "data" => cli::data(rest),
        "project" | "projects" => coderhelm_runner::project_cli::run(rest),
        "safe" => cli::safe(rest),
        "daemon" => daemon::daemon(rest.iter().any(|a| a == "--once")),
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
        _ => {
            print!("{}", cli::HELP);
            if cmd == "help" || cmd == "--help" || cmd == "-h" {
                0
            } else {
                2
            }
        }
    };
    std::process::exit(code);
}
