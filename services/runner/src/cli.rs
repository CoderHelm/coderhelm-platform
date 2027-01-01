//! The commands a person types.

use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use runner_api::enrol::{EnrolStart, EnrolToken};
use runner_api::poll::{PollRequest, TeamState};
use runner_api::{AuthKind, ErrorCode, Readiness, PROTOCOL};

use crate::api::{Api, ApiError};
use crate::{claude, daemon, home, keystore, log, preflight, unit, update, wipe};

pub const HELP: &str =
    "coderhelm: runs your CoderHelm tickets on this machine with your own Claude Code.

Start
  coderhelm                     every run of yours on one screen, live (watch is the same; --plain: as lines)
  coderhelm setup [--yes] [--plain] [--set setting=value]... [--scan-all] [--server URL] [--proxy URL] [--ca PATH]
                                connect, and choose what runs here (Enter takes the defaults)
  coderhelm status [--json] [--follow] [--repo owner/name]

Repos
  coderhelm repos [--all] [--json]   what runs here, and clones found on this machine
  coderhelm add [folder | owner/name]   run a repo here (the folder you're in by default)
  coderhelm remove <owner/name | folder>   stop running a repo here
  coderhelm project [show <repo>] [--json]   how each repo runs here: your clone, local files, setup, checks
  coderhelm project scan        look for your clones again (Documents, Desktop and Downloads too)
  coderhelm project link <repo> <folder>   use this clone of the repo
  coderhelm project use <repo> [--clone DIR | --own-copy] [--bring FILE]... [--setup CMD | --no-setup]
                       [--check CMD]... [--workdir DIR] [--shell login|runner] [--port-var NAME | --no-port]
  coderhelm project clean [folder]   remove run copies no run holds, and list those that stay for their work;
                       with a folder: remove that one too, with its work

Settings
  coderhelm settings [--json] [--plain]   how runs use this machine; on a terminal, change them with the arrow keys
  coderhelm settings list | get <setting> | set <setting> <value>   e.g. coderhelm settings set keep-awake off
  coderhelm settings mcp [on|off|reset <server>]   your own MCP servers in runs here, on or off
  coderhelm pause | resume
  coderhelm safe [owner/name VARIABLE] [--remove]   mark a production-looking setting safe for runs here
  coderhelm data add | show | test | remove   your own dev database, if your team allows it

Runs
  coderhelm runs [--json] [--here]   what runs here, what waits for your yes, and your team's runs
  coderhelm say <run> \"...\"   tell a run what to do differently; it reads it at its next step (--now: at once)
  coderhelm say <run> --json    the same for a program, with the text on standard input
  coderhelm talk <run> [--json] [--after <cursor>]   what was said and done on it, or only what is new since
  coderhelm attach [run]        look inside a run: its plan, its live log, and a word to it (q leaves; the run goes on)
  coderhelm interrupt <run> [--json]   stop it where it is; its work is kept and it waits for you
  coderhelm continue <run> [--json]   let an interrupted run go on
  coderhelm diff <run>          what it changed so far
  coderhelm show <run> [--json]   one run: its state, plan, questions and changed files
  coderhelm answer <run> [\"...\"] [--json]   answer what it asked and it goes on; with no words, it asks you each question
  coderhelm wait <run> [--for done|needs-me] [--timeout 30m]   come back when it ended or needs you
  coderhelm retry <run> [--here|--cloud] [--json]   try a run again that failed or was cancelled
  coderhelm cancel <run> [--yes] [--json]   end a run; it says first what that does
  coderhelm start <ticket>      start a ticket on this machine, or say yes to one that waits here
  coderhelm asks [--json]       what runs are asking you to allow
  coderhelm allow <ask> once|always|deny [--json]   answer one
  coderhelm start <ticket> --from-here   start it from your branch and uncommitted changes here
  coderhelm tickets [word] [--json]   your own tickets: Enter works on one here with your own Claude Code
  coderhelm takeover <ticket>   take your run over: it opens in your own Claude Code, in this terminal
  coderhelm giveback <ticket> [--note \"...\"]   give it back: your work goes on its branch and CoderHelm goes on
  coderhelm move <ticket> [--to here|mine|cloud|<machine>]   move a run before its coding starts
  coderhelm logs <ticket> [-f] [--full]   one run's log (followed while it runs)
  coderhelm                     every run of yours, live, on one screen; ? lists the keys (coderhelm watch too)
  coderhelm logs                the runner's own log

Help
  coderhelm fix                 each problem with its fix
  coderhelm diagnose [--save-only]
  coderhelm claude-login        sign in Claude for CoderHelm runs again
  coderhelm update [--rollback] check and apply a verified update now
  coderhelm notifications [test | fix]   whether macOS shows CoderHelm's notifications; send one; turn them on
  coderhelm claude-tools [on | off]   your tickets inside your own Claude Code; it asks before it hands one back
  coderhelm notify test         show one notification of each kind here
  coderhelm completion zsh | bash | fish | --install   tab completion
  coderhelm uninstall           take CoderHelm off this machine
";

/// Commands CoderHelm starts itself: their words aren't a person's.
const OWN: [&str; 4] = ["daemon", "mcp", "__complete", crate::renew::COMMAND];

/// The help to print when `args` of `cmd` ask for it, as in `coderhelm
/// update --help` and `coderhelm help update`. After `--`, every word
/// belongs to a message.
pub fn help_asked(cmd: &str, args: &[String]) -> Option<String> {
    let asks = |a: &&String| *a == "--help" || *a == "-h";
    if cmd == "help" {
        let of = args.iter().find(|a| !asks(a)).map_or("", String::as_str);
        return Some(help_of(of).unwrap_or_else(|| HELP.to_string()));
    }
    // These send words: one that didn't go never ends as if it had.
    let room = match cmd {
        "say" | "answer" => 1,
        _ => args.len(),
    };
    let mut words = args.iter().take(room).take_while(|a| *a != "--");
    if OWN.contains(&cmd) || !words.any(|a| asks(&a)) {
        return None;
    }
    Some(help_of(cmd).unwrap_or_else(|| HELP.to_string()))
}

/// The lines of `HELP` about `cmd`, each with the lines that go on with it.
fn help_of(cmd: &str) -> Option<String> {
    let cmd = match cmd {
        "link" => "add",
        "unlink" => "remove",
        "projects" => "project",
        "give-back" => "giveback",
        "doctor" | "report" => "diagnose",
        c => c,
    };
    let (mut out, mut on) = (String::new(), false);
    for l in HELP.lines() {
        if let Some(rest) = l.strip_prefix("  coderhelm ") {
            // `pause | resume` is one line for two commands.
            let named = rest.split("  ").next().unwrap_or("");
            let mut words = named.split_whitespace();
            on = words.next() == Some(cmd)
                || (words.next() == Some("|") && words.next() == Some(cmd));
        } else if !l.starts_with("     ") {
            on = false;
        }
        if on {
            out.push_str(l.strip_prefix("  ").unwrap_or(l));
            out.push('\n');
        }
    }
    (!out.is_empty()).then_some(out)
}

/// What an unknown command gets: the nearest one, and where the rest are.
pub fn unknown_command(cmd: &str) -> String {
    let near = crate::completion::COMMANDS
        .iter()
        .map(|(c, _)| (edits(cmd, c), *c))
        .filter(|(d, c)| *d <= 2.max(c.len() / 3))
        .min();
    match near {
        Some((_, c)) => format!("coderhelm: no command {cmd}. Did you mean: coderhelm {c}? All commands: coderhelm help"),
        None => format!("coderhelm: no command {cmd}. All commands: coderhelm help"),
    }
}

/// Edits between two words (a swap of two neighbours counts as one), for
/// "did you mean".
fn edits(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let mut d = vec![vec![0usize; b.len() + 1]; a.len() + 1];
    for (i, row) in d.iter_mut().enumerate() {
        row[0] = i;
    }
    for (j, cell) in d[0].iter_mut().enumerate() {
        *cell = j;
    }
    for i in 1..=a.len() {
        for j in 1..=b.len() {
            let cost = usize::from(a[i - 1] != b[j - 1]);
            let mut v = (d[i - 1][j] + 1)
                .min(d[i][j - 1] + 1)
                .min(d[i - 1][j - 1] + cost);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                v = v.min(d[i - 2][j - 2] + 1);
            }
            d[i][j] = v;
        }
    }
    d[a.len()][b.len()]
}

/// Whether a person can answer: there is a terminal (stdin, or the one
/// this process runs in when stdin is a pipe, as under `curl | sh`) and
/// `--yes` wasn't given. Otherwise every question takes its default.
/// A person can be asked: a terminal is there, `--yes` wasn't given and
/// this isn't CI (`CI` set, as GitHub Actions and most CI services do).
pub fn interactive(args: &[String]) -> bool {
    crate::term::available() && !args.iter().any(|a| a == "--yes" || a == "-y") && !ci()
}

fn ci() -> bool {
    std::env::var("CI").is_ok_and(|v| !v.is_empty() && v != "0" && !v.eq_ignore_ascii_case("false"))
}

fn stdin_is_tty() -> bool {
    // SAFETY: isatty on a standard descriptor has no preconditions.
    unsafe { libc::isatty(0) == 1 }
}

/// A line from the person: from stdin when it is the terminal, else from
/// the terminal itself.
pub(crate) fn ask(prompt: &str) -> String {
    print!("{prompt}");
    let _ = std::io::stdout().flush();
    let mut s = String::new();
    if stdin_is_tty() {
        let _ = std::io::stdin().lock().read_line(&mut s);
    } else if let Some(t) = crate::term::open_terminal() {
        let _ = std::io::BufReader::new(t).read_line(&mut s);
    }
    s.trim().to_string()
}

/// A question that only a typed yes answers with yes.
pub(crate) fn yes_to(prompt: &str) -> bool {
    let a = ask(prompt);
    a.eq_ignore_ascii_case("y") || a.eq_ignore_ascii_case("yes")
}

pub(crate) fn flag(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1).cloned())
}

fn machine_name() -> String {
    let out = if cfg!(target_os = "macos") {
        std::process::Command::new("/usr/sbin/scutil")
            .args(["--get", "ComputerName"])
            .output()
            .ok()
    } else {
        std::process::Command::new("hostname").output().ok()
    };
    out.map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "This machine".into())
}

fn os_user() -> String {
    std::env::var("USER").unwrap_or_else(|_| "user".into())
}

fn open_browser(url: &str) {
    // Headless machines and tests: the link is already printed.
    if std::env::var_os("CODERHELM_NO_BROWSER").is_some() {
        return;
    }
    let cmd = if cfg!(target_os = "macos") {
        "/usr/bin/open"
    } else {
        "xdg-open"
    };
    let _ = std::process::Command::new(cmd)
        .arg(url)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();
}

fn connect(api: &Api, cfg: &mut home::Config) -> Result<(), String> {
    let started = api
        .enrol_start(&EnrolStart {
            machine_name: cfg.machine_name.clone(),
            os_user: os_user(),
            os: preflight::os(),
            arch: preflight::arch().into(),
            runner_version: home::VERSION.into(),
            server: cfg.server(),
        })
        .map_err(|e| match e {
            ApiError::Net(_) => {
                "Can't reach CoderHelm. Behind a proxy? Run: coderhelm setup --proxy URL --ca PATH"
                    .to_string()
            }
            e => format!("CoderHelm refused to connect this machine ({}).", e.code()),
        })?;
    println!("Opening your browser to connect this machine to CoderHelm...");
    println!("Code: {}", started.match_code);
    println!(
        "If the browser doesn't open, go to: {}",
        started.verification_uri_complete
    );
    open_browser(&started.verification_uri_complete);
    let mut interval = started
        .interval_secs
        .max(runner_api::enrol::POLL_INTERVAL_SECS);
    let deadline = Instant::now() + Duration::from_secs(started.expires_in_secs.max(60));
    loop {
        std::thread::sleep(Duration::from_secs(interval));
        if Instant::now() > deadline {
            return Err("The code expired. Run coderhelm setup again.".into());
        }
        match api.enrol_token(&EnrolToken {
            device_code: started.device_code.clone(),
        }) {
            Ok(t) => {
                let same = crate::owner::settle(cfg, &t)?;
                cfg.connected_to = cfg.server();
                cfg.device_id = t.device_id.clone();
                cfg.signin_ended = false;
                cfg.team_id = t.team_id.clone();
                cfg.team_name = t.team_name.clone();
                cfg.person_name = t.person_name.clone();
                cfg.person_id = t.person_id.clone();
                api.keep(&t, || cfg.save().map_err(|e| e.to_string()))?;
                if same {
                    unit::start();
                }
                println!("Connected as {} ({}).", cfg.person_name, cfg.team_name);
                return Ok(());
            }
            Err(e) if e.is(ErrorCode::AuthorizationPending) => {}
            Err(e) if e.is(ErrorCode::SlowDown) => interval += 5,
            Err(e) if e.is(ErrorCode::AccessDenied) => {
                return Err("You said no on the consent page. Nothing was set up.".into())
            }
            Err(e) if e.is(ErrorCode::ExpiredToken) => {
                return Err("The code expired. Run coderhelm setup again.".into())
            }
            Err(e) if e.is(ErrorCode::NoGithubLink) => {
                return Err(Readiness::NoGithubLink.line().into())
            }
            Err(e) if e.transient() => {}
            Err(e) => {
                return Err(format!(
                    "CoderHelm refused to connect this machine ({}).",
                    e.code()
                ))
            }
        }
    }
}

fn kind_words(a: &claude::Auth) -> String {
    match a.kind {
        AuthKind::OrgPlan => format!(
            "signed in with a Claude {} seat",
            if a.plan.is_empty() {
                "Team or Enterprise"
            } else {
                &a.plan
            }
        ),
        AuthKind::PersonalPlan => format!("signed in with a personal Claude {} plan", a.plan),
        AuthKind::ApiKey => "signed in with an API key".into(),
        AuthKind::CloudProvider => "using a cloud provider".into(),
        AuthKind::Unknown => "signed in".into(),
    }
}

/// Which account runs use, for a sentence ("Runs here use a Claude Team
/// seat."). The plan's words only, never the account.
pub fn plan_words(a: &claude::Auth) -> String {
    match a.kind {
        AuthKind::OrgPlan if a.plan.is_empty() => "a Claude Team or Enterprise seat".into(),
        AuthKind::OrgPlan => format!("a Claude {} seat", a.plan),
        AuthKind::PersonalPlan if a.plan.is_empty() => "a personal Claude plan".into(),
        AuthKind::PersonalPlan => format!("a personal Claude {} plan", a.plan),
        AuthKind::ApiKey => "an API key".into(),
        AuthKind::CloudProvider => "a cloud provider".into(),
        AuthKind::Unknown => "your Claude sign-in".into(),
    }
}

fn claude_setup(interactive: bool) -> Result<claude::Auth, String> {
    let bin = claude::bin().ok_or_else(|| {
        format!(
            "{} Install it: {}",
            Readiness::ClaudeMissing.line(),
            preflight::fix_line(Readiness::ClaudeMissing)
        )
    })?;
    let version = claude::version(&bin).unwrap_or_default();
    let own = claude::auth_status(&bin, None);
    println!(
        "\nClaude Code {} found{}.",
        version.split_whitespace().next().unwrap_or("?"),
        if own.signed_in {
            format!(", {}", kind_words(&own))
        } else {
            String::new()
        }
    );
    if !runner_api::at_least(&version, preflight::MIN_CLAUDE) {
        println!(
            "Claude Code {version} is older than CoderHelm runs need ({}). Run: claude update",
            preflight::MIN_CLAUDE
        );
    }
    let again = format!(
        "{} Run: coderhelm claude-login",
        Readiness::ClaudeSignedOut.line()
    );
    let mut a = claude::auth_status(&bin, Some(&home::claude_dir()));
    if a.signed_in {
        println!("Runs here use {}.", plan_words(&a));
    } else {
        if !interactive {
            return Err(again);
        }
        // Runs keep their own Claude folder (CLAUDE_CONFIG_DIR), so the
        // person's hooks, plugins and history never run in them. Claude
        // Code keys its sign-in to that folder, and a sign-in can't be
        // shared between two folders (each refresh replaces the other's),
        // so the folder gets its own: one approval in the browser.
        if own.signed_in {
            println!("Runs get their own Claude sign-in, so yours is never touched.");
            println!("Approve it in your browser: if you're signed in to claude.ai there, it's one click.");
        } else {
            println!("Runs keep their own Claude settings, so your hooks, plugins and history stay yours.");
            println!("Sign in to Claude for them in your browser.");
        }
        match claude::login(&bin) {
            claude::Login::Done => {}
            claude::Login::Failed | claude::Login::NoTerminal => return Err(again),
        }
        a = claude::auth_status(&bin, Some(&home::claude_dir()));
        println!("Signed in. Runs here use {}.", plan_words(&a));
    }
    if preflight::personal(a.kind) {
        println!("You're on a personal Claude plan: turn off \"Help improve Claude\" in claude.ai, Settings, Privacy, so CoderHelm code isn't used for training.");
    }
    Ok(a)
}

pub fn setup(args: &[String]) -> i32 {
    use crate::setup_show::{self as show, step};
    let interactive = interactive(args);
    home::ensure().ok();
    for l in heal_path("setup") {
        println!("{l}");
    }
    let mut cfg = home::Config::load();
    if cfg.enrolled() && cfg.connected_to.is_empty() {
        // Before `--server` says another one.
        cfg.connected_to = cfg.server();
    }
    if let Some(s) = flag(args, "--server") {
        cfg.server = s.trim_end_matches('/').to_string();
    }
    if let Some(p) = flag(args, "--proxy") {
        cfg.proxy = p;
    }
    if let Some(ca) = flag(args, "--ca") {
        let p = std::path::Path::new(&ca);
        if !p.is_file() {
            eprintln!("Can't read the CA file {ca}.");
            return 1;
        }
        cfg.ca = std::fs::canonicalize(p)
            .map(|p| p.to_string_lossy().to_string())
            .unwrap_or(ca);
    }
    if cfg.machine_name.is_empty() {
        cfg.machine_name = machine_name();
    }
    // The person's own Claude Code folder, as this terminal has it: the
    // background service reads their MCP servers, plugins and settings
    // from it later without the shell's environment.
    cfg.claude_config_dir =
        home::PersonClaude::to_record(std::env::var("CLAUDE_CONFIG_DIR").ok().as_deref());
    if let Err(e) = cfg.save() {
        eprintln!("Can't write {}: {e}", home::config_file().display());
        return 1;
    }
    println!(
        "CoderHelm keeps its settings, repo copies and logs in {} (only you can read it).",
        crate::project::label(&home::root())
    );
    let api = match Api::new(&cfg) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}");
            return 1;
        }
    };
    show::say(&step(&format!(
        "Connect this machine to CoderHelm ({})",
        cfg.server()
    )));
    // A keychain that can't be read isn't "no sign-in": connecting again
    // would make a second machine.
    let signed_in = match keystore::try_get(keystore::REFRESH) {
        Ok(rt) => rt.is_some(),
        Err(why) => {
            eprintln!(
                "CoderHelm couldn't read its sign-in from your keychain: {why}. Unlock the keychain and run coderhelm setup again."
            );
            return 1;
        }
    };
    if !cfg.enrolled() || !signed_in || api.signed_out(&cfg.device_id) {
        if let Err(e) = connect(&api, &mut cfg) {
            eprintln!("{e}");
            return 1;
        }
    } else {
        println!("Connected as {} ({}).", cfg.person_name, cfg.team_name);
    }
    show::say(&step("Claude Code for runs"));
    if let Err(e) = claude_setup(interactive) {
        eprintln!("{e}");
        return 1;
    }

    // What runs here, in one screen: the clones found on this machine
    // ticked, and every choice with its default. Enter (or --yes, or no
    // terminal) takes them; saved to the person's record, the one Your
    // machine shows.
    show::say(&step("What runs here"));
    let picture = preflight::check(&TeamState::default(), &[]);
    let hello = PollRequest {
        protocol: PROTOCOL,
        runner_version: home::VERSION.into(),
        os: preflight::os(),
        claude: picture.claude.clone(),
        readiness: picture.readiness.clone(),
        disk_free_mb: picture.disk_free_mb,
        free_slots: 0,
        wait_secs: 0,
        ..Default::default()
    };
    let resp = api.poll(&cfg.device_id, &hello);
    let confirmed = resp
        .as_ref()
        .map(|r| r.person.projects.clone())
        .unwrap_or_default();
    let done = match crate::repos_cli::setup_screen(&api, &mut cfg, args, &confirmed) {
        Ok(Some(d)) => Some(d),
        // Left before Save (Escape, Ctrl-C): nothing saved, nothing
        // installed.
        Ok(None) => {
            println!(
                "This machine is connected; run coderhelm setup again to choose what runs here."
            );
            return 130;
        }
        Err(e) => {
            println!("\n{e}");
            None
        }
    };
    let repos: Vec<String> = done
        .as_ref()
        .map(|d| d.choices.repos.clone())
        .unwrap_or_else(|| cfg.repos.clone());
    show::say(&step("Checks on this machine"));
    let mut tools = preflight::toolchain();
    // A tool that gave no answer isn't "needs": it is said below.
    tools.extend(
        preflight::unchecked_tools()
            .into_iter()
            .map(|t| (t, String::new())),
    );
    let repo_needs: Vec<(String, Option<String>)> = repos
        .iter()
        .map(|r| {
            (
                r.clone(),
                preflight::repo_tool_missing(&home::clone_dir(r), &tools),
            )
        })
        .collect();
    let p = preflight::check(&TeamState::default(), &repos);
    for l in show::check_lines(&p, &repo_needs) {
        show::say(&l);
    }
    for l in crate::unknown::lines(&p.unchecked) {
        println!("Couldn't check: {l}");
    }
    crate::completion::install();

    // Only once CoderHelm answered: the tools need it.
    if done.is_some() {
        show::say(&step("Your own Claude Code"));
        crate::my_mcp::setup_step(interactive, crate::repos_cli::plain_flag(args));
    }

    let bin = service_bin();
    let since = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let service = std::env::var("CODERHELM_NO_UNIT").is_err();
    show::say(&step("The background service"));
    let mut report = None;
    if service {
        for l in show::service_lines(preflight::os()) {
            println!("{l}");
        }
        if let Err(e) = unit::install(&bin) {
            eprintln!("{e}");
            return 1;
        }
        let file = if cfg!(target_os = "macos") {
            unit::plist_path()
        } else {
            unit::systemd_path()
        };
        println!("Installed {}.", crate::project::label(&file));
        match show::service_pid() {
            Some(pid) => println!("Started: the service is running as process {pid}."),
            None => println!("Started; it hasn't come up yet."),
        }
        print!("Waiting for its first report to CoderHelm...");
        let _ = std::io::Write::flush(&mut std::io::stdout());
        report = first_report(&since, Duration::from_secs(20));
        match &report {
            Some(s) => println!(" reported at {}.", s.at),
            None => println!(" no report yet (it can take a minute)."),
        }
    } else {
        println!("Skipped: CODERHELM_NO_UNIT is set, so no background service was installed.");
    }

    // The macOS folders the clones sit in: the service reads each now,
    // while the person is here to answer macOS (crate::folder_access).
    // The clones as saved by the setup screen, read back from CoderHelm.
    let saved = api.poll(&cfg.device_id, &hello);
    let clones = saved
        .as_ref()
        .or(resp.as_ref())
        .map(|r| crate::folder_access::clones(&r.person))
        .unwrap_or_default();
    let folders = if cfg!(target_os = "macos") {
        crate::folder_access::folders_of(&clones, &crate::project::person_home())
    } else {
        Vec::new()
    };
    if !folders.is_empty() {
        show::say(&step("Folder access"));
        folder_access_now(&folders, service);
    }

    // The first notification while the person is here, so the OS asks to
    // allow them now rather than when a run needs them.
    let notify = done
        .as_ref()
        .is_none_or(|d| d.choices.notifications && !d.asked_os);
    if notify && std::env::var("CODERHELM_NOTIFY").as_deref() != Ok("off") {
        show::say(&step("Notifications"));
        if matches!(crate::notify::tool(), crate::notify::Tool::Helper(_)) {
            // macOS's own prompt, asked from this terminal while the
            // person looks, and its answer read back.
            let mut out = std::io::stdout();
            crate::permission::walk(&mut crate::permission::Real, interactive, &mut out);
        } else {
            println!("{}", crate::notify::first_run());
        }
    }
    show::say(&step("Summary"));
    if let Some(d) = &done {
        print!(
            "{}",
            crate::repos_cli::summary(&d.choices, &d.link, crate::repos_cli::machine_word())
        );
    }
    // The server's verdict, as Your machine shows it.
    let last = daemon::read_status()
        .filter(|s| s.at.as_str() >= since.as_str())
        .or(report);
    println!(
        "{}",
        show::final_line(last.as_ref(), service, crate::repos_cli::machine_word())
    );
    if !service || last.as_ref().is_some_and(|s| !s.readiness.is_empty()) {
        println!("Check again any time: coderhelm status");
    }
    println!("Stop taking tickets: coderhelm pause. Remove everything: coderhelm uninstall.");
    if service && interactive {
        if ask("Watch your tickets here now? [Y/n] ")
            .trim()
            .eq_ignore_ascii_case("n")
        {
            println!("{}", show::WATCH_LINE);
        } else {
            return crate::runs::cmd_watch(&[]);
        }
    } else {
        println!("{}", show::WATCH_LINE);
    }
    0
}

/// Asks the service to read `folders` while the person is here, and says
/// what macOS answered (setup and fix).
pub(crate) fn folder_access_now(folders: &[&str], service: bool) {
    if !service {
        println!(
            "Your clones are in {}: the service reads them once it runs. Then: coderhelm fix",
            folders.join(", ")
        );
        return;
    }
    println!(
        "Your clones are in {}. macOS asks once whether the CoderHelm service may read {}: click Allow, so a run never waits on that question.",
        folders.join(", "),
        if folders.len() == 1 { "it" } else { "them" }
    );
    crate::folder_access::request(folders);
    let got = crate::folder_access::wait_for(folders, crate::folder_access::ANSWER_LIMIT);
    for a in &got {
        println!("{}", crate::folder_access::line(a));
    }
}

/// The verdict's fix as one line, or none when ready.
pub(crate) fn fix_words(v: &runner_api::verdict::Verdict) -> Option<String> {
    match (v.fix.as_str(), v.fix_command.as_str()) {
        ("", _) => None,
        (f, "") => Some(format!("Fix: {f}")),
        (f, c) => Some(format!("Fix: {f} Run: {c}")),
    }
}

/// How old a report may be before it is said with its age: the agent
/// writes one after every poll (at most 25 seconds apart, more under load).
const STALE_SECS: i64 = 180;

/// The machine's state in a few words, from the agent's last report; a
/// report older than a few minutes is said with its age, never as "now".
pub(crate) fn state_words(s: Option<&daemon::Status>) -> String {
    state_words_at(s, chrono::Utc::now())
}

pub(crate) fn state_words_at(
    s: Option<&daemon::Status>,
    now: chrono::DateTime<chrono::Utc>,
) -> String {
    let words = state_now(s);
    let Some(s) = s else {
        return words;
    };
    let age = chrono::DateTime::parse_from_rfc3339(&s.at)
        .map(|at| (now - at.with_timezone(&chrono::Utc)).num_seconds());
    match age {
        Ok(a) if a > STALE_SECS => format!(
            "Last heard from the CoderHelm agent {} ago, so it may have stopped (it said then: {words}). Run coderhelm diagnose",
            age_words(a)
        ),
        Ok(_) => words,
        Err(_) => format!("{words} (the report's time doesn't read, so it may be old)"),
    }
}

fn age_words(secs: i64) -> String {
    match secs {
        s if s < 3600 => format!("{} minutes", s / 60),
        s if s < 2 * 86_400 => format!("{} hours", s / 3600),
        s => format!("{} days", s / 86_400),
    }
}

fn state_now(s: Option<&daemon::Status>) -> String {
    match s {
        None => "Not running (the CoderHelm agent hasn't reported yet)".to_string(),
        Some(s) if !s.connected => "Can't reach CoderHelm".into(),
        Some(s) if s.paused || s.team_paused => "Paused".into(),
        Some(s) if !s.readiness.is_empty() => format!("Not ready: {}", s.readiness[0].line()),
        Some(_) => "Ready".into(),
    }
}

/// The agent's first report after `since` (RFC 3339, seconds), waiting at
/// most `limit` for it.
fn first_report(since: &str, limit: Duration) -> Option<daemon::Status> {
    let until = Instant::now() + limit;
    loop {
        if let Some(s) = daemon::read_status().filter(|s| !s.starting && s.at.as_str() >= since) {
            return Some(s);
        }
        if Instant::now() > until {
            return None;
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

pub fn status() -> i32 {
    // Fixed first, said last: the first line stays the machine's state.
    let fixed = heal_path("status");
    let cfg = match home::Config::try_load() {
        Ok(c) => c,
        Err(why) => {
            // Not "not set up": the file is there and didn't read.
            println!(
                "CoderHelm couldn't read its settings: {why}. A running CoderHelm keeps the settings it last read. To write them again: coderhelm setup"
            );
            return 1;
        }
    };
    if !cfg.enrolled() {
        println!("{}", cfg.not_connected("Not set up. Run: coderhelm setup"));
        for l in &fixed {
            println!("{l}");
        }
        return 1;
    }
    let s = match daemon::try_read_status() {
        Ok(s) => s,
        Err(why) => {
            println!(
                "CoderHelm couldn't read the agent's last report: {why}. Run coderhelm diagnose"
            );
            None
        }
    };
    // Collected first: a terminal gets them in the runner's look, anything
    // else as plain lines.
    let mut out: Vec<String> = Vec::new();
    macro_rules! say {
        ($($t:tt)*) => { out.push(format!($($t)*)) };
    }
    // The first line is the same answer Your machine gives, in its words.
    let v = crate::follow::machine_verdict(s.as_ref(), chrono::Utc::now().timestamp());
    say!("{}", v.headline);
    if let Some(f) = fix_words(&v) {
        say!("{f}");
    }
    if s.as_ref().is_some_and(|s| s.starting) {
        say!("The CoderHelm service just started; this is its last report until its first checks finish, within a minute or two.");
    }
    // A report that is old, or whose time doesn't read, is said as such.
    let said = state_words(s.as_ref());
    if said != state_now(s.as_ref()) {
        say!("{said}");
    }
    say!("Machine: {} · {}", cfg.machine_name, cfg.team_name);
    if let Some(bin) = claude::bin() {
        match claude::try_auth_status(&bin, Some(&home::claude_dir())) {
            Ok(a) if a.signed_in => say!("Claude: runs use {}", plan_words(&a)),
            Ok(_) => say!("Claude: signed out for runs. Run: coderhelm claude-login"),
            Err(why) => say!(
                "Claude: couldn't check the sign-in for runs ({why}). Try again, or run: claude auth status"
            ),
        }
    }
    if let Some(s) = &s {
        for l in crate::unknown::lines(&s.unchecked) {
            say!("Couldn't check: {l}");
        }
        for l in &s.servers_off {
            say!("{l}");
        }
    }
    for l in crate::own_mcp::approval_lines(&crate::own_mcp::approvals()) {
        say!("{l}");
    }
    if let Some(s) = s {
        for r in &s.runs {
            let task = if r.task.is_empty() {
                String::new()
            } else {
                format!(" · plan task {}", r.task)
            };
            say!("Now: {}{} · {} minutes", r.ticket_key, task, r.minutes);
        }
        if !s.repos.is_empty() {
            let parts: Vec<String> = s
                .repos
                .iter()
                .map(|r| {
                    let name = r.repo.rsplit('/').next().unwrap_or(&r.repo);
                    if r.ready {
                        format!("{name} (ready)")
                    } else {
                        format!("{name} (needs {})", r.tool)
                    }
                })
                .collect();
            say!("Repos: {}", parts.join(", "));
        }
    }
    say!("Runs: coderhelm runs · a run's log: coderhelm logs <ticket> · live: coderhelm watch");
    for l in &fixed {
        say!("{l}");
    }
    let p = crate::style::Paint::stdout();
    if p.attrs {
        let (tone, _, _) = crate::view::machine_state(
            daemon::read_status().as_ref(),
            chrono::Utc::now().timestamp(),
        );
        let page = crate::view::status_page(tone, &out, crate::style::columns(100), &p);
        crate::style::print(&page, &p);
    } else {
        for l in &out {
            println!("{l}");
        }
    }
    0
}

pub fn pause(on: bool) -> i32 {
    // Not connected: nothing takes tickets here, so there is nothing to
    // pause, and no ticket goes anywhere because of it.
    let cfg = home::Config::load();
    if !cfg.enrolled() {
        eprintln!("{}", cfg.not_connected("Not set up. Run: coderhelm setup"));
        return 1;
    }
    home::ensure().ok();
    if on {
        let _ = home::write_private(&home::pause_flag(), b"paused");
        println!("Paused. New tickets run in CoderHelm's cloud.");
    } else {
        home::remove(&home::pause_flag());
        println!("Taking tickets again.");
    }
    0
}

pub fn start(args: &[String]) -> i32 {
    let Some(t) = args.first().filter(|a| !a.starts_with('-')) else {
        eprintln!("Which ticket? coderhelm start SHOP-412");
        return 1;
    };
    if args.iter().any(|a| a == "--from-here") {
        let here = std::env::current_dir().unwrap_or_default();
        let ok = crate::handover::cmd_from_here(t, &here, interactive(args));
        if ok != 0 {
            return ok;
        }
    }
    // A ticket that waits here only needs the yes; any other is started.
    let waits = crate::runs::list()
        .iter()
        .any(|e| e.state == "awaiting_start" && e.ticket.eq_ignore_ascii_case(t));
    let remote = crate::steer_cli::remote_of(&home::Config::load());
    let (Some(r), false) = (remote, waits) else {
        println!("{}", say_yes(t));
        return 0;
    };
    match r.start(t) {
        Ok(a) => {
            // The yes for its offer, for who asks before each start.
            say_yes(t);
            println!("{}", a.said);
            0
        }
        Err(why) => {
            eprintln!("{why}");
            5
        }
    }
}

fn yes_file(ticket: &str) -> std::path::PathBuf {
    home::state_dir()
        .join("start")
        .join(crate::notify::key(ticket))
}

/// The person's yes to a ticket that waits to start here; answers what
/// happens next.
pub fn say_yes(ticket: &str) -> String {
    keep_yes(ticket).unwrap_or_else(|why| why)
}

/// [`say_yes`], with an error when the yes couldn't be kept.
pub fn keep_yes(ticket: &str) -> Result<String, String> {
    let f = yes_file(ticket);
    if let Some(dir) = f.parent() {
        let _ = home::private_dir(dir);
    }
    match home::write_private(&f, b"yes") {
        Ok(()) => Ok(format!(
            "Starting {} here when CoderHelm offers it again.",
            crate::notify::key(ticket)
        )),
        Err(e) => Err(format!("The yes couldn't be kept on this machine: {e}")),
    }
}

/// Whether the person said yes to it and it hasn't started yet.
pub fn yes_given(ticket: &str) -> bool {
    yes_file(ticket).exists()
}

pub fn logs() -> i32 {
    let lines = log::recent(24);
    if lines.is_empty() {
        println!("No runner log yet. One run's log: coderhelm logs <ticket>");
    }
    for l in lines {
        println!("{l}");
    }
    0
}

pub fn claude_login() -> i32 {
    let Some(bin) = claude::bin() else {
        eprintln!("{}", Readiness::ClaudeMissing.line());
        return 1;
    };
    home::ensure().ok();
    match claude::login(&bin) {
        claude::Login::Done => {
            let a = claude::auth_status(&bin, Some(&home::claude_dir()));
            println!("Signed in. Runs here use {}.", plan_words(&a));
            0
        }
        claude::Login::Failed => {
            eprintln!("{}", Readiness::ClaudeSignedOut.line());
            1
        }
        claude::Login::NoTerminal => {
            eprintln!("Claude signs in on a terminal: run coderhelm claude-login in one.");
            1
        }
    }
}

pub fn update_cmd(args: &[String]) -> i32 {
    if args.iter().any(|a| a == "--rollback") {
        return match update::rollback() {
            Ok(()) => {
                unit::restart();
                println!("Back on the previous version.");
                if let Some(next) = update::after_rollback() {
                    println!("{next}");
                }
                0
            }
            Err(e) => {
                eprintln!("{e}");
                1
            }
        };
    }
    if daemon::read_status().is_some_and(|s| !s.runs.is_empty()) {
        println!("A run is going; CoderHelm updates between runs by itself.");
        return 0;
    }
    // The agent of an older version (background priority) is written and
    // loaded again; launchd keeps its loaded copy through a restart.
    let refresh = |updated: bool| {
        if std::env::var_os("CODERHELM_NO_UNIT").is_some() {
            return;
        }
        match unit::refresh(&service_bin(), updated) {
            Ok(true) => println!("The background service now runs at normal priority."),
            Ok(false) => {}
            Err(e) => eprintln!("{e}"),
        }
    };
    let target = update::target_bin().ok();
    let left = update::left_behind();
    let code = match update::update_now(update::By::Person) {
        // Nothing else either: what follows changes other copies on PATH.
        Err(e) if e == update::BUSY => {
            eprintln!("{e}");
            return 1;
        }
        Ok(Some(tag)) => {
            refresh(true);
            match &target {
                Some(t) => println!("Updated to {tag}, at {}.", t.display()),
                None => println!("Updated to {tag}."),
            }
            if left.is_some() && left == update::tag_version(&tag) {
                println!("This machine went back from that version before; it is installed again because you asked. To go back once more: coderhelm update --rollback");
            }
            0
        }
        Ok(None) => {
            refresh(false);
            let v = target
                .as_deref()
                .map(update::version_of)
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| home::VERSION.to_string());
            println!("Up to date ({v}).");
            0
        }
        Err(e) => {
            eprintln!("{e}");
            1
        }
    };
    // Every other copy of the runner on PATH becomes a link to the one the
    // service runs, so the next command typed is the updated one.
    if let Some((place, done)) = crate::onpath::relink_here() {
        for r in &done {
            println!("{}", r.line(&place));
        }
    }
    let me = std::env::current_exe().ok();
    if let (Some(me), Some(t)) = (&me, &target) {
        let canon = |p: &std::path::Path| std::fs::canonicalize(p).ok();
        if canon(me) != canon(t) && me.exists() {
            println!(
                "This coderhelm ({}) isn't the installed one; updates go to {}, which the background service runs.",
                me.display(),
                t.display()
            );
        }
    }
    code
}

/// The runner the background service is set up to run: the install's
/// (`~/.coderhelm/bin/coderhelm`) when there is one, whichever copy ran
/// the command; otherwise this one.
fn service_bin() -> String {
    update::target_bin()
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_default()
}

/// The codes this machine can check again by itself, with no team setting
/// it doesn't hold (`preflight::check`); the others are the server's word
/// (`coderhelm fix` shows them with their fix).
fn checkable_here(code: Readiness) -> bool {
    matches!(
        code,
        Readiness::ClaudeMissing
            | Readiness::ClaudeSignedOut
            | Readiness::SandboxUnavailable
            | Readiness::DiskLow
            | Readiness::DiskNotEncrypted
            | Readiness::RunningAsRoot
    )
}

/// What `coderhelm fix` says, from what the agent last reported to
/// CoderHelm (`reported`, what the dashboard shows) and what this machine
/// finds now (`here`): the lines, and whether the agent should check again
/// at once. "Nothing to fix" only when both are clear; a check that
/// couldn't be made is said apart, and holds nothing back.
pub fn fix_lines(reported: &[Readiness], here: &preflight::Picture) -> (Vec<String>, bool) {
    let mut lines: Vec<String> = crate::unknown::lines(&here.unchecked)
        .into_iter()
        .map(|l| format!("Couldn't check: {l}"))
        .collect();
    let unchecked = lines.len();
    let mut recheck = false;
    for code in &here.readiness {
        lines.push(format!(
            "{} Fix: {}",
            code.line(),
            preflight::fix_line(*code)
        ));
    }
    let disk_unchecked = here
        .unchecked
        .iter()
        .any(|u| u.check == crate::unknown::Check::DiskEncryption);
    for code in reported.iter().filter(|c| !here.readiness.contains(c)) {
        if *code == Readiness::DiskNotEncrypted && disk_unchecked {
            lines.push(format!(
                "CoderHelm last heard: {} Checked again here: couldn't tell (above).",
                code.line()
            ));
        } else if checkable_here(*code) {
            let what = match code {
                Readiness::DiskNotEncrypted => "disk encryption is on",
                _ => "it passes",
            };
            lines.push(format!(
                "CoderHelm last heard: {} Checked again here: {what}. The CoderHelm agent checks again now and tells CoderHelm.",
                code.line()
            ));
            recheck = true;
        } else {
            lines.push(format!(
                "CoderHelm says: {} Fix: {}",
                code.line(),
                preflight::fix_line(*code)
            ));
        }
    }
    for r in here.repos.iter().filter(|r| !r.ready) {
        lines.push(format!("{} needs {}.", r.repo, r.tool));
    }
    if lines.len() == unchecked {
        lines.push(if unchecked == 0 {
            "Nothing to fix.".into()
        } else {
            "Nothing else to fix.".into()
        });
    }
    (lines, recheck)
}

pub fn fix() -> i32 {
    let cfg = home::Config::load();
    if !cfg.enrolled() {
        println!("{}", cfg.not_connected("Not set up. Run: coderhelm setup"));
        return 1;
    }
    // The answer Your machine and `coderhelm status` give: fix that first.
    let status = daemon::read_status();
    let v = crate::follow::machine_verdict(status.as_ref(), chrono::Utc::now().timestamp());
    let ask_run =
        |what: &str| interactive(&[]) && ask(&format!("{what} [y/N] ")).eq_ignore_ascii_case("y");
    println!("{}", v.headline);
    if let Some(f) = fix_words(&v) {
        println!("{f}");
    }
    use runner_api::verdict::VerdictReason as C;
    match v.code {
        C::ServiceStopped => {
            if std::env::var("CODERHELM_NO_UNIT").is_ok() {
                println!("Start it with: coderhelm daemon");
            } else if ask_run("Start the CoderHelm service now?") {
                match unit::install(&service_bin()) {
                    Ok(()) => println!("Started. Check in a minute: coderhelm status"),
                    Err(e) => eprintln!("{e}"),
                }
            }
        }
        C::Paused if ask_run("Resume now?") => {
            pause(false);
        }
        C::PersonOff if ask_run("Turn it on now?") => {
            crate::repos_cli::settings(&["set".into(), "run-here".into(), "on".into()]);
        }
        _ => {}
    }
    // Folders a clone sits in that the service can't read yet: asked
    // again while the person is here (crate::folder_access).
    let seen = crate::folder_access::load();
    let folders = seen.missing();
    if !folders.is_empty() {
        folder_access_now(
            &folders,
            unit::plist_path().is_file() || unit::systemd_path().is_file(),
        );
    }
    // What the agent last told CoderHelm: the dashboard's "Not ready" is
    // this list, so fix answers it too. Checked with the team's last rules
    // (FileVault, versions, sign-in kinds), and the disk encryption check
    // whenever the agent reported it or couldn't make it.
    let reported = status
        .as_ref()
        .map(|s| s.readiness.clone())
        .unwrap_or_default();
    let mut team = status
        .as_ref()
        .map(|s| s.team_state.clone())
        .unwrap_or_default();
    if reported.contains(&Readiness::DiskNotEncrypted)
        || status.as_ref().is_some_and(|s| {
            s.unchecked
                .iter()
                .any(|u| u.check == crate::unknown::Check::DiskEncryption)
        })
    {
        team.require_disk_encryption = true;
    }
    let p = preflight::check(&team, &cfg.repos);
    let (lines, recheck) = fix_lines(&reported, &p);
    let ready = v.state == runner_api::verdict::VerdictState::Ready;
    let said = v
        .readiness
        .map(|r| format!("{} Fix: {}", r.line(), preflight::fix_line(r)));
    for l in &lines {
        // The verdict's own reason is already said above; "Nothing to
        // fix" only when the verdict is ready and every folder reads.
        if said.as_deref() == Some(l.as_str())
            || ((!ready || !folders.is_empty())
                && (l == "Nothing to fix." || l == "Nothing else to fix."))
        {
            continue;
        }
        println!("{l}");
    }
    if recheck {
        daemon::ask_recheck();
    }
    for code in &p.readiness {
        if preflight::fix_is_safe(*code) && ask_run(&format!("{} Run the fix now?", code.line())) {
            match code {
                Readiness::ClaudeSignedOut | Readiness::ClaudePlanNotAllowed => {
                    claude_login();
                }
                Readiness::ClaudeTooOld => {
                    if let Some(b) = claude::bin() {
                        let _ = std::process::Command::new(b).arg("update").status();
                    }
                }
                Readiness::RunnerTooOld => {
                    update_cmd(&[]);
                }
                _ => {}
            }
        }
    }
    0
}

/// The line the installer adds to shell startup files (scripts/runner/
/// install.sh, modify_path).
pub use crate::onpath::PATH_LINE;

/// Makes sure `coderhelm` runs by name in this terminal and new ones
/// (crate::onpath); the lines that say what it changed or what is still
/// missing.
fn heal_path(when: &str) -> Vec<String> {
    crate::onpath::heal(when)
        .map(|(place, r)| r.lines(&place))
        .unwrap_or_default()
}

/// `text` without the installer's PATH line (and the blank line it added
/// before it); None when it has none.
fn without_path_line(text: &str) -> Option<String> {
    if !text.lines().any(|l| l == PATH_LINE) {
        return None;
    }
    let lines: Vec<&str> = text.lines().collect();
    let mut out = String::new();
    for (i, l) in lines.iter().enumerate() {
        if *l == PATH_LINE || (l.is_empty() && lines.get(i + 1) == Some(&PATH_LINE)) {
            continue;
        }
        out.push_str(l);
        out.push('\n');
    }
    Some(out)
}

/// Takes the installer's PATH lines out of the person's startup files, as
/// `rustup self uninstall` does.
fn remove_path_lines() {
    let h = home::user_home();
    if home::root() != h.join(".coderhelm") {
        return;
    }
    let zdot = std::env::var_os("ZDOTDIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| h.clone());
    for f in [
        h.join(".profile"),
        h.join(".bash_profile"),
        h.join(".bashrc"),
        zdot.join(".zshenv"),
    ] {
        if let Some(kept) = std::fs::read_to_string(&f)
            .ok()
            .and_then(|t| without_path_line(&t))
        {
            let _ = std::fs::write(&f, kept);
        }
    }
    let fish = std::env::var_os("XDG_CONFIG_HOME")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| h.join(".config"))
        .join("fish/conf.d/coderhelm.fish");
    if std::fs::read_to_string(&fish).is_ok_and(|t| t.ends_with("# coderhelm\n")) {
        home::remove(&fish);
    }
}

/// Lists the copies people took over, whatever is in them, and answers
/// whether they may be deleted: `yes` said so already, or `ask` does.
fn copies_may_go(copies: &[PathBuf], yes: bool, ask: impl FnOnce() -> bool) -> bool {
    if copies.is_empty() {
        return true;
    }
    println!("You took these over. Your work in them may be only here:");
    for p in copies {
        println!("  {}", p.display());
    }
    if yes || ask() {
        return true;
    }
    println!("Nothing was changed. Give them back, or copy what you need out of those folders first. To delete them too: coderhelm uninstall --yes");
    false
}

pub fn uninstall(args: &[String]) -> i32 {
    // A development build never uninstalls the person's real CoderHelm
    // (its folder, login item, PATH lines): only a throwaway home.
    if let Err(why) = home::guard_dev("coderhelm uninstall", true) {
        eprintln!("{why}.");
        return 1;
    }
    // Before anything is touched: a person's work in a copy they took over
    // may be nowhere else.
    let yes = args.iter().any(|a| a == "--yes" || a == "-y");
    let asked = || interactive(args) && ask("Delete them too? [y/N] ").eq_ignore_ascii_case("y");
    if !copies_may_go(&crate::handover::copies(), yes, asked) {
        return 1;
    }
    unit::uninstall();
    if let Some(place) = crate::onpath::Place::here() {
        for l in crate::onpath::remove_links(&place) {
            println!("Removed the link {}.", l.display());
        }
    }
    remove_path_lines();
    crate::completion::uninstall();
    // Its command goes with CoderHelm; an entry of the person's stays.
    let claude = home::PersonClaude::current().json;
    if crate::my_mcp::there(&claude) == Some(crate::my_mcp::There::Ours) {
        match crate::my_mcp::disconnect() {
            Ok(t) => println!("{t}"),
            Err(t) => println!(
                "{t} Take them out yourself: claude mcp remove {}",
                crate::my_mcp::NAME
            ),
        }
    }
    let cfg = home::Config::load();
    // Tell CoderHelm the machine is gone, so no work waits for it: tried
    // again a few times while the network or server is briefly away. When
    // it still can't be said, CoderHelm treats a machine it hasn't heard
    // from in a week as gone on its own.
    let told = !cfg.enrolled()
        || Api::new(&cfg)
            .ok()
            .is_some_and(|api| signed_out(|| api.signout(&cfg.device_id), 3));
    wipe::wipe("uninstall", true);
    println!("This machine no longer takes tickets. Repo copies and CoderHelm's Claude folder were deleted.");
    if !told {
        println!("{}", not_told_line(runner_api::machines::MACHINE_GONE_DAYS));
    }
    0
}

/// Signs out, trying again (up to `tries` in all, a few seconds apart)
/// while the failure is one that passes (network, 5xx, rate limits).
fn signed_out(mut once: impl FnMut() -> Result<(), crate::api::ApiError>, tries: u32) -> bool {
    for i in 1..=tries {
        match once() {
            Ok(()) => return true,
            Err(e) if e.transient() && i < tries => {
                std::thread::sleep(std::time::Duration::from_secs(2 * u64::from(i)));
            }
            Err(e) => {
                log::event("signout_failed", &[("error", &e.code())]);
                return false;
            }
        }
    }
    false
}

/// What `coderhelm uninstall` says when CoderHelm couldn't be told: what
/// CoderHelm does on its own, nothing for the person to do.
fn not_told_line(days: i64) -> String {
    format!(
        "CoderHelm couldn't be reached to hear that this machine is gone. It treats a machine it hasn't heard from in {days} days as gone on its own, and no work waits for it after that."
    )
}

pub fn diagnose(args: &[String]) -> i32 {
    crate::diagnose::run(args.iter().any(|a| a == "--save-only"))
}

/// `coderhelm notify test`: one notification of each kind, as this machine
/// shows them, and what shows them (before a release: check each one
/// appears, then use Send a test in Settings, Notifications for a click).
/// `coderhelm notifications [test | fix]`: whether macOS shows CoderHelm's
/// notifications; one sent now; the prompt-or-settings steps.
pub fn notifications_cmd(rest: &[String]) -> i32 {
    use crate::permission::{self, Permission};
    let sub = rest.first().map(String::as_str).unwrap_or("");
    match sub {
        "" | "status" => {
            let p = permission::check();
            for l in permission::status_lines(p, &crate::notify::tool()) {
                println!("{l}");
            }
            i32::from(matches!(p, Some(Permission::Denied | Permission::NotAsked)))
        }
        "test" => {
            let (title, body) = runner_api::notify::words("test", "");
            match crate::notify::deliver(&title, &body, "") {
                Ok(via) => {
                    println!("Shown: {title} (through {via}).");
                    0
                }
                Err(why) => {
                    println!("Not shown: {why}");
                    if matches!(crate::notify::tool(), crate::notify::Tool::Helper(_)) {
                        println!("Turn them on: coderhelm notifications fix");
                    }
                    1
                }
            }
        }
        "fix" => {
            if !matches!(crate::notify::tool(), crate::notify::Tool::Helper(_)) {
                for l in permission::status_lines(None, &crate::notify::tool()) {
                    println!("{l}");
                }
                return 0;
            }
            let mut out = std::io::stdout();
            let p = permission::walk(&mut permission::Real, interactive(rest), &mut out);
            i32::from(p != Some(Permission::Allowed))
        }
        other => {
            eprintln!(
                "coderhelm notifications: no {other}. Use: coderhelm notifications [test | fix]"
            );
            2
        }
    }
}

pub fn notify_cmd(rest: &[String]) -> i32 {
    if rest.first().map(String::as_str) != Some("test") {
        println!("Run: coderhelm notify test");
        return 2;
    }
    let t = crate::notify::tool();
    println!(
        "Notifications show with {}{}.",
        t.name(),
        if t.clickable() {
            "; a click opens the run"
        } else {
            "; a click opens nothing (install terminal-notifier for that)"
        }
    );
    let mut failed = 0;
    for k in runner_api::notify::KINDS {
        let (title, body) = runner_api::notify::words(k, "ACME-412");
        match crate::notify::show(&title, &body, "") {
            Ok(()) => println!("  shown: {title}"),
            Err(why) => {
                failed += 1;
                println!("  not shown: {title} ({why})");
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(400));
    }
    let h = crate::notify::health();
    if !h.ok {
        println!("{}", h.reason);
    }
    println!("For a click, press Send a test next to Desktop in Settings, Notifications.");
    i32::from(failed > 0)
}

// ── Your own dev database ──────────────────────────────────────────────

/// Reads a line without echoing it (a password).
fn ask_hidden(prompt: &str) -> String {
    print!("{prompt}");
    let _ = std::io::stdout().flush();
    // SAFETY: termios calls on stdin with a zeroed struct they fill.
    let mut old: libc::termios = unsafe { std::mem::zeroed() };
    let tty = unsafe { libc::tcgetattr(0, &mut old) } == 0;
    if tty {
        let mut quiet = old;
        quiet.c_lflag &= !libc::ECHO;
        // SAFETY: as above.
        unsafe { libc::tcsetattr(0, libc::TCSANOW, &quiet) };
    }
    let mut s = String::new();
    let _ = std::io::stdin().lock().read_line(&mut s);
    if tty {
        // SAFETY: restores what tcgetattr read.
        unsafe { libc::tcsetattr(0, libc::TCSANOW, &old) };
        println!();
    }
    s.trim_end_matches(['\r', '\n']).to_string()
}

/// `coderhelm data add | show | test | remove`: the person's own dev
/// database, kept in this machine's keychain. Never sent to CoderHelm.
pub fn data(args: &[String]) -> i32 {
    use crate::mydb::{self, Connection, Keychain, Tls};
    use runner_api::data::Engine;
    match args.first().map(String::as_str) {
        Some("add") => {
            if !interactive(args) {
                eprintln!("coderhelm data add asks for the connection in a terminal.");
                return 2;
            }
            println!("Your own dev database, for runs on this machine.");
            println!("It is kept in this machine's keychain. It is never sent to CoderHelm, and Claude never sees it.");
            let engine = loop {
                let e = ask("Engine (postgres or mysql) [postgres]: ");
                match Engine::parse(if e.is_empty() { "postgres" } else { &e }) {
                    Some(e) => break e,
                    None => println!("Postgres or MySQL."),
                }
            };
            let host = {
                let h = ask("Host [localhost]: ");
                if h.is_empty() {
                    "localhost".to_string()
                } else {
                    h
                }
            };
            let port = {
                let p = ask(&format!("Port [{}]: ", engine.default_port()));
                p.parse().unwrap_or(engine.default_port())
            };
            let database = ask("Database: ");
            let user = ask("User (a read-only one is best): ");
            let password = ask_hidden("Password: ");
            let tls = if host == "localhost" || host == "127.0.0.1" || host == "::1" {
                Tls::Disable
            } else {
                Tls::Require
            };
            let hide: Vec<String> =
                ask("Extra fields to hide, comma separated (your team's are always hidden) []: ")
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
            if database.is_empty() || user.is_empty() {
                eprintln!("A database and a user are needed. Nothing was saved.");
                return 2;
            }
            let c = Connection {
                engine,
                host,
                port,
                database,
                user,
                password,
                tls,
                hide,
            };
            match mydb::save(&Keychain, &c) {
                Ok(()) => {
                    println!("Saved: {}.", c.line());
                    println!("Turn on \"My own dev database\" for this machine in CoderHelm, under Your machine, Settings. Your team's host rules are checked before every query.");
                    0
                }
                Err(e) => {
                    eprintln!("The keychain didn't take it: {e}");
                    1
                }
            }
        }
        Some("show") => match mydb::load(&Keychain) {
            Ok(Some(c)) => {
                println!("{}", c.line());
                0
            }
            Ok(None) => {
                println!("No dev database on this machine. Add one with: coderhelm data add");
                0
            }
            Err(why) => {
                println!("CoderHelm couldn't read the dev database's connection: {why}. Unlock your keychain and try again.");
                1
            }
        },
        Some("test") => {
            let c = match mydb::load(&Keychain) {
                Ok(Some(c)) => c,
                Ok(None) => {
                    println!("No dev database on this machine. Add one with: coderhelm data add");
                    return 1;
                }
                Err(why) => {
                    println!("CoderHelm couldn't read the dev database's connection: {why}. Unlock your keychain and try again.");
                    return 1;
                }
            };
            use crate::mydb::{Opener, Resolver};
            let r = match mydb::SystemResolver.resolve(&c.host) {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("{e}");
                    return 1;
                }
            };
            let Some(addr) = r.addrs.first().copied() else {
                eprintln!("{} has no address.", c.host);
                return 1;
            };
            match mydb::Clients.open(&c, addr) {
                Ok(mut db) => {
                    let w = db.role_warnings();
                    println!("Connected to {}.", c.line());
                    if w.is_empty() {
                        println!("The role is read only.");
                    } else {
                        println!("The role isn't read only: {} Queries still run read only, but a read-only role is safer.", w.join(" "));
                    }
                    println!("Your team's host rules are checked when a run uses it.");
                    0
                }
                Err(e) => {
                    eprintln!("Couldn't connect: {e}");
                    1
                }
            }
        }
        Some("remove") => {
            mydb::forget(&Keychain);
            crate::home::remove(&mydb::QueryLog::default_path());
            println!("Removed your dev database and its query log from this machine.");
            0
        }
        _ => {
            println!("coderhelm data add | show | test | remove");
            2
        }
    }
}

/// `coderhelm safe`: lists, adds or removes a setting marked safe for runs
/// of one repository on this machine (`crate::prodguard`).
pub fn safe(args: &[String]) -> i32 {
    let mut cfg = home::Config::load();
    let words: Vec<&String> = args.iter().filter(|a| !a.starts_with("--")).collect();
    if words.is_empty() {
        if cfg.safe_env.is_empty() {
            println!("Nothing is marked safe on this machine.");
        } else {
            println!("Marked safe for runs on this machine:");
            for s in &cfg.safe_env {
                println!("  {s}");
            }
        }
        return 0;
    }
    let (Some(repo), Some(name)) = (words.first(), words.get(1)) else {
        eprintln!("Usage: coderhelm safe owner/name VARIABLE [--remove]");
        return 2;
    };
    let repo_ok = repo.split('/').count() == 2 && !repo.contains("..");
    let name_ok = !name.is_empty()
        && name.len() <= 100
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'));
    if !repo_ok || !name_ok {
        eprintln!("Usage: coderhelm safe owner/name VARIABLE [--remove]");
        return 2;
    }
    let entry = format!("{} {}", repo.to_ascii_lowercase(), name);
    if args.iter().any(|a| a == "--remove") {
        cfg.safe_env.retain(|s| !s.eq_ignore_ascii_case(&entry));
        println!("{name} is no longer marked safe for {repo}.");
    } else {
        if !cfg.safe_env.iter().any(|s| s.eq_ignore_ascii_case(&entry)) {
            cfg.safe_env.push(entry);
        }
        println!(
            "{name} is marked safe for runs of {repo} on this machine. Runs will start with it as it is."
        );
    }
    match cfg.save() {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("Couldn't save: {e}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_old_report_is_said_with_its_age() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-12-18T12:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let at = |t: &str| daemon::Status {
            at: t.into(),
            connected: true,
            ..Default::default()
        };
        assert_eq!(
            state_words_at(Some(&at("2026-12-18T11:59:40Z")), now),
            "Ready"
        );
        let old = state_words_at(Some(&at("2026-12-18T09:00:00Z")), now);
        assert!(
            old.starts_with("Last heard from the CoderHelm agent 3 hours ago"),
            "{old}"
        );
        assert!(old.contains("it said then: Ready"));
        let bad = state_words_at(Some(&at("yesterday")), now);
        assert!(bad.contains("may be old"), "{bad}");
    }

    #[test]
    fn an_unknown_command_names_the_nearest() {
        assert!(unknown_command("stauts").contains("Did you mean: coderhelm status?"));
        assert!(unknown_command("setings").contains("coderhelm settings"));
        assert_eq!(
            unknown_command("zzzzzzzzzz"),
            "coderhelm: no command zzzzzzzzzz. All commands: coderhelm help"
        );
    }

    #[test]
    fn uninstall_says_when_coderhelm_couldnt_be_told() {
        let l = not_told_line(7);
        assert_eq!(
            l,
            "CoderHelm couldn't be reached to hear that this machine is gone. It treats a machine it hasn't heard from in 7 days as gone on its own, and no work waits for it after that."
        );
        // Nothing handed to the person.
        assert!(
            !l.contains("Remove it") && !l.contains("Your machine"),
            "{l}"
        );
    }

    #[test]
    fn uninstall_asks_before_a_copy_somebody_took_over_goes() {
        let _h = home::testenv::home("unasks");
        home::ensure().unwrap();
        let copy = home::work_dir().join("run_8");
        std::fs::create_dir_all(&copy).unwrap();
        let (shop, base) = ("larkspur/shop", "0".repeat(40));
        let none = || panic!("nothing to ask about");
        assert!(copies_may_go(&crate::handover::copies(), false, none));
        crate::handover::keep("run_8", "SHOP-8", shop, 1, &base, &copy, "", false);
        let mine = crate::handover::copies();
        assert_eq!(mine, std::slice::from_ref(&copy));
        for answer in [false, true] {
            let mut asked = false;
            let go = copies_may_go(&mine, false, || {
                asked = true;
                answer
            });
            assert_eq!((go, asked), (answer, true));
        }
        assert!(copies_may_go(&mine, true, || panic!("--yes was said")));
        assert!(copy.is_dir());
    }

    #[test]
    fn signout_is_tried_again_only_while_the_failure_passes() {
        use crate::api::ApiError;
        let mut n = 0;
        assert!(signed_out(
            || {
                n += 1;
                if n < 2 {
                    Err(ApiError::Net("reset".into()))
                } else {
                    Ok(())
                }
            },
            3
        ));
        assert_eq!(n, 2);
        let mut n = 0;
        assert!(!signed_out(
            || {
                n += 1;
                Err(ApiError::Bad(400))
            },
            3
        ));
        assert_eq!(n, 1, "a refusal that won't pass isn't tried again");
    }

    #[test]
    fn uninstall_takes_out_only_the_installers_line() {
        let zshenv = format!("export EDITOR=vim\n\n{PATH_LINE}\nalias ll='ls -l'\n");
        assert_eq!(
            without_path_line(&zshenv).as_deref(),
            Some("export EDITOR=vim\nalias ll='ls -l'\n")
        );
        assert_eq!(without_path_line("export EDITOR=vim\n"), None);
        assert!(
            include_str!("../../../scripts/runner/install.sh").contains(PATH_LINE),
            "the installer writes the same line"
        );
    }

    fn picture(
        readiness: Vec<Readiness>,
        unchecked: Vec<crate::unknown::Unchecked>,
    ) -> preflight::Picture {
        preflight::Picture {
            claude: Default::default(),
            readiness,
            repos: vec![],
            disk_free_mb: 100_000,
            toolchain: vec![],
            on_battery: false,
            unchecked,
        }
    }

    #[test]
    fn fix_never_says_nothing_to_fix_while_coderhelm_says_not_ready() {
        // The agent told CoderHelm "not encrypted"; checked again here it is on.
        let (lines, recheck) = fix_lines(&[Readiness::DiskNotEncrypted], &picture(vec![], vec![]));
        assert_eq!(
            lines,
            vec![format!(
                "CoderHelm last heard: {} Checked again here: disk encryption is on. The CoderHelm agent checks again now and tells CoderHelm.",
                Readiness::DiskNotEncrypted.line()
            )]
        );
        assert!(recheck);

        // A reason only the server holds: said with its fix.
        let (lines, recheck) = fix_lines(&[Readiness::RunnerTooOld], &picture(vec![], vec![]));
        assert_eq!(
            lines,
            vec![format!(
                "CoderHelm says: {} Fix: coderhelm update",
                Readiness::RunnerTooOld.line()
            )]
        );
        assert!(!recheck);

        // Both clear.
        let (lines, recheck) = fix_lines(&[], &picture(vec![], vec![]));
        assert_eq!(lines, vec!["Nothing to fix.".to_string()]);
        assert!(!recheck);
    }

    #[test]
    fn fix_says_why_encryption_couldnt_be_checked() {
        let u = crate::unknown::Unchecked::new(
            crate::unknown::Check::DiskEncryption,
            "",
            "fdesetup didn't answer within 300 seconds",
        );
        let first = format!(
            "Couldn't check: {}",
            crate::unknown::lines(std::slice::from_ref(&u))[0]
        );
        let (lines, recheck) = fix_lines(
            &[Readiness::DiskNotEncrypted],
            &picture(vec![], vec![u.clone()]),
        );
        assert_eq!(
            lines,
            vec![
                first.clone(),
                format!(
                    "CoderHelm last heard: {} Checked again here: couldn't tell (above).",
                    Readiness::DiskNotEncrypted.line()
                ),
            ]
        );
        assert!(!recheck);
        let (lines, _) = fix_lines(&[], &picture(vec![], vec![u]));
        assert_eq!(lines, vec![first, "Nothing else to fix.".to_string()]);
    }

    #[test]
    fn fix_reads_what_the_agent_reported() {
        let _h = home::testenv::home("fix-reported");
        home::ensure().unwrap();
        std::fs::write(
            daemon::status_path(),
            r#"{"at":"2026-01-01T00:00:00Z","machine":"m","team":"t","readiness":["disk_not_encrypted"],"repos":[],"paused":false,"team_paused":false,"runs":[],"connected":true}"#,
        )
        .unwrap();
        assert_eq!(
            daemon::read_status().unwrap().readiness,
            vec![Readiness::DiskNotEncrypted]
        );
        daemon::ask_recheck();
        assert!(home::state_dir().join("recheck").exists());
    }
}
