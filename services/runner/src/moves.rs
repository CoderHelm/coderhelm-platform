//! `coderhelm move <ticket|run> [--to here|mine|cloud|<machine>]` (also
//! `coderhelm run move ...`): a run CoderHelm's cloud is about to code goes
//! to a machine before its coding starts, or a run waiting for a machine
//! goes to the cloud. The same path as the run page's choice
//! (`POST /api/runner/runs/{run_id}/move`), as this machine's person.

use runner_api::machines::{Where, WhereRequest};
use serde_json::Value;

use crate::api::{Api, ApiError};
use crate::home;

/// Where `--to` sends the run: `here` (this machine, the default), `mine`
/// (my machines, as CoderHelm picks), `cloud`, or a machine's id or name.
pub fn request_for(to: &str, this_device: &str) -> Result<WhereRequest, String> {
    let to = to.trim();
    if to.chars().any(char::is_control) || to.len() > 200 {
        return Err("--to is here, mine, cloud, or a machine's name.".into());
    }
    let machine = |m: &str| WhereRequest {
        to: Where::Machine,
        machine: Some(m.to_string()),
    };
    Ok(match to {
        "" | "here" | "this" => machine(this_device),
        "mine" | "my-machine" | "local" => WhereRequest {
            to: Where::Local,
            machine: None,
        },
        "cloud" => WhereRequest {
            to: Where::Cloud,
            machine: None,
        },
        other => machine(other.strip_prefix("machine:").unwrap_or(other)),
    })
}

/// What the terminal says once the server took the move.
pub fn said(key: &str, to: &WhereRequest, answer: &Value) -> String {
    if to.to == Where::Cloud {
        return format!(
            "{key} goes to CoderHelm's cloud. Its run page says when the cloud has it."
        );
    }
    let label = answer["placement"]["moving"]["label"]
        .as_str()
        .filter(|l| !l.is_empty())
        .unwrap_or("the machine");
    format!(
        "Moving {key} to {label} before coding starts. CoderHelm's cloud stops before writing anything; coderhelm runs shows it once it starts here."
    )
}

/// The value after `--to`, or the default (`here`).
fn to_of(args: &[String]) -> String {
    crate::cli::flag(args, "--to").unwrap_or_else(|| "here".into())
}

/// `coderhelm move <ticket|run> [--to ...]`.
pub fn cmd_move(args: &[String]) -> i32 {
    let Some(key) = args.first().filter(|a| !a.starts_with('-')) else {
        eprintln!(
            "Which run? coderhelm move SHOP-412 --to here (or mine, cloud, a machine's name)"
        );
        return 1;
    };
    let cfg = home::Config::load();
    if !cfg.enrolled() {
        eprintln!(
            "{}",
            cfg.not_connected("This machine isn't set up for CoderHelm. Run: coderhelm setup")
        );
        return 1;
    }
    let api = match Api::new(&cfg) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}");
            return 1;
        }
    };
    let req = match request_for(&to_of(args), &cfg.device_id) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("{e}");
            return 1;
        }
    };
    // A ticket key this machine ran before names its run; otherwise the
    // key is the run id from the run page.
    let run_id = crate::runs::find(&crate::runs::list(), key)
        .map(|e| e.run_id)
        .unwrap_or_else(|| key.trim().to_string());
    match ask(&api, &cfg.device_id, &run_id, key, &req) {
        Ok(t) => {
            println!("{t}");
            0
        }
        Err(t) => {
            eprintln!("{t}");
            1
        }
    }
}

/// Asks the server for the move; answers what happens next, or why not.
fn ask(
    api: &Api,
    dev: &str,
    run_id: &str,
    key: &str,
    req: &WhereRequest,
) -> Result<String, String> {
    let id: String = run_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        .collect();
    match api.call::<_, Value>(dev, &format!("/api/runner/runs/{id}/move"), req) {
        Ok(a) => Ok(said(key, req, &a)),
        Err(ApiError::Refused { body, .. }) => Err(body.message),
        Err(e) => Err(format!(
            "CoderHelm couldn't be reached ({}). Try again.",
            e.code()
        )),
    }
}

/// The same from `coderhelm watch`, for the run a key was pressed on.
pub fn move_run(
    r: &crate::steer_cli::Remote,
    run_id: &str,
    ticket: &str,
    to: &str,
) -> Result<String, String> {
    ask(&r.api, &r.dev, run_id, ticket, &request_for(to, &r.dev)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn here_is_this_machine_and_a_name_is_another() {
        let r = request_for("here", "dev-desk").unwrap();
        assert_eq!(r.to, Where::Machine);
        assert_eq!(r.machine.as_deref(), Some("dev-desk"));
        assert_eq!(
            request_for("", "dev-desk").unwrap().machine.as_deref(),
            Some("dev-desk")
        );
        let r = request_for("Mac Studio", "dev-desk").unwrap();
        assert_eq!(r.machine.as_deref(), Some("Mac Studio"));
        let r = request_for("machine:dev-9", "dev-desk").unwrap();
        assert_eq!(r.machine.as_deref(), Some("dev-9"));
        assert_eq!(request_for("mine", "dev-desk").unwrap().to, Where::Local);
        assert_eq!(request_for("cloud", "dev-desk").unwrap().to, Where::Cloud);
        assert!(request_for("a\nb", "dev-desk").is_err());
    }

    #[test]
    fn the_terminal_names_where_it_goes() {
        let to = request_for("here", "dev-desk").unwrap();
        let a = serde_json::json!({"placement": {"moving": {"label": "Priya's Mac Studio", "by_name": "Priya Raman"}}});
        assert!(said("SHOP-412", &to, &a)
            .starts_with("Moving SHOP-412 to Priya's Mac Studio before coding starts."));
        let cloud = request_for("cloud", "dev-desk").unwrap();
        assert!(said("SHOP-412", &cloud, &serde_json::json!({})).contains("CoderHelm's cloud"));
        assert_eq!(
            to_of(&["SHOP-412".into(), "--to".into(), "cloud".into()]),
            "cloud"
        );
        assert_eq!(to_of(&["SHOP-412".into()]), "here");
    }
}
