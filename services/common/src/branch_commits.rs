//! Whose commits a branch holds, from GitHub's compare of it with its base:
//! what says whether CoderHelm may restart or delete the branch. The gateway
//! and the worker ask the same rules.

/// What a refusal says of a branch with somebody else's
/// commits.
pub const NOT_OWN: &str = "has commits CoderHelm didn't make";
/// The same of a branch with more commits than GitHub lists.
pub const TOO_MANY: &str = "has too many commits to tell whether all are CoderHelm's";
/// How many commits GitHub lists at most.
pub const LISTED: usize = 250;

/// Whether CoderHelm's own app put the commit there, whoever its author is.
/// One of its commits that somebody rebased is theirs.
pub fn written_by_app(c: &serde_json::Value, app: &str) -> bool {
    let login = |p: &str| c.pointer(p).and_then(|v| v.as_str()).unwrap_or("");
    // A squash made on GitHub names the people whose commits it holds.
    let message = login("/commit/message").to_ascii_lowercase();
    let app_name = app.to_ascii_lowercase();
    let with = |l: &str| l.trim().starts_with("co-authored-by:") && !l.contains(&app_name);
    if message.lines().any(with) {
        return false;
    }
    match login("/committer/login") {
        // GitHub's own name on what the app writes without one.
        "web-flow" => login("/author/login") == app,
        // No account linked: the app's own address.
        "" => {
            login("/commit/committer/email").ends_with(&format!("+{app}@users.noreply.github.com"))
        }
        by => by == app,
    }
}

/// The person whose machine wrote the commit `c`, which CoderHelm's `app` put
/// there in their name: their login, or `Err` with the name GitHub has when
/// it links no account. What somebody pushed themselves is not in here.
pub fn from_a_machine(c: &serde_json::Value, app: &str) -> Option<Result<String, String>> {
    let text = |p: &str| c.pointer(p).and_then(|v| v.as_str()).unwrap_or("");
    let own = format!("+{app}@users.noreply.github.com");
    let put = match text("/committer/login") {
        "" => text("/commit/committer/email").ends_with(&own),
        by => by.eq_ignore_ascii_case(app),
    };
    let author = text("/author/login");
    let apps = match author {
        "" => text("/commit/author/email").ends_with(&own),
        by => by.eq_ignore_ascii_case(app),
    };
    (put && !apps).then(|| match author {
        "" => Err(text("/commit/author/name").to_string()),
        login => Ok(login.to_string()),
    })
}

/// Adds a compare page's commits to `ahead`; whether another page is to be
/// read ([`LISTED`] are enough to answer). An error when the page doesn't
/// list the commits it says there are: one left out may be a person's.
pub fn more_ahead(
    ahead: &mut Vec<serde_json::Value>,
    page: &serde_json::Value,
) -> Result<bool, String> {
    let (Some(listed), Some(total)) = (
        page["commits"].as_array(),
        page["total_commits"].as_u64().map(|n| n as usize),
    ) else {
        return Err("GitHub's answer doesn't list the branch's commits".to_string());
    };
    ahead.extend(listed.iter().cloned());
    if ahead.len() >= total || ahead.len() >= LISTED {
        return Ok(false);
    }
    if listed.is_empty() {
        let n = ahead.len();
        return Err(format!("GitHub listed {n} of the branch's {total} commits"));
    }
    Ok(true)
}

/// Why these commits aren't all the app's own; `None` when they are.
pub fn not_all_by(ahead: &[serde_json::Value], app: &str) -> Option<&'static str> {
    if !ahead.iter().all(|c| written_by_app(c, app)) {
        return Some(NOT_OWN);
    }
    (ahead.len() >= LISTED).then_some(TOO_MANY)
}

/// Who to name for a commit that isn't all CoderHelm's own.
pub fn whose(c: &serde_json::Value, app: &str) -> String {
    let text = |p: &str| c.pointer(p).and_then(|v| v.as_str());
    let author = text("/author/login").or_else(|| text("/commit/author/name"));
    if !crate::person_lines::is_bot_commit(c, None) {
        return author.unwrap_or("someone").to_string();
    }
    let with = |l: &str| {
        let (key, who) = l.trim().split_once(':')?;
        let name = who.split('<').next()?.trim();
        let person = key.eq_ignore_ascii_case("co-authored-by") && !who.contains(app);
        (person && !name.is_empty()).then(|| name.to_string())
    };
    text("/commit/message")
        .and_then(|m| m.lines().find_map(with))
        .or_else(|| text("/committer/login").map(str::to_string))
        .or_else(|| text("/commit/committer/name").map(str::to_string))
        .unwrap_or_else(|| "someone".to_string())
}

/// The people whose commits these are, each once; empty when all are the
/// app's own.
pub fn people(ahead: &[serde_json::Value], app: &str) -> Vec<String> {
    let mut who: Vec<String> = ahead
        .iter()
        .filter(|c| !written_by_app(c, app))
        .map(|c| whose(c, app))
        .collect();
    who.sort();
    who.dedup();
    who
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_commit_of_a_machines_work_names_its_person() {
        let app = "coderhelm[bot]";
        let by = |author: &str, committer: &str| json!({"author": {"login": author}, "committer": {"login": committer}});
        let ana = || Some(Ok("ana-moreau".to_string()));
        assert_eq!(from_a_machine(&by("ana-moreau", app), app), ana());
        assert_eq!(from_a_machine(&by(app, app), app), None);
        assert_eq!(from_a_machine(&by(app, "web-flow"), app), None);
        // Pushed by hand, or made with GitHub's own button.
        assert_eq!(from_a_machine(&by("ana-moreau", "ana-moreau"), app), None);
        assert_eq!(from_a_machine(&by("ana-moreau", "web-flow"), app), None);
        let own = "7+coderhelm[bot]@users.noreply.github.com";
        let unlinked = json!({"author": null, "committer": null, "commit": {
            "author": {"name": "Ana Moreau", "email": "ana@fernway.example"},
            "committer": {"name": app, "email": own}}});
        let name = Some(Err("Ana Moreau".to_string()));
        assert_eq!(from_a_machine(&unlinked, app), name);
        let apps = json!({"commit": {"author": {"name": app, "email": own},
            "committer": {"name": app, "email": own}}});
        assert_eq!(from_a_machine(&apps, app), None);
    }

    #[test]
    fn only_the_people_are_named_and_each_once() {
        let app = "coderhelm[bot]";
        let by = |author: &str, committer: &str| {
            json!({"author": {"login": author}, "committer": {"login": committer},
                "commit": {"message": "Round the total"}})
        };
        // Written on a person's machine and landed by the app is the app's.
        let own = [by(app, app), by("priya", app)];
        assert!(people(&own, app).is_empty());
        let mixed = [
            by("sam", "sam"),
            by(app, app),
            by("priya", "priya"),
            by("sam", "sam"),
        ];
        assert_eq!(people(&mixed, app), ["priya", "sam"]);
    }
}
