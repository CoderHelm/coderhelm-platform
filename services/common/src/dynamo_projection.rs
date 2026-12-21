//! One way to build a DynamoDB projection from a list of attribute names,
//! and the check DynamoDB itself makes on one.
//!
//! DynamoDB refuses a whole read when two paths in its projection overlap
//! (the same attribute twice, or `a` and `a.b`): "Two document paths
//! overlap with each other". A projection built by chaining a shared list
//! with a few more names breaks the day the shared list gains one of them,
//! and every read through it fails until the code changes. [`Projection::of`]
//! keeps each name once, in its first place, so a later addition to a shared
//! list can never break a read that already asked for it.
//!
//! [`check`] reads a projection the way DynamoDB does (overlapping paths, a
//! `#name` with no value), for tests and for the fake DynamoDB the gateway's
//! tests answer from.

use std::collections::{HashMap, HashSet};

/// A projection expression with its `#name` placeholders.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Projection {
    /// `#a0, #a1, ...`, one per distinct attribute.
    pub expression: String,
    /// Placeholder to attribute name.
    pub names: HashMap<String, String>,
}

impl Projection {
    /// The projection of `attrs`, each attribute once (the first place it
    /// appears), every name behind a placeholder so reserved words are safe.
    pub fn of<'a>(attrs: impl IntoIterator<Item = &'a str>) -> Self {
        let mut seen: HashSet<&str> = HashSet::new();
        let mut placeholders = Vec::new();
        let mut names = HashMap::new();
        for a in attrs {
            if a.is_empty() || !seen.insert(a) {
                continue;
            }
            let p = format!("#a{}", placeholders.len());
            names.insert(p.clone(), a.to_string());
            placeholders.push(p);
        }
        Self {
            expression: placeholders.join(", "),
            names,
        }
    }

    /// The attribute names, in projection order.
    pub fn attributes(&self) -> Vec<&str> {
        self.expression
            .split(',')
            .filter_map(|p| self.names.get(p.trim()).map(String::as_str))
            .collect()
    }
}

/// The names in a list that appear more than once (each named once).
pub fn repeated<'a>(attrs: impl IntoIterator<Item = &'a str>) -> Vec<&'a str> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for a in attrs {
        if !seen.insert(a) && !out.contains(&a) {
            out.push(a);
        }
    }
    out
}

/// One element of a document path: an attribute name or a list index.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Step {
    Name(String),
    Index(String),
}

/// The paths of a projection, placeholders resolved through `names`.
fn paths(expression: &str, names: &HashMap<String, String>) -> Result<Vec<Vec<Step>>, String> {
    let mut out = Vec::new();
    for raw in expression.split(',') {
        let raw = raw.trim();
        if raw.is_empty() {
            return Err("Invalid ProjectionExpression: Syntax error; an empty path".into());
        }
        let mut steps = Vec::new();
        for part in raw.split('.') {
            let (head, rest) = match part.find('[') {
                Some(i) => (&part[..i], &part[i..]),
                None => (part, ""),
            };
            let head = head.trim();
            let name = if let Some(p) = head.strip_prefix('#') {
                names.get(head).cloned().ok_or_else(|| {
                    format!(
                        "An expression attribute name used in the document path is not defined; attribute name: #{p}"
                    )
                })?
            } else {
                head.to_string()
            };
            if name.is_empty() {
                return Err(format!(
                    "Invalid ProjectionExpression: Syntax error; path: {raw}"
                ));
            }
            steps.push(Step::Name(name));
            for idx in rest.split('[').filter(|s| !s.is_empty()) {
                steps.push(Step::Index(idx.trim_end_matches(']').trim().to_string()));
            }
        }
        out.push(steps);
    }
    Ok(out)
}

fn shown(path: &[Step]) -> String {
    let parts: Vec<String> = path
        .iter()
        .map(|s| match s {
            Step::Name(n) => n.clone(),
            Step::Index(i) => format!("[{i}]"),
        })
        .collect();
    format!("[{}]", parts.join(", "))
}

/// DynamoDB's own check of a projection expression: every `#name` has a
/// value, and no two paths overlap (one equal to, or inside, another).
/// The error reads as DynamoDB's ValidationException does.
pub fn check(expression: &str, names: &HashMap<String, String>) -> Result<(), String> {
    let paths = paths(expression, names)?;
    for (i, one) in paths.iter().enumerate() {
        for two in &paths[i + 1..] {
            let n = one.len().min(two.len());
            if one[..n] == two[..n] {
                return Err(format!(
                    "Invalid ProjectionExpression: Two document paths overlap with each other; \
                     must remove or rewrite one of these paths; path one: {}, path two: {}",
                    shown(one),
                    shown(two)
                ));
            }
        }
    }
    Ok(())
}

/// The `#name` placeholders `expr` uses.
pub fn placeholders_in(expr: &str) -> Vec<String> {
    let b = expr.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'#' {
            let start = i;
            i += 1;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                i += 1;
            }
            out.push(expr[start..i].to_string());
        } else {
            i += 1;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_given_twice_is_asked_for_once() {
        let p = Projection::of(["run_id", "waiting_on", "status", "waiting_on", "run_id"]);
        assert_eq!(p.expression, "#a0, #a1, #a2");
        assert_eq!(p.attributes(), vec!["run_id", "waiting_on", "status"]);
        assert!(check(&p.expression, &p.names).is_ok());
    }

    #[test]
    fn dynamodb_refuses_the_same_attribute_twice() {
        let names = HashMap::from([
            ("#a0".to_string(), "waiting_on".to_string()),
            ("#a1".to_string(), "waiting_on".to_string()),
        ]);
        let e = check("#a0, #a1", &names).unwrap_err();
        assert!(e.contains("Two document paths overlap"), "{e}");
        assert!(e.contains("[waiting_on]"), "{e}");
        // Bare names and nested paths overlap the same way.
        assert!(check("a, b, a", &HashMap::new()).is_err());
        assert!(check("a, a.b", &HashMap::new()).is_err());
        assert!(check("a.b, a.c, a[0], b[1].c", &HashMap::new()).is_ok());
        assert!(check("l[0], l[0].x", &HashMap::new()).is_err());
    }

    #[test]
    fn a_placeholder_with_no_name_is_refused() {
        let e = check("#a0, #a9", &HashMap::from([("#a0".into(), "x".into())])).unwrap_err();
        assert!(e.contains("not defined"), "{e}");
    }

    #[test]
    fn repeated_names_each_repeat_once() {
        assert_eq!(repeated(["a", "b", "a", "a", "c", "b"]), vec!["a", "b"]);
        assert!(repeated(["a", "b"]).is_empty());
    }

    #[test]
    fn placeholders_are_read_from_any_expression() {
        assert_eq!(
            placeholders_in("team_id = :t AND begins_with(#sk, :p) OR #s.x = :v"),
            vec!["#sk", "#s"]
        );
    }
}
