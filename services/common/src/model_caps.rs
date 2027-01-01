//! What each Claude model accepts in a Messages request: the one table every
//! request builder reads (`model_caps.json`, next to this crate's
//! Cargo.toml).
//!
//! Sampling parameters (`temperature`, `top_p`, `top_k`) used to be sent
//! wherever a model was not "always thinking". The models that reject them
//! are a different set: Opus 4.7 and 4.8 think only when asked, yet answer a
//! non-default `temperature` with a 400. A team that picked one of them got
//! a 400 on every call that asked for a steady answer, the stop judge's
//! among them. Now a builder asks for the sampling it would like and sends
//! only what [`caps`] says the model takes; a model the table doesn't know
//! gets none, so a new model can't break a caller.

use serde::Deserialize;

/// A sampling parameter of the Messages API.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Sampling {
    Temperature,
    TopP,
    TopK,
}

impl Sampling {
    /// Every sampling parameter.
    pub const ALL: [Sampling; 3] = [Sampling::Temperature, Sampling::TopP, Sampling::TopK];

    /// Its name in a request body.
    pub fn as_str(self) -> &'static str {
        match self {
            Sampling::Temperature => "temperature",
            Sampling::TopP => "top_p",
            Sampling::TopK => "top_k",
        }
    }
}

/// One row of the table.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Caps {
    pub prefix: String,
    /// Thinks on every request: adaptive thinking, an explicit effort, and
    /// thinking blocks echoed back unchanged.
    pub always_thinking: bool,
    /// The most tokens it can be given; `None` when that isn't known.
    #[serde(default)]
    pub context: Option<u64>,
    /// The sampling parameters it takes at a non-default value.
    pub sampling: Vec<Sampling>,
}

impl Caps {
    /// Whether a request may carry `s` at a non-default value.
    pub fn accepts(&self, s: Sampling) -> bool {
        self.sampling.contains(&s)
    }
}

#[derive(Deserialize)]
struct Table {
    models: Vec<Caps>,
}

/// The table's text, built into the binary.
pub const TABLE_JSON: &str = include_str!("../model_caps.json");

/// Every row of the table.
pub fn table() -> &'static [Caps] {
    static T: std::sync::OnceLock<Vec<Caps>> = std::sync::OnceLock::new();
    T.get_or_init(|| {
        serde_json::from_str::<Table>(TABLE_JSON)
            .expect("model_caps.json is valid")
            .models
    })
}

/// What a model not in the table gets: no sampling, the legacy shape.
static UNKNOWN: Caps = Caps {
    prefix: String::new(),
    always_thinking: false,
    context: None,
    sampling: Vec::new(),
};

/// Whether `prefix` starts `id` and ends at a word of it.
fn matches(id: &str, prefix: &str) -> bool {
    id.starts_with(prefix)
        && (prefix.ends_with('-')
            || id.len() == prefix.len()
            || id[prefix.len()..].starts_with('-'))
}

/// What `model_id` accepts: the row with the longest prefix that matches its
/// canonical id ([`crate::usage::normalize_model`], so a Bedrock id is the
/// same model as its Anthropic API id).
pub fn caps(model_id: &str) -> &'static Caps {
    let id = crate::usage::normalize_model(model_id);
    table()
        .iter()
        .filter(|c| matches(&id, &c.prefix))
        .max_by_key(|c| c.prefix.len())
        .unwrap_or(&UNKNOWN)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_table_parses_and_no_prefix_is_listed_twice() {
        let t = table();
        assert!(t.len() > 5);
        for (i, a) in t.iter().enumerate() {
            assert!(
                !t[i + 1..].iter().any(|b| b.prefix == a.prefix),
                "{}",
                a.prefix
            );
        }
    }

    #[test]
    fn models_that_reject_sampling_get_none() {
        for m in [
            "claude-opus-5-5",
            "claude-opus-5",
            "claude-sonnet-5-5",
            "claude-sonnet-5",
            "claude-haiku-5-5",
            "claude-fable-5-1",
            "claude-mythos-5-2",
            "claude-opus-4-8",
            "claude-opus-4-7",
            "us.anthropic.claude-opus-4-8",
            "global.anthropic.claude-opus-4-7-v1:0",
            "claude-opus-4-8[1m]",
        ] {
            for s in Sampling::ALL {
                assert!(!caps(m).accepts(s), "{m} {}", s.as_str());
            }
        }
    }

    #[test]
    fn older_models_keep_their_sampling() {
        for m in [
            "claude-opus-4-6",
            "claude-sonnet-4-6",
            "claude-sonnet-4-5",
            "claude-haiku-4-5",
            "us.anthropic.claude-haiku-4-5-20251001-v1:0",
        ] {
            assert!(caps(m).accepts(Sampling::Temperature), "{m}");
        }
    }

    #[test]
    fn a_known_model_says_how_much_it_can_be_given() {
        assert!(table().iter().all(|c| c.context.is_some()));
        assert_eq!(caps("claude-opus-5-6").context, Some(1_000_000));
        let bedrock = "us.anthropic.claude-haiku-4-5-20251001-v1:0";
        assert_eq!(caps(bedrock).context, Some(200_000));
        assert_eq!(caps("claude-newmodel-1").context, None);
    }

    #[test]
    fn an_unknown_model_gets_no_sampling_and_the_legacy_shape() {
        for m in ["claude-opus-50", "claude-newmodel-1", "", "gpt-4"] {
            let c = caps(m);
            assert!(!c.always_thinking, "{m}");
            assert!(Sampling::ALL.iter().all(|s| !c.accepts(*s)), "{m}");
        }
    }

    #[test]
    fn the_log_analyzer_reads_the_same_table() {
        assert_eq!(
            TABLE_JSON,
            include_str!("../../../lambda/log-analyzer/model_caps.json"),
            "copy services/common/model_caps.json to lambda/log-analyzer/"
        );
    }
}
