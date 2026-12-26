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
    /// The sampling parameters it takes at a non-default value.
    pub sampling: Vec<Sampling>,
    /// The most output tokens a request may ask for, thinking included.
    /// `None`: not known, the request is sent as its caller wrote it.
    #[serde(default)]
    pub max_output: Option<i32>,
    /// Its prompting guide has the note about slow commands, sent as a
    /// system message after the results of the slow one.
    #[serde(default)]
    pub slow_command_reminder: bool,
}

/// The output limit of a loop that writes code or a plan, on a model whose
/// thinking counts toward it: 128,000, what Anthropic asks for agentic
/// coding.
pub const LONG_REPLY_TOKENS: i32 = 128_000;

/// The output limit of the same loop on any other model.
pub const REPLY_TOKENS: i32 = 16_384;

/// The output limit of a loop that writes code, a fix or a plan on
/// `model_id`: [`LONG_REPLY_TOKENS`] where the model thinks on every request
/// and accepts that many, [`REPLY_TOKENS`] on every other model. A limit is
/// not a target: a model that needs less writes less, and only what is
/// written is billed.
pub fn long_reply_tokens(model_id: &str) -> i32 {
    let c = caps(model_id);
    if c.always_thinking && c.max_output.is_some_and(|m| m >= LONG_REPLY_TOKENS) {
        LONG_REPLY_TOKENS
    } else {
        REPLY_TOKENS
    }
}

impl Caps {
    /// `asked`, or the model's own maximum when that is less.
    pub fn output_limit(&self, asked: i32) -> i32 {
        self.max_output.map_or(asked, |m| asked.min(m))
    }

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
    sampling: Vec::new(),
    max_output: None,
    slow_command_reminder: false,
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
    fn an_unknown_model_gets_no_sampling_and_the_legacy_shape() {
        for m in ["claude-opus-50", "claude-newmodel-1", "", "gpt-4"] {
            let c = caps(m);
            assert!(!c.always_thinking, "{m}");
            assert!(Sampling::ALL.iter().all(|s| !c.accepts(*s)), "{m}");
        }
    }

    #[test]
    fn a_long_reply_is_asked_only_of_a_model_that_accepts_it() {
        for m in [
            "claude-opus-5-6",
            "claude-opus-5-5",
            "claude-sonnet-5-6",
            "claude-fable-5-2",
            "us.anthropic.claude-opus-5-6",
        ] {
            assert_eq!(long_reply_tokens(m), 128_000, "{m}");
        }
        for m in [
            "claude-haiku-5-5",
            "claude-opus-4-8",
            "claude-sonnet-4-5",
            "claude-haiku-4-5",
            "claude-opus-4-1",
            "claude-3-5-haiku",
            "claude-newmodel-1",
        ] {
            assert_eq!(long_reply_tokens(m), 16_384, "{m}");
        }
        // Whatever a caller asks for, no model is sent more than it takes.
        for c in table() {
            assert!(c.output_limit(256_000) <= c.max_output.unwrap_or(256_000));
        }
        assert_eq!(caps("claude-haiku-4-5").output_limit(128_000), 64_000);
        assert_eq!(caps("claude-opus-4-1").output_limit(128_000), 32_000);
        assert_eq!(caps("claude-opus-5-6").output_limit(256_000), 128_000);
        assert_eq!(caps("claude-newmodel-1").output_limit(256_000), 256_000);
    }

    #[test]
    fn the_slow_command_note_is_for_the_model_whose_guide_has_it() {
        assert!(caps("claude-opus-5-6").slow_command_reminder);
        assert!(caps("us.anthropic.claude-opus-5-6").slow_command_reminder);
        for m in [
            "claude-opus-5-5",
            "claude-opus-5",
            "claude-sonnet-5-6",
            "claude-sonnet-5-5",
            "claude-haiku-5-5",
            "claude-opus-4-8",
            "claude-newmodel-1",
        ] {
            assert!(!caps(m).slow_command_reminder, "{m}");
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
