//! Which JSON schemas a structured answer may be held to.
//!
//! The API takes a part of JSON Schema for `output_config.format`, and
//! models after Claude 5.5 answer a keyword that isn't JSON Schema at all
//! (`nullable`, `x-order`) with a 400. [`problems`] names what a schema of
//! ours holds that the API would refuse; the request builder asserts it in
//! debug builds and tests hold every schema to it.

use serde_json::Value;

/// The keywords a schema node may hold, besides those checked by value.
const PLAIN: &[&str] = &[
    "type",
    "enum",
    "const",
    "description",
    "title",
    "default",
    "format",
    "pattern",
    "required",
    "$ref",
];

/// What the API would refuse in `schema`, each with its place. Empty when
/// it is fine.
pub fn problems(schema: &Value) -> Vec<String> {
    let mut out = Vec::new();
    walk(schema, "$", &mut out);
    out
}

fn walk(node: &Value, at: &str, out: &mut Vec<String>) {
    let Some(o) = node.as_object() else {
        out.push(format!("{at}: not a schema object"));
        return;
    };
    for (k, v) in o {
        match k.as_str() {
            "properties" | "$defs" | "definitions" => {
                for (name, child) in v.as_object().into_iter().flatten() {
                    walk(child, &format!("{at}.{name}"), out);
                }
            }
            "items" => walk(v, &format!("{at}[]"), out),
            "anyOf" | "allOf" => {
                if k == "anyOf" && (o.contains_key("type") || o.contains_key("properties")) {
                    out.push(format!("{at}: `anyOf` beside `type` or `properties`"));
                }
                for (i, child) in v.as_array().into_iter().flatten().enumerate() {
                    walk(child, &format!("{at}|{i}"), out);
                }
            }
            "additionalProperties" => {
                if v != &Value::Bool(false) {
                    out.push(format!("{at}: `additionalProperties` other than false"));
                }
            }
            "minItems" => {
                if !matches!(v.as_u64(), Some(0 | 1)) {
                    out.push(format!("{at}: `minItems` over 1"));
                }
            }
            k if PLAIN.contains(&k) => {}
            k => out.push(format!("{at}: `{k}` is not taken")),
        }
    }
    let object = match &o.get("type") {
        Some(Value::String(t)) => t == "object",
        Some(Value::Array(t)) => t.iter().any(|t| t == "object"),
        _ => false,
    };
    if object && !o.contains_key("additionalProperties") {
        out.push(format!(
            "{at}: an object without `additionalProperties: false`"
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn what_the_api_refuses_is_named_with_its_place() {
        let of = |v: Value| problems(&v).join("; ");
        let ok = json!({"type": "object", "additionalProperties": false, "required": ["nullable"],
        "properties": {
            // A property may have any name.
            "nullable": {"type": ["string", "null"]},
            "x-order": {"type": "array", "minItems": 1, "items": {"type": "integer"}},
            "one": {"anyOf": [{"type": "string"}, {"type": "null"}]},
        }});
        assert_eq!(of(ok), "");
        assert!(of(json!({"type": "string", "nullable": true})).contains("$: `nullable`"));
        assert!(of(json!({"type": "string", "x-order": 1})).contains("`x-order`"));
        let nested = json!({"type": "object", "additionalProperties": false,
            "properties": {"a": {"type": "array", "items": {"type": "integer", "minimum": 1}}}});
        assert_eq!(of(nested), "$.a[]: `minimum` is not taken");
        assert!(of(json!({"type": "array", "minItems": 2})).contains("`minItems` over 1"));
        assert!(of(json!({"type": "object", "properties": {}})).contains("additionalProperties"));
        assert!(of(json!({"oneOf": []})).contains("`oneOf`"));
        assert!(of(json!({"type": "string", "anyOf": []})).contains("beside"));
    }

    #[test]
    fn every_schema_an_answer_is_held_to_is_one_the_api_takes() {
        for (name, schema) in [
            ("skill_compat", crate::skill_compat::output_schema()),
            ("conversation", crate::conversation::judge_schema()),
            ("setup", crate::setup::ai::output_schema()),
            ("diagnosis", crate::stop_rules::screen::diagnosis_schema()),
            ("questions", crate::stop_rules::screen::questions_schema()),
            ("existing_work", crate::stop_rules::existing_work::schema()),
            ("ticket_comments", crate::ticket_comments::schema()),
            ("stop_judge", crate::stop_judge::schema()),
            ("reply_compose", crate::reply_compose::schema()),
            (
                "hidden_suggest",
                crate::live::hidden_suggest::output_schema(),
            ),
            ("voyage ask", crate::voyage_intake::ask::schema()),
            (
                "voyage breakdown",
                crate::voyage_intake::breakdown::draft_schema(),
            ),
            ("voyage idea", crate::voyage_intake::idea::reply_schema()),
            ("ui proof", crate::ui_proof::scenario::schema()),
            ("course_facts", crate::course_facts::output_schema()),
            ("ticket_approach", crate::ticket_approach::output_schema()),
        ] {
            assert_eq!(problems(&schema), Vec::<String>::new(), "{name}");
        }
    }
}
