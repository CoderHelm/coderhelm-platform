//! zz. Chat could not look up a single run, ticket or pull request for a
//! week. Its run lookup read the runs list's attributes and a few more, and
//! one of the few more (`waiting_on`) had since been added to the list
//! itself. DynamoDB refuses a projection that names an attribute twice
//! ("Two document paths overlap with each other"), so every lookup failed
//! before reading anything, for every team.
//!
//! Guarantee: a projection is built with each attribute once
//! (`common::dynamo_projection::Projection::of`), whatever the lists it is
//! made from share; DynamoDB's own check of a projection is held in code
//! and run on every projection the gateway builds; and the gateway's AWS
//! stand-in refuses an overlapping projection as DynamoDB does, so the
//! lookups' own tests (`gateway/src/routes/projection_walk.rs`) fail on it.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use common::dynamo_projection::{check, Projection};

/// The runs list's attributes and the lookup's own few, the way the lookup
/// chained them: the shared list gained one of the few.
const LIST: &[&str] = &["run_id", "status", "title", "waiting_on"];
const MORE: &[&str] = &["updated_at", "prs", "waiting_on"];

fn services() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("services dir")
        .to_path_buf()
}

fn read(rel: &str) -> String {
    std::fs::read_to_string(services().join(rel)).unwrap_or_else(|e| panic!("{rel}: {e}"))
}

#[test]
fn the_old_projection_is_refused_as_dynamodb_refused_it() {
    let names: HashMap<String, String> = LIST
        .iter()
        .chain(MORE)
        .enumerate()
        .map(|(i, a)| (format!("#a{i}"), a.to_string()))
        .collect();
    let expression = (0..names.len())
        .map(|i| format!("#a{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let e = check(&expression, &names).expect_err("refused");
    assert!(e.contains("Two document paths overlap"), "{e}");
    assert!(e.contains("[waiting_on]"), "{e}");
}

#[test]
fn a_projection_built_from_shared_lists_names_each_attribute_once() {
    let p = Projection::of(LIST.iter().chain(MORE).copied());
    assert!(check(&p.expression, &p.names).is_ok());
    assert_eq!(
        p.attributes(),
        vec![
            "run_id",
            "status",
            "title",
            "waiting_on",
            "updated_at",
            "prs"
        ]
    );
}

#[test]
fn every_gateway_run_read_builds_its_projection_once_per_attribute() {
    for file in [
        "gateway/src/routes/chat_work_runs.rs",
        "gateway/src/routes/chat_work_needs.rs",
        "gateway/src/routes/api.rs",
        "gateway/src/routes/search.rs",
        "gateway/src/routes/security.rs",
    ] {
        let src = read(file);
        assert!(
            src.contains("dynamo_projection::Projection::of("),
            "{file} builds its projection with Projection::of"
        );
        assert!(
            !src.contains("format!(\"#a{i}\")"),
            "{file} numbers placeholders by hand again"
        );
    }
    // The stand-in the lookups are tested against refuses what DynamoDB does.
    let fake = read("gateway/src/fake_aws.rs");
    assert!(fake.contains("dynamo_projection::check("));
    // And the walk over every projection is still there.
    let walk = read("gateway/src/routes/projection_walk.rs");
    assert!(walk.contains("fn chat_run_lookups_and_the_tally_are_answered_by_dynamodb"));
}
