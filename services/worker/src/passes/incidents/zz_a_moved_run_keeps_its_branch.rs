//! zz. A run whose planned files are in another repository moved there and
//! started its branch by name alone: a teammate's commits on a branch of
//! that name ended the run, and a later step could start the run's own
//! branch again from the base.
//!
//! Guarantee: after a move the run keeps the branch it already works on,
//! and picks a new one the way it does in its first repository.

#[test]
fn a_move_picks_the_branch_like_a_start_does() {
    let src = include_str!("../mod.rs");
    let from = src
        .find("// Re-resolve default branch for new repo")
        .unwrap();
    let to = src[from..].find("// Update run record").unwrap();
    let part = &src[from..from + to];
    let kept = part
        .find("recover::branch_missing(")
        .expect("its own first");
    let free = part.find("resolve_run_branch(").expect("then a free one");
    let start = part.find(".create_branch(").expect("only then a start");
    assert!(kept < free && free < start);
    assert!(part.contains("say_left_branch("));
    assert!(
        !part.contains("Failed to create branch"),
        "a wait for GitHub keeps its type"
    );
}
