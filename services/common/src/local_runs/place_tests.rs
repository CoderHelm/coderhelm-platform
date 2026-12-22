use super::*;
use runner_api::Os;
use Executor::{Cloud, Local};
use PlaceStep::{Checking, Coding, Done, Planning};

fn run(fields: &[(&str, &str)]) -> Item {
    fields
        .iter()
        .map(|(k, v)| {
            let v = if matches!(*k, "pr_number" | "cloud_code_started_at") {
                AttributeValue::N(v.to_string())
            } else {
                AttributeValue::S(v.to_string())
            };
            (k.to_string(), v)
        })
        .collect()
}

fn said(fields: &[(&str, &str)]) -> Option<(Executor, PlaceStep, bool, Option<Executor>)> {
    facts(&run(fields)).map(|f| (f.place, f.step, f.waits, f.moved_from))
}

#[test]
fn nothing_is_said_before_a_place_is_decided() {
    for pass in ["", "triage", "plan"] {
        assert_eq!(
            said(&[
                ("status", "running"),
                ("current_pass", pass),
                ("route_assignee", "USER#dana"),
            ]),
            None,
            "{pass}"
        );
    }
    // It ended there: no code was written anywhere.
    assert_eq!(
        said(&[("status", "failed"), ("current_pass", "plan")]),
        None
    );
    assert_eq!(
        said(&[
            ("status", "no_change"),
            ("current_pass", "plan"),
            ("plan_on", "cloud")
        ]),
        None
    );
}

#[test]
fn a_plan_is_where_it_is_written() {
    assert_eq!(
        said(&[
            ("status", "running"),
            ("current_pass", "plan"),
            ("plan_on", "cloud")
        ]),
        Some((Cloud, Planning, false, None))
    );
    let mac = |state| {
        said(&[
            ("status", "running"),
            ("current_pass", "plan"),
            ("plan_on", "mac"),
            ("executor", "local"),
            ("route_reason", "assignee_runner"),
            ("local_round_kind", "plan"),
            ("local_state", state),
        ])
    };
    assert_eq!(mac("running"), Some((Local, Planning, false, None)));
    assert_eq!(
        mac("waiting_for_machine"),
        Some((Local, Planning, true, None))
    );
    assert_eq!(mac("checking"), Some((Cloud, Planning, false, None)));
}

#[test]
fn a_working_run_says_where_its_step_runs() {
    let mac = |status, state| {
        said(&[
            ("status", status),
            ("executor", "local"),
            ("route_reason", "assignee_runner"),
            ("origin_executor", "local"),
            ("local_round_kind", "initial"),
            ("local_state", state),
        ])
    };
    for on in ["queued", "running", "needs_answer"] {
        assert_eq!(mac("running", on), Some((Local, Coding, false, None)));
    }
    for off in ["waiting_for_machine", "stopped_reporting"] {
        assert_eq!(mac("running", off), Some((Local, Coding, true, None)));
    }
    // CoderHelm checks what the machine sent, then opens the pull request.
    for cloud in ["uploading", "checking", "pushed"] {
        assert_eq!(
            mac("running", cloud),
            Some((Cloud, Checking, false, None)),
            "{cloud}"
        );
    }
    // Nothing runs: where the code was written.
    for status in [
        "awaiting_ci",
        "needs_input",
        "completed",
        "merged",
        "closed",
    ] {
        assert_eq!(
            mac(status, "pushed"),
            Some((Local, Done, false, None)),
            "{status}"
        );
    }
}

#[test]
fn a_run_that_moved_says_from_where() {
    // The machine went offline halfway, and the cloud finished it.
    let moved = |status| {
        said(&[
            ("status", status),
            ("executor", "cloud"),
            ("route_reason", "assignee_offline_waited"),
            ("origin_executor", "local"),
            ("local_state", "moved_to_cloud"),
        ])
    };
    assert_eq!(moved("running"), Some((Cloud, Coding, false, Some(Local))));
    assert_eq!(moved("merged"), Some((Cloud, Done, false, Some(Local))));
    // Given back a moment ago: the record still names the machine.
    assert_eq!(
        said(&[
            ("status", "running"),
            ("executor", "local"),
            ("local_state", "moved_to_cloud"),
        ]),
        Some((Cloud, Coding, false, Some(Local)))
    );
    // A person moved it to a machine before its coding started.
    assert_eq!(
        said(&[
            ("status", "running"),
            ("executor", "local"),
            ("origin_executor", "cloud"),
            ("local_state", "running"),
        ]),
        Some((Local, Coding, false, Some(Cloud)))
    );
}

#[test]
fn an_old_run_is_in_the_cloud_only_when_it_wrote_code() {
    assert_eq!(
        said(&[("status", "merged"), ("pr_number", "12")]),
        Some((Cloud, Done, false, None))
    );
    assert_eq!(
        said(&[("status", "failed"), ("current_pass", "implement")]),
        Some((Cloud, Done, false, None))
    );
    assert_eq!(said(&[("status", "cancelled")]), None);
    assert_eq!(
        said(&[("status", "completed"), ("ticket_source", "plugin")]),
        Some((Cloud, Done, false, None))
    );
    // Offered to a machine that never took it, then closed.
    assert_eq!(
        said(&[
            ("status", "closed"),
            ("executor", "local"),
            ("route_reason", "assignee_offline_waited"),
            ("local_state", "waiting_for_machine"),
        ]),
        None
    );
}

fn of_run(i: &Item, devices: &[Device], viewer: &str, admin: bool) -> Option<RunPlace> {
    Placed::of_item(i).map(|p| p.seen_by(devices, viewer, admin))
}

fn danas_run() -> Item {
    run(&[
        ("status", "running"),
        ("executor", "local"),
        ("origin_executor", "local"),
        ("local_state", "running"),
        ("runner_device", "dev-1"),
        ("runner_person", "USER#dana"),
        ("runner_person_name", "Dana Ortiz"),
        ("runner_machine", "Dana's desk"),
    ])
}

#[test]
fn a_machines_own_name_goes_to_its_person_and_admins() {
    let mac = Device {
        device_id: "dev-1".into(),
        person_id: "USER#dana".into(),
        person_name: "Dana Ortiz".into(),
        machine_name: "Dana's desk".into(),
        os: Os::Macos,
        state: "active".into(),
        ..Default::default()
    };
    let i = danas_run();
    let see = |viewer: &str, admin| {
        of_run(&i, std::slice::from_ref(&mac), viewer, admin).expect("a place")
    };
    let own = see("USER#dana", false);
    assert!(own.mine);
    assert_eq!(own.machine_name, "Dana's desk");
    assert_eq!(own.machine_os, Some(Os::Macos));
    let mate = see("USER#sam", false);
    assert!(!mate.mine);
    assert_eq!(
        (mate.machine_name.as_str(), mate.person_name.as_str()),
        ("", "Dana Ortiz")
    );
    assert_eq!(see("USER#sam", true).machine_name, "Dana's desk");
    // A machine that was removed since: its kind isn't known.
    let gone = of_run(&i, &[], "USER#sam", false).expect("a place");
    assert_eq!(gone.machine_os, None);
    // A run no machine had a part in names nobody.
    let cloud = of_run(
        &run(&[
            ("status", "running"),
            ("executor", "cloud"),
            ("route_reason", "override_cloud"),
            ("assignee_id", "USER#dana"),
        ]),
        &[mac],
        "USER#dana",
        false,
    )
    .expect("a place");
    assert!(!cloud.mine && cloud.person_name.is_empty() && cloud.machine_name.is_empty());
}

#[test]
fn the_projection_holds_every_field_read() {
    let mut all = danas_run();
    all.insert("title".into(), AttributeValue::S("not read".into()));
    let cut: Item = all
        .iter()
        .filter(|(k, _)| ATTRS.contains(&k.as_str()))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(cut.len(), all.len() - 1);
    assert_eq!(
        of_run(&cut, &[], "USER#dana", false),
        of_run(&all, &[], "USER#dana", false)
    );
}

#[test]
fn what_runs_now_is_counted_by_place() {
    let mut off = danas_run();
    off.insert(
        "local_state".into(),
        AttributeValue::S("waiting_for_machine".into()),
    );
    let cloud = run(&[("status", "running"), ("route_reason", "no_runner")]);
    let undecided = run(&[("status", "running"), ("current_pass", "triage")]);
    let placed: Vec<Placed> = [danas_run(), off, cloud, undecided]
        .iter()
        .filter_map(Placed::of_item)
        .collect();
    let linux = Device {
        os: Os::Linux,
        state: "active".into(),
        ..Default::default()
    };
    let dana = RunningNow::count(&placed, &[], "USER#dana");
    assert_eq!(
        dana,
        RunningNow {
            mine: 1,
            local: 1,
            cloud: 1,
            waiting: 1,
            waiting_mine: 1,
            macs: true,
            my_macs: true
        }
    );
    let sam = RunningNow::count(&placed, &[linux], "USER#sam");
    assert_eq!((sam.mine, sam.local, sam.waiting_mine), (0, 1, 0));
    assert!(!sam.macs && sam.my_macs);
}
