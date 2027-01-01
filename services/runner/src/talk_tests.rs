//! Invented runs only.

use super::*;
use runner_api::steer::Told;
use std::cell::RefCell;

const RUN: &str = "01JRUNFORTALKAAAAAAAAAAAAA";

fn at(s: i64) -> String {
    let t = chrono::DateTime::from_timestamp(1_797_604_200 + s, 0).unwrap();
    t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn said(id: &str, s: i64, text: &str) -> Said {
    Said {
        id: id.into(),
        at: at(s),
        by_name: "Priya".into(),
        text: text.into(),
        ..Default::default()
    }
}

fn wrote(s: i64, text: &str) -> Note {
    Note {
        at: at(s),
        text: text.into(),
    }
}

/// A stand-in for CoderHelm and the run's record here.
#[derive(Default)]
struct World {
    c: RefCell<Conversation>,
    /// The record: what each line has, and where it starts.
    lines: RefCell<Vec<String>>,
    h: Here,
    asked: RefCell<Vec<String>>,
}

impl World {
    fn page(&self, after: Option<&str>) -> (Value, String) {
        let mut ask = |after: &str| {
            self.asked.borrow_mut().push(after.to_string());
            let mut c = self.c.borrow().clone();
            c.notes.retain(|n| n.at.as_str() > after);
            Ok(c)
        };
        let dir = std::env::temp_dir().join(format!("chr-talk-{}", rand::random::<u64>()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("stream");
        std::fs::write(&file, self.lines.borrow().concat()).unwrap();
        let stream = |part: Part| {
            let mut w = Work::default();
            match part {
                Part::From(n) => w.file_from(&file, n).then_some(w),
                _ => {
                    w.file_from(&file, 0);
                    Some(w)
                }
            }
        };
        let (p, c, lost) = page(after_of(after), &self.h, &mut ask, &stream).unwrap();
        let v = answer(RUN, &p, &c, lost);
        let _ = std::fs::remove_dir_all(&dir);
        let cursor = v["cursor"].as_str().unwrap().to_string();
        (v, cursor)
    }

    fn hears(&self, id: &str, bad: bool) {
        let v = json!({"type": "user", "message": {"content": [
            {"type": "tool_result", "tool_use_id": id, "content": "x", "is_error": bad}]}});
        self.lines.borrow_mut().push(format!("{v}\n"));
    }

    fn does(&self, s: i64, id: &str, block: Value) {
        let v = json!({"type": "assistant", "timestamp": at(s),
            "message": {"id": id, "content": [block]}});
        self.lines.borrow_mut().push(format!("{v}\n"));
    }
}

fn texts(v: &Value) -> Vec<&str> {
    let all = v["items"].as_array().unwrap().iter();
    all.map(|i| i["text"].as_str().unwrap()).collect()
}

#[test]
fn a_cloud_run_is_told_in_order_with_only_what_is_known() {
    let w = World::default();
    *w.c.borrow_mut() = Conversation {
        status: "failed".into(),
        messages: vec![
            Said {
                mine: true,
                picked_at: at(12),
                read_at: at(14),
                read: true,
                reply: "I keep it.".into(),
                ..said("01JMA", 10, "Keep the postcode.\nAnd its label.\u{1b}[2J")
            },
            said("01JMB", 20, "Add a test"),
        ],
        notes: vec![
            wrote(1, "Planning"),
            wrote(11, "Tool: read_file \u{2014} path: src/cart.ts"),
        ],
        told: vec![
            Told {
                id: "asked-q1".into(),
                at: at(5),
                kind: "question".into(),
                text: "Which stores?".into(),
                ..Default::default()
            },
            Told {
                id: "answered-q1".into(),
                at: at(6),
                kind: "answer".into(),
                by_name: "Sam".into(),
                text: "Every store".into(),
            },
            Told {
                id: "stopped".into(),
                kind: "error".into(),
                text: "The build broke.".into(),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let (v, _) = w.page(None);
    assert_eq!(
        texts(&v),
        [
            "Planning",
            "Which stores?",
            "Every store",
            "Keep the postcode.\nAnd its label.",
            "Reading src/cart.ts",
            "I keep it.",
            "Add a test",
            "The build broke."
        ]
    );
    let i = &v["items"];
    assert_eq!(
        i[3],
        json!({"id": "01JMA", "at": at(10), "from": "you", "name": "Priya", "kind": "message",
            "text": "Keep the postcode.\nAnd its label.", "state": "read", "read_when": at(14)})
    );
    assert_eq!(i[1]["kind"], "question");
    assert_eq!(
        (&i[2]["kind"], &i[2]["from"]),
        (&json!("answer"), &json!("person"))
    );
    // Cloud steps are sentences alone.
    assert_eq!(i[4]["kind"], "step");
    assert!(i[4].get("command").is_none() && i[4].get("files").is_none());
    // When it replied and stopped isn't known, nor that the other was read.
    assert!(i[5].get("at").is_none() && i[7].get("at").is_none());
    assert_eq!(i[6]["state"], "sent");
    assert!(i[6].get("read_when").is_none());
    assert_eq!(v["read"], json!([{"id": "01JMA", "read_when": at(14)}]));
    assert!(v.get("missed").is_none() && v.get("more").is_none());
}

#[test]
fn after_a_cursor_only_what_is_new_is_told_and_late_replies_too() {
    let w = World::default();
    w.c.borrow_mut().messages = vec![said("01JMA", 10, "Keep the postcode")];
    w.c.borrow_mut().notes = vec![wrote(1, "Planning"), wrote(20, "Writing the code")];
    let (v, first) = w.page(None);
    assert_eq!(v["items"].as_array().unwrap().len(), 3);
    let (v, same) = w.page(Some(&first));
    assert_eq!((texts(&v).len(), &same), (0, &first));
    // It asked for what came since the last note alone.
    assert!(w.asked.borrow().last().unwrap().as_str() > at(19).as_str());
    // The reply belongs to a message told long ago.
    w.c.borrow_mut().messages[0].reply = "I keep it.".into();
    w.c.borrow_mut().messages[0].read = true;
    let (v, next) = w.page(Some(&first));
    assert_eq!(texts(&v), ["I keep it."]);
    assert_eq!(v["read"], json!([{"id": "01JMA"}]));
    assert!(texts(&w.page(Some(&next)).0).is_empty());
    // One that was sent before the last note, and arrived after it.
    w.c.borrow_mut()
        .messages
        .push(said("01JMB", 15, "Add a test"));
    assert_eq!(texts(&w.page(Some(&next)).0), ["Add a test"]);
    // An item's own id does too.
    let id = w.page(None).0["items"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let v = w.page(Some(&id)).0;
    assert_eq!(texts(&v)[0], "Keep the postcode");
    assert!(v.get("missed").is_none());
}

#[test]
fn a_mark_that_is_gone_gives_the_newest_and_says_so() {
    let w = World::default();
    w.c.borrow_mut().notes = vec![wrote(1, "Planning"), wrote(20, "Writing the code")];
    let (_, cursor) = w.page(None);
    // CoderHelm let the oldest go, and what is left is all later.
    let left = |from: i64| {
        let all = (from..from + 200).map(|n| wrote(n, &format!("Step {n}")));
        all.collect::<Vec<_>>()
    };
    w.c.borrow_mut().notes = left(20);
    assert_eq!(texts(&w.page(Some(&cursor)).0)[0], "Step 20");
    w.c.borrow_mut().notes = left(30);
    for odd in [
        cursor.as_str(),
        "01JNOSUCHITEM",
        "c9_what_is_this",
        "\u{1b}",
    ] {
        let (v, _) = w.page(Some(odd));
        assert_eq!(texts(&v).len(), 200, "{odd}");
        assert!(v["missed"].as_str().unwrap().contains("newest"), "{odd}");
    }
}

/// The note of a round is written anew in its place at each step.
#[test]
fn a_note_that_is_written_anew_is_one_new_item() {
    let w = World::default();
    let mut notes = vec![wrote(1, "Planning"), wrote(20, "Fixing CI, step 1 of 3")];
    w.c.borrow_mut().notes = notes.clone();
    let (_, mut cursor) = w.page(None);
    for step in 2..=3 {
        let text = format!("Fixing CI, step {step} of 3");
        notes[1] = wrote(20 * step, &text);
        w.c.borrow_mut().notes = notes.clone();
        let (v, next) = w.page(Some(&cursor));
        assert_eq!(texts(&v), [text]);
        assert!(v.get("missed").is_none(), "{v}");
        assert!(texts(&w.page(Some(&next)).0).is_empty());
        cursor = next;
    }
    // One of the same moment as the last one told.
    notes.push(wrote(60, "Waiting for CI"));
    w.c.borrow_mut().notes = notes;
    let (v, next) = w.page(Some(&cursor));
    assert_eq!(texts(&v), ["Waiting for CI"]);
    assert!(texts(&w.page(Some(&next)).0).is_empty());
}

#[test]
fn a_question_asked_again_is_told_again() {
    let w = World::default();
    let asks = |s: i64| {
        vec![Told {
            id: "asked-q1".into(),
            at: at(s),
            kind: "question".into(),
            text: "Which stores?".into(),
            ..Default::default()
        }]
    };
    w.c.borrow_mut().told = asks(5);
    let (_, cursor) = w.page(None);
    assert!(texts(&w.page(Some(&cursor)).0).is_empty());
    w.c.borrow_mut().told = asks(90_000);
    assert_eq!(texts(&w.page(Some(&cursor)).0), ["Which stores?"]);
}

/// How a step went that was told while it went on.
#[test]
fn a_step_that_fails_later_is_said_once() {
    let mut w = World {
        h: Here {
            session: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let run = |id: &str, what: &str| {
        json!({"type": "tool_use", "id": id, "name": "Bash",
            "input": {"command": format!("npm {what}"), "description": what}})
    };
    w.does(1, "a", run("t1", "lint"));
    w.does(2, "a", run("t2", "test"));
    w.does(3, "a", run("t3", "build"));
    let (v, first) = w.page(None);
    assert!(v.get("changed").is_none(), "{v}");
    w.hears("t1", false);
    w.hears("t2", true);
    let (v, next) = w.page(Some(&first));
    assert!(texts(&v).is_empty(), "{v}");
    let failed = &v["changed"];
    assert_eq!(failed.as_array().unwrap().len(), 1, "{v}");
    assert!(failed[0]["text"].as_str().unwrap().ends_with("(failed)"));
    let all = w.page(None).0;
    assert_eq!(failed[0]["id"], all["items"][1]["id"]);
    assert!(w.page(Some(&next)).0.get("changed").is_none());
    // The session is over, and nothing said how the last one went.
    w.h.session = false;
    let v = w.page(Some(&next)).0;
    let stopped = v["changed"][0]["text"].as_str().unwrap();
    assert!(stopped.ends_with("(stopped)"), "{v}");
}

#[test]
fn a_long_talk_comes_in_pages_without_a_gap() {
    let w = World::default();
    w.c.borrow_mut().notes = vec![wrote(0, "Start")];
    let (_, mut cursor) = w.page(None);
    let more = (1..=450).map(|n| wrote(n, &format!("Step {n}")));
    w.c.borrow_mut().notes.extend(more);
    let mut got = Vec::new();
    for more in [true, true, false] {
        let (v, next) = w.page(Some(&cursor));
        assert_eq!(v.get("more").is_some(), more);
        got.extend(texts(&v).iter().map(|t| t.to_string()));
        cursor = next;
    }
    let want: Vec<String> = (1..=450).map(|n| format!("Step {n}")).collect();
    assert_eq!(got, want);
    let (v, _) = w.page(None);
    assert_eq!((texts(&v).len(), &v["earlier"]), (PAGE, &json!(true)));
}

#[test]
fn a_run_here_has_its_commands_and_files_once() {
    let w = World {
        h: Here {
            session: true,
            own: ["I keep it.".to_string()].into(),
        },
        ..Default::default()
    };
    w.does(
        2,
        "a",
        json!({"type": "text", "text": "I start with the cart."}),
    );
    let read = json!({"type": "tool_use", "id": "t1", "name": "Read",
        "input": {"file_path": "src/cart.ts"}});
    w.does(3, "b", read);
    let run = json!({"type": "tool_use", "id": "t2", "name": "Bash",
        "input": {"command": "npm test", "description": "run the tests"}});
    w.does(4, "c", run);
    // What CoderHelm noted before and meanwhile: nothing here says it.
    w.c.borrow_mut().notes = vec![wrote(-60, "Planning"), wrote(3, "It goes on there")];
    let mut m = said("01JMA", 5, "Keep the postcode");
    m.reply = "I keep it.".into();
    w.c.borrow_mut().messages = vec![m];
    let (v, cursor) = w.page(None);
    assert_eq!(
        texts(&v),
        [
            "Planning",
            "I start with the cart.",
            "It goes on there",
            "Read src/cart.ts",
            "Run the tests",
            "Keep the postcode"
        ]
    );
    assert_eq!(v["items"][3]["files"], json!(["src/cart.ts"]));
    assert_eq!(v["items"][4]["command"], "npm test");
    assert!(v["items"][4].get("files").is_none());
    // Its own words are the reply: told once.
    w.does(8, "d", json!({"type": "text", "text": "I keep it."}));
    let (v, next) = w.page(Some(&cursor));
    assert_eq!(texts(&v), ["I keep it."]);
    assert!(texts(&w.page(Some(&next)).0).is_empty());
    // The ids stay the same however much of the record is read.
    let all = w.page(None).0;
    assert_eq!(all["items"][6]["id"], v["items"][0]["id"]);
    // The record began anew.
    w.lines.borrow_mut().clear();
    w.does(40, "e", json!({"type": "text", "text": "Again."}));
    let v = w.page(Some(&next)).0;
    assert!(v.get("missed").is_some(), "{v}");
}

#[test]
fn a_mark_says_the_same_when_it_is_read_again() {
    let m = Mark {
        message: "01JMB".into(),
        open: vec!["01JMA".into(), "01JMB".into()],
        note: Some((
            1_797_604_200_000,
            vec!["0a1b2c3d".into(), "4e5f6a7b".into()],
        )),
        told: vec!["0a1b2c3d".into()],
        here: (4096, 2),
        steps: vec![(1024, 0), (4096, 1)],
    };
    assert_eq!(Mark::read(&m.write()), Some(m));
    let none = Mark::default();
    assert_eq!(Mark::read(&none.write()), Some(none));
}

#[test]
fn secrets_and_escape_codes_are_left_out() {
    let key = format!("ghp_{}", "a1B2".repeat(9));
    let t = text(&format!(
        "Use {key}\n\u{1b}]0;x\u{7}\u{1b}[31mred\u{1b}[0m  \n"
    ));
    assert!(!t.contains(&key) && !t.contains('\u{1b}'), "{t}");
    assert!(t.ends_with("\nred"), "{t}");
    // A code inside a secret doesn't hide it.
    let t = text(&key.replacen("a1B2", "a1\u{1b}[1mB2", 1));
    assert!(!t.contains("a1B2"), "{t}");
    for (said, left) in [
        ("Keep it\u{1b}[2J", "Keep it"),
        ("\u{1b}[38;5;2m✓\u{1b}[39m ok", "✓ ok"),
        (
            "\u{1b}]8;;https://a.example\u{1b}\\here\u{1b}]8;;\u{1b}\\",
            "here",
        ),
        // No end: every word stays.
        ("\u{1b}]0;the plan\nand more", "]0;the plan\nand more"),
        ("a \u{1b}[31é b", "a [31é b"),
        ("ends with \u{1b}[", "ends with ["),
        ("ends with \u{1b}", "ends with"),
    ] {
        assert_eq!(text(said), left);
    }
}

#[test]
fn a_text_that_is_too_long_is_not_read_to_its_end() {
    let long = std::io::repeat(b'a');
    let t = typed(long).unwrap();
    assert!(runner_api::steer::check(&t).is_err());
    assert_eq!(typed(&b"Keep it"[..]).unwrap(), "Keep it");
    assert!(typed(&[0xff_u8, 0xfe][..]).is_err());
}

#[test]
fn the_same_words_on_their_way_have_one_key() {
    let _h = home::testenv::home("saying");
    home::ensure().unwrap();
    let keys: HashSet<String> = std::thread::scope(|s| {
        let all: Vec<_> = (0..8)
            .map(|_| s.spawn(|| Going::new(RUN, "Keep it").key))
            .collect();
        all.into_iter().map(|t| t.join().unwrap()).collect()
    });
    assert_eq!(keys.len(), 1);
    let again = Going::new(RUN, "Keep it");
    assert!(keys.contains(&again.key));
    assert_ne!(Going::new(RUN, "Keep that").key, again.key);
    again.over();
    assert!(!keys.contains(&Going::new(RUN, "Keep it").key));
}
