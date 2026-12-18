//! Test rows for a person's Jira link, as `routes::foryou_link` writes them
//! (only `crate::identity` reads them; see its test).

use serde_json::json;

use crate::fake_aws::Fake;

/// `user`'s link to `account`, made with `method`, and the account's own
/// row naming `holder`, with the name Jira shows for it.
pub(super) fn link(
    f: &Fake,
    team: &str,
    user: &str,
    account: &str,
    method: &str,
    holder: &str,
    jira_name: &str,
) {
    f.store.put(
        "settings",
        &[
            ("pk", json!(team)),
            (
                "sk",
                json!(common::foryou::jira_link_sk(
                    user.trim_start_matches("USER#")
                )),
            ),
            ("account_id", json!(account)),
            ("method", json!(method)),
        ],
    );
    f.store.put(
        "settings",
        &[
            ("pk", json!(team)),
            ("sk", json!(common::requester::jira_user_sk(account))),
            (common::foryou::FIELD_LINKED_USER, json!(holder)),
            ("name", json!(jira_name)),
        ],
    );
}
