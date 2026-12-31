//! The Jira side of a voyage's tickets, through the CoderHelm app on the
//! team's Jira site.
//!
//! The app already answers its `create_ticket` web trigger with the shared
//! secret; a body with a `voyage` object asks for one operation
//! (`coderhelm-jira/src/voyage.js`), answered with `"voyage": 1`:
//!
//! - `check`: the project, its issue types and the createmeta fields of the
//!   chosen type and of Epic (`/issue/createmeta/{project}/issuetypes/{id}`),
//!   the permissions the app lacks, and the person's (by their linked Jira
//!   account) when Jira lets the app read them;
//! - `search`: tickets carrying a marker label, or with given titles;
//! - `create`: one issue with `parent` (never the old Epic Link field);
//! - `link`: one "Blocks" link, made after both tickets exist;
//! - `transitions` and `transition`: a status move at a run milestone;
//! - `get`: tickets by key (linking existing tickets).
//!
//! An app from before this answers without `voyage` (it reads the body as a
//! plain ticket and refuses it for lacking a project and summary): that is
//! reported as "the Jira app needs its update", never as a Jira refusal.
//!
//! Everything else here is pure: reading createmeta, which required fields
//! still need a value, the fields that can't be set, and which transition a
//! run milestone takes.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{json, Value};

use super::TrackerError;
use crate::mcp_remote::http::{Http, HttpRequest, Limit};

/// What a site's app says when it predates voyages.
pub const OLD_APP: &str = "The CoderHelm app on your Jira site needs its latest update to make these tickets. A Jira admin can update it under Apps, Manage apps.";

/// The app's permissions a voyage needs in a project, and which of them
/// block Create when missing.
pub const APP_NEEDS: &[(&str, bool)] = &[
    ("BROWSE_PROJECTS", true),
    ("CREATE_ISSUES", true),
    ("LINK_ISSUES", false),
    ("TRANSITION_ISSUES", false),
    ("EDIT_ISSUES", false),
];
/// The person's: they make the tickets.
pub const PERSON_NEEDS: &[&str] = &["BROWSE_PROJECTS", "CREATE_ISSUES"];

/// One field of a project's create screen, from createmeta.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MetaField {
    pub id: String,
    pub name: String,
    pub required: bool,
    pub has_default: bool,
    /// `schema.type` (`string`, `option`, `array`, `number`, `user`, ...).
    pub kind: String,
    /// `schema.items` for arrays (`component`, `option`, `string`, ...).
    pub items: String,
    /// `schema.custom`, for custom fields.
    pub custom: String,
    /// The allowed values' names, when Jira lists them.
    pub options: Vec<String>,
}

/// Reads createmeta's fields (`fields` or `values`, paged form; or the old
/// map form keyed by field id).
pub fn parse_createmeta(v: &Value) -> Vec<MetaField> {
    let list: Vec<Value> = match (v.get("fields"), v.get("values"), v.as_array()) {
        (Some(Value::Array(a)), _, _) | (_, Some(Value::Array(a)), _) | (_, _, Some(a)) => {
            a.clone()
        }
        (Some(Value::Object(m)), _, _) => m
            .iter()
            .map(|(k, f)| {
                let mut f = f.clone();
                if f.get("fieldId").is_none() {
                    f["fieldId"] = json!(k);
                }
                f
            })
            .collect(),
        _ => Vec::new(),
    };
    list.iter()
        .filter_map(|f| {
            let id = f["fieldId"].as_str().or(f["key"].as_str())?.to_string();
            Some(MetaField {
                name: f["name"].as_str().unwrap_or(&id).to_string(),
                required: f["required"].as_bool().unwrap_or(false),
                has_default: f["hasDefaultValue"].as_bool().unwrap_or(false),
                kind: f["schema"]["type"].as_str().unwrap_or("").to_string(),
                items: f["schema"]["items"].as_str().unwrap_or("").to_string(),
                custom: f["schema"]["custom"].as_str().unwrap_or("").to_string(),
                options: f["allowedValues"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|o| {
                        o["value"]
                            .as_str()
                            .or(o["name"].as_str())
                            .map(str::to_string)
                    })
                    .collect(),
                id,
            })
        })
        .collect()
}

/// The fields CoderHelm fills itself on every ticket.
pub const OWN_FIELDS: &[&str] = &[
    "project",
    "issuetype",
    "summary",
    "description",
    "parent",
    "labels",
    "reporter",
];

/// The story points field on the create screen, if there is one.
pub fn story_points(meta: &[MetaField]) -> Option<&MetaField> {
    meta.iter().find(|f| {
        let n = super::loose(&f.name);
        n == "story points" || n == "story point estimate" || f.custom.ends_with("jsw-story-points")
    })
}

/// Whether the create screen takes `parent` (an epic over the story).
pub fn takes_parent(meta: &[MetaField]) -> bool {
    meta.iter().any(|f| f.id == "parent")
}

/// One field a person must fill before Create, with the value they gave.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Needed {
    pub field: MetaField,
    pub value: Option<String>,
    /// Why the value can't be used (not one of the allowed values).
    pub problem: Option<String>,
}

/// The required fields CoderHelm doesn't fill and Jira has no default for,
/// with the values given (`given`, by field id or by name).
pub fn required_fields(
    meta: &[MetaField],
    given: &BTreeMap<String, String>,
    project: &str,
) -> Vec<Needed> {
    meta.iter()
        .filter(|f| f.required && !f.has_default && !OWN_FIELDS.contains(&f.id.as_str()))
        .map(|f| {
            let value = given
                .get(&f.id)
                .or_else(|| {
                    given
                        .iter()
                        .find(|(k, _)| super::loose(k) == super::loose(&f.name))
                        .map(|x| x.1)
                })
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty());
            let problem = value.as_ref().and_then(|v| {
                (!f.options.is_empty() && !f.options.iter().any(|o| o.eq_ignore_ascii_case(v)))
                    .then(|| format!("{} \"{v}\" doesn't exist in {project}.", f.name))
            });
            Needed {
                field: f.clone(),
                value,
                problem,
            }
        })
        .collect()
}

/// The value Jira takes for a field, from the text a person gave.
pub fn field_value(f: &MetaField, v: &str) -> Value {
    let pick = f
        .options
        .iter()
        .find(|o| o.eq_ignore_ascii_case(v))
        .cloned()
        .unwrap_or_else(|| v.to_string());
    match (f.kind.as_str(), f.items.as_str()) {
        ("option", _) => json!({ "value": pick }),
        ("array", "option") => json!([{ "value": pick }]),
        ("array", "component" | "version") => json!([{ "name": pick }]),
        ("array", "string") => json!([pick]),
        ("array", "user") => json!([{ "accountId": pick }]),
        ("number", _) => v
            .trim()
            .parse::<f64>()
            .map(|n| json!(n))
            .unwrap_or(json!(pick)),
        ("user", _) => json!({ "accountId": pick }),
        ("priority" | "version" | "component" | "resolution", _) => json!({ "name": pick }),
        _ => json!(pick),
    }
}

/// Story points from an item's size, when the field is on the screen.
pub fn points(size: crate::voyage::Size) -> f64 {
    match size {
        crate::voyage::Size::Small => 1.0,
        crate::voyage::Size::Medium => 3.0,
        crate::voyage::Size::Large => 5.0,
    }
}

/// When a run moves a ticket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Moment {
    Started,
    PrOpen,
    Merged,
}

/// One transition a ticket can take.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transition {
    pub id: String,
    pub name: String,
    pub to: String,
    /// The target status's category key: `new`, `indeterminate` or `done`.
    pub category: String,
    /// The transition's screen asks for fields other than the resolution:
    /// CoderHelm can't fill them, so it never takes this move.
    pub needs_fields: bool,
    /// The screen asks for a resolution.
    pub needs_resolution: bool,
    /// The resolution to give: "Done" when it is allowed, else the first.
    pub resolution: Option<String>,
}

pub fn parse_transitions(v: &Value) -> Vec<Transition> {
    v["transitions"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|t| {
            Some(Transition {
                id: t["id"]
                    .as_str()
                    .map(str::to_string)
                    .or(t["id"].as_u64().map(|n| n.to_string()))?,
                name: t["name"].as_str().unwrap_or("").to_string(),
                to: t["to"]["name"].as_str().unwrap_or("").to_string(),
                category: t["to"]["statusCategory"]["key"]
                    .as_str()
                    .or(t["to"]["category"].as_str())
                    .unwrap_or("")
                    .to_string(),
                needs_fields: t["fields"].as_object().is_some_and(|f| {
                    f.iter().any(|(k, v)| {
                        k != "resolution" && v["required"] == true && v["hasDefaultValue"] != true
                    })
                }),
                needs_resolution: t["fields"]["resolution"]["required"] == true,
                resolution: {
                    let names: Vec<String> = t["fields"]["resolution"]["allowedValues"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|r| r["name"].as_str().map(str::to_string))
                        .collect();
                    names
                        .iter()
                        .find(|n| n.eq_ignore_ascii_case("done") || n.eq_ignore_ascii_case("fixed"))
                        .or(names.first())
                        .cloned()
                },
            })
        })
        .collect()
}

/// The transition a run milestone takes, from the ticket's current status
/// category. `None` when the ticket is there already or the workflow has
/// no fitting move (the ticket then stays, and the comment says where the
/// run is).
pub fn pick_transition<'a>(
    all: &'a [Transition],
    m: Moment,
    current_category: &str,
) -> Option<&'a Transition> {
    let ok: Vec<Transition> = all.iter().filter(|t| !t.needs_fields).cloned().collect();
    let picked = pick_among(&ok, m, current_category)?;
    all.iter().find(|t| t.id == picked.id)
}

fn pick_among<'a>(
    ts: &'a [Transition],
    m: Moment,
    current_category: &str,
) -> Option<&'a Transition> {
    let review = |t: &&Transition| {
        let n = format!("{} {}", t.to, t.name).to_ascii_lowercase();
        n.contains("review")
    };
    match m {
        Moment::Started => {
            if current_category != "new" && !current_category.is_empty() {
                return None;
            }
            let ip: Vec<&Transition> = ts
                .iter()
                .filter(|t| t.category == "indeterminate")
                .collect();
            ip.iter()
                .find(|t| t.to.to_ascii_lowercase().contains("progress"))
                .or_else(|| ip.iter().find(|t| !review(t)))
                .copied()
        }
        Moment::PrOpen => {
            if current_category == "done" {
                return None;
            }
            ts.iter()
                .filter(|t| t.category == "indeterminate")
                .find(review)
        }
        Moment::Merged => {
            if current_category == "done" {
                return None;
            }
            let done: Vec<&Transition> = ts.iter().filter(|t| t.category == "done").collect();
            done.iter()
                .find(|t| t.to.eq_ignore_ascii_case("done"))
                .or_else(|| done.first())
                .copied()
        }
    }
}

/// What `check` answered, read.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Checked {
    pub project_key: String,
    pub project_name: String,
    /// `(id, name)` of the story type asked for (or Story, else Task).
    pub issue_type: Option<(String, String)>,
    pub epic_type: Option<(String, String)>,
    pub fields: Vec<MetaField>,
    pub epic_fields: Vec<MetaField>,
    /// The app's missing permissions.
    pub app_missing: Vec<String>,
    /// The person's missing permissions, when Jira let the app read them.
    pub person_missing: Option<Vec<String>>,
    /// Why the person's permissions couldn't be read.
    pub person_why: String,
}

/// One ticket found.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Found {
    pub key: String,
    pub id: String,
    pub summary: String,
    pub status: String,
    pub category: String,
    pub description: String,
}

fn found(v: &Value) -> Vec<Found> {
    v["issues"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|i| {
            Some(Found {
                key: i["key"].as_str()?.to_string(),
                id: i["id"].as_str().unwrap_or("").to_string(),
                summary: i["summary"].as_str().unwrap_or("").to_string(),
                status: i["status"].as_str().unwrap_or("").to_string(),
                category: i["category"].as_str().unwrap_or("").to_string(),
                description: i["description"].as_str().unwrap_or("").to_string(),
            })
        })
        .collect()
}

/// One issue to make.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct NewIssue {
    pub project: String,
    pub issue_type_id: String,
    pub summary: String,
    pub description: String,
    pub parent: Option<String>,
    pub labels: Vec<String>,
    /// Extra fields by id, already in Jira's shape ([`field_value`]).
    pub fields: BTreeMap<String, Value>,
}

/// The CoderHelm app on one Jira site.
#[derive(Clone)]
pub struct ForgeJira {
    http: Arc<dyn Http>,
    url: String,
    secret: String,
    /// `https://<site>.atlassian.net`, for links.
    pub site: String,
}

// By hand, so the secret never reaches a log.
impl std::fmt::Debug for ForgeJira {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ForgeJira")
            .field("site", &self.site)
            .finish_non_exhaustive()
    }
}

impl ForgeJira {
    /// `url` is the app's `create_ticket` trigger (`JIRA#config`'s
    /// `create_ticket_url`), `secret` its `forge_secret`.
    pub fn new(http: Arc<dyn Http>, url: &str, secret: &str, site: &str) -> Self {
        ForgeJira {
            http,
            url: url.to_string(),
            secret: secret.to_string(),
            site: site.trim_end_matches('/').to_string(),
        }
    }

    /// A ticket's address on the site.
    pub fn browse(&self, key: &str) -> String {
        format!("{}/browse/{key}", self.site)
    }

    /// The body sent for one operation (no secret in the operation itself:
    /// what looks like one is taken out of its texts).
    pub fn body(&self, op: &Value) -> Value {
        json!({ "forge_secret": self.secret, "voyage": crate::left_out::clean(op) })
    }

    async fn op(&self, op: Value) -> Result<Value, TrackerError> {
        let req = HttpRequest::json(&self.url, &self.body(&op), Limit::Mcp).no_redirects();
        let r = self
            .http
            .send(req)
            .await
            .map_err(|e| TrackerError::new(0, format!("Jira couldn't be reached: {e}")))?;
        let v = r.json().unwrap_or(Value::Null);
        if v["voyage"].as_u64() != Some(1) {
            if r.status == 401 {
                return Err(TrackerError::new(401, "The CoderHelm app on your Jira site refused CoderHelm's key. Connect Jira again under Settings, Integrations."));
            }
            return Err(TrackerError::new(
                if r.status >= 500 { r.status } else { 426 },
                OLD_APP,
            ));
        }
        if v["ok"] == false {
            let status = v["status"].as_u64().unwrap_or(r.status as u64) as u16;
            let mut reason = v["reason"]
                .as_str()
                .unwrap_or("Jira refused")
                .trim()
                .to_string();
            if status == 429 {
                reason = match v["retry_after"].as_u64() {
                    Some(s) => format!("rate limit, try again in {s} s."),
                    None => "rate limit, try again in a minute.".into(),
                };
            }
            return Err(TrackerError::new(status, super::cut(&reason, 300)));
        }
        Ok(v)
    }

    /// Permissions and the create screen of `project` for `issue_type`
    /// (Story unless named), as the app and as the person (`account_id`).
    pub async fn check(
        &self,
        project: &str,
        issue_type: &str,
        account_id: Option<&str>,
    ) -> Result<Checked, TrackerError> {
        let mut op = json!({
            "op": "check",
            "project": project,
            "issue_type": issue_type,
            "app_permissions": APP_NEEDS.iter().map(|p| p.0).collect::<Vec<_>>(),
            "person_permissions": PERSON_NEEDS,
        });
        if let Some(a) = account_id.filter(|a| !a.is_empty()) {
            op["account_id"] = json!(a);
        }
        let v = self.op(op).await?;
        let ty = |k: &str| {
            v[k]["id"].as_str().map(|id| {
                (
                    id.to_string(),
                    v[k]["name"].as_str().unwrap_or("").to_string(),
                )
            })
        };
        let strings = |x: &Value| -> Vec<String> {
            x.as_array()
                .into_iter()
                .flatten()
                .filter_map(|s| s.as_str().map(str::to_string))
                .collect()
        };
        Ok(Checked {
            project_key: v["project"]["key"].as_str().unwrap_or(project).to_string(),
            project_name: v["project"]["name"].as_str().unwrap_or("").to_string(),
            issue_type: ty("issue_type"),
            epic_type: ty("epic_type"),
            fields: parse_createmeta(&v["fields"]),
            epic_fields: parse_createmeta(&v["epic_fields"]),
            app_missing: strings(&v["app_missing"]),
            person_missing: (v["person"]["checked"] == true)
                .then(|| strings(&v["person"]["missing"])),
            person_why: v["person"]["why"].as_str().unwrap_or("").to_string(),
        })
    }

    /// The ticket carrying `marker`, if one was made.
    pub async fn find_marker(
        &self,
        project: &str,
        marker: &str,
    ) -> Result<Option<Found>, TrackerError> {
        let v = self
            .op(json!({ "op": "search", "project": project, "label": marker }))
            .await?;
        Ok(found(&v).into_iter().next())
    }

    /// Open tickets in `project` whose summary is one of `titles` (Jira
    /// matches words; the caller compares loosely).
    pub async fn find_titles(
        &self,
        project: &str,
        titles: &[String],
    ) -> Result<Vec<Found>, TrackerError> {
        if titles.is_empty() {
            return Ok(Vec::new());
        }
        let v = self
            .op(json!({ "op": "search", "project": project, "titles": titles }))
            .await?;
        Ok(found(&v))
    }

    pub async fn get(&self, keys: &[String]) -> Result<Vec<Found>, TrackerError> {
        let v = self.op(json!({ "op": "get", "keys": keys })).await?;
        Ok(found(&v))
    }

    /// Makes one issue: `(key, id)`.
    pub async fn create(&self, n: &NewIssue) -> Result<(String, String), TrackerError> {
        let mut op = json!({
            "op": "create",
            "project": n.project,
            "issue_type_id": n.issue_type_id,
            "summary": super::cut(&n.summary, 254),
            "description": n.description,
            "labels": n.labels,
            "fields": n.fields,
        });
        if let Some(p) = &n.parent {
            op["parent"] = json!(p);
        }
        let v = self.op(op).await?;
        let key = v["key"]
            .as_str()
            .ok_or_else(|| TrackerError::new(502, "Jira made no key"))?;
        Ok((key.to_string(), v["id"].as_str().unwrap_or("").to_string()))
    }

    /// `blocker` blocks `blocked` (a "Blocks" link).
    pub async fn link(&self, blocker: &str, blocked: &str) -> Result<(), TrackerError> {
        self.op(json!({ "op": "link", "blocker": blocker, "blocked": blocked }))
            .await
            .map(|_| ())
    }

    /// Takes away the "Blocks" link `blocker` -> `blocked`: the app finds
    /// the link's id in `blocked`'s issue links and deletes it
    /// (`DELETE /rest/api/3/issueLink/{id}`). `Ok(false)` when there was no
    /// such link.
    pub async fn unlink(&self, blocker: &str, blocked: &str) -> Result<bool, TrackerError> {
        let v = self
            .op(json!({ "op": "unlink", "blocker": blocker, "blocked": blocked }))
            .await?;
        Ok(v["existed"] != false)
    }

    /// Sets `key`'s assignee to a Jira account, or clears it.
    pub async fn set_assignee(
        &self,
        key: &str,
        account_id: Option<&str>,
    ) -> Result<(), TrackerError> {
        self.op(json!({ "op": "assign", "key": key, "account_id": account_id }))
            .await
            .map(|_| ())
    }

    /// Moves `key` for a run milestone; `Ok(None)` when it stays (it is
    /// there already, or the workflow has no move that fits, or every
    /// fitting move asks for a field CoderHelm can't fill).
    pub async fn move_for(&self, key: &str, m: Moment) -> Result<Option<String>, TrackerError> {
        let v = self.op(json!({ "op": "transitions", "key": key })).await?;
        let ts = parse_transitions(&v);
        let current = v["category"].as_str().unwrap_or("");
        let Some(t) = pick_transition(&ts, m, current) else {
            return Ok(None);
        };
        let mut op = json!({ "op": "transition", "key": key, "id": t.id });
        if t.needs_resolution {
            op["resolution"] = json!(t.resolution.clone().unwrap_or_else(|| "Done".into()));
        }
        self.op(op).await?;
        Ok(Some(t.to.clone()))
    }

    /// The epic: its summary, status and project (`epic` operation).
    pub async fn epic(&self, key: &str) -> Result<super::epic::EpicInfo, TrackerError> {
        let v = self.op(json!({ "op": "epic", "key": key })).await?;
        let e = &v["epic"];
        Ok(super::epic::EpicInfo {
            key: e["key"].as_str().unwrap_or(key).to_string(),
            summary: e["summary"].as_str().unwrap_or("").to_string(),
            status: e["status"].as_str().unwrap_or("").to_string(),
            category: e["category"].as_str().unwrap_or("").to_string(),
            project: e["project"]["key"].as_str().unwrap_or("").to_string(),
            style: e["project"]["style"].as_str().unwrap_or("").to_string(),
            archived: e["project"]["archived"] == true,
        })
    }

    /// One page of the epic's children, by rank, and the next page's token.
    pub async fn children(
        &self,
        key: &str,
        page: Option<&str>,
    ) -> Result<(Vec<super::epic::Child>, Option<String>), TrackerError> {
        let mut op = json!({ "op": "children", "key": key });
        if let Some(p) = page {
            op["page"] = json!(p);
        }
        let v = self.op(op).await?;
        let kids = v["issues"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(super::epic::child_of)
            .collect();
        Ok((
            kids,
            v["next"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_string),
        ))
    }

    /// Where issues are now: their parent and type, or that Jira says they
    /// don't exist or won't show them (`issues` operation).
    pub async fn whereabouts(
        &self,
        keys: &[String],
    ) -> Result<Vec<super::epic::Gone>, TrackerError> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let v = self
            .op(json!({ "op": "issues", "keys": keys.iter().take(50).collect::<Vec<_>>() }))
            .await?;
        Ok(v["issues"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|i| {
                Some(super::epic::Gone {
                    key: i["key"].as_str()?.to_string(),
                    deleted: i["status"].as_u64() == Some(404) && i["found"] != true,
                    hidden: i["status"].as_u64() == Some(403),
                    parent: i["parent"].as_str().unwrap_or("").to_string(),
                    issue_type: i["issue_type"].as_str().unwrap_or("").to_string(),
                    hierarchy: i["hierarchy"].as_i64().unwrap_or(0) as i32,
                })
            })
            .collect())
    }

    /// Sets a ticket's summary and description (`edit` operation).
    pub async fn edit(
        &self,
        key: &str,
        summary: Option<&str>,
        description: Option<&str>,
    ) -> Result<(), TrackerError> {
        let mut op = json!({ "op": "edit", "key": key });
        if let Some(s) = summary {
            op["summary"] = json!(super::cut(s, 254));
        }
        if let Some(d) = description {
            op["description"] = json!(d);
        }
        self.op(op).await.map(|_| ())
    }

    /// One page of the open epics in `projects`, oldest first, and the next
    /// page's token (`epics` operation).
    pub async fn epics(
        &self,
        projects: &[String],
        page: Option<&str>,
    ) -> Result<(Vec<super::epic_discover::OpenEpic>, Option<String>), TrackerError> {
        let mut op = json!({ "op": "epics", "projects": projects });
        if let Some(p) = page {
            op["page"] = json!(p);
        }
        let v = self.op(op).await?;
        let list = v["epics"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(super::epic_discover::open_epic_of)
            .collect();
        Ok((
            list,
            v["next"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_string),
        ))
    }

    /// Adds a comment (`comment` operation).
    pub async fn comment(&self, key: &str, text: &str) -> Result<(), TrackerError> {
        self.op(json!({ "op": "comment", "key": key, "text": super::cut(text, 4000) }))
            .await
            .map(|_| ())
    }
}

/// Whether a refusal means the app predates an operation: an app from
/// before epic sync answers `unknown operation`.
pub fn is_old_op(e: &TrackerError) -> bool {
    e.status == 426 || (e.status == 400 && e.reason.contains("unknown operation"))
}

#[doc(hidden)]
pub mod fake {
    //! The app's `voyage` operations over an in-memory project.

    use super::*;
    use crate::mcp_remote::http::{HttpError, HttpResponse};
    use std::collections::HashMap;
    use std::sync::Mutex;

    #[derive(Default)]
    pub struct State {
        pub issues: Vec<Value>,
        pub links: Vec<(String, String)>,
        pub moves: Vec<(String, String)>,
        /// Summaries refused once with (status, reason).
        pub refuse: HashMap<String, (u16, String)>,
        pub app_missing: Vec<String>,
        pub person_missing: Option<Vec<String>>,
        /// The create screen's fields for stories.
        pub fields: Value,
        /// Answer like an app from before voyages.
        pub old: bool,
        pub ops: Vec<String>,
        /// Answer epic sync's operations like an app from before it.
        pub no_epic_ops: bool,
        /// Children per page (100 when 0).
        pub page_size: usize,
        /// Operations refused once with (status, reason), by name.
        pub refuse_op: HashMap<String, (u16, String)>,
        /// Keys the app can't see.
        pub hidden: Vec<String>,
        /// Edits made: (key, the operation).
        pub edits: Vec<(String, Value)>,
        pub comments: Vec<(String, String)>,
        /// The workflow's moves, when not the usual three.
        pub transitions: Option<Value>,
        /// The project is archived.
        pub archived: bool,
        /// `epics` pages from this position on are refused with a 429.
        pub epics_refused_from: Option<usize>,
        /// Assignees set: (key, the account, none when cleared).
        pub assigns: Vec<(String, Option<String>)>,
    }

    impl State {
        /// Adds an issue in the flat shape the app answers with.
        pub fn put(&mut self, v: Value) {
            let key = v["key"].as_str().unwrap_or("").to_string();
            self.issues.retain(|i| i["key"] != key.as_str());
            self.issues.push(v);
        }
        pub fn get_mut(&mut self, key: &str) -> Option<&mut Value> {
            self.issues.iter_mut().find(|i| i["key"] == key)
        }
    }

    #[derive(Default)]
    pub struct FakeJira(pub Mutex<State>);

    impl FakeJira {
        pub fn acme() -> FakeJira {
            let f = FakeJira::default();
            f.0.lock().unwrap().fields = json!([
                { "fieldId": "summary", "name": "Summary", "required": true, "schema": { "type": "string" } },
                { "fieldId": "parent", "name": "Parent", "required": false, "schema": { "type": "issuelink" } },
                { "fieldId": "customfield_10001", "name": "Team", "required": true,
                  "schema": { "type": "option", "custom": "x:select" },
                  "allowedValues": [{ "value": "Checkout" }, { "value": "Payments" }] },
                { "fieldId": "components", "name": "Component", "required": true,
                  "schema": { "type": "array", "items": "component" },
                  "allowedValues": [{ "name": "Web" }, { "name": "API" }] },
            ]);
            f
        }
    }

    fn answer(status: u16, v: Value) -> Result<HttpResponse, HttpError> {
        Ok(HttpResponse {
            status,
            headers: vec![],
            body: serde_json::to_vec(&v).unwrap(),
        })
    }

    #[async_trait::async_trait]
    impl Http for FakeJira {
        async fn send(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
            let body: Value = serde_json::from_slice(req.body.as_deref().unwrap_or(b"{}")).unwrap();
            let mut s = self.0.lock().unwrap();
            if body["forge_secret"] != "s3cret" {
                return answer(401, json!({ "error": "unauthorized" }));
            }
            if s.old {
                return answer(400, json!({ "error": "projectKey and summary required" }));
            }
            let op = &body["voyage"];
            let name = op["op"].as_str().unwrap_or("").to_string();
            s.ops.push(name.clone());
            if let Some((st, why)) = s.refuse_op.remove(&name) {
                let mut a = json!({ "voyage": 1, "ok": false, "status": st, "reason": why });
                if st == 429 {
                    a["retry_after"] = json!(30);
                }
                return answer(200, a);
            }
            let epic_op = matches!(
                name.as_str(),
                "epic" | "children" | "issues" | "edit" | "comment" | "epics"
            );
            if s.no_epic_ops && epic_op {
                return answer(
                    200,
                    json!({ "voyage": 1, "ok": false, "status": 400, "reason": "unknown operation" }),
                );
            }
            match name.as_str() {
                "epic" => {
                    let key = op["key"].as_str().unwrap_or("");
                    if s.hidden.iter().any(|h| h == key) {
                        return answer(
                            200,
                            json!({ "voyage": 1, "ok": false, "status": 404, "reason": "Issue does not exist or you do not have permission to see it." }),
                        );
                    }
                    match s.issues.iter().find(|i| i["key"] == key) {
                        Some(e) => answer(
                            200,
                            json!({ "voyage": 1, "ok": true, "epic": {
                                "key": key, "summary": e["summary"], "status": e["status"], "category": e["category"],
                                "project": { "key": key.split('-').next().unwrap_or(""), "style": "next-gen", "archived": s.archived },
                            }}),
                        ),
                        None => answer(
                            200,
                            json!({ "voyage": 1, "ok": false, "status": 404, "reason": "Issue does not exist or you do not have permission to see it." }),
                        ),
                    }
                }
                "children" => {
                    let key = op["key"].as_str().unwrap_or("");
                    let size = if s.page_size == 0 { 100 } else { s.page_size };
                    let start: usize = op["page"]
                        .as_str()
                        .and_then(|p| p.parse().ok())
                        .unwrap_or(0);
                    let mut kids: Vec<Value> = s
                        .issues
                        .iter()
                        .filter(|i| {
                            i["parent"] == key && !s.hidden.iter().any(|h| i["key"] == h.as_str())
                        })
                        .filter(|i| i["hierarchy"].as_i64().unwrap_or(0) >= 0)
                        .cloned()
                        .collect();
                    kids.sort_by(|a, b| {
                        a["rank"]
                            .as_str()
                            .unwrap_or("")
                            .cmp(b["rank"].as_str().unwrap_or(""))
                    });
                    let page: Vec<Value> = kids.iter().skip(start).take(size).cloned().collect();
                    let next = (start + size < kids.len()).then(|| (start + size).to_string());
                    answer(
                        200,
                        json!({ "voyage": 1, "ok": true, "issues": page, "next": next }),
                    )
                }
                "epics" => {
                    // The open epics of the projects, oldest (by key number)
                    // first, a page at a time.
                    let projects: Vec<String> = op["projects"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|k| k.as_str().map(str::to_string))
                        .collect();
                    let size = if s.page_size == 0 { 100 } else { s.page_size };
                    let start: usize = op["page"]
                        .as_str()
                        .and_then(|p| p.parse().ok())
                        .unwrap_or(0);
                    if s.epics_refused_from.is_some_and(|n| start >= n) {
                        return answer(
                            200,
                            json!({ "voyage": 1, "ok": false, "status": 429, "reason": "Rate limited", "retry_after": 30 }),
                        );
                    }
                    let num = |i: &Value| {
                        i["key"]
                            .as_str()
                            .and_then(|k| k.rsplit('-').next())
                            .and_then(|n| n.parse::<u64>().ok())
                            .unwrap_or(0)
                    };
                    let mut open: Vec<Value> = s
                        .issues
                        .iter()
                        .filter(|i| i["hierarchy"].as_i64().unwrap_or(0) >= 1)
                        .filter(|i| i["category"] != "done")
                        .filter(|i| {
                            let p = i["key"]
                                .as_str()
                                .unwrap_or("")
                                .split('-')
                                .next()
                                .unwrap_or("");
                            projects.iter().any(|x| x == p)
                        })
                        .filter(|i| !s.hidden.iter().any(|h| i["key"] == h.as_str()))
                        .cloned()
                        .collect();
                    open.sort_by_key(num);
                    let page: Vec<Value> = open
                        .iter()
                        .skip(start)
                        .take(size)
                        .map(|i| {
                            let key = i["key"].as_str().unwrap_or("");
                            json!({ "key": key, "summary": i["summary"], "status": i["status"], "category": i["category"],
                                "project": key.split('-').next().unwrap_or(""), "hierarchy": 1 })
                        })
                        .collect();
                    let next = (start + size < open.len()).then(|| (start + size).to_string());
                    answer(
                        200,
                        json!({ "voyage": 1, "ok": true, "epics": page, "next": next }),
                    )
                }
                "issues" => {
                    let keys: Vec<String> = op["keys"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|k| k.as_str().map(str::to_string))
                        .collect();
                    let out: Vec<Value> = keys
                        .iter()
                        .map(|k| {
                            if s.hidden.contains(k) {
                                return json!({ "key": k, "found": false, "status": 403 });
                            }
                            match s.issues.iter().find(|i| i["key"] == k.as_str()) {
                                Some(i) => json!({ "key": k, "found": true, "status": 200, "parent": i["parent"], "issue_type": i["issue_type"], "hierarchy": i["hierarchy"].as_i64().unwrap_or(0) }),
                                None => json!({ "key": k, "found": false, "status": 404 }),
                            }
                        })
                        .collect();
                    answer(200, json!({ "voyage": 1, "ok": true, "issues": out }))
                }
                "edit" => {
                    let key = op["key"].as_str().unwrap_or("").to_string();
                    s.edits.push((key.clone(), op.clone()));
                    if let Some(i) = s.issues.iter_mut().find(|i| i["key"] == key.as_str()) {
                        if let Some(t) = op["summary"].as_str() {
                            i["summary"] = json!(t);
                        }
                        if let Some(d) = op["description"].as_str() {
                            i["description"] = json!(d);
                        }
                    }
                    answer(200, json!({ "voyage": 1, "ok": true }))
                }
                "comment" => {
                    s.comments.push((
                        op["key"].as_str().unwrap_or("").into(),
                        op["text"].as_str().unwrap_or("").into(),
                    ));
                    answer(200, json!({ "voyage": 1, "ok": true }))
                }
                "check" => answer(
                    200,
                    json!({
                        "voyage": 1, "ok": true,
                        "project": { "key": op["project"], "name": "Checkout" },
                        "issue_type": { "id": "10001", "name": "Story" },
                        "epic_type": { "id": "10000", "name": "Epic" },
                        "fields": s.fields, "epic_fields": [],
                        "app_missing": s.app_missing,
                        "person": match &s.person_missing {
                            Some(m) => json!({ "checked": true, "missing": m }),
                            None => json!({ "checked": false, "why": "Jira doesn't let the app read other people's permissions." }),
                        },
                    }),
                ),
                "search" => {
                    let label = op["label"].as_str();
                    let titles: Vec<String> = op["titles"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|t| t.as_str().map(super::super::loose))
                        .collect();
                    let hits: Vec<Value> = s
                        .issues
                        .iter()
                        .filter(|i| match label {
                            Some(l) => i["labels"].as_array().unwrap().iter().any(|x| x == l),
                            None => titles
                                .contains(&super::super::loose(i["summary"].as_str().unwrap())),
                        })
                        .cloned()
                        .collect();
                    answer(200, json!({ "voyage": 1, "ok": true, "issues": hits }))
                }
                "get" => {
                    let keys: Vec<&str> = op["keys"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter_map(|k| k.as_str())
                        .collect();
                    let hits: Vec<Value> = s
                        .issues
                        .iter()
                        .filter(|i| keys.contains(&i["key"].as_str().unwrap()))
                        .cloned()
                        .collect();
                    answer(200, json!({ "voyage": 1, "ok": true, "issues": hits }))
                }
                "create" => {
                    let summary = op["summary"].as_str().unwrap_or("").to_string();
                    if let Some((st, why)) = s.refuse.remove(&summary) {
                        let mut a =
                            json!({ "voyage": 1, "ok": false, "status": st, "reason": why });
                        if st == 429 {
                            a["retry_after"] = json!(40);
                        }
                        return answer(200, a);
                    }
                    let key = format!(
                        "{}-{}",
                        op["project"].as_str().unwrap(),
                        511 + s.issues.len()
                    );
                    let id = (20000 + s.issues.len()).to_string();
                    let rank = format!("0|i{:05}:", s.issues.len());
                    s.issues.push(json!({
                        "key": key, "id": id, "summary": summary,
                        "description": op["description"], "labels": op["labels"], "parent": op["parent"],
                        "fields": op["fields"], "issue_type_id": op["issue_type_id"], "status": "To Do", "category": "new",
                        "hierarchy": 0, "rank": rank,
                    }));
                    answer(
                        200,
                        json!({ "voyage": 1, "ok": true, "key": key, "id": "1" }),
                    )
                }
                "assign" => {
                    s.assigns.push((
                        op["key"].as_str().unwrap_or("").to_string(),
                        op["account_id"].as_str().map(str::to_string),
                    ));
                    answer(200, json!({ "voyage": 1, "ok": true }))
                }
                "unlink" => {
                    let pair = (
                        op["blocker"].as_str().unwrap_or("").to_string(),
                        op["blocked"].as_str().unwrap_or("").to_string(),
                    );
                    let had = s.links.len();
                    s.links.retain(|l| *l != pair);
                    let existed = s.links.len() != had;
                    answer(200, json!({ "voyage": 1, "ok": true, "existed": existed }))
                }
                "link" => {
                    s.links.push((
                        op["blocker"].as_str().unwrap().into(),
                        op["blocked"].as_str().unwrap().into(),
                    ));
                    answer(200, json!({ "voyage": 1, "ok": true }))
                }
                "transitions" if s.transitions.is_some() => answer(
                    200,
                    json!({ "voyage": 1, "ok": true, "category": "indeterminate", "transitions": s.transitions.clone() }),
                ),
                "transitions" => answer(
                    200,
                    json!({
                        "voyage": 1, "ok": true, "category": "new",
                        "transitions": [
                            { "id": "11", "name": "Start", "to": { "name": "In Progress", "statusCategory": { "key": "indeterminate" } } },
                            { "id": "21", "name": "Review", "to": { "name": "In Review", "statusCategory": { "key": "indeterminate" } } },
                            { "id": "31", "name": "Done", "to": { "name": "Done", "statusCategory": { "key": "done" } } },
                        ],
                    }),
                ),
                "transition" => {
                    let key = op["key"].as_str().unwrap().to_string();
                    let (st, cat) = match op["id"].as_str().unwrap_or("") {
                        "11" => ("In Progress", "indeterminate"),
                        "21" => ("In Review", "indeterminate"),
                        _ => ("Done", "done"),
                    };
                    if let Some(i) = s.issues.iter_mut().find(|i| i["key"] == key.as_str()) {
                        i["status"] = json!(st);
                        i["category"] = json!(cat);
                    }
                    s.moves.push((key, op["id"].as_str().unwrap().into()));
                    answer(200, json!({ "voyage": 1, "ok": true }))
                }
                _ => answer(
                    200,
                    json!({ "voyage": 1, "ok": false, "status": 400, "reason": "unknown op" }),
                ),
            }
        }
    }

    pub fn client(f: Arc<FakeJira>) -> ForgeJira {
        ForgeJira::new(
            f,
            "https://example.invalid/x/create_ticket",
            "s3cret",
            "https://acme.atlassian.net",
        )
    }
}

#[cfg(test)]
mod tests {
    use super::fake::{client, FakeJira};
    use super::*;

    #[test]
    fn createmeta_is_read_in_its_paged_and_map_forms() {
        let paged = json!({ "fields": [
            { "fieldId": "customfield_10001", "name": "Team", "required": true, "hasDefaultValue": false,
              "schema": { "type": "option", "custom": "x:select" }, "allowedValues": [{ "value": "Checkout" }] },
            { "fieldId": "customfield_10016", "name": "Story point estimate", "required": false,
              "schema": { "type": "number", "custom": "com.pyxis.greenhopper.jira:jsw-story-points" } },
        ], "maxResults": 50, "total": 2 });
        let m = parse_createmeta(&paged);
        assert_eq!(m.len(), 2);
        assert_eq!(m[0].options, vec!["Checkout".to_string()]);
        assert!(m[0].required && !m[0].has_default);
        assert_eq!(
            story_points(&m).map(|f| f.id.as_str()),
            Some("customfield_10016")
        );
        let old = json!({ "fields": { "components": { "name": "Component", "required": true,
            "schema": { "type": "array", "items": "component" }, "allowedValues": [{ "name": "Web" }] } } });
        let m = parse_createmeta(&old);
        assert_eq!(m[0].id, "components");
        assert_eq!(m[0].items, "component");
        assert!(story_points(&m).is_none());
        assert!(parse_createmeta(&json!({ "values": [] })).is_empty());
    }

    #[test]
    fn required_fields_need_a_value_from_the_list() {
        let m = parse_createmeta(&json!([
            { "fieldId": "summary", "name": "Summary", "required": true, "schema": { "type": "string" } },
            { "fieldId": "reporter", "name": "Reporter", "required": true, "hasDefaultValue": true, "schema": { "type": "user" } },
            { "fieldId": "customfield_10001", "name": "Team", "required": true, "schema": { "type": "option" },
              "allowedValues": [{ "value": "Checkout" }] },
            { "fieldId": "components", "name": "Component", "required": true,
              "schema": { "type": "array", "items": "component" }, "allowedValues": [{ "name": "Web" }] },
            { "fieldId": "duedate", "name": "Due date", "required": false, "schema": { "type": "date" } },
        ]));
        let given = BTreeMap::from([
            ("customfield_10001".to_string(), "checkout".to_string()),
            ("Component".to_string(), "Jobs".to_string()),
        ]);
        let n = required_fields(&m, &given, "ACME");
        assert_eq!(n.len(), 2, "summary is CoderHelm's, reporter has a default");
        assert_eq!(n[0].value.as_deref(), Some("checkout"));
        assert_eq!(n[0].problem, None);
        assert_eq!(
            n[1].problem.as_deref(),
            Some("Component \"Jobs\" doesn't exist in ACME.")
        );
        assert_eq!(
            field_value(&n[0].field, "checkout"),
            json!({ "value": "Checkout" })
        );
        assert_eq!(field_value(&n[1].field, "web"), json!([{ "name": "Web" }]));
        let num = MetaField {
            kind: "number".into(),
            ..MetaField::default()
        };
        assert_eq!(field_value(&num, "3"), json!(3.0));
    }

    #[test]
    fn transitions_follow_run_milestones() {
        let ts = parse_transitions(&json!({ "transitions": [
            { "id": "11", "name": "Start", "to": { "name": "In Progress", "statusCategory": { "key": "indeterminate" } } },
            { "id": "21", "name": "Ready for review", "to": { "name": "In Review", "statusCategory": { "key": "indeterminate" } } },
            { "id": "31", "name": "Won't do", "to": { "name": "Closed", "statusCategory": { "key": "done" } } },
            { "id": 41, "name": "Finish", "to": { "name": "Done", "statusCategory": { "key": "done" } } },
        ]}));
        assert_eq!(
            pick_transition(&ts, Moment::Started, "new").map(|t| t.id.as_str()),
            Some("11")
        );
        assert_eq!(pick_transition(&ts, Moment::Started, "indeterminate"), None);
        assert_eq!(
            pick_transition(&ts, Moment::PrOpen, "indeterminate").map(|t| t.id.as_str()),
            Some("21")
        );
        assert_eq!(
            pick_transition(&ts, Moment::Merged, "indeterminate").map(|t| t.id.as_str()),
            Some("41")
        );
        assert_eq!(pick_transition(&ts, Moment::Merged, "done"), None);
        let no_review: Vec<Transition> = ts.iter().filter(|t| t.id != "21").cloned().collect();
        assert_eq!(
            pick_transition(&no_review, Moment::PrOpen, "indeterminate"),
            None
        );
    }

    #[tokio::test]
    async fn operations_go_to_the_app_with_its_secret() {
        let f = Arc::new(FakeJira::acme());
        let j = client(f.clone());
        let body = j.body(&json!({ "op": "check" }));
        assert_eq!(body["forge_secret"], "s3cret");
        assert!(!format!("{j:?}").contains("s3cret"));
        let c = j.check("ACME", "Story", None).await.unwrap();
        assert_eq!(c.issue_type, Some(("10001".into(), "Story".into())));
        assert_eq!(c.person_missing, None);
        assert!(c.person_why.contains("other people's"));
        let (key, _) = j
            .create(&NewIssue {
                project: "ACME".into(),
                summary: "Table".into(),
                parent: Some("ACME-511".into()),
                ..NewIssue::default()
            })
            .await
            .unwrap();
        assert_eq!(key, "ACME-511");
        assert_eq!(f.0.lock().unwrap().issues[0]["parent"], "ACME-511");
        j.link("ACME-511", "ACME-512").await.unwrap();
        assert_eq!(
            j.move_for("ACME-511", Moment::Started)
                .await
                .unwrap()
                .as_deref(),
            Some("In Progress")
        );
        assert_eq!(
            f.0.lock().unwrap().moves,
            vec![("ACME-511".to_string(), "11".to_string())]
        );
    }

    #[tokio::test]
    async fn refusals_carry_jira_reason_and_old_apps_are_named() {
        let f = Arc::new(FakeJira::acme());
        f.0.lock()
            .unwrap()
            .refuse
            .insert("x".into(), (429, "Too many".into()));
        let j = client(f.clone());
        let e = j
            .create(&NewIssue {
                project: "ACME".into(),
                summary: "x".into(),
                ..NewIssue::default()
            })
            .await
            .unwrap_err();
        assert_eq!(e.reason, "rate limit, try again in 40 s.");
        assert!(e.retryable());
        f.0.lock().unwrap().old = true;
        let e = j.check("ACME", "", None).await.unwrap_err();
        assert_eq!(e.reason, OLD_APP);
        assert!(!e.retryable());
    }
}
