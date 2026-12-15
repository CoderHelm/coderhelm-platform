//! The server's single-SELECT parser, compiled into the runner from the
//! same files (`common/src/live/sql.rs` and `redact.rs`), so a query the
//! server would refuse is refused on the machine too, before anything is
//! sent to the person's dev database. One of three read-only layers
//! (`crate::mydb`).

#[allow(dead_code)]
#[path = "../../common/src/live/redact.rs"]
pub mod redact;
#[allow(dead_code)]
#[path = "../../common/src/live/sql.rs"]
pub mod sql;

pub use sql::{check_read_only_sql, CheckedSql};

/// Why a query was refused: the same shape as the server's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepError {
    pub step: &'static str,
    pub message: String,
    pub fix: String,
}

impl StepError {
    pub fn new(step: &'static str, message: impl Into<String>, fix: impl Into<String>) -> Self {
        Self {
            step,
            message: message.into(),
            fix: fix.into(),
        }
    }
}

impl StepError {
    /// The query was refused by the check (the server's own test helper).
    pub fn is_refusal(&self) -> bool {
        self.step == "read_only"
    }
}

impl std::fmt::Display for StepError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.message, self.fix)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_are_refused_before_anything_is_sent() {
        for q in [
            "DELETE FROM saved_carts",
            "UPDATE users SET email = 'x'",
            "INSERT INTO t VALUES (1)",
            "DROP TABLE users",
            "SELECT 1; DELETE FROM users",
            "WITH d AS (DELETE FROM users RETURNING *) SELECT * FROM d",
            "SELECT pg_terminate_backend(1)",
            "COPY users TO '/tmp/x'",
            "SET ROLE admin",
        ] {
            assert!(check_read_only_sql(q, &[]).is_err(), "{q}");
        }
        let ok = check_read_only_sql(
            "SELECT user_id, count(*) FROM saved_carts GROUP BY user_id",
            &[],
        )
        .unwrap();
        assert!(ok.text.ends_with("LIMIT 200"));
    }

    #[test]
    fn hidden_columns_are_refused_by_name() {
        let hidden = vec!["email".to_string()];
        assert!(check_read_only_sql("SELECT email FROM users", &hidden).is_err());
        assert!(check_read_only_sql("SELECT id FROM users WHERE email IS NULL", &hidden).is_ok());
    }
}
