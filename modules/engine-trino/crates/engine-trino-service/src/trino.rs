//! Trino's protocol through `trino-client`, as the job runner's port.

use async_trait::async_trait;
use trino_client::TrinoClient;
use trino_runner::{Answer, Trino, TrinoFailure};

/// Trino through `trino-client`.
#[derive(Debug, Clone)]
pub struct ClientTrino(pub TrinoClient);

/// The error's name and its type (or a refusal's status), and a failed
/// statement's message as Trino gave it (the user's ruling of 2026-12-07,
/// over core decision 0090, point 7.6: the people who run the ETL need the
/// cause where they look); of a `TYPE_MISMATCH`, the types it lists, of a
/// `COLUMN_NOT_FOUND`, the column it names.
fn failure(e: &trino_client::TrinoError) -> TrinoFailure {
    let detail = match e {
        trino_client::TrinoError::Failed { error_type, .. } if !error_type.is_empty() => {
            Some(error_type.clone())
        }
        trino_client::TrinoError::Refused(status) => Some(status.to_string()),
        _ => None,
    };
    // A load's mismatched types: only the two lists of types are read.
    let mismatch = match e {
        trino_client::TrinoError::Failed { name, message, .. } if name == "TYPE_MISMATCH" => {
            trino_runner::Mismatch::parse(message)
        }
        _ => None,
    };
    // A column the statement reads and Trino does not find: its name only.
    let missing = match e {
        trino_client::TrinoError::Failed { name, message, .. } if name == "COLUMN_NOT_FOUND" => {
            trino_runner::column_named(message)
        }
        _ => None,
    };
    // Why Trino could not be had or read, in the client's words (no value
    // of the data): a run cut or failed that way says so (2026-12-29: a deep
    // plan's unreadable page failed as `trino_unavailable` with no cause).
    let message = match e {
        trino_client::TrinoError::Failed { message, .. } => trino_runner::one_line(message),
        trino_client::TrinoError::Unavailable(_) => trino_runner::one_line(&e.to_string()),
        _ if e.kind() == "unreadable" => trino_runner::one_line(&e.to_string()),
        _ => None,
    };
    TrinoFailure {
        kind: e.kind().to_string(),
        detail,
        message,
        mismatch,
        missing,
    }
}

#[async_trait]
impl Trino for ClientTrino {
    async fn run(
        &self,
        token: &str,
        sql: &str,
        extra: &[(String, String)],
        started: &(dyn for<'q> Fn(&'q str) + Send + Sync),
    ) -> Result<Answer, TrinoFailure> {
        let extra: Vec<(&str, &str)> = extra
            .iter()
            .map(|(n, v)| (n.as_str(), v.as_str()))
            .collect();
        let a = self
            .0
            .run(token, sql, &extra, |id| started(id))
            .await
            .map_err(|e| failure(&e))?;
        Ok(Answer {
            query_id: a.query_id,
            update_type: a.update_type,
            columns: a
                .columns
                .into_iter()
                .map(|c| (c.name, c.type_name))
                .collect(),
            rows: a.rows,
        })
    }

    async fn kill(&self, token: &str, id: &str) -> Result<(), TrinoFailure> {
        self.0.kill(token, id).await.map_err(|e| failure(&e))
    }

    async fn ended(&self, token: &str, id: &str) -> Result<bool, TrinoFailure> {
        self.0.query_ended(token, id).await.map_err(|e| failure(&e))
    }
}

#[cfg(test)]
mod tests {
    use trino_client::TrinoError;

    use super::failure;

    #[test]
    fn why_trino_could_not_be_had_is_the_message() {
        let f = failure(&TrinoError::Unavailable("error sending request".into()));
        assert_eq!(f.kind, "unavailable");
        assert_eq!(
            f.message.as_deref(),
            Some("trino unavailable: error sending request")
        );
        assert_eq!(failure(&TrinoError::Gone).message, None);
        assert_eq!(failure(&TrinoError::Refused(401)).message, None);
    }
}
