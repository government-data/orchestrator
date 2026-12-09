//! A job's Trino tokens, asked again before a statement when less than
//! five minutes are left (core decision 0062, point 5): Trino checks a
//! token when a statement is submitted only, so a statement already
//! running goes on, but the next one needs a token still valid.

use std::time::{Duration, Instant};

use crate::bundle::RunAs;
use crate::engine::TrinoEngine;
use crate::ports::{Core, CoreError, JobToken, Trino, TrinoUser};

/// The least a token may have left when a statement starts with it.
pub(crate) const MARGIN: Duration = Duration::from_secs(5 * 60);

/// A token and when it stops being taken.
struct Held {
    token: String,
    until: Instant,
}

impl Held {
    fn new(t: JobToken) -> Self {
        Self {
            token: t.token,
            until: Instant::now() + t.expires_in,
        }
    }

    /// Its token, if it has at least [`MARGIN`] left.
    fn fresh(&self) -> Option<&str> {
        let left = self.until.saturating_duration_since(Instant::now());
        (left >= MARGIN).then_some(self.token.as_str())
    }
}

/// The tokens of one run: its own user's and, once a statement runs as
/// report, the report user's.
pub(crate) struct Tokens<'a> {
    job: &'a str,
    /// The engine-runner run whose entry in `running` holds the token a
    /// cancel kills with.
    run: &'a str,
    user: TrinoUser,
    own: Option<Held>,
    report: Option<Held>,
}

impl<'a> Tokens<'a> {
    pub(crate) fn new(job: &'a str, run: &'a str, user: TrinoUser) -> Self {
        Self {
            job,
            run,
            user,
            own: None,
            report: None,
        }
    }

    /// The core's job the tokens are for.
    pub(crate) fn job(&self) -> &'a str {
        self.job
    }

    /// The job's own Trino user.
    pub(crate) fn user(&self) -> TrinoUser {
        self.user
    }
}

impl<C: Core, T: Trino> TrinoEngine<C, T> {
    /// The token a statement run as `run_as` starts with: the one held if
    /// it has at least [`MARGIN`] left, else a new one from the core.
    pub(crate) async fn token_for(
        &self,
        tokens: &mut Tokens<'_>,
        run_as: RunAs,
    ) -> Result<String, CoreError> {
        let (user, held) = match run_as {
            RunAs::Job => (tokens.user, &mut tokens.own),
            RunAs::Report => (TrinoUser::Report, &mut tokens.report),
        };
        if let Some(t) = held.as_ref().and_then(Held::fresh) {
            return Ok(t.to_string());
        }
        let new = Held::new(self.core.token(tokens.job, user).await?);
        let token = held.insert(new).token.clone();
        if run_as == RunAs::Job {
            self.holds(tokens.run, &token);
        }
        Ok(token)
    }
}
