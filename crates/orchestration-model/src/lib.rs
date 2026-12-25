//! The orchestrator's model, for every engine without naming one (decision
//! 0011): flows and the engine and line each is pinned to, runs and their state
//! machine, chains of runs, what an interrupted run does, what keeps a flow
//! from firing, the fires missed and the maintenance windows.
//!
//! Pure: no I/O, no clock. The server's adapters store it and its use cases
//! drive it.

mod attempts;
mod chain;
mod flow;
mod missed;
mod run;
mod window;

pub use attempts::{
    dependency_delay, retry, retry_delay, Interrupted, Interruption, OnInterrupt, Retry,
    DEPENDENCY_MAX_ATTEMPTS, DEPENDENCY_MAX_DELAY_SECS, DEPENDENCY_WINDOW_MINUTES, MAX_ATTEMPTS,
    RETRY_FIRST_DELAY_SECS, RETRY_MAX_AGE_HOURS, RETRY_MAX_DELAY_SECS,
};
pub use chain::{next_move, validate_steps, ChainMove, ChainStep, Setup, MAX_STEPS};
pub use flow::{
    blocked, merge_parameters, Blocked, EngineLine, EngineName, EnginePause, Flow, Folder,
    InvalidName, Line,
};
pub use missed::{fires_between, fires_to_run, MissedRuns, Settings, MISSED_AFTER_SECS};
pub use run::{FinalState, RunState, Transition, Trigger, UnknownState};
pub use window::{
    open_windows, CronCalendar, MaintenanceWindow, OnSchedule, OpenWindow, WindowTime,
};
