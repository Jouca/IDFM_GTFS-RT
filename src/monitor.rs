//! What the process did lately: job runs, upstream calls, warnings and errors.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Mutex, MutexGuard};
use std::time::Instant;

use serde::{Deserialize, Serialize};
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::{Context, Layer};

use crate::util::{now_epoch, paris, Result};

const LOG_SIZE: usize = 200;

/// The record of one job or one upstream source.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Activity {
    pub runs: u64,
    pub failures: u64,
    /// Runs since midnight (Paris), since the process started if that is later.
    pub today: u64,
    day: String,
    pub last_run: i64,
    pub last_success: i64,
    pub last_millis: u64,
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct LogLine {
    pub at: i64,
    pub level: &'static str,
    pub message: String,
}

/// A SIRI journey that was not published as received.
#[derive(Clone, Debug, Serialize)]
pub struct Issue {
    pub line: String,
    pub vehicle: String,
    pub destination: Option<String>,
    pub delay_minutes: Option<i64>,
    /// Why no trip was found, for the unmatched ones.
    pub reason: Option<&'static str>,
}

/// How the last SIRI payload was matched to the timetable.
#[derive(Clone, Debug, Default, Serialize)]
pub struct Quality {
    pub at: i64,
    pub journeys: usize,
    pub duplicates: usize,
    /// Vehicles dropped because their trip was already served by a better one.
    pub dropped: usize,
    /// Journeys matching no trip, published as ADDED.
    pub unmatched: Vec<Issue>,
    pub unmatched_total: usize,
    /// Journeys received for each line having an unmatched one.
    pub line_journeys: BTreeMap<String, usize>,
    /// Journeys too late to be believed.
    pub implausible: Vec<Issue>,
}

#[derive(Debug, Default)]
struct State {
    quality: Quality,
    jobs: BTreeMap<&'static str, Activity>,
    upstream: BTreeMap<&'static str, Activity>,
    logs: VecDeque<LogLine>,
}

static STATE: Mutex<State> = Mutex::new(State {
    quality: Quality {
        at: 0,
        journeys: 0,
        duplicates: 0,
        dropped: 0,
        unmatched: Vec::new(),
        unmatched_total: 0,
        line_journeys: BTreeMap::new(),
        implausible: Vec::new(),
    },
    jobs: BTreeMap::new(),
    upstream: BTreeMap::new(),
    logs: VecDeque::new(),
});

fn state() -> MutexGuard<'static, State> {
    STATE.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn record(activity: &mut Activity, started: Instant, error: Option<String>) {
    let now = now_epoch();
    let day = paris(now).date_naive().to_string();
    if activity.day != day {
        activity.day = day;
        activity.today = 0;
    }
    activity.runs += 1;
    activity.today += 1;
    activity.last_run = now;
    activity.last_millis = started.elapsed().as_millis() as u64;
    match error {
        Some(error) => {
            activity.failures += 1;
            activity.last_error = Some(error);
        }
        None => activity.last_success = now,
    }
}

pub fn job(name: &'static str, started: Instant, error: Option<String>) {
    record(state().jobs.entry(name).or_default(), started, error);
}

/// Runs a request to an upstream source and records its outcome.
pub fn upstream<T>(name: &'static str, request: impl FnOnce() -> Result<T>) -> Result<T> {
    let started = Instant::now();
    let result = request();
    let error = result.as_ref().err().map(ToString::to_string);
    record(state().upstream.entry(name).or_default(), started, error);
    result
}

pub fn set_quality(quality: Quality) {
    state().quality = quality;
}

pub fn quality() -> Quality {
    state().quality.clone()
}

/// Carries the counters over a restart. Unknown names are ignored.
pub fn restore(jobs: BTreeMap<String, Activity>, upstream: BTreeMap<String, Activity>) {
    const NAMES: [&str; 8] = [
        "GTFS refresh",
        "Alerts generation",
        "Trip updates generation",
        "siri",
        "disruptions",
        "netex",
        "elevators",
        "gtfs",
    ];
    let known = |name: &str| NAMES.into_iter().find(|n| *n == name);
    let mut state = state();
    for (name, activity) in jobs {
        if let Some(name) = known(&name) {
            state.jobs.entry(name).or_insert(activity);
        }
    }
    for (name, activity) in upstream {
        if let Some(name) = known(&name) {
            state.upstream.entry(name).or_insert(activity);
        }
    }
}

/// Jobs, upstream sources and log lines (newest first).
pub fn snapshot() -> (BTreeMap<&'static str, Activity>, BTreeMap<&'static str, Activity>, Vec<LogLine>) {
    let state = state();
    (state.jobs.clone(), state.upstream.clone(), state.logs.iter().cloned().collect())
}

/// Keeps the last warnings and errors.
pub struct LogLayer;

struct Message(String);

impl Visit for Message {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

impl<S: Subscriber> Layer<S> for LogLayer {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let level = *event.metadata().level();
        if level > Level::WARN {
            return;
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        let mut state = state();
        state.logs.push_front(LogLine {
            at: now_epoch(),
            level: if level == Level::ERROR { "ERROR" } else { "WARN" },
            message: message.0,
        });
        state.logs.truncate(LOG_SIZE);
    }
}
