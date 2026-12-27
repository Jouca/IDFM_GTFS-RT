//! History and counters kept across restarts. Request details are not: they hold addresses.

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;

use serde::{Deserialize, Serialize};

use super::traffic::Totals;
use super::{lock, Dashboard, Sample, HISTORY_SIZE};
use crate::monitor::{self, Activity};
use crate::util::write_atomically;

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Saved {
    history: VecDeque<Sample>,
    traffic: Totals,
    jobs: BTreeMap<String, Activity>,
    upstream: BTreeMap<String, Activity>,
}

pub fn save(dashboard: &Dashboard, path: &Path) {
    let (jobs, upstream, _) = monitor::snapshot();
    let owned = |map: BTreeMap<&str, Activity>| map.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
    let saved = Saved {
        history: lock(&dashboard.history).clone(),
        traffic: lock(&dashboard.traffic).totals(),
        jobs: owned(jobs),
        upstream: owned(upstream),
    };
    let written = serde_json::to_vec(&saved).map_err(std::io::Error::from).and_then(|b| write_atomically(path, &b));
    if let Err(error) = written {
        tracing::warn!("Dashboard: state not saved: {error}");
    }
}

pub fn load(dashboard: &Dashboard, path: &Path) {
    let Ok(bytes) = std::fs::read(path) else {
        return;
    };
    let mut saved: Saved = match serde_json::from_slice(&bytes) {
        Ok(saved) => saved,
        Err(error) => return tracing::warn!("Dashboard: saved state ignored: {error}"),
    };
    while saved.history.len() > HISTORY_SIZE {
        saved.history.pop_front();
    }
    *lock(&dashboard.history) = saved.history;
    lock(&dashboard.traffic).restore(saved.traffic);
    monitor::restore(saved.jobs, saved.upstream);
}
