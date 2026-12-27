//! What the published files hold. A feed is decoded again only when it changes.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use prost::Message;
use serde::Serialize;

use super::lock;
use crate::gtfs::fetch::DataDir;
use crate::http::{ALERTS_FEED, TRIPS_FEED};
use crate::pb::{alert, trip_descriptor, trip_update, FeedMessage};

#[derive(Clone, Default, Serialize)]
pub struct Trips {
    pub published: i64,
    pub entities: usize,
    pub realtime: usize,
    pub added: usize,
    pub canceled: usize,
    pub stop_times: usize,
    pub skipped_stops: usize,
}

#[derive(Clone, Default, Serialize)]
pub struct Alerts {
    pub published: i64,
    pub entities: usize,
    pub effects: BTreeMap<String, usize>,
    pub causes: BTreeMap<String, usize>,
}

#[derive(Clone, Default, Serialize)]
pub struct State {
    pub trips: Option<Trips>,
    pub alerts: Option<Alerts>,
}

#[derive(Serialize)]
pub struct FileInfo {
    pub name: &'static str,
    pub route: Option<&'static str>,
    size: Option<u64>,
    pub modified: Option<i64>,
}

type Cache<T> = Mutex<Option<(SystemTime, T)>>;

pub struct Feeds {
    work: PathBuf,
    dir: DataDir,
    trips: Cache<Trips>,
    alerts: Cache<Alerts>,
}

fn cached<T: Clone>(cache: &Cache<T>, path: &Path, summarise: fn(&FeedMessage) -> T) -> Option<T> {
    let modified = std::fs::metadata(path).and_then(|m| m.modified()).ok()?;
    if let Some((known, value)) = lock(cache).as_ref() {
        if *known == modified {
            return Some(value.clone());
        }
    }
    let message = FeedMessage::decode(std::fs::read(path).ok()?.as_slice()).ok()?;
    let value = summarise(&message);
    *lock(cache) = Some((modified, value.clone()));
    Some(value)
}

fn published(message: &FeedMessage) -> i64 {
    message.header.timestamp.unwrap_or(0) as i64
}

fn trips(message: &FeedMessage) -> Trips {
    use trip_descriptor::ScheduleRelationship as Trip;
    use trip_update::stop_time_update::ScheduleRelationship as Stop;
    let mut out = Trips { published: published(message), entities: message.entity.len(), ..Trips::default() };
    for update in message.entity.iter().filter_map(|e| e.trip_update.as_ref()) {
        out.stop_times += update.stop_time_update.len();
        let skipped = |s: &trip_update::StopTimeUpdate| s.schedule_relationship == Some(Stop::Skipped as i32);
        out.skipped_stops += update.stop_time_update.iter().filter(|s| skipped(s)).count();
        match update.trip.schedule_relationship.and_then(|r| Trip::try_from(r).ok()) {
            #[allow(deprecated)]
            Some(Trip::Added) => out.added += 1,
            Some(Trip::Canceled) => out.canceled += 1,
            _ => {
                let timed = update.stop_time_update.iter().any(|s| {
                    !skipped(s)
                        && [&s.arrival, &s.departure].iter().any(|e| e.as_ref().and_then(|e| e.time).unwrap_or(0) != 0)
                });
                out.realtime += usize::from(timed);
            }
        }
    }
    out
}

fn alerts(message: &FeedMessage) -> Alerts {
    let mut out = Alerts { published: published(message), entities: message.entity.len(), ..Alerts::default() };
    for item in message.entity.iter().filter_map(|e| e.alert.as_ref()) {
        let effect = item.effect.and_then(|v| alert::Effect::try_from(v).ok());
        let cause = item.cause.and_then(|v| alert::Cause::try_from(v).ok());
        let effect = effect.map_or("UNKNOWN_EFFECT", |v| v.as_str_name());
        let cause = cause.map_or("UNKNOWN_CAUSE", |v| v.as_str_name());
        *out.effects.entry(effect.to_owned()).or_default() += 1;
        *out.causes.entry(cause.to_owned()).or_default() += 1;
    }
    out
}

fn info(name: &'static str, route: Option<&'static str>, path: &Path) -> FileInfo {
    let metadata = std::fs::metadata(path).ok();
    let modified = metadata.as_ref().and_then(|m| m.modified().ok());
    FileInfo {
        name,
        route,
        size: metadata.map(|m| m.len()),
        modified: modified.and_then(|m| m.duration_since(UNIX_EPOCH).ok()).map(|d| d.as_secs() as i64),
    }
}

impl Feeds {
    pub fn new(work: PathBuf, dir: DataDir) -> Self {
        Feeds { work, dir, trips: Mutex::default(), alerts: Mutex::default() }
    }

    pub fn read(&self) -> State {
        State {
            trips: cached(&self.trips, &self.work.join(TRIPS_FEED), trips),
            alerts: cached(&self.alerts, &self.work.join(ALERTS_FEED), alerts),
        }
    }

    pub fn files(&self) -> Vec<FileInfo> {
        vec![
            info("Horaires temps réel", Some("/gtfs-rt-trips-idfm"), &self.work.join(TRIPS_FEED)),
            info("Alertes", Some("/gtfs-rt-alerts-idfm"), &self.work.join(ALERTS_FEED)),
            info("GTFS enrichi", Some("/gtfs"), &self.dir.enriched()),
            info("GTFS source", None, &self.dir.source()),
        ]
    }
}
