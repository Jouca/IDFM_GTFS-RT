//! The published feeds joined to the timetable: each trip with its planned and predicted times.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::NaiveDate;

use super::catalog::Catalog;
use crate::gtfs::{Gtfs, NO_TIME};
use crate::pb::{alert, trip_descriptor, trip_update, FeedMessage, TranslatedString};
use crate::util::{day_start, paris};

/// Times are epoch seconds, 0 when unknown.
#[derive(Clone, Copy)]
pub struct Call {
    pub stop: u32,
    pub planned_arrival: i64,
    pub planned_departure: i64,
    pub arrival: i64,
    pub departure: i64,
    /// A prediction was published for this call.
    pub predicted: bool,
    pub skipped: bool,
    /// Assigned platform, as a catalog stop.
    pub quay: Option<u32>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Scheduled,
    Added,
    Canceled,
}

pub struct LiveTrip {
    pub id: String,
    pub route: Option<u32>,
    pub headsign: String,
    pub vehicle: String,
    pub kind: Kind,
    pub realtime: bool,
    pub shape: Option<u32>,
    pub calls: Vec<Call>,
}

pub struct Alert {
    pub header: String,
    pub description: String,
    pub effect: String,
    pub routes: Vec<String>,
    pub stops: Vec<String>,
}

#[derive(Default)]
pub struct Live {
    pub trips: Vec<LiveTrip>,
    pub by_id: HashMap<String, u32>,
    pub by_route: HashMap<u32, Vec<u32>>,
}

/// Where a trip is at some instant.
pub struct Progress {
    /// Index of the call the vehicle is at or has just left.
    pub from: usize,
    /// Part of the way to the next call, 0 when standing.
    pub ratio: f64,
}

impl LiveTrip {
    /// First and last instant of the trip.
    pub fn span(&self) -> Option<(i64, i64)> {
        let served = || self.calls.iter().filter(|c| !c.skipped);
        let first = served().map(|c| c.departure.max(c.arrival)).find(|&t| t > 0)?;
        let last = served().map(|c| c.arrival.max(c.departure)).rfind(|&t| t > 0)?;
        Some((first, last))
    }

    pub fn running(&self, now: i64) -> bool {
        self.kind != Kind::Canceled && self.span().is_some_and(|(first, last)| first - 60 <= now && now <= last)
    }

    /// Delay in seconds at the next predicted call.
    pub fn delay(&self, now: i64) -> Option<i64> {
        let late = |c: &Call| {
            if c.predicted && c.arrival > 0 && c.planned_arrival > 0 {
                Some(c.arrival - c.planned_arrival)
            } else if c.predicted && c.departure > 0 && c.planned_departure > 0 {
                Some(c.departure - c.planned_departure)
            } else {
                None
            }
        };
        let upcoming = self.calls.iter().filter(|c| c.arrival.max(c.departure) >= now).find_map(late);
        upcoming.or_else(|| self.calls.iter().rev().find_map(late))
    }

    pub fn progress(&self, now: i64) -> Option<Progress> {
        let timed: Vec<usize> = (0..self.calls.len())
            .filter(|&i| !self.calls[i].skipped && self.calls[i].arrival.max(self.calls[i].departure) > 0)
            .collect();
        let arrival = |c: &Call| if c.arrival > 0 { c.arrival } else { c.departure };
        let departure = |c: &Call| c.departure.max(c.arrival);
        let at = timed.iter().rposition(|&i| arrival(&self.calls[i]) <= now).unwrap_or(0);
        let from = *timed.get(at)?;
        let current = &self.calls[from];
        let ratio = match timed.get(at + 1) {
            Some(&next) if now > departure(current) => {
                let span = arrival(&self.calls[next]) - departure(current);
                if span > 0 { ((now - departure(current)) as f64 / span as f64).clamp(0.0, 1.0) } else { 0.0 }
            }
            _ => 0.0,
        };
        Some(Progress { from, ratio })
    }

    /// The call following `from`, served ones only.
    pub fn next_call(&self, from: usize) -> Option<usize> {
        (from + 1..self.calls.len()).find(|&i| !self.calls[i].skipped && self.calls[i].arrival.max(self.calls[i].departure) > 0)
    }

    pub fn position(&self, catalog: &Catalog, now: i64) -> Option<(f64, f64)> {
        self.place(catalog, self.distances(catalog).as_deref().map(Vec::as_slice), now)
    }

    /// Places every `step` seconds from `now`, for the map to move the vehicle along its way.
    pub fn track(&self, catalog: &Catalog, now: i64, step: i64, steps: i64) -> Vec<(f64, f64)> {
        let distances = self.distances(catalog);
        let distances = distances.as_deref().map(Vec::as_slice);
        let mut track: Vec<(f64, f64)> = (0..=steps).filter_map(|i| self.place(catalog, distances, now + i * step)).collect();
        // Nothing to animate while standing
        if track.windows(2).all(|w| w[0] == w[1]) {
            track.truncate(1);
        }
        track
    }

    /// Distance of each call along the shape.
    fn distances(&self, catalog: &Catalog) -> Option<Arc<Vec<f32>>> {
        let stops: Vec<u32> = self.calls.iter().map(|c| c.stop).collect();
        self.shape.map(|shape| catalog.distances(shape, &stops))
    }

    fn place(&self, catalog: &Catalog, distances: Option<&[f32]>, now: i64) -> Option<(f64, f64)> {
        let progress = self.progress(now)?;
        let here = &catalog.stops[self.calls[progress.from].stop as usize];
        let Some(next) = self.next_call(progress.from).filter(|_| progress.ratio > 0.0) else {
            return Some((here.lat, here.lon));
        };
        if let (Some(shape), Some(distances)) = (self.shape, distances) {
            let (a, b) = (distances[progress.from], distances[next]);
            if let Some(place) = catalog.shapes[shape as usize].at(a + (b - a) * progress.ratio as f32) {
                return Some(place);
            }
        }
        let there = &catalog.stops[self.calls[next].stop as usize];
        Some((here.lat + (there.lat - here.lat) * progress.ratio, here.lon + (there.lon - here.lon) * progress.ratio))
    }
}

/// A headsign riders can read: the rail mission codes get their terminus.
pub fn destination(headsign: &str, terminus: Option<&str>) -> String {
    let mission = headsign.len() == 4 && headsign.bytes().all(|b| b.is_ascii_uppercase());
    match terminus {
        Some(terminus) if headsign.is_empty() => terminus.to_owned(),
        Some(terminus) if mission => format!("{headsign} · {terminus}"),
        _ => headsign.to_owned(),
    }
}

pub fn text(value: &Option<TranslatedString>) -> String {
    value.as_ref().and_then(|t| t.translation.first()).map(|t| t.text.clone()).unwrap_or_default()
}

pub fn alerts(message: &FeedMessage) -> Vec<Alert> {
    message
        .entity
        .iter()
        .filter_map(|e| e.alert.as_ref())
        .map(|a| {
            let effect = a.effect.and_then(|v| alert::Effect::try_from(v).ok());
            Alert {
                header: text(&a.header_text),
                description: text(&a.description_text),
                effect: effect.map_or("UNKNOWN_EFFECT", |e| e.as_str_name()).to_owned(),
                routes: a.informed_entity.iter().filter_map(|s| s.route_id.clone()).collect(),
                stops: a.informed_entity.iter().filter_map(|s| s.stop_id.clone()).collect(),
            }
        })
        .collect()
}

impl Live {
    pub fn build(message: &FeedMessage, gtfs: &Gtfs, catalog: &Catalog, now: i64) -> Live {
        let mut live = Live::default();
        for update in message.entity.iter().filter_map(|e| e.trip_update.as_ref()) {
            let trip = trip_of(update, gtfs, catalog, now);
            let index = live.trips.len() as u32;
            if let Some(route) = trip.route {
                live.by_route.entry(route).or_default().push(index);
            }
            live.by_id.insert(trip.id.clone(), index);
            live.trips.push(trip);
        }
        live
    }
}

fn trip_of(update: &crate::pb::TripUpdate, gtfs: &Gtfs, catalog: &Catalog, now: i64) -> LiveTrip {
    use trip_descriptor::ScheduleRelationship as Relation;
    use trip_update::stop_time_update::ScheduleRelationship as StopRelation;
    let descriptor = &update.trip;
    let id = descriptor.trip_id().to_owned();
    let timetabled = gtfs.trip(&id);
    let date = NaiveDate::parse_from_str(descriptor.start_date(), "%Y%m%d").unwrap_or_else(|_| paris(now).date_naive());
    let day = day_start(date);
    let kind = match descriptor.schedule_relationship.and_then(|r| Relation::try_from(r).ok()) {
        #[allow(deprecated)]
        Some(Relation::Added) => Kind::Added,
        Some(Relation::Canceled) => Kind::Canceled,
        _ => Kind::Scheduled,
    };
    let time = |seconds: i32, delay: i64| if seconds == NO_TIME { 0 } else { day + i64::from(seconds) + delay };
    let apply = |call: &mut Call, stu: &trip_update::StopTimeUpdate| {
        call.skipped = stu.schedule_relationship == Some(StopRelation::Skipped as i32);
        let arrival = stu.arrival.as_ref().and_then(|e| e.time).unwrap_or(0);
        let departure = stu.departure.as_ref().and_then(|e| e.time).unwrap_or(0);
        call.predicted = arrival > 0 || departure > 0;
        if call.predicted {
            call.arrival = if arrival > 0 { arrival } else { departure };
            call.departure = if departure > 0 { departure } else { arrival };
        }
        call.quay = stu
            .stop_time_properties
            .as_ref()
            .and_then(|p| p.assigned_stop_id.as_ref())
            .and_then(|id| catalog.stop_index.get(id).copied());
    };
    let mut calls = Vec::new();
    if let (Some(trip), false) = (timetabled, kind == Kind::Added) {
        let updates: HashMap<u32, _> = update.stop_time_update.iter().filter_map(|u| Some((u.stop_sequence?, u))).collect();
        // Between two predictions the last delay still holds
        let mut delay = 0;
        for row in gtfs.times(trip) {
            let Some(stop) = catalog.stop_of(gtfs, row.stop) else {
                continue;
            };
            let mut call = Call {
                stop,
                planned_arrival: time(row.arrival, 0),
                planned_departure: time(row.departure, 0),
                arrival: time(row.arrival, delay),
                departure: time(row.departure, delay),
                predicted: false,
                skipped: false,
                quay: None,
            };
            if let Some(stu) = updates.get(&row.sequence) {
                apply(&mut call, stu);
                if call.predicted && call.planned_departure > 0 {
                    delay = call.departure - call.planned_departure;
                }
            }
            calls.push(call);
        }
    } else {
        for stu in &update.stop_time_update {
            let Some(&stop) = catalog.stop_index.get(stu.stop_id()) else {
                continue;
            };
            let mut call = Call {
                stop,
                planned_arrival: 0,
                planned_departure: 0,
                arrival: 0,
                departure: 0,
                predicted: false,
                skipped: false,
                quay: None,
            };
            apply(&mut call, stu);
            calls.push(call);
        }
    }
    let route_id = timetabled.map_or(descriptor.route_id(), |t| &t.route_id);
    let terminus = calls.last().map(|c| catalog.stops[c.stop as usize].name.as_str());
    let headsign = destination(timetabled.map_or("", |t| &t.headsign), terminus);
    LiveTrip {
        route: catalog.route_index.get(route_id).copied(),
        headsign,
        vehicle: update.vehicle.as_ref().and_then(|v| v.id.clone()).unwrap_or_default(),
        kind,
        realtime: calls.iter().any(|c| c.predicted),
        shape: catalog.shape_of(&id),
        id,
        calls,
    }
}
