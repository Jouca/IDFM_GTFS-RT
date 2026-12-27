//! TripUpdates: from one SIRI-Lite payload to the GTFS-Realtime feeds.

pub mod blacklist;
pub mod claims;
pub mod closures;
pub mod dedup;
pub mod entity;
pub mod health;
pub mod passed;
pub mod siri;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use chrono::{Duration, NaiveDate, Timelike};
use rayon::prelude::*;
use crate::json::Node;

use crate::alerts::StopClosure;
use crate::gtfs::finder::{EstimatedCall, Query, TripFit, TripMeta};
use crate::gtfs::Gtfs;
use crate::monitor;
use crate::pb::trip_update::stop_time_update::StopTimeProperties;
use crate::pb::trip_update::{stop_time_update, StopTimeUpdate};
use crate::pb::{feed_header, FeedEntity, FeedHeader, FeedMessage, TripDescriptor, TripUpdate, VehicleDescriptor};
use crate::util::{day_start, is_digits, paris, parse_instant, service_day_start, split_colon, yyyymmdd};

use entity::{
    arrival_time, departure_time, event, is_skipped, relationship, skip, stop_update, trip_entity, uncertainty,
    update_mut, TripRelationship,
};
use health::{SiriHealth, Verdict};
use passed::PassedStopHistory;

/// Slack around the scheduled span of a trip during which it can still be running.
const EARLY_SLACK: i64 = 3600;
const LATE_SLACK: i64 = 10_800;
/// How far ahead of its departure SIRI can already announce tomorrow's first trips.
const NEXT_DAY_HORIZON: i64 = 6 * 3600;

pub const DEFAULT_MAX_DELAY_MINUTES: i64 = 180;

/// What is remembered about a trip between two cycles, keyed by trip id because vehicle
/// identifiers change.
#[derive(Clone, Debug)]
pub struct TripState {
    pub vehicle_id: String,
    pub last_update: i64,
    /// Epoch of the last stop, 0 when unknown.
    pub last_stop: i64,
    /// Last expected-minus-aimed delay, used to re-emit the trip when SIRI omits it.
    pub last_delay: Option<i64>,
    pub route_id: String,
}

#[derive(Default)]
struct State {
    trips: BTreeMap<String, TripState>,
    vehicle_to_trip: BTreeMap<String, String>,
    blacklisted: HashMap<String, blacklist::CachedMatch>,
}

/// The feeds of one cycle.
pub struct Feeds {
    /// Published feed, with platform assignments.
    pub main: FeedMessage,
    /// Same trips, keeping REPLACEMENT relationships.
    pub beta: FeedMessage,
    /// SIRI journey behind each trip, for debugging.
    pub debug: BTreeMap<String, Node>,
}

/// Long-lived state of the TripUpdate producer.
pub struct Generator {
    state: Mutex<State>,
    passed: Mutex<PassedStopHistory>,
    health: SiriHealth,
    max_delay_seconds: i64,
    /// Fill [`Feeds::debug`], which copies every matched journey.
    pub keep_debug: bool,
}

struct DirectionInfo<'a> {
    /// Constraint used for matching, unset when a mission code is available.
    direction_id: Option<u32>,
    mission_code: Option<&'a str>,
    fallback_direction_id: Option<u32>,
}

/// Everything derived from one SIRI journey that matching and building both need.
struct Prepared<'a> {
    index: usize,
    journey: &'a Node,
    line_id: String,
    vehicle_id: &'a str,
    direction: DirectionInfo<'a>,
    destination: Option<String>,
    /// Calls in time order.
    calls: Vec<&'a Node>,
    expected: Vec<EstimatedCall>,
    /// Timetable times, when they bring something the predictions do not.
    aimed: Option<Vec<EstimatedCall>>,
}

impl Prepared<'_> {
    fn preferred_calls(&self) -> &[EstimatedCall] {
        self.aimed.as_deref().unwrap_or(&self.expected)
    }

    /// Whether to compare the calls with arrival times rather than departure times.
    fn by_arrival(&self) -> bool {
        self.calls.first().is_some_and(|c| {
            c.get(siri::EXPECTED_ARRIVAL).is_some() || c.get(siri::AIMED_ARRIVAL).is_some()
        })
    }
}

struct Matched<'a> {
    prepared: Prepared<'a>,
    trip_id: Option<String>,
    fit: Option<TripFit>,
    authoritative: bool,
    cached: bool,
}

/// Service day of a trip running now: today, yesterday for overnight trips still running, or
/// tomorrow for early trips announced the evening before.
pub fn service_date(now: i64, first: Option<i64>, last: Option<i64>) -> String {
    let local = paris(now);
    let today: NaiveDate = local.date_naive();
    let early = local.hour() < 8;
    let mut day = today;
    if let Some(first) = first {
        let since_midnight = i64::from(local.num_seconds_from_midnight());
        let last = last.unwrap_or(first);
        if (86_400..115_200).contains(&first) {
            if early {
                day = today - Duration::days(1);
            }
        } else if early {
            let running = |t: i64| t >= first - EARLY_SLACK && t <= last + LATE_SLACK;
            if running(since_midnight + 86_400) && !running(since_midnight) {
                day = today - Duration::days(1);
            }
        } else if since_midnight > last + LATE_SLACK && 86_400 + first - since_midnight <= NEXT_DAY_HORIZON {
            day = today + Duration::days(1);
        }
    }
    yyyymmdd(day)
}

fn trip_service_date(gtfs: &Gtfs, trip_id: &str, now: i64) -> String {
    service_date(now, gtfs.first_stop_time(trip_id), gtfs.last_stop_time(trip_id))
}

/// The static stops of a trip shifted by `delay`; `None` for a trip without stop times.
fn shifted_updates(gtfs: &Gtfs, trip_id: &str, day_start: i64, delay: i64) -> Option<Vec<StopTimeUpdate>> {
    let updates: Vec<StopTimeUpdate> = gtfs
        .stop_rows(trip_id)
        .iter()
        .map(|row| {
            let mut update = stop_update(row.sequence, row.stop_id);
            update.arrival = row.arrival.and_then(|s| event(day_start + s + delay, uncertainty::STALE));
            update.departure = row.departure.and_then(|s| event(day_start + s + delay, uncertainty::STALE));
            update
        })
        .collect();
    (!updates.is_empty()).then_some(updates)
}

fn resolve_call_stop(gtfs: &Gtfs, call: &Node) -> Option<String> {
    gtfs.resolve_stop_id(siri::field_code(call, "StopPointRef")?)
}

/// First stop sequence of `stop_id` in the trip that is not already used.
fn stop_sequence(gtfs: &Gtfs, trip_id: &str, stop_id: &str, used: &HashSet<u32>) -> Option<u32> {
    let trip = gtfs.trip(trip_id)?;
    let stop = gtfs.stop_number(stop_id)?;
    gtfs.times(trip)
        .iter()
        .find(|t| t.stop == stop && !used.contains(&t.sequence))
        .map(|t| t.sequence)
}

/// Arrival and departure from the calls, expected first.
fn estimated_list(gtfs: &Gtfs, calls: &[&Node]) -> Vec<EstimatedCall> {
    calls
        .iter()
        .filter_map(|call| {
            Some(EstimatedCall {
                stop_id: resolve_call_stop(gtfs, call)?,
                time: parse_instant(siri::call_time(call)?)?,
            })
        })
        .collect()
}

/// Timetable times, falling back on the prediction; `None` when that adds nothing.
fn aimed_list(gtfs: &Gtfs, calls: &[&Node], expected: &[EstimatedCall]) -> Option<Vec<EstimatedCall>> {
    let mut any_aimed = false;
    let aimed: Vec<EstimatedCall> = calls
        .iter()
        .filter_map(|call| {
            let stop_id = resolve_call_stop(gtfs, call)?;
            let timetable = siri::text(call, siri::AIMED_ARRIVAL).or_else(|| siri::text(call, siri::AIMED_DEPARTURE));
            any_aimed |= timetable.is_some();
            let time = parse_instant(timetable.or_else(|| siri::call_time(call))?)?;
            Some(EstimatedCall { stop_id, time })
        })
        .collect();
    (any_aimed && aimed != expected).then_some(aimed)
}

fn prepare<'a>(gtfs: &Gtfs, journey: &'a Node, index: usize) -> Option<Prepared<'a>> {
    let line_id = format!("IDFM:{}", siri::field_code(journey, "LineRef")?);
    let vehicle_id = siri::value(journey, "DatedVehicleJourneyRef")?;
    let fallback_direction_id = siri::direction(journey);
    let mission_code = siri::mission_code(journey);
    let direction = DirectionInfo {
        direction_id: if mission_code.is_some() { None } else { fallback_direction_id },
        mission_code,
        fallback_direction_id,
    };
    // A destination that is not a known stop only loosens the match
    let destination = siri::field_code(journey, "DestinationRef").and_then(|c| gtfs.resolve_stop_id(c));
    let mut calls: Vec<&Node> = siri::estimated_calls(journey)?.iter().collect();
    calls.sort_by_key(|c| siri::call_sort_key(c));
    let expected = estimated_list(gtfs, &calls);
    if expected.is_empty() {
        return None;
    }
    let aimed = aimed_list(gtfs, &calls, &expected);
    Some(Prepared {
        index,
        journey,
        line_id,
        vehicle_id,
        direction,
        destination,
        calls,
        expected,
        aimed,
    })
}

/// Matches on timetable times first (they identify the course whatever the delay), then on
/// predictions; a failed mission-code match is retried on the direction.
fn find_trip(gtfs: &Gtfs, p: &Prepared, excluded: &HashSet<String>) -> Option<String> {
    let arrival = p.by_arrival();
    p.aimed.iter().chain(std::iter::once(&p.expected)).find_map(|calls| {
        let query = Query {
            route_id: &p.line_id,
            calls,
            arrival,
            destination: p.destination.as_deref(),
            headsign: p.direction.mission_code,
            direction_id: p.direction.direction_id,
            excluded,
        };
        gtfs.find_trip(&query).or_else(|| {
            p.direction.mission_code?;
            gtfs.find_trip(&Query {
                headsign: None,
                direction_id: p.direction.fallback_direction_id,
                ..query
            })
        })
    })
}

/// Whether the trip a vehicle had last cycle still fits what SIRI says.
fn cached_trip_is_valid(gtfs: &Gtfs, trip_id: &str, p: &Prepared, now: i64) -> bool {
    let Some(meta) = gtfs.trip_meta(trip_id, "") else {
        return false;
    };
    if meta.route_id != p.line_id {
        return false;
    }
    let siri_time = p.calls.first().and_then(|c| siri::call_time(c)).and_then(parse_instant);
    let (Some(siri_time), Some(first)) = (siri_time, gtfs.first_stop_time(trip_id)) else {
        return false;
    };
    let mut day = paris(now).date_naive();
    if first >= 86_400 {
        day -= Duration::days(1);
    }
    (siri_time - (day_start(day) + first)).abs() <= 600
}

/// Index of the last call at the destination: a circular line calls there first as well.
fn last_call_at(gtfs: &Gtfs, calls: &[&Node], destination: Option<&str>) -> Option<usize> {
    let destination = destination?;
    calls
        .iter()
        .rposition(|call| resolve_call_stop(gtfs, call).as_deref() == Some(destination))
}

/// The expected time, or the aimed time shifted by the anchor delay, which keeps the delay from
/// growing along SIRI's future-stop predictions. Comes with its uncertainty.
fn predicted(call: &Node, expected: &str, aimed: &str, anchor: Option<i64>) -> Option<(i64, i32)> {
    if let (Some(anchor), Some(time)) = (anchor, siri::time(call, aimed)) {
        let shifted = time + anchor;
        let sure = siri::time(call, expected) == Some(shifted);
        return Some((shifted, if sure { uncertainty::PREDICTED } else { uncertainty::EXTRAPOLATED }));
    }
    if call.get(expected).is_some() {
        siri::time(call, expected).map(|t| (t, uncertainty::PREDICTED))
    } else {
        siri::time(call, aimed).map(|t| (t, uncertainty::SCHEDULED))
    }
}

fn stop_time_update(
    gtfs: &Gtfs,
    call: &Node,
    trip_id: &str,
    used: &mut HashSet<u32>,
    anchor: Option<i64>,
    now: i64,
) -> Option<StopTimeUpdate> {
    // MISSED and CANCELLED stops are published even when their times are past
    let skipped = siri::is_skipped(call);
    if !skipped && (siri::is_not_expected(call) || siri::is_past(call, now)) {
        return None;
    }
    let stop_id = resolve_call_stop(gtfs, call)?;
    let sequence = stop_sequence(gtfs, trip_id, &stop_id, used)?;
    used.insert(sequence);
    let mut update = stop_update(sequence, &stop_id);
    if skipped {
        skip(&mut update);
    } else {
        update.arrival = predicted(call, siri::EXPECTED_ARRIVAL, siri::AIMED_ARRIVAL, anchor).and_then(|(t, u)| event(t, u));
        update.departure = predicted(call, siri::EXPECTED_DEPARTURE, siri::AIMED_DEPARTURE, anchor).and_then(|(t, u)| event(t, u));
    }
    Some(update)
}

/// Removes the updates whose time or stop sequence goes backwards.
fn clear_invalid_stop_times(updates: &mut Vec<StopTimeUpdate>) {
    let mut max_time = i64::MIN;
    let mut max_sequence = 0;
    updates.retain(|update| {
        let mut valid = true;
        if let Some(sequence) = update.stop_sequence {
            if sequence < max_sequence {
                valid = false;
            } else {
                max_sequence = sequence;
            }
        }
        let mut current = None::<i64>;
        for time in [arrival_time(update), departure_time(update)].into_iter().flatten() {
            if time < max_time {
                valid = false;
            } else {
                current = Some(current.map_or(time, |c| c.min(time)));
            }
        }
        max_time = current.unwrap_or(max_time);
        valid
    });
}

/// Publishes a vehicle that matches no GTFS trip as a NEW trip.
fn added_entity(gtfs: &Gtfs, p: &Prepared, now: i64) -> Option<FeedEntity> {
    // Nobody can place a trip of a line the timetable does not have
    if !gtfs.has_route(&p.line_id) {
        return None;
    }
    let id = format!("EJ-{}", p.vehicle_id);
    let mut updates: Vec<StopTimeUpdate> = Vec::new();
    for call in &p.calls {
        if siri::is_past(call, now) {
            continue;
        }
        let Some(stop_id) = resolve_call_stop(gtfs, call) else {
            continue;
        };
        let mut update = stop_update(updates.len() as u32 + 1, &stop_id);
        if siri::is_skipped(call) {
            skip(&mut update);
        } else {
            update.arrival = predicted(call, siri::EXPECTED_ARRIVAL, siri::AIMED_ARRIVAL, None).and_then(|(t, u)| event(t, u));
            update.departure = predicted(call, siri::EXPECTED_DEPARTURE, siri::AIMED_DEPARTURE, None).and_then(|(t, u)| event(t, u));
        }
        // Some producers give a stop twice in a row: one stay, until the later departure
        match updates.last_mut().filter(|previous| previous.stop_id.as_deref() == Some(stop_id.as_str())) {
            Some(previous) => previous.departure = update.departure.or(previous.departure),
            None => updates.push(update),
        }
    }
    // An added trip takes its service date from its first predicted stop; without any, there is no trip
    let first = updates
        .iter()
        .filter_map(|u| departure_time(u).or_else(|| arrival_time(u)))
        .find(|t| *t > 0)?;
    let first = paris(first);
    let mut descriptor = TripDescriptor {
        trip_id: Some(id.clone()),
        route_id: Some(p.line_id.clone()),
        direction_id: p.direction.direction_id,
        start_date: Some(yyyymmdd(first.date_naive())),
        start_time: Some(first.format("%H:%M:%S").to_string()),
        ..Default::default()
    };
    descriptor.set_schedule_relationship(TripRelationship::New);
    let mut entity = trip_entity(&id, descriptor);
    let update = update_mut(&mut entity);
    update.vehicle = Some(vehicle(p.vehicle_id));
    update.timestamp = recorded_at(p.journey);
    update.stop_time_update = updates;
    Some(entity)
}

/// When the operator measured what it says of a journey.
fn recorded_at(journey: &Node) -> Option<u64> {
    let time = parse_instant(siri::text(journey, "RecordedAtTime")?)?;
    u64::try_from(time).ok()
}

fn vehicle(id: &str) -> VehicleDescriptor {
    VehicleDescriptor {
        id: Some(id.to_owned()),
        ..Default::default()
    }
}

/// The stops SIRI reports as served (`RecordedCalls`, given by some producers only).
fn recorded_updates(gtfs: &Gtfs, journey: &Node, trip_id: &str) -> Vec<StopTimeUpdate> {
    let Some(calls) = journey.pointer("/RecordedCalls/RecordedCall").and_then(Node::as_array) else {
        return Vec::new();
    };
    let mut calls: Vec<&Node> = calls.iter().collect();
    calls.sort_by_key(|c| c.get("Order").and_then(Node::as_i64).unwrap_or(0));
    let mut used = HashSet::new();
    let mut result = Vec::new();
    for call in calls {
        let Some(stop_id) = resolve_call_stop(gtfs, call) else {
            continue;
        };
        let Some(sequence) = stop_sequence(gtfs, trip_id, &stop_id, &used) else {
            continue;
        };
        used.insert(sequence);
        let mut update = stop_update(sequence, &stop_id);
        let time = |actual: &str, expected: &str| {
            siri::time(call, actual)
                .and_then(|t| event(t, uncertainty::OBSERVED))
                .or_else(|| siri::time(call, expected).and_then(|t| event(t, uncertainty::PREDICTED)))
        };
        update.arrival = time("ActualArrivalTime", siri::EXPECTED_ARRIVAL);
        update.departure = time("ActualDepartureTime", siri::EXPECTED_DEPARTURE);
        if siri::is_skipped(call) {
            skip(&mut update);
        }
        if update.arrival.is_some() || update.departure.is_some() || update.schedule_relationship.is_some() {
            result.push(update);
        }
    }
    result
}

/// Times must strictly increase from one stop to the next, which a timetable rounded to the minute
/// does not guarantee. Earlier stops give way, a second each, so that upcoming predictions stay put.
fn separate_equal_times(updates: &mut [StopTimeUpdate]) {
    let mut ceiling = i64::MAX;
    for update in updates.iter_mut().rev() {
        let mut limit = ceiling;
        let mut first = None;
        // The departure first: the arrival at the same stop may equal it
        for event in [&mut update.departure, &mut update.arrival].into_iter().flatten() {
            if let Some(time) = event.time {
                limit = limit.min(time);
                event.time = Some(limit);
                first = Some(limit);
            }
        }
        if let Some(first) = first {
            ceiling = first - 1;
        }
    }
}

/// Gives each time of a scheduled trip its gap to the timetable.
fn add_delays(gtfs: &Gtfs, update: &mut TripUpdate, now: i64) {
    if update.trip.schedule_relationship() != TripRelationship::Scheduled || update.trip.start_date().is_empty() {
        return;
    }
    let day = service_day_start(update.trip.start_date(), now);
    let rows: HashMap<u32, _> = gtfs.stop_rows(update.trip.trip_id()).into_iter().map(|r| (r.sequence, r)).collect();
    for stop in &mut update.stop_time_update {
        let Some(row) = rows.get(&stop.stop_sequence()).filter(|r| r.stop_id == stop.stop_id()) else {
            continue;
        };
        for (event, scheduled) in [(&mut stop.arrival, row.arrival), (&mut stop.departure, row.departure)] {
            if let (Some(event), Some(scheduled)) = (event, scheduled) {
                event.delay = event.time.and_then(|time| i32::try_from(time - day - scheduled).ok());
            }
        }
    }
}

/// States what the specification expects on every trip and stop: relationships, the time of the
/// information (never after the header's) and increasing stop times.
fn complete(gtfs: &Gtfs, entities: &mut [FeedEntity], now: i64) {
    for update in entities.iter_mut().filter_map(|e| e.trip_update.as_mut()) {
        if update.trip.schedule_relationship.is_none() {
            update.trip.set_schedule_relationship(TripRelationship::Scheduled);
        }
        update.timestamp = Some(update.timestamp.unwrap_or(now as u64).min(now as u64));
        for stop in &mut update.stop_time_update {
            if stop.schedule_relationship.is_none() {
                stop.set_schedule_relationship(stop_time_update::ScheduleRelationship::Scheduled);
            }
        }
        separate_equal_times(&mut update.stop_time_update);
        add_delays(gtfs, update, now);
    }
}

/// Entity ids must be unique: when a trip appears for two service dates, the latest keeps the
/// plain id and the others get `:start_date` appended.
pub fn make_entity_ids_unique(entities: &mut [FeedEntity]) {
    let mut latest: HashMap<String, String> = HashMap::new();
    let mut counts: HashMap<String, usize> = HashMap::new();
    for e in entities.iter() {
        *counts.entry(e.id.clone()).or_default() += 1;
        let start = latest.entry(e.id.clone()).or_default();
        if entity::start_date(e) > start.as_str() {
            *start = entity::start_date(e).to_owned();
        }
    }
    if counts.values().all(|&c| c == 1) {
        return;
    }
    let mut used = HashSet::new();
    for e in entities.iter_mut() {
        let start = entity::start_date(e).to_owned();
        let mut id = e.id.clone();
        if counts[&e.id] > 1 && start != latest[&e.id] {
            id = format!("{id}:{start}");
        }
        let mut unique = id.clone();
        let mut n = 2;
        while !used.insert(unique.clone()) {
            unique = format!("{id}#{n}");
            n += 1;
        }
        e.id = unique;
    }
}

fn header(now: i64) -> FeedHeader {
    let mut header = FeedHeader {
        gtfs_realtime_version: "2.0".to_owned(),
        timestamp: Some(now as u64),
        ..Default::default()
    };
    header.set_incrementality(feed_header::Incrementality::FullDataset);
    header
}

/// One line per cycle: what SIRI said, what was published, and whether the degraded mode was on.
pub fn cycle_summary(journeys: usize, feed: &FeedMessage, degraded: bool, millis: u128) -> String {
    let (mut realtime, mut added, mut canceled) = (0, 0, 0);
    for update in feed.entity.iter().filter_map(|e| e.trip_update.as_ref()) {
        match relationship(&update.trip) {
            TripRelationship::New => added += 1,
            TripRelationship::Canceled => canceled += 1,
            _ => {
                let has_time = update.stop_time_update.iter().any(|s| {
                    !is_skipped(s) && (arrival_time(s).unwrap_or(0) != 0 || departure_time(s).unwrap_or(0) != 0)
                });
                realtime += usize::from(has_time);
            }
        }
    }
    format!(
        "[Trips] cycle: {journeys} SIRI journeys | feed {} entities ({realtime} with real-time, {added} NEW, {canceled} CANCELED){} | {:.1} s",
        feed.entity.len(),
        if degraded { " | DEGRADED (no real-time)" } else { "" },
        millis as f64 / 1000.0
    )
}

/// The quay of a call: explicit assignment, quay-level stop reference, or platform name.
fn quay_stop_id(gtfs: &Gtfs, call: &Node) -> Option<String> {
    if let Some(quay) = siri::assigned_quay(call) {
        return Some(quay);
    }
    let parts = split_colon(siri::value(call, "StopPointRef")?);
    let code = *parts.get(3).filter(|c| !c.is_empty())?;
    if parts[2] == "Q" && is_digits(code) {
        return Some(format!("IDFM:{code}"));
    }
    ["DeparturePlatformName", "ArrivalPlatformName"]
        .iter()
        .find_map(|field| gtfs.find_stop_by_platform(code, siri::value(call, field)?))
        .map(str::to_owned)
}

/// Adds `stop_time_properties.assigned_stop_id`; `stop_id` stays as in the static schedule.
fn assign_platforms(gtfs: &Gtfs, entity: &mut FeedEntity, journey: &Node, trip_id: &str) {
    let Some(calls) = siri::estimated_calls(journey) else {
        return;
    };
    let mut calls: Vec<&Node> = calls.iter().collect();
    calls.sort_by_key(|c| siri::call_sort_key(c));
    let mut quays = HashMap::new();
    let mut used = HashSet::new();
    for call in calls {
        let Some(quay) = quay_stop_id(gtfs, call) else {
            continue;
        };
        let Some(sequence) = resolve_call_stop(gtfs, call).and_then(|stop| stop_sequence(gtfs, trip_id, &stop, &used)) else {
            continue;
        };
        used.insert(sequence);
        quays.insert(sequence, quay);
    }
    for update in &mut update_mut(entity).stop_time_update {
        if let Some(quay) = quays.get(&update.stop_sequence()) {
            update.stop_time_properties = Some(StopTimeProperties {
                assigned_stop_id: Some(quay.clone()),
                ..Default::default()
            });
        }
    }
}

impl Generator {
    pub fn new(max_delay_minutes: i64) -> Self {
        Generator {
            state: Mutex::default(),
            passed: Mutex::default(),
            health: SiriHealth::default(),
            max_delay_seconds: max_delay_minutes * 60,
            keep_debug: false,
        }
    }

    /// Runs one cycle from the result of the SIRI fetch.
    ///
    /// Returns `Ok(None)` when the payload is held back and the previous feed must stay, and the
    /// fetch error during a short outage.
    pub fn cycle(
        &mut self,
        gtfs: &Gtfs,
        fetched: crate::util::Result<Node>,
        closures: &[StopClosure],
        now: i64,
    ) -> crate::util::Result<Option<(Node, Feeds, bool)>> {
        let (payload, degraded) = match fetched {
            Ok(payload) => {
                let count = siri::journeys(&payload).len();
                if self.health.on_payload(count) == Verdict::Hold {
                    tracing::warn!(
                        "[Trips] SIRI payload held back: {count} journeys against a recent median of {} ({}/{}); the previous feed stays published.",
                        self.health.median(),
                        self.health.held_in_a_row,
                        health::MAX_HOLD_CYCLES
                    );
                    return Ok(None);
                }
                (payload, false)
            }
            Err(error) => {
                if !self.health.on_fetch_failure() {
                    return Err(error); // short outage: keep serving the last feed
                }
                tracing::warn!(
                    "[Trips] SIRI unavailable for {} cycles in a row: publishing without real-time data.",
                    self.health.failures_in_a_row
                );
                *self.state.get_mut().unwrap() = State::default();
                (siri::empty_payload(), true)
            }
        };
        let feeds = self.build(gtfs, &payload, closures, now);
        Ok(Some((payload, feeds, degraded)))
    }

    /// Builds the feeds of one payload.
    pub fn build(&mut self, gtfs: &Gtfs, payload: &Node, closures: &[StopClosure], now: i64) -> Feeds {
        let mut debug = BTreeMap::new();
        // A journey with only RecordedCalls has nothing to predict
        let (blacklisted, normal): (Vec<&Node>, Vec<&Node>) = siri::journeys(payload)
            .iter()
            .filter(|j| siri::estimated_calls(j).is_some())
            .partition(|j| siri::is_blacklisted(j));

        let (mut normal, duplicates) = dedup::merge_mirrored_journeys(normal);
        if duplicates > 0 {
            tracing::info!("Dropped {duplicates} journeys published twice by mirrored producers (kept the freshest).");
        }
        normal.sort_by_cached_key(|j| siri::journey_sort_key(j));
        tracing::info!(
            "Processing {} normal entities and {} blacklisted entities...",
            normal.len(),
            blacklisted.len()
        );

        let present: HashSet<&str> = normal
            .iter()
            .filter_map(|j| siri::value(j, "DatedVehicleJourneyRef"))
            .collect();
        self.state
            .get_mut()
            .unwrap()
            .vehicle_to_trip
            .retain(|vehicle, _| present.contains(vehicle.as_str()));

        let matched: Vec<Matched> = normal
            .par_iter()
            .enumerate()
            .filter_map(|(index, journey)| self.match_journey(gtfs, journey, index, now))
            .collect();
        let claimed = matched.len();
        let matched = self.resolve_claims(gtfs, matched);
        monitor::set_quality(self.quality(gtfs, &matched, claimed, duplicates, now));

        let implausible = AtomicUsize::new(0);
        let built: Vec<(FeedEntity, &Matched)> = matched
            .par_iter()
            .filter_map(|m| Some((self.build_matched(gtfs, m, now, &implausible)?, m)))
            .collect();
        let mut built: Vec<(usize, FeedEntity)> = built
            .into_iter()
            .map(|(entity, m)| {
                if let Some(trip_id) = m.trip_id.as_ref().filter(|_| self.keep_debug) {
                    debug.insert(trip_id.clone(), m.prepared.journey.clone());
                }
                (m.prepared.index, entity)
            })
            .collect();
        built.sort_by_key(|(index, _)| *index);
        let mut entities: Vec<FeedEntity> = built.into_iter().map(|(_, e)| e).collect();

        self.reemit_cached(gtfs, &mut entities, now);

        let state = self.state.get_mut().unwrap();
        let (blacklisted_entities, blacklisted_debug) =
            blacklist::process(gtfs, &blacklisted, &mut state.blacklisted, now);
        tracing::info!("Blacklisted entities: {} trips produced.", blacklisted_entities.len());
        entities.extend(blacklisted_entities);
        if self.keep_debug {
            debug.extend(blacklisted_debug.into_iter().map(|(id, j)| (id, j.clone())));
        }

        let passed = self.passed.get_mut().unwrap();
        let before = entities.len();
        entities = entities.into_iter().filter_map(|e| passed.apply(e, now)).collect();
        passed.expire(now);
        if entities.len() < before {
            tracing::info!("Dropped {} trips with no upcoming stop left.", before - entities.len());
        }
        self.expire_states(now);
        let implausible = implausible.into_inner();
        if implausible > 0 {
            tracing::info!(
                "Not published: {implausible} journeys reporting a delay beyond {} min.",
                self.max_delay_seconds / 60
            );
        }

        closures::apply(gtfs, &mut entities, closures, now);
        make_entity_ids_unique(&mut entities);
        complete(gtfs, &mut entities, now);

        let beta = FeedMessage {
            header: header(now),
            entity: entities,
        };
        let mut main = beta.clone();
        for update in main.entity.iter_mut().filter_map(|e| e.trip_update.as_mut()) {
            if relationship(&update.trip) == TripRelationship::Replacement {
                update.trip.set_schedule_relationship(TripRelationship::New);
            }
        }
        self.add_platforms(gtfs, &mut main, payload);
        Feeds { main, beta, debug }
    }

    /// What could not be published as SIRI gave it.
    fn quality(
        &self,
        gtfs: &Gtfs,
        matched: &[Matched],
        claimed: usize,
        duplicates: usize,
        now: i64,
    ) -> monitor::Quality {
        const LISTED: usize = 2000;
        let issue = |p: &Prepared, delay: Option<i64>| monitor::Issue {
            line: p.line_id.clone(),
            vehicle: p.vehicle_id.to_owned(),
            destination: p.destination.clone(),
            delay_minutes: delay.map(|d| d / 60),
            reason: None,
        };
        let why = |p: &Prepared| {
            gtfs.why_unmatched(&Query {
                route_id: &p.line_id,
                calls: p.preferred_calls(),
                arrival: p.by_arrival(),
                destination: p.destination.as_deref(),
                headsign: None,
                direction_id: None,
                excluded: &HashSet::new(),
            })
            .code()
        };
        let lost: HashSet<&str> = matched
            .iter()
            .filter(|m| m.trip_id.is_none())
            .map(|m| m.prepared.line_id.as_str())
            .collect();
        let mut line_journeys = BTreeMap::new();
        for m in matched.iter().filter(|m| lost.contains(m.prepared.line_id.as_str())) {
            *line_journeys.entry(m.prepared.line_id.clone()).or_default() += 1;
        }
        monitor::Quality {
            at: now,
            journeys: claimed,
            duplicates,
            dropped: claimed - matched.len(),
            unmatched_total: matched.iter().filter(|m| m.trip_id.is_none()).count(),
            unmatched: matched
                .iter()
                .filter(|m| m.trip_id.is_none())
                .take(LISTED)
                .map(|m| monitor::Issue {
                    reason: Some(why(&m.prepared)),
                    ..issue(&m.prepared, None)
                })
                .collect(),
            line_journeys,
            implausible: matched
                .iter()
                .filter(|m| m.trip_id.is_some())
                .filter_map(|m| {
                    let delay = siri::anchor_delay(&m.prepared.calls)?;
                    (delay.abs() > self.max_delay_seconds).then(|| issue(&m.prepared, Some(delay)))
                })
                .take(LISTED)
                .collect(),
        }
    }

    /// Matches one journey. No trip state is written: the attribution can still change.
    fn match_journey<'a>(&self, gtfs: &Gtfs, journey: &'a Node, index: usize, now: i64) -> Option<Matched<'a>> {
        let prepared = prepare(gtfs, journey, index)?;
        let mut trip_id = self.state.lock().unwrap().vehicle_to_trip.get(prepared.vehicle_id).cloned();
        let mut cached = false;
        if let Some(previous) = &trip_id {
            let known = self.state.lock().unwrap().trips.contains_key(previous);
            if known && cached_trip_is_valid(gtfs, previous, &prepared, now) {
                cached = true;
            } else {
                let mut state = self.state.lock().unwrap();
                state.vehicle_to_trip.remove(prepared.vehicle_id);
                state.trips.remove(previous);
                trip_id = None;
            }
        }
        let mut authoritative = false;
        if trip_id.is_none() {
            // SNCF/Transilien put the trip's own identifier in the vehicle reference
            trip_id = gtfs.find_trip_by_vehicle_ref(prepared.vehicle_id, &prepared.line_id);
            authoritative = trip_id.is_some();
            if trip_id.is_none() {
                trip_id = find_trip(gtfs, &prepared, &HashSet::new());
            }
        }
        let fit = trip_id.as_ref().map(|t| gtfs.fit(t, prepared.preferred_calls()));
        Some(Matched {
            prepared,
            trip_id,
            fit,
            authoritative,
            cached,
        })
    }

    /// Vehicles that lose a trip are re-matched without it, or dropped.
    fn resolve_claims<'a>(&mut self, gtfs: &Gtfs, matched: Vec<Matched<'a>>) -> Vec<Matched<'a>> {
        let mut result = Vec::new();
        let mut by_vehicle: BTreeMap<&str, Matched> = BTreeMap::new();
        let mut claims = Vec::new();
        for m in matched {
            let Some(trip_id) = m.trip_id.clone() else {
                result.push(m);
                continue;
            };
            if by_vehicle.contains_key(m.prepared.vehicle_id) {
                continue;
            }
            claims.push(claims::Claim {
                vehicle_id: m.prepared.vehicle_id.to_owned(),
                trip_id,
                fit: m.fit,
                authoritative: m.authoritative,
                cached: m.cached,
            });
            by_vehicle.insert(m.prepared.vehicle_id, m);
        }
        let outcome = claims::resolve(claims, |vehicle_id, excluded| {
            let p = &by_vehicle.get(vehicle_id)?.prepared;
            let trip_id = find_trip(gtfs, p, excluded)?;
            let fit = Some(gtfs.fit(&trip_id, p.preferred_calls()));
            Some(claims::Claim {
                vehicle_id: vehicle_id.to_owned(),
                trip_id,
                fit,
                authoritative: false,
                cached: false,
            })
        });
        if !outcome.dropped.is_empty() || outcome.reassigned > 0 {
            tracing::info!(
                "Trip attribution: {} vehicles moved to another trip, {} dropped (trip already served by a better-fitting vehicle).",
                outcome.reassigned,
                outcome.dropped.len()
            );
        }
        let state = self.state.get_mut().unwrap();
        for vehicle_id in &outcome.dropped {
            if let Some(lost) = by_vehicle.get(vehicle_id.as_str()) {
                if state.vehicle_to_trip.get(vehicle_id) == lost.trip_id.as_ref() {
                    state.vehicle_to_trip.remove(vehicle_id);
                }
            }
        }
        for (vehicle_id, claim) in outcome.assigned {
            if let Some(mut m) = by_vehicle.remove(vehicle_id.as_str()) {
                if m.trip_id.as_deref() != Some(claim.trip_id.as_str()) {
                    m.trip_id = Some(claim.trip_id);
                    m.fit = claim.fit;
                    m.authoritative = false;
                    m.cached = false;
                }
                result.push(m);
            }
        }
        result
    }

    fn update_trip_state(
        &self,
        gtfs: &Gtfs,
        trip_id: &str,
        vehicle_id: &str,
        meta: Option<&TripMeta>,
        delay: Option<i64>,
        now: i64,
    ) {
        let mut guard = self.state.lock().unwrap();
        let state = &mut *guard;
        let trip = state.trips.entry(trip_id.to_owned()).or_insert_with(|| TripState {
            vehicle_id: vehicle_id.to_owned(),
            last_update: now,
            last_stop: 0,
            last_delay: None,
            route_id: String::new(),
        });
        if trip.vehicle_id != vehicle_id {
            if state.vehicle_to_trip.get(&trip.vehicle_id).is_some_and(|t| t == trip_id) {
                state.vehicle_to_trip.remove(&trip.vehicle_id);
            }
            trip.vehicle_id = vehicle_id.to_owned();
        }
        trip.last_update = now;
        trip.last_delay = delay.or(trip.last_delay);
        if let Some(meta) = meta {
            if trip.last_stop == 0 {
                if let Some(last) = gtfs.last_stop_time(trip_id) {
                    trip.last_stop = service_day_start(&meta.start_date, now) + last;
                }
            }
            if trip.route_id.is_empty() {
                trip.route_id = meta.route_id.clone();
            }
        }
        state.vehicle_to_trip.insert(vehicle_id.to_owned(), trip_id.to_owned());
    }

    /// Builds the entity of a journey once its trip is settled.
    fn build_matched(
        &self,
        gtfs: &Gtfs,
        matched: &Matched,
        now: i64,
        implausible: &AtomicUsize,
    ) -> Option<FeedEntity> {
        let p = &matched.prepared;
        let Some(trip_id) = matched.trip_id.as_deref() else {
            return added_entity(gtfs, p, now);
        };
        // Hours late is a stale or ghost journey: publish nothing and forget the trip
        let anchor = siri::anchor_delay(&p.calls);
        if anchor.is_some_and(|d| d.abs() > self.max_delay_seconds) {
            self.state.lock().unwrap().trips.remove(trip_id);
            implausible.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let start_date = trip_service_date(gtfs, trip_id, now);
        let meta = gtfs.trip_meta(trip_id, &start_date);

        let mut descriptor = TripDescriptor {
            trip_id: Some(trip_id.to_owned()),
            route_id: Some(meta.as_ref().map_or_else(|| p.line_id.clone(), |m| m.route_id.clone())),
            direction_id: Some(meta.as_ref().map(|m| m.direction_id).or(p.direction.direction_id).unwrap_or(0)),
            start_date: meta.as_ref().map(|m| m.start_date.clone()),
            ..Default::default()
        };

        let cancelled = p.calls.iter().all(|c| siri::is_skipped(c));
        let mut updates = Vec::new();
        if cancelled {
            descriptor.set_schedule_relationship(TripRelationship::Canceled);
        } else {
            // For partial trips, nothing after the destination
            let end = last_call_at(gtfs, &p.calls, p.destination.as_deref()).map_or(p.calls.len(), |i| i + 1);
            let mut used = HashSet::new();
            updates.extend(
                p.calls[..end]
                    .iter()
                    .filter_map(|call| stop_time_update(gtfs, call, trip_id, &mut used, anchor, now)),
            );
            clear_invalid_stop_times(&mut updates);
        }
        self.update_trip_state(gtfs, trip_id, p.vehicle_id, meta.as_ref(), anchor.filter(|_| !cancelled), now);
        let recorded = recorded_updates(gtfs, p.journey, trip_id);
        self.passed
            .lock()
            .unwrap()
            .record(trip_id, descriptor.start_date(), recorded, now);

        let mut entity = trip_entity(trip_id, descriptor);
        let update = update_mut(&mut entity);
        update.vehicle = Some(vehicle(p.vehicle_id));
        update.timestamp = recorded_at(p.journey);
        update.stop_time_update = updates;
        Some(entity)
    }

    /// Re-emits the known trips that SIRI omitted this cycle, with their last delay.
    fn reemit_cached(&self, gtfs: &Gtfs, entities: &mut Vec<FeedEntity>, now: i64) {
        let emitted: HashSet<String> = entities.iter().map(|e| e.id.clone()).collect();
        let state = self.state.lock().unwrap();
        let mut count = 0;
        for (trip_id, trip) in state.trips.iter().filter(|(id, _)| !emitted.contains(*id)) {
            let Some(delay) = trip.last_delay else {
                continue;
            };
            let today = yyyymmdd(paris(now).date_naive());
            let Some(meta) = gtfs.trip_meta(trip_id, &today) else {
                continue;
            };
            let Some(updates) = shifted_updates(gtfs, trip_id, service_day_start(&meta.start_date, now), delay) else {
                continue;
            };
            let descriptor = TripDescriptor {
                trip_id: Some(trip_id.clone()),
                route_id: Some(meta.route_id),
                direction_id: Some(meta.direction_id),
                start_date: Some(meta.start_date),
                ..Default::default()
            };
            let mut entity = trip_entity(trip_id, descriptor);
            let update = update_mut(&mut entity);
            update.vehicle = Some(vehicle(&trip.vehicle_id));
            update.timestamp = u64::try_from(trip.last_update).ok();
            update.stop_time_update = updates;
            entities.push(entity);
            count += 1;
        }
        if count > 0 {
            tracing::info!("Re-emitted {count} cached normal trips absent from SIRI this cycle.");
        }
    }

    /// Drops the states of finished or silent trips.
    fn expire_states(&mut self, now: i64) {
        let state = self.state.get_mut().unwrap();
        state.trips.retain(|_, t| {
            !(t.last_stop > 0 && t.last_stop < now) && now - t.last_update <= 15 * 60
        });
        let trips = &state.trips;
        state.vehicle_to_trip.retain(|_, trip| trips.contains_key(trip));
        state.blacklisted.retain(|_, c| {
            !(c.last_stop > 0 && c.last_stop < now) && now - c.updated <= 10 * 60
        });
    }

    fn add_platforms(&mut self, gtfs: &Gtfs, feed: &mut FeedMessage, payload: &Node) {
        let journeys: HashMap<&str, &Node> = siri::journeys(payload)
            .iter()
            .filter_map(|j| Some((siri::value(j, "DatedVehicleJourneyRef")?, j)))
            .collect();
        let mut vehicle_of: HashMap<&str, &str> = HashMap::new();
        for (vehicle, trip) in &self.state.get_mut().unwrap().vehicle_to_trip {
            vehicle_of.entry(trip).or_insert(vehicle);
        }
        for entity in &mut feed.entity {
            let Some(trip_id) = entity.trip_update.as_ref().and_then(|u| u.trip.trip_id.clone()) else {
                continue;
            };
            let journey = vehicle_of.get(trip_id.as_str()).and_then(|v| journeys.get(v));
            if let Some(journey) = journey {
                assign_platforms(gtfs, entity, journey, &trip_id);
            }
        }
    }
}

#[cfg(test)]
mod tests;
