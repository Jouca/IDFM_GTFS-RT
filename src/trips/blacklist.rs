//! Journeys of operators whose calls do not describe one vehicle each: the calls of a line and
//! direction are pooled, split into vehicle trajectories, and matched by regularity of the delay.

use std::collections::{BTreeMap, HashMap, HashSet};

use rayon::prelude::*;
use crate::json::Node;

use super::entity::{event, stop_update, trip_entity, uncertainty, update_mut, TripRelationship};
use super::siri;
use crate::gtfs::finder::TripMeta;
use crate::gtfs::Gtfs;
use crate::pb::{FeedEntity, TripDescriptor};
use crate::util::{day_start, is_digits, paris, service_day_start};

/// A confirmed match, kept to bridge the cycles where SIRI says nothing about the trip.
#[derive(Clone, Copy, Debug)]
pub struct CachedMatch {
    pub median_delay: i64,
    /// Epoch of the last stop (0 when unknown).
    pub last_stop: i64,
    pub updated: i64,
}

#[derive(Clone, Copy, Debug)]
struct Call {
    sequence: u32,
    /// Observed departure, or arrival.
    time: i64,
}

/// Canonical stop ordering taken from the longest active trip of a line and direction.
struct Reference {
    code_to_stop: HashMap<String, String>,
    stop_to_sequence: HashMap<String, u32>,
    sequence_to_stop: HashMap<u32, String>,
    /// Theoretical travel time in minutes from the previous stop.
    inter_stop_minutes: HashMap<u32, f64>,
}

/// Observed time at each reference stop sequence for one vehicle.
type Trajectory = BTreeMap<u32, i64>;

fn reference(gtfs: &Gtfs, trips: &[TripMeta]) -> Option<Reference> {
    let mut longest: Option<(&TripMeta, usize)> = None;
    for meta in trips {
        let count = gtfs.trip(&meta.trip_id).map_or(0, |t| gtfs.times(t).len());
        if count > longest.map_or(0, |(_, c)| c) {
            longest = Some((meta, count));
        }
    }
    let (longest, _) = longest?;
    let mut stop_to_sequence = HashMap::new();
    let mut sequence_to_stop = HashMap::new();
    let mut departures = BTreeMap::new();
    for row in gtfs.stop_rows(&longest.trip_id) {
        let Some(time) = row.departure.or(row.arrival) else {
            continue;
        };
        stop_to_sequence.insert(row.stop_id.to_owned(), row.sequence);
        sequence_to_stop.insert(row.sequence, row.stop_id.to_owned());
        departures.insert(row.sequence, time);
    }
    let ordered: Vec<(u32, i64)> = departures.into_iter().collect();
    let inter_stop_minutes = ordered
        .windows(2)
        .filter(|w| w[1].1 > w[0].1)
        .map(|w| (w[1].0, (w[1].1 - w[0].1) as f64 / 60.0))
        .collect();
    Some(Reference {
        code_to_stop: gtfs.siri_codes_of_trip(&longest.trip_id),
        stop_to_sequence,
        sequence_to_stop,
        inter_stop_minutes,
    })
}

/// Codes are resolved through the reference trip only, which avoids sibling quays.
fn flatten(journeys: &[&Node], reference: &Reference) -> Vec<Call> {
    journeys
        .iter()
        .filter_map(|j| siri::estimated_calls(j))
        .flatten()
        .filter_map(|call| {
            let code = siri::field_code(call, "StopPointRef").filter(|c| is_digits(c))?;
            let stop = reference.code_to_stop.get(code)?;
            let sequence = *reference.stop_to_sequence.get(stop)?;
            let time = siri::time(call, siri::EXPECTED_DEPARTURE)
                .or_else(|| siri::time(call, siri::AIMED_DEPARTURE))
                .or_else(|| siri::time(call, siri::EXPECTED_ARRIVAL))
                .or_else(|| siri::time(call, siri::AIMED_ARRIVAL))?;
            Some(Call { sequence, time })
        })
        .collect()
}

/// Splits pooled calls into vehicles by detecting descents of the minimum-time envelope.
fn group_points(calls: &[Call], offsets: &HashMap<u32, f64>) -> Vec<Trajectory> {
    let mut by_sequence: BTreeMap<u32, Vec<Call>> = BTreeMap::new();
    for call in calls {
        by_sequence.entry(call.sequence).or_default().push(*call);
    }
    let Some(first) = by_sequence.values().next() else {
        return Vec::new();
    };
    // At the first stop every call is its own vehicle, earliest first
    let mut first = first.clone();
    first.sort_by_key(|c| c.time);
    let mut groups: Vec<Call> = first;
    let mut previous: Option<f64> = None;
    for (sequence, calls) in &by_sequence {
        let Some(&minimum) = calls.iter().min_by_key(|c| c.time) else {
            continue;
        };
        // Half the inter-stop time lets a slightly faster vehicle stay the same vehicle
        let current = minimum.time as f64 / 60.0 - offsets.get(sequence).copied().unwrap_or(0.0) / 2.0;
        if previous.is_some_and(|p| current < p) {
            groups.push(minimum);
        }
        previous = Some(current);
    }
    groups
        .into_iter()
        .map(|c| Trajectory::from([(c.sequence, c.time)]))
        .collect()
}

/// The unused trip with the most observations, then the smallest median absolute deviation.
fn match_trajectory<'a>(
    gtfs: &Gtfs,
    trajectory: &Trajectory,
    trips: &'a [TripMeta],
    reference: &Reference,
    threshold: i64,
    used: &HashSet<String>,
    now: i64,
) -> Option<(&'a TripMeta, i64)> {
    let mut codes_of: HashMap<&str, Vec<&str>> = HashMap::new();
    for (code, stop) in &reference.code_to_stop {
        codes_of.entry(stop).or_default().push(code);
    }
    let mut best: Option<(usize, i64, &TripMeta, i64)> = None;
    for meta in trips.iter().filter(|m| !used.contains(&m.trip_id)) {
        let day = service_day_start(&meta.start_date, now);
        let mut by_stop = HashMap::new();
        let mut by_suffix = HashMap::new();
        for row in gtfs.stop_rows(&meta.trip_id) {
            if let Some(time) = row.departure.or(row.arrival) {
                by_stop.insert(row.stop_id, time);
                by_suffix.insert(row.stop_id.rsplit(':').next().unwrap_or(row.stop_id), time);
            }
        }
        let mut delays: Vec<i64> = trajectory
            .iter()
            .filter_map(|(sequence, observed)| {
                let stop = reference.sequence_to_stop.get(sequence)?;
                // Route variants use other ids for the same physical stop: fall back on the SIRI codes
                let scheduled = by_stop.get(stop.as_str()).or_else(|| {
                    codes_of.get(stop.as_str())?.iter().find_map(|code| by_suffix.get(code))
                })?;
                Some(observed - (day + scheduled))
            })
            .collect();
        if delays.is_empty() {
            continue;
        }
        delays.sort_unstable();
        let median = delays[delays.len() / 2];
        // A single observation has no spread: rank it on the delay itself
        let spread = if delays.len() == 1 {
            median.abs()
        } else {
            let mut deviations: Vec<i64> = delays.iter().map(|d| (d - median).abs()).collect();
            deviations.sort_unstable();
            deviations[delays.len() / 2]
        };
        let better = best.is_none_or(|(count, mad, ..)| delays.len() > count || (delays.len() == count && spread < mad));
        if better {
            best = Some((delays.len(), spread, meta, median));
        }
    }
    best.filter(|(_, spread, ..)| *spread <= threshold)
        .map(|(_, _, meta, median)| (meta, median))
}

fn descriptor(meta: &TripMeta) -> TripDescriptor {
    let mut descriptor = TripDescriptor {
        trip_id: Some(meta.trip_id.clone()),
        route_id: Some(meta.route_id.clone()),
        direction_id: Some(meta.direction_id),
        start_date: Some(meta.start_date.clone()).filter(|d| !d.is_empty()),
        ..Default::default()
    };
    descriptor.set_schedule_relationship(TripRelationship::Scheduled);
    descriptor
}

/// Observations are used as they are up to the first future one, which anchors all later stops.
fn entity_from_trajectory(
    gtfs: &Gtfs,
    trajectory: &Trajectory,
    meta: &TripMeta,
    reference: &Reference,
    median_delay: i64,
    now: i64,
) -> Option<FeedEntity> {
    let day = service_day_start(&meta.start_date, now);
    // (observed time, scheduled time) of the anchor stop
    let mut anchor: Option<(i64, i64)> = None;
    let mut updates = Vec::new();
    for row in gtfs.stop_rows(&meta.trip_id) {
        let arrival = row.arrival.map(|s| day + s);
        let departure = row.departure.map(|s| day + s);
        let scheduled = departure.or(arrival);
        let observed = reference
            .stop_to_sequence
            .get(row.stop_id)
            .and_then(|sequence| trajectory.get(sequence))
            .copied();
        let mut update = stop_update(row.sequence, row.stop_id);
        match (observed, anchor) {
            (Some(observed), previous) if observed <= now || previous.is_none() => {
                update.arrival = event(observed, uncertainty::PREDICTED);
                update.departure = event(observed, uncertainty::PREDICTED);
                anchor = scheduled.map(|s| (observed, s));
            }
            (observed, Some((real, theoretical))) if observed.is_some() || scheduled.is_some() => {
                update.arrival = arrival.and_then(|a| event(real + a - theoretical, uncertainty::EXTRAPOLATED));
                update.departure = departure.and_then(|d| event(real + d - theoretical, uncertainty::EXTRAPOLATED));
            }
            _ => {
                update.arrival = arrival.and_then(|a| event(a + median_delay, uncertainty::EXTRAPOLATED));
                update.departure = departure.and_then(|d| event(d + median_delay, uncertainty::EXTRAPOLATED));
            }
        }
        updates.push(update);
    }
    if updates.is_empty() {
        return None;
    }
    let mut entity = trip_entity(&meta.trip_id, descriptor(meta));
    update_mut(&mut entity).stop_time_update = updates;
    Some(entity)
}

/// The theoretical schedule shifted by the last confirmed delay.
fn cached_entity(gtfs: &Gtfs, meta: &TripMeta, delay: i64, now: i64) -> Option<FeedEntity> {
    super::shifted_updates(gtfs, &meta.trip_id, service_day_start(&meta.start_date, now), delay).map(|updates| {
        let mut entity = trip_entity(&meta.trip_id, descriptor(meta));
        update_mut(&mut entity).stop_time_update = updates;
        entity
    })
}

struct Group<'a> {
    line_id: String,
    direction_id: Option<u32>,
    journeys: Vec<&'a Node>,
}

struct GroupResult<'a> {
    entities: Vec<FeedEntity>,
    matches: Vec<(String, CachedMatch)>,
    debug: Vec<(String, &'a Node)>,
}

fn process_group<'a>(gtfs: &Gtfs, group: &Group<'a>, cache: &HashMap<String, CachedMatch>, now: i64) -> GroupResult<'a> {
    let mut result = GroupResult {
        entities: Vec::new(),
        matches: Vec::new(),
        debug: Vec::new(),
    };
    let trips: Vec<TripMeta> = gtfs
        .active_trips_today(&group.line_id, now)
        .into_iter()
        .filter(|m| group.direction_id.is_none_or(|d| m.direction_id == d))
        .collect();
    let Some(reference) = reference(gtfs, &trips) else {
        return result;
    };
    let calls = flatten(&group.journeys, &reference);
    if calls.is_empty() {
        return result;
    }
    let threshold = match gtfs.route_type(&group.line_id) {
        0 | 1 => 300,
        _ => 480,
    };
    let midnight = day_start(paris(now).date_naive());
    // Offsets and observations are compared in minutes since midnight
    let relative: Vec<Call> = calls.iter().map(|c| Call { time: c.time - midnight, ..*c }).collect();
    let mut used = HashSet::new();
    for trajectory in group_points(&relative, &reference.inter_stop_minutes) {
        let trajectory: Trajectory = trajectory.into_iter().map(|(s, t)| (s, t + midnight)).collect();
        let Some((meta, delay)) = match_trajectory(gtfs, &trajectory, &trips, &reference, threshold, &used, now) else {
            continue;
        };
        used.insert(meta.trip_id.clone());
        let Some(entity) = entity_from_trajectory(gtfs, &trajectory, meta, &reference, delay, now) else {
            continue;
        };
        let day = service_day_start(&meta.start_date, now);
        result.matches.push((
            meta.trip_id.clone(),
            CachedMatch {
                median_delay: delay,
                last_stop: gtfs.last_stop_time(&meta.trip_id).map_or(0, |s| day + s),
                updated: now,
            },
        ));
        result.debug.push((format!("BL-{}", meta.trip_id), group.journeys[0]));
        result.entities.push(entity);
    }
    // Re-emit the trips matched before and not seen this cycle
    for meta in &trips {
        if used.contains(&meta.trip_id) {
            continue;
        }
        if let Some(cached) = cache.get(&meta.trip_id) {
            result.entities.extend(cached_entity(gtfs, meta, cached.median_delay, now));
        }
    }
    result
}

/// Builds the entities of all blacklisted journeys, updating the match cache.
pub fn process<'a>(
    gtfs: &Gtfs,
    journeys: &[&'a Node],
    cache: &mut HashMap<String, CachedMatch>,
    now: i64,
) -> (Vec<FeedEntity>, Vec<(String, &'a Node)>) {
    let mut groups: Vec<Group> = Vec::new();
    let mut index: HashMap<(String, Option<u32>), usize> = HashMap::new();
    for &journey in journeys {
        let Some(code) = siri::field_code(journey, "LineRef") else {
            continue;
        };
        let line_id = format!("IDFM:{code}");
        let direction_id = siri::direction(journey);
        let position = *index.entry((line_id.clone(), direction_id)).or_insert_with(|| {
            groups.push(Group {
                line_id,
                direction_id,
                journeys: Vec::new(),
            });
            groups.len() - 1
        });
        groups[position].journeys.push(journey);
    }
    let results: Vec<GroupResult> = groups
        .par_iter()
        .map(|group| process_group(gtfs, group, cache, now))
        .collect();
    let mut entities = Vec::new();
    let mut debug = Vec::new();
    for result in results {
        entities.extend(result.entities);
        debug.extend(result.debug);
        cache.extend(result.matches);
    }
    (entities, debug)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gtfs::fixture;
    use crate::trips::entity::arrival_time;
    use crate::util::parse_instant;
    use serde_json::json;

    fn at(time: &str) -> i64 {
        parse_instant(&format!("2026-07-13T{time}:00+02:00")).unwrap()
    }

    fn journey(stop: u32, time: &str) -> Node {
        Node::from(json!({"LineRef": {"value": "STIF:Line::C01:"}, "DirectionRef": {"value": "Retour"},
            "EstimatedCalls": {"EstimatedCall": [{"StopPointRef": {"value": format!("STIF:StopPoint:Q:{stop}:")},
                "ExpectedDepartureTime": format!("2026-07-13T{time}:00+02:00")}]}}))
    }

    #[test]
    fn pooled_calls_are_split_when_the_envelope_goes_back_in_time() {
        let calls = [Call { sequence: 1, time: 3600 }, Call { sequence: 2, time: 3900 }, Call { sequence: 3, time: 2000 }];
        assert_eq!(group_points(&calls, &HashMap::new()).len(), 2);
    }

    #[test]
    fn a_trajectory_is_matched_published_and_then_re_emitted_from_the_cache() {
        let gtfs = fixture::line();
        let journeys = [journey(102, "10:08")];
        let refs: Vec<&Node> = journeys.iter().collect();
        let mut cache = HashMap::new();
        let (entities, _) = process(&gtfs, &refs, &mut cache, at("10:00"));
        assert_eq!(entities.len(), 1);
        assert_eq!(entities[0].id, "IDFM:OP:1001");
        let updates = &entities[0].trip_update.as_ref().unwrap().stop_time_update;
        assert_eq!(updates.len(), 5);
        assert_eq!(arrival_time(&updates[2]), Some(at("10:13") - 30));
        assert_eq!(cache["IDFM:OP:1001"].median_delay, 150);

        // A call too far from any trip matches nothing, and the cached match is re-emitted.
        let far = [journey(102, "23:00")];
        let refs: Vec<&Node> = far.iter().collect();
        let (again, _) = process(&gtfs, &refs, &mut cache, at("10:01"));
        assert_eq!(again.len(), 1);
        assert_eq!(arrival_time(&again[0].trip_update.as_ref().unwrap().stop_time_update[0]), Some(at("10:00") + 150));
    }
}
