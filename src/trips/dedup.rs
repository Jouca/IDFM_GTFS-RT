//! Drops the journeys that mirrored producers (`X` and `XV2`) publish twice.

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use chrono::DateTime;
use regex::Regex;
use crate::json::Node;

use super::siri;
use crate::util::{parse_instant, split_colon};

const AIMED_TOLERANCE_SECONDS: i64 = 60;
const MIN_CALLS_TO_MATCH: usize = 2;

static VERSION_SUFFIX: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"V\d+$").unwrap());

struct Journey<'a> {
    position: usize,
    vehicle_ref: &'a str,
    producer: &'a str,
    family_key: String,
    recorded_at: i64,
    call_count: usize,
    aimed_by_stop: HashMap<&'a str, Vec<i64>>,
}

fn reference<'a>(journey: &'a Node, field: &str) -> &'a str {
    match journey.get(field) {
        Some(v @ Node::Object(_)) => v.get("value").and_then(Node::as_str).unwrap_or(""),
        Some(v) => v.as_str().unwrap_or(""),
        None => "",
    }
}

impl<'a> Journey<'a> {
    fn of(position: usize, entity: &'a Node) -> Option<Journey<'a>> {
        let vehicle_ref = reference(entity, "DatedVehicleJourneyRef");
        let line = reference(entity, "LineRef");
        if vehicle_ref.is_empty() || line.is_empty() {
            return None;
        }
        let producer = vehicle_ref.split(':').next().unwrap_or(vehicle_ref);
        let family = VERSION_SUFFIX.replace(producer, "");
        let recorded_at = siri::text(entity, "RecordedAtTime")
            .and_then(|t| DateTime::parse_from_rfc3339(t).ok())
            .map_or(0, |t| t.timestamp_millis());
        let mut aimed_by_stop: HashMap<&str, Vec<i64>> = HashMap::new();
        let calls = siri::estimated_calls(entity).unwrap_or_default();
        for call in calls {
            let stop = split_colon(reference(call, "StopPointRef")).get(3).copied();
            let aimed = siri::text(call, siri::AIMED_DEPARTURE)
                .or_else(|| siri::text(call, siri::AIMED_ARRIVAL))
                .and_then(parse_instant);
            if let (Some(stop), Some(aimed)) = (stop, aimed) {
                aimed_by_stop.entry(stop).or_default().push(aimed);
            }
        }
        Some(Journey {
            position,
            vehicle_ref,
            producer,
            family_key: format!("{line}|{family}|{}", reference(entity, "DestinationRef")),
            recorded_at,
            call_count: calls.len(),
            aimed_by_stop,
        })
    }

    /// Number of shared stops, 0 as soon as one of them disagrees on the timetable time.
    fn common_aimed_stops(&self, other: &Journey) -> usize {
        let mut common = 0;
        for (stop, mine) in &self.aimed_by_stop {
            let Some(theirs) = other.aimed_by_stop.get(stop) else {
                continue;
            };
            let agrees = mine
                .iter()
                .any(|a| theirs.iter().any(|b| (a - b).abs() <= AIMED_TOLERANCE_SECONDS));
            if !agrees {
                return 0;
            }
            common += 1;
        }
        common
    }
}

fn merge_family(family: &mut [Journey], dropped: &mut HashSet<usize>) {
    // A journey with a single call left cannot be matched, so it never wins over a mirror that can.
    family.sort_by_key(|j| {
        (j.call_count < MIN_CALLS_TO_MATCH, Reverse(j.recorded_at), Reverse(j.call_count), j.vehicle_ref)
    });
    // A past winner is settled: a staler journey must not drop it afterwards.
    let mut settled = HashSet::new();
    for winner in family.iter() {
        if dropped.contains(&winner.position) {
            continue;
        }
        settled.insert(winner.position);
        // At most one mirror per other producer: two overlapping courses of one producer are distinct.
        let mut best: HashMap<&str, (usize, usize)> = HashMap::new();
        for other in family.iter() {
            if other.position == winner.position
                || dropped.contains(&other.position)
                || settled.contains(&other.position)
                || other.producer == winner.producer
            {
                continue;
            }
            let common = winner.common_aimed_stops(other);
            if common > 0 && best.get(other.producer).is_none_or(|(c, _)| *c < common) {
                best.insert(other.producer, (common, other.position));
            }
        }
        dropped.extend(best.values().map(|(_, position)| *position));
    }
}

/// Returns the journeys to keep, in their original order, and how many were dropped.
pub fn merge_mirrored_journeys(entities: Vec<&Node>) -> (Vec<&Node>, usize) {
    let mut families: HashMap<String, Vec<Journey>> = HashMap::new();
    for (position, &entity) in entities.iter().enumerate() {
        if let Some(journey) = Journey::of(position, entity) {
            families.entry(journey.family_key.clone()).or_default().push(journey);
        }
    }
    let mut dropped = HashSet::new();
    for family in families.values_mut() {
        if family.len() >= 2 && family.iter().any(|j| j.producer != family[0].producer) {
            merge_family(family, &mut dropped);
        }
    }
    let kept = entities
        .into_iter()
        .enumerate()
        .filter(|(position, _)| !dropped.contains(position))
        .map(|(_, entity)| entity)
        .collect();
    (kept, dropped.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn journey(reference: &str, recorded: &str, aimed: &[(&str, &str)]) -> Node {
        let calls: Vec<Value> = aimed
            .iter()
            .map(|(stop, time)| {
                json!({"StopPointRef": {"value": format!("STIF:StopPoint:Q:{stop}:")},
                       "AimedDepartureTime": format!("2026-07-13T{time}:00Z")})
            })
            .collect();
        Node::from(json!({"DatedVehicleJourneyRef": {"value": reference}, "LineRef": {"value": "STIF:Line::C01:"},
               "DestinationRef": {"value": "STIF:StopPoint:Q:9:"},
               "RecordedAtTime": format!("2026-07-13T{recorded}:00Z"),
               "EstimatedCalls": {"EstimatedCall": calls}}))
    }

    const CALLS: [(&str, &str); 2] = [("1", "10:00"), ("2", "10:05")];

    fn kept(journeys: &[Node]) -> Vec<String> {
        let (kept, _) = merge_mirrored_journeys(journeys.iter().collect());
        kept.iter()
            .map(|j| siri::value(j, "DatedVehicleJourneyRef").unwrap().to_owned())
            .collect()
    }

    #[test]
    fn keeps_the_freshest_of_two_mirrors() {
        let journeys = [journey("OP:VJ::1", "09:00", &CALLS), journey("OPV2:VJ::1", "09:30", &CALLS)];
        assert_eq!(kept(&journeys), ["OPV2:VJ::1"]);
    }

    #[test]
    fn keeps_courses_that_disagree_on_a_stop_or_share_a_producer() {
        let later = [("1", "10:00"), ("2", "10:30")];
        let different = [journey("OP:VJ::1", "09:00", &CALLS), journey("OPV2:VJ::2", "09:30", &later)];
        assert_eq!(kept(&different).len(), 2);
        let same_producer = [journey("OP:VJ::1", "09:00", &CALLS), journey("OP:VJ::2", "09:30", &CALLS)];
        assert_eq!(kept(&same_producer).len(), 2);
    }

    #[test]
    fn a_single_call_never_wins_over_a_matchable_mirror() {
        let journeys = [journey("OP:VJ::1", "09:00", &CALLS), journey("OPV2:VJ::1", "09:30", &CALLS[..1])];
        assert_eq!(kept(&journeys), ["OP:VJ::1"]);
    }
}
