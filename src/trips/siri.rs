//! Reading the SIRI-Lite estimated timetable payload (JSON).

use std::sync::LazyLock;

use regex::Regex;
use crate::json::Node;

use crate::util::{is_digits, parse_instant, split_colon};

pub const EXPECTED_ARRIVAL: &str = "ExpectedArrivalTime";
pub const EXPECTED_DEPARTURE: &str = "ExpectedDepartureTime";
pub const AIMED_ARRIVAL: &str = "AimedArrivalTime";
pub const AIMED_DEPARTURE: &str = "AimedDepartureTime";

/// Operators whose journeys do not describe one vehicle each; `*` matches any sequence.
const OPERATOR_BLACKLIST: [&str; 2] = ["MeC_Bus_PC:Operator:*", "RATP-SIV:*"];

static MISSION_CODE: LazyLock<Regex> = LazyLock::new(|| Regex::new("^[A-Z]{4}$").unwrap());
static MISSION_FROM_PATTERN_REF: LazyLock<Regex> =
    LazyLock::new(|| Regex::new("JourneyPattern::([A-Z]{4}):").unwrap());

/// A string field of an object.
pub fn text<'a>(node: &'a Node, field: &str) -> Option<&'a str> {
    node.get(field)?.as_str()
}

/// The `value` of a `{"value": ...}` field.
pub fn value<'a>(node: &'a Node, field: &str) -> Option<&'a str> {
    node.get(field)?.get("value")?.as_str()
}

/// Text of a multilingual field, whether wrapped in an array (`[{"value": "x"}]`) or given directly.
pub fn siri_value<'a>(node: &'a Node, field: &str) -> Option<&'a str> {
    let target = node.get(field)?;
    let target = match target {
        Node::Array(items) => items.first()?,
        other => other,
    };
    target.get("value")?.as_str()
}

/// The identifier part of a reference such as `STIF:StopPoint:Q:488003:` (`488003`).
pub fn ref_code(reference: &str) -> Option<&str> {
    reference.split(':').nth(3).filter(|code| !code.is_empty())
}

/// [`ref_code`] of a `{"value": ...}` field.
pub fn field_code<'a>(node: &'a Node, field: &str) -> Option<&'a str> {
    value(node, field).and_then(ref_code)
}

/// The journeys of the payload.
pub fn journeys(siri: &Node) -> &[Node] {
    siri.pointer("/Siri/ServiceDelivery/EstimatedTimetableDelivery/0/EstimatedJourneyVersionFrame/0/EstimatedVehicleJourney")
        .and_then(Node::as_array)
        .unwrap_or_default()
}

/// A payload without any journey, used to publish a feed when SIRI has been down for long.
pub fn empty_payload() -> Node {
    const EMPTY: &str = r#"{"Siri":{"ServiceDelivery":{"EstimatedTimetableDelivery":[
        {"EstimatedJourneyVersionFrame":[{"EstimatedVehicleJourney":[]}]}]}}}"#;
    serde_json::from_str(EMPTY).expect("valid JSON")
}

/// The estimated calls of a journey, when it has some left.
pub fn estimated_calls(journey: &Node) -> Option<&[Node]> {
    journey.pointer("/EstimatedCalls/EstimatedCall")?.as_array()
}

/// First available time of a call: expected arrival, expected departure, aimed arrival, aimed departure.
pub fn call_time(call: &Node) -> Option<&str> {
    [EXPECTED_ARRIVAL, EXPECTED_DEPARTURE, AIMED_ARRIVAL, AIMED_DEPARTURE]
        .iter()
        .find_map(|field| text(call, field))
}

/// A parsed time field.
pub fn time(call: &Node, field: &str) -> Option<i64> {
    text(call, field).and_then(parse_instant)
}

/// Sort key of a call, calls without a time last.
pub fn call_sort_key(call: &Node) -> i64 {
    call_time(call).and_then(parse_instant).unwrap_or(i64::MAX)
}

/// Sort key of a journey: the time of its first call, departure first.
pub fn journey_sort_key(journey: &Node) -> i64 {
    estimated_calls(journey)
        .and_then(|calls| calls.first())
        .and_then(|first| {
            [EXPECTED_DEPARTURE, EXPECTED_ARRIVAL, AIMED_DEPARTURE, AIMED_ARRIVAL]
                .iter()
                .find_map(|field| time(first, field))
        })
        .unwrap_or(i64::MAX)
}

fn status_contains(call: &Node, field: &str) -> bool {
    text(call, field).is_some_and(|s| s.contains("CANCELLED") || s.contains("MISSED"))
}

/// The call is reported cancelled or missed.
pub fn is_skipped(call: &Node) -> bool {
    status_contains(call, "DepartureStatus") || status_contains(call, "ArrivalStatus")
}

/// An unplanned call (e.g. on-demand service not requested): there is no passage to predict.
pub fn is_not_expected(call: &Node) -> bool {
    [text(call, "ArrivalStatus"), text(call, "DepartureStatus")].contains(&Some("NOT_EXPECTED"))
}

/// Whether the arrival or the departure of the call is already past.
pub fn is_past(call: &Node, now: i64) -> bool {
    let past = |expected: &str, aimed: &str| {
        let field = if call.get(expected).is_some() { expected } else { aimed };
        time(call, field).is_some_and(|t| t < now)
    };
    past(EXPECTED_ARRIVAL, AIMED_ARRIVAL) || past(EXPECTED_DEPARTURE, AIMED_DEPARTURE)
}

/// Expected minus aimed time of the first call that has both.
pub fn anchor_delay(calls: &[&Node]) -> Option<i64> {
    calls.iter().find_map(|call| {
        let pair = if call.get(EXPECTED_ARRIVAL).is_some() && call.get(AIMED_ARRIVAL).is_some() {
            (EXPECTED_ARRIVAL, AIMED_ARRIVAL)
        } else {
            (EXPECTED_DEPARTURE, AIMED_DEPARTURE)
        };
        Some(time(call, pair.0)? - time(call, pair.1)?)
    })
}

/// `OperatorRef`, or the producer prefix of `DatedVehicleJourneyRef` when the former is absent.
pub fn operator_id(journey: &Node) -> Option<String> {
    if let Some(operator) = value(journey, "OperatorRef").filter(|o| !o.is_empty()) {
        return Some(operator.to_owned());
    }
    let journey_ref = value(journey, "DatedVehicleJourneyRef")?;
    let (producer, _) = journey_ref.split_once(':')?;
    (!producer.is_empty()).then(|| format!("{producer}:Operator:"))
}

pub fn is_blacklisted(journey: &Node) -> bool {
    operator_id(journey).is_some_and(|operator| {
        OPERATOR_BLACKLIST.iter().any(|pattern| match pattern.strip_suffix('*') {
            Some(prefix) => operator.starts_with(prefix),
            None => operator == *pattern,
        })
    })
}

/// The four-letter mission code of a train (`PADA`, `UZEL`...), used to tell trains apart.
pub fn mission_code(journey: &Node) -> Option<&str> {
    let name = siri_value(journey, "JourneyPatternName").filter(|n| MISSION_CODE.is_match(n));
    name.or_else(|| {
        let reference = siri_value(journey, "JourneyPatternRef")?;
        Some(MISSION_FROM_PATTERN_REF.captures(reference)?.get(1)?.as_str())
    })
    .or_else(|| siri_value(journey, "JourneyNote").filter(|n| MISSION_CODE.is_match(n)))
}

fn direction_from_ref(journey: &Node) -> Option<u32> {
    let reference = value(journey, "DirectionRef")?;
    if reference.contains(':') {
        return match split_colon(reference).get(3) {
            Some(&"A") => Some(1),
            Some(&"R") => Some(0),
            _ => None,
        };
    }
    match reference {
        "Aller" | "inbound" | "A" => Some(1),
        "Retour" | "outbound" | "R" => Some(0),
        _ => None,
    }
}

fn direction_from_name(journey: &Node) -> Option<u32> {
    match siri_value(journey, "DirectionName")? {
        // IDFM single letters are the other way round in DirectionName
        "A" => Some(0),
        "R" => Some(1),
        "Aller" | "inbound" => Some(1),
        "Retour" | "outbound" => Some(0),
        _ => None,
    }
}

/// GTFS `direction_id` deduced from `DirectionRef`, then `DirectionName`.
pub fn direction(journey: &Node) -> Option<u32> {
    direction_from_ref(journey).or_else(|| direction_from_name(journey))
}

fn quay_from_ref(reference: &str) -> Option<String> {
    let code = split_colon(reference).get(3).copied()?;
    is_digits(code).then(|| format!("IDFM:{code}"))
}

/// The quay a call is assigned to, from the data of the call alone.
pub fn assigned_quay(call: &Node) -> Option<String> {
    for assignment in ["DepartureStopAssignment", "ArrivalStopAssignment"] {
        if let Some(quay) = call.get(assignment).and_then(|a| value(a, "ExpectedQuayRef")).and_then(quay_from_ref) {
            return Some(quay);
        }
    }
    // The PRIM documentation also lists ExpectedQuayRef directly on the call
    value(call, "ExpectedQuayRef").and_then(quay_from_ref)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    macro_rules! node {
        ($($json:tt)+) => {
            Node::from(json!($($json)+))
        };
    }

    #[test]
    fn ref_code_reads_the_fourth_segment_only() {
        assert_eq!(ref_code("STIF:StopPoint:Q:488003:"), Some("488003"));
        assert_eq!(ref_code("3f9a8c"), None);
        assert_eq!(ref_code("STIF:StopPoint:Q::"), None);
    }

    #[test]
    fn direction_reads_both_forms() {
        assert_eq!(direction(&node!({"DirectionRef": {"value": "STIF:Direction::A:"}})), Some(1));
        assert_eq!(direction(&node!({"DirectionRef": {"value": "Retour"}})), Some(0));
        assert_eq!(direction(&node!({"DirectionName": [{"value": "A"}]})), Some(0));
        assert_eq!(direction(&node!({"DirectionName": {"value": "inbound"}})), Some(1));
        assert_eq!(direction(&node!({})), None);
    }

    #[test]
    fn mission_code_prefers_the_pattern_name_then_the_ref_then_the_note() {
        assert_eq!(mission_code(&node!({"JourneyPatternName": {"value": "PADA"}})), Some("PADA"));
        assert_eq!(
            mission_code(&node!({"JourneyPatternName": [{"value": "Paris - Meaux"}],
                "JourneyPatternRef": {"value": "SNCF:JourneyPattern::UZEL:LOC"}})),
            Some("UZEL")
        );
        assert_eq!(mission_code(&node!({"JourneyNote": [{"value": "ROPO"}]})), Some("ROPO"));
        assert_eq!(mission_code(&node!({"JourneyNote": [{"value": "ab12"}]})), None);
    }

    #[test]
    fn operator_falls_back_on_the_producer_of_the_journey_ref() {
        let journey = node!({"DatedVehicleJourneyRef": {"value": "MeC_Bus_PC:VehicleJourney::1:LOC"}});
        assert_eq!(operator_id(&journey).as_deref(), Some("MeC_Bus_PC:Operator:"));
        assert!(is_blacklisted(&journey));
        assert!(!is_blacklisted(&node!({"OperatorRef": {"value": "SNCF:Operator::1:"}})));
    }

    #[test]
    fn anchor_delay_uses_the_first_call_with_both_times() {
        let calls = [
            node!({"ExpectedArrivalTime": "2026-07-13T10:02:00Z"}),
            node!({"ExpectedDepartureTime": "2026-07-13T10:09:00Z", "AimedDepartureTime": "2026-07-13T10:07:00Z"}),
        ];
        assert_eq!(anchor_delay(&calls.iter().collect::<Vec<_>>()), Some(120));
    }

    #[test]
    fn quay_is_read_from_the_assignment_or_the_call() {
        let call = node!({"ArrivalStopAssignment": {"ExpectedQuayRef": {"value": "STIF:StopPoint:Q:471581:"}}});
        assert_eq!(assigned_quay(&call).as_deref(), Some("IDFM:471581"));
        assert_eq!(assigned_quay(&node!({"ExpectedQuayRef": {"value": "STIF:StopPoint:Q:abc:"}})), None);
    }
}
