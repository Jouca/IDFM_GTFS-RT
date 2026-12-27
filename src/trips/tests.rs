//! End-to-end cycles of the generator on the fixture line, plus the pure rules.

use serde_json::{json, Value};

use super::*;
use crate::gtfs::fixture;

const TRIP: &str = "IDFM:OP:1001";

/// `HH:MM` Paris summer time on Monday 13 July 2026.
fn at(time: &str) -> i64 {
    parse_instant(&format!("2026-07-13T{time}:00+02:00")).unwrap()
}

fn iso(time: &str) -> String {
    format!("2026-07-13T{time}:00+02:00")
}

/// A call at `stop`, timetabled at `aimed` and predicted at `expected`.
fn call(stop: u32, aimed: &str, expected: &str) -> Value {
    json!({"StopPointRef": {"value": format!("STIF:StopPoint:Q:{stop}:")},
        "AimedArrivalTime": iso(aimed), "ExpectedArrivalTime": iso(expected),
        "AimedDepartureTime": iso(aimed), "ExpectedDepartureTime": iso(expected)})
}

fn journey(vehicle: &str, calls: Vec<Value>) -> Value {
    json!({"DatedVehicleJourneyRef": {"value": vehicle}, "LineRef": {"value": "STIF:Line::C01:"},
        "DirectionRef": {"value": "Retour"}, "DestinationRef": {"value": "STIF:StopPoint:Q:105:"},
        "EstimatedCalls": {"EstimatedCall": calls}})
}

fn payload(journeys: Vec<Value>) -> Node {
    Node::from(json!({"Siri": {"ServiceDelivery": {"EstimatedTimetableDelivery": [
        {"EstimatedJourneyVersionFrame": [{"EstimatedVehicleJourney": journeys}]}]}}}))
}

fn on_time_journey() -> Value {
    journey(
        "OP:VehicleJourney::abc:LOC",
        vec![call(102, "10:05", "10:07"), call(103, "10:10", "10:13"), call(105, "10:20", "10:25")],
    )
}

fn updates(entity: &FeedEntity) -> &[StopTimeUpdate] {
    &entity.trip_update.as_ref().unwrap().stop_time_update
}

#[test]
fn a_journey_is_matched_and_published_with_a_constant_anchor_delay() {
    let gtfs = fixture::line();
    let mut generator = Generator::new(DEFAULT_MAX_DELAY_MINUTES);
    let feeds = generator.build(&gtfs, &payload(vec![on_time_journey()]), &[], at("10:00"));

    assert_eq!(feeds.main.entity.len(), 1);
    let entity = &feeds.main.entity[0];
    assert_eq!(entity.id, TRIP);
    let update = entity.trip_update.as_ref().unwrap();
    assert_eq!(update.trip.start_date(), "20260713");
    assert_eq!(update.trip.route_id(), "IDFM:C01");
    assert_eq!(update.vehicle.as_ref().unwrap().id(), "OP:VehicleJourney::abc:LOC");
    let sequences: Vec<u32> = updates(entity).iter().map(|u| u.stop_sequence()).collect();
    assert_eq!(sequences, [2, 3, 5]);
    // The +2 min of the first call is applied to the timetable of every call
    assert_eq!(arrival_time(&updates(entity)[2]), Some(at("10:22")));
    // The call refers to a quay, which becomes the assigned platform
    let assigned = updates(entity)[0].stop_time_properties.as_ref().unwrap();
    assert_eq!(assigned.assigned_stop_id(), "IDFM:102");
}

#[test]
fn a_trip_missing_from_siri_is_re_emitted_with_its_last_delay() {
    let gtfs = fixture::line();
    let mut generator = Generator::new(DEFAULT_MAX_DELAY_MINUTES);
    generator.build(&gtfs, &payload(vec![on_time_journey()]), &[], at("10:00"));
    let feeds = generator.build(&gtfs, &payload(vec![]), &[], at("10:02"));

    assert_eq!(feeds.main.entity.len(), 1);
    assert_eq!(updates(&feeds.main.entity[0]).len(), 5);
    assert_eq!(arrival_time(&updates(&feeds.main.entity[0])[4]), Some(at("10:22")));
}

#[test]
fn two_vehicles_cannot_hold_the_same_trip() {
    let gtfs = fixture::line();
    let mut generator = Generator::new(DEFAULT_MAX_DELAY_MINUTES);
    let first = on_time_journey();
    let mut second = on_time_journey();
    second["DatedVehicleJourneyRef"]["value"] = json!("OP:VehicleJourney::def:LOC");
    let feeds = generator.build(&gtfs, &payload(vec![first, second]), &[], at("10:00"));
    assert_eq!(feeds.main.entity.iter().filter(|e| e.id == TRIP).count(), 1);
}

#[test]
fn cancelled_calls_become_skipped_and_a_fully_cancelled_journey_cancels_the_trip() {
    let gtfs = fixture::line();
    let mut skipped_call = call(103, "10:10", "10:12");
    skipped_call["ArrivalStatus"] = json!("CANCELLED");
    let partly = journey("OP:VehicleJourney::a:LOC", vec![call(102, "10:05", "10:07"), skipped_call.clone()]);
    let feeds = Generator::new(180).build(&gtfs, &payload(vec![partly]), &[], at("10:00"));
    let stops = updates(&feeds.main.entity[0]);
    assert!(is_skipped(&stops[1]) && stops[1].arrival.is_none());

    let mut first = call(102, "10:05", "10:07");
    first["DepartureStatus"] = json!("CANCELLED");
    let all = journey("OP:VehicleJourney::a:LOC", vec![first, skipped_call]);
    let feeds = Generator::new(180).build(&gtfs, &payload(vec![all]), &[], at("10:00"));
    let update = feeds.main.entity[0].trip_update.as_ref().unwrap();
    assert_eq!(relationship(&update.trip), TripRelationship::Canceled);
    assert!(update.stop_time_update.is_empty());
}

#[test]
fn an_implausible_delay_is_not_published() {
    let gtfs = fixture::line();
    let late = journey("OP:VehicleJourney::a:LOC", vec![call(102, "10:05", "13:30"), call(103, "10:10", "13:35")]);
    let feeds = Generator::new(180).build(&gtfs, &payload(vec![late]), &[], at("10:00"));
    assert!(feeds.main.entity.is_empty());
}

#[test]
fn an_unmatched_vehicle_is_added_with_its_local_start_time() {
    let gtfs = fixture::line();
    let extra = journey("OP:VehicleJourney::x:LOC", vec![call(102, "15:00", "15:00"), call(103, "15:05", "15:05")]);
    let feeds = Generator::new(180).build(&gtfs, &payload(vec![extra]), &[], at("14:50"));
    let update = feeds.main.entity[0].trip_update.as_ref().unwrap();
    assert_eq!(feeds.main.entity[0].id, "EJ-OP:VehicleJourney::x:LOC");
    assert_eq!((update.trip.start_date(), update.trip.start_time()), ("20260713", "15:00:00"));
    assert_eq!(update.stop_time_update.iter().map(|u| u.stop_sequence()).collect::<Vec<_>>(), [1, 2]);
    assert_eq!(relationship(&update.trip), TripRelationship::New);
}

#[test]
fn each_time_says_how_sure_it_is() {
    let gtfs = fixture::line();
    // Two minutes late at the first stop, where the operator predicts; the next one only has a timetable
    let late = journey("OP:VehicleJourney::a:LOC", vec![call(102, "10:05", "10:07"), call(103, "10:10", "10:20")]);
    let feeds = Generator::new(180).build(&gtfs, &payload(vec![late]), &[], at("10:00"));
    let updates = &feeds.main.entity[0].trip_update.as_ref().unwrap().stop_time_update;
    let sure: Vec<i32> = updates.iter().map(|u| u.arrival.unwrap().uncertainty()).collect();
    assert_eq!(sure, [uncertainty::PREDICTED, uncertainty::EXTRAPOLATED]);
}

#[test]
fn a_short_outage_keeps_the_feed_and_a_long_one_publishes_an_empty_feed() {
    let gtfs = fixture::line();
    let mut generator = Generator::new(180);
    for _ in 0..9 {
        assert!(generator.cycle(&gtfs, Err("down".into()), &[], at("10:00")).is_err());
    }
    let (_, feeds, degraded) = generator
        .cycle(&gtfs, Err("down".into()), &[], at("10:00"))
        .unwrap()
        .unwrap();
    assert!(degraded && feeds.main.entity.is_empty());
}

#[test]
fn the_feed_survives_a_protobuf_round_trip() {
    use prost::Message;
    let gtfs = fixture::line();
    let feeds = Generator::new(180).build(&gtfs, &payload(vec![on_time_journey()]), &[], at("10:00"));
    let decoded = FeedMessage::decode(feeds.main.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decoded, feeds.main);
}

#[test]
fn a_scheduled_trip_gives_its_delay_and_a_new_one_none() {
    let gtfs = fixture::line();
    let feeds = Generator::new(180).build(&gtfs, &payload(vec![on_time_journey()]), &[], at("10:00"));
    let first = &updates(&feeds.main.entity[0])[0];
    assert_eq!(first.arrival.unwrap().delay(), 120);
    let extra = journey("OP:VehicleJourney::x:LOC", vec![call(102, "15:00", "15:02"), call(103, "15:05", "15:07")]);
    let feeds = Generator::new(180).build(&gtfs, &payload(vec![extra]), &[], at("14:50"));
    assert_eq!(updates(&feeds.main.entity[0])[0].arrival.unwrap().delay, None);
}

#[test]
fn an_added_trip_has_a_known_line_and_no_stop_twice_in_a_row() {
    let gtfs = fixture::line();
    let calls = || vec![call(102, "15:00", "15:00"), call(102, "15:01", "15:01"), call(103, "15:05", "15:05")];
    let repeated = journey("OP:VehicleJourney::x:LOC", calls());
    let mut elsewhere = journey("OP:VehicleJourney::y:LOC", calls());
    elsewhere["LineRef"] = json!({"value": "STIF:Line::C99:"});
    let feeds = Generator::new(180).build(&gtfs, &payload(vec![repeated, elsewhere]), &[], at("14:50"));
    assert_eq!(feeds.main.entity.len(), 1);
    let updates = updates(&feeds.main.entity[0]);
    assert_eq!(updates.len(), 2);
    assert_eq!((arrival_time(&updates[0]), departure_time(&updates[0])), (Some(at("15:00")), Some(at("15:01"))));
}

#[test]
fn every_trip_and_stop_is_complete_and_times_increase() {
    let gtfs = fixture::line();
    let mut extra = journey("OP:VehicleJourney::x:LOC", vec![call(102, "15:00", "15:00"), call(103, "15:00", "15:00")]);
    extra["RecordedAtTime"] = json!(iso("14:49"));
    let feeds = Generator::new(180).build(&gtfs, &payload(vec![extra]), &[], at("14:50"));
    let update = feeds.main.entity[0].trip_update.as_ref().unwrap();
    assert_eq!(update.timestamp(), at("14:49") as u64);
    assert!(update.trip.schedule_relationship.is_some());
    assert!(update.stop_time_update.iter().all(|u| u.schedule_relationship.is_some()));
    // The earlier of two stops at the same minute gives way
    let times: Vec<_> = update.stop_time_update.iter().map(|u| (arrival_time(u), departure_time(u))).collect();
    let (first, second) = (Some(at("15:00") - 1), Some(at("15:00")));
    assert_eq!(times, [(first, first), (second, second)]);
}

#[test]
fn stop_times_going_backwards_are_removed() {
    let update = |sequence, time| {
        let mut u = stop_update(sequence, "S");
        u.arrival = event(time, 60);
        u
    };
    let mut updates = vec![update(1, 100), update(2, 90), update(3, 110), update(2, 120)];
    clear_invalid_stop_times(&mut updates);
    assert_eq!(updates.iter().map(|u| u.stop_sequence()).collect::<Vec<_>>(), [1, 3]);
}

#[test]
fn service_date_follows_the_running_trip_across_midnight() {
    let night = at("00:10");
    // Started at 23:40 yesterday and still running
    assert_eq!(service_date(night, Some(85_200), Some(87_000)), "20260712");
    // Scheduled beyond 24:00
    assert_eq!(service_date(night, Some(86_700), Some(88_000)), "20260712");
    assert_eq!(service_date(at("22:00"), Some(86_700), Some(88_000)), "20260713");
    // A 00:17 trip seen at 23:37 is tomorrow's
    assert_eq!(service_date(at("23:37"), Some(1_020), Some(3_000)), "20260714");
    assert_eq!(service_date(at("10:00"), Some(36_000), Some(37_000)), "20260713");
}

#[test]
fn duplicate_entity_ids_are_told_apart_by_date_then_by_number() {
    let entity = |date: &str| {
        trip_entity(
            "T",
            TripDescriptor {
                start_date: Some(date.into()),
                ..Default::default()
            },
        )
    };
    let mut entities = vec![entity("20260712"), entity("20260713"), entity("20260713")];
    make_entity_ids_unique(&mut entities);
    let ids: Vec<&str> = entities.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(ids, ["T:20260712", "T", "T#2"]);
}

#[test]
fn the_cycle_summary_counts_what_was_published() {
    let gtfs = fixture::line();
    let feeds = Generator::new(180).build(&gtfs, &payload(vec![on_time_journey()]), &[], at("10:00"));
    assert_eq!(
        cycle_summary(1, &feeds.main, true, 1500),
        "[Trips] cycle: 1 SIRI journeys | feed 1 entities (1 with real-time, 0 NEW, 0 CANCELED) | DEGRADED (no real-time) | 1.5 s"
    );
}
