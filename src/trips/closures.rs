//! Merges planned disruptions (closed stops, interrupted sections, closed lines) into TripUpdates.

use std::collections::{BTreeMap, HashMap};

use super::entity::{
    arrival_time, departure_time, is_skipped, skip, stop_update, trip_entity, update_mut, TripRelationship,
};
use crate::alerts::{Section, StopClosure, Window};
use crate::gtfs::finder::TripMeta;
use crate::gtfs::{Gtfs, StopRow};
use crate::pb::trip_update::StopTimeUpdate;
use crate::pb::{FeedEntity, TripDescriptor, TripUpdate};
use crate::util::service_day_start;

/// The feed being built, with its trip updates indexed by trip id.
pub struct Feed<'a> {
    entities: &'a mut Vec<FeedEntity>,
    by_trip: HashMap<String, usize>,
}

/// One trip being examined against the closures of its route.
pub struct TripSchedule<'a> {
    pub meta: &'a TripMeta,
    pub rows: &'a [StopRow<'a>],
    pub day_start: i64,
}

impl TripSchedule<'_> {
    fn arrival(&self, row: &StopRow) -> Option<i64> {
        row.arrival.map(|s| self.day_start + s)
    }

    fn departure(&self, row: &StopRow) -> Option<i64> {
        row.departure.map(|s| self.day_start + s)
    }
}

fn within(windows: &[Window], time: i64) -> bool {
    windows.iter().any(|w| w.contains(time))
}

impl<'a> Feed<'a> {
    pub fn new(entities: &'a mut Vec<FeedEntity>) -> Self {
        let by_trip = entities
            .iter()
            .enumerate()
            .filter_map(|(i, e)| Some((e.trip_update.as_ref()?.trip.trip_id.clone()?, i)))
            .collect();
        Feed { entities, by_trip }
    }

    fn get(&self, trip_id: &str) -> Option<&TripUpdate> {
        self.entities[*self.by_trip.get(trip_id)?].trip_update.as_ref()
    }

    /// The trip update of a trip, created with a minimal descriptor when the feed has none.
    fn get_or_create(&mut self, meta: &TripMeta, relationship: TripRelationship) -> &mut TripUpdate {
        let index = match self.by_trip.get(&meta.trip_id) {
            Some(&index) => index,
            None => {
                let mut descriptor = TripDescriptor {
                    trip_id: Some(meta.trip_id.clone()),
                    route_id: Some(meta.route_id.clone()).filter(|r| !r.is_empty()),
                    start_date: Some(meta.start_date.clone()).filter(|d| !d.is_empty()),
                    ..Default::default()
                };
                descriptor.set_schedule_relationship(relationship);
                self.entities.push(trip_entity(&meta.trip_id, descriptor));
                let index = self.entities.len() - 1;
                self.by_trip.insert(meta.trip_id.clone(), index);
                index
            }
        };
        update_mut(&mut self.entities[index])
    }

    /// The live update of exactly this visit.
    fn visit(&self, trip_id: &str, stop_id: &str, sequence: u32) -> Option<&StopTimeUpdate> {
        self.get(trip_id)?
            .stop_time_update
            .iter()
            .find(|u| u.stop_id() == stop_id && u.stop_sequence() == sequence)
    }

    /// SIRI-Lite has a live, non-skipped prediction: the operator confirms the stop is served.
    pub fn served_by_live_data(&self, trip_id: &str, stop_id: &str, sequence: u32) -> bool {
        self.visit(trip_id, stop_id, sequence)
            .is_some_and(|u| !is_skipped(u) && (arrival_time(u).is_some() || departure_time(u).is_some()))
    }

    /// The live time of the visit when there is one, since the static schedule can lag.
    pub fn prefer_live_time(&self, trip_id: &str, stop_id: &str, sequence: u32, fallback: Option<i64>) -> Option<i64> {
        self.visit(trip_id, stop_id, sequence)
            .filter(|u| !is_skipped(u))
            .and_then(|u| arrival_time(u).or(departure_time(u)))
            .or(fallback)
    }

    /// Marks one visit SKIPPED, matching on (sequence, stop) then on the stop alone, because some
    /// live sequences have drifted from the static numbering.
    pub fn mark_skipped(&mut self, meta: &TripMeta, stop_id: &str, sequence: u32) {
        let update = self.get_or_create(meta, TripRelationship::Scheduled);
        let updates = &mut update.stop_time_update;
        if let Some(exact) = updates
            .iter_mut()
            .find(|u| u.stop_id() == stop_id && u.stop_sequence() == sequence)
        {
            if !is_skipped(exact) {
                skip(exact);
            }
            return;
        }
        if updates.iter().any(|u| u.stop_id() == stop_id) {
            if let Some(drifted) = updates.iter_mut().find(|u| u.stop_id() == stop_id && !is_skipped(u)) {
                skip(drifted);
            }
            return;
        }
        let position = updates
            .iter()
            .position(|u| u.stop_sequence() > sequence)
            .unwrap_or(updates.len());
        let mut skipped = stop_update(sequence, stop_id);
        skip(&mut skipped);
        updates.insert(position, skipped);
    }

    /// Skips a visit if neither live data nor the active windows protect it.
    fn skip_if_closed(&mut self, trip: &TripSchedule, row: &StopRow, windows: &[Window]) -> bool {
        let id = &trip.meta.trip_id;
        if self.served_by_live_data(id, row.stop_id, row.sequence) {
            return false;
        }
        let scheduled = trip.arrival(row).or_else(|| trip.departure(row));
        match self.prefer_live_time(id, row.stop_id, row.sequence, scheduled) {
            Some(time) if within(windows, time) => {
                self.mark_skipped(trip.meta, row.stop_id, row.sequence);
                true
            }
            _ => false,
        }
    }

    /// Every visit to a closed stop (a looping route can have several).
    pub fn skip_stop(&mut self, trip: &TripSchedule, stop_id: &str, windows: &[Window]) {
        for row in trip.rows.iter().filter(|r| r.stop_id == stop_id) {
            self.skip_if_closed(trip, row, windows);
        }
    }

    /// "No service between X and Y": skips the stops strictly between the two stations, for trips
    /// running from X to Y. The bounds are still served, except at the trip's own ends.
    pub fn skip_section(
        &mut self,
        gtfs: &Gtfs,
        trip: &TripSchedule,
        section: &Section,
        windows: &[Window],
        no_through_traffic: bool,
    ) {
        let from_ids = gtfs.stops_of_station(&section.from);
        let to_ids = gtfs.stops_of_station(&section.to);
        let from = trip.rows.iter().find(|r| from_ids.contains(r.stop_id));
        let to = trip.rows.iter().find(|r| to_ids.contains(r.stop_id));
        let (Some(from), Some(to)) = (from, to) else {
            return;
        };
        let (low, high) = (from.sequence, to.sequence);
        if low >= high {
            return; // the other direction
        }
        let from_is_origin = trip.rows.first().is_some_and(|r| r.sequence == low);
        let to_is_terminus = trip.rows.last().is_some_and(|r| r.sequence == high);

        let mut any_interior = false;
        for row in trip.rows.iter().filter(|r| r.sequence > low && r.sequence < high) {
            any_interior |= self.skip_if_closed(trip, row, windows);
        }
        if !no_through_traffic || !any_interior {
            return;
        }
        // The vehicle cannot detour: nothing past `to` is reached, unless the trip never left its origin.
        if !from_is_origin {
            for row in trip.rows.iter().filter(|r| r.sequence > high) {
                if !self.served_by_live_data(&trip.meta.trip_id, row.stop_id, row.sequence) {
                    self.mark_skipped(trip.meta, row.stop_id, row.sequence);
                }
            }
        }
        // A dead-end origin or terminus has no other way in: live data is not trusted here.
        if from_is_origin {
            self.mark_skipped(trip.meta, from.stop_id, low);
        }
        if to_is_terminus {
            self.mark_skipped(trip.meta, to.stop_id, high);
        }
    }

    /// Cancels the trip when its schedule overlaps one of the windows of a full line closure.
    pub fn cancel_if_overlapping(&mut self, trip: &TripSchedule, windows: &[Window]) {
        let start = trip.rows.iter().filter_map(|r| trip.arrival(r).or_else(|| trip.departure(r))).min();
        let Some(start) = start else {
            return;
        };
        let end = trip
            .rows
            .iter()
            .filter_map(|r| trip.departure(r).or_else(|| trip.arrival(r)))
            .max()
            .unwrap_or(start);
        if !windows.iter().any(|w| start <= w.end && end >= w.start) {
            return;
        }
        let update = self.get_or_create(trip.meta, TripRelationship::Canceled);
        update.trip.set_schedule_relationship(TripRelationship::Canceled);
        update.trip.route_id = Some(trip.meta.route_id.clone()).filter(|r| !r.is_empty());
        update.trip.start_date = Some(trip.meta.start_date.clone()).filter(|d| !d.is_empty());
        update.stop_time_update.clear();
    }
}

/// How long after its last stop a trip can still be of interest.
const FINISHED_AFTER: i64 = 15 * 60;

/// Applies the closures to every trip of the affected routes scheduled today and not over yet.
pub fn apply(gtfs: &Gtfs, entities: &mut Vec<FeedEntity>, closures: &[StopClosure], now: i64) {
    if closures.is_empty() {
        tracing::info!("[Trips] Disruption stop closures: none active.");
        return;
    }
    let mut by_route: BTreeMap<&str, Vec<&StopClosure>> = BTreeMap::new();
    for closure in closures {
        by_route.entry(&closure.route_id).or_default().push(closure);
    }
    let before = entities.len();
    let mut feed = Feed::new(entities);
    for (route, closures) in &by_route {
        for meta in gtfs.active_trips_today(route, now) {
            let rows = gtfs.stop_rows(&meta.trip_id);
            if rows.is_empty() {
                continue;
            }
            let day_start = service_day_start(&meta.start_date, now);
            let end = rows.iter().filter_map(|r| r.departure.max(r.arrival)).max();
            // A finished trip is only worth amending when something still reports it
            if feed.get(&meta.trip_id).is_none() && end.is_some_and(|end| day_start + end + FINISHED_AFTER < now) {
                continue;
            }
            let trip = TripSchedule {
                meta: &meta,
                rows: &rows,
                day_start,
            };
            for closure in closures {
                if closure.entire_route {
                    feed.cancel_if_overlapping(&trip, &closure.windows);
                }
                for stop in &closure.stop_ids {
                    feed.skip_stop(&trip, stop, &closure.windows);
                }
                for section in &closure.sections {
                    feed.skip_section(gtfs, &trip, section, &closure.windows, closure.no_through_traffic);
                }
            }
        }
    }
    tracing::info!(
        "[Trips] Disruption stop closures: {} route(s) affected, {} new trip entities added.",
        by_route.len(),
        entities.len() - before
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gtfs::fixture;
    use crate::trips::entity::{event, relationship};
    use crate::util::parse_instant;

    const TRIP: &str = "IDFM:OP:1001";

    fn now() -> i64 {
        parse_instant("2026-07-13T09:50:00+02:00").unwrap()
    }

    fn all_day() -> Vec<Window> {
        vec![Window {
            start: now() - 36_000,
            end: now() + 36_000,
        }]
    }

    /// Runs `action` against trip 1001 (stops 101..105) and returns the feed.
    fn run(initial: Vec<FeedEntity>, action: impl FnOnce(&Gtfs, &mut Feed, &TripSchedule)) -> Vec<FeedEntity> {
        let gtfs = fixture::line();
        let meta = gtfs.trip_meta(TRIP, "20260713").unwrap();
        let rows = gtfs.stop_rows(TRIP);
        let trip = TripSchedule {
            meta: &meta,
            rows: &rows,
            day_start: service_day_start("20260713", now()),
        };
        let mut entities = initial;
        action(&gtfs, &mut Feed::new(&mut entities), &trip);
        entities
    }

    fn skipped(entities: &[FeedEntity]) -> Vec<u32> {
        entities
            .iter()
            .flat_map(|e| &e.trip_update.as_ref().unwrap().stop_time_update)
            .filter(|u| is_skipped(u))
            .map(|u| u.stop_sequence())
            .collect()
    }

    fn section(from: &str, to: &str) -> Section {
        Section {
            from: from.into(),
            to: to.into(),
        }
    }

    fn live(sequence: u32, stop: &str) -> Vec<FeedEntity> {
        let mut entity = trip_entity(
            TRIP,
            TripDescriptor {
                trip_id: Some(TRIP.into()),
                ..Default::default()
            },
        );
        let mut update = stop_update(sequence, stop);
        update.arrival = event(now() + 900, 60);
        update_mut(&mut entity).stop_time_update.push(update);
        vec![entity]
    }

    #[test]
    fn a_section_skips_only_the_stops_between_its_bounds_in_its_direction() {
        let feed = run(vec![], |g, f, t| f.skip_section(g, t, &section("IDFM:S2", "IDFM:S4"), &all_day(), false));
        assert_eq!(skipped(&feed), [3]);
        let reverse = run(vec![], |g, f, t| f.skip_section(g, t, &section("IDFM:S4", "IDFM:S2"), &all_day(), false));
        assert!(reverse.is_empty());
    }

    #[test]
    fn an_interrupted_line_also_skips_what_lies_beyond() {
        let feed = run(vec![], |g, f, t| f.skip_section(g, t, &section("IDFM:S2", "IDFM:S4"), &all_day(), true));
        assert_eq!(skipped(&feed), [3, 5]);
        let origin = run(vec![], |g, f, t| f.skip_section(g, t, &section("IDFM:S1", "IDFM:S3"), &all_day(), true));
        assert_eq!(skipped(&origin), [1, 2]);
        let terminus = run(vec![], |g, f, t| f.skip_section(g, t, &section("IDFM:S3", "IDFM:S5"), &all_day(), true));
        assert_eq!(skipped(&terminus), [4, 5]);
    }

    #[test]
    fn a_stop_confirmed_by_live_data_is_left_alone() {
        let feed = run(live(3, "IDFM:103"), |_, f, t| f.skip_stop(t, "IDFM:103", &all_day()));
        assert!(skipped(&feed).is_empty());
    }

    #[test]
    fn a_closed_stop_is_inserted_in_sequence_order_and_drifted_sequences_are_matched_by_stop() {
        let feed = run(live(5, "IDFM:105"), |_, f, t| f.skip_stop(t, "IDFM:102", &all_day()));
        let sequences: Vec<u32> = feed[0].trip_update.as_ref().unwrap().stop_time_update.iter().map(|u| u.stop_sequence()).collect();
        assert_eq!(sequences, [2, 5]);
        let drifted = run(live(9, "IDFM:102"), |_, f, t| f.mark_skipped(t.meta, "IDFM:102", 2));
        assert_eq!(skipped(&drifted), [9]);
    }

    #[test]
    fn a_full_closure_cancels_only_overlapping_trips() {
        let feed = run(live(3, "IDFM:103"), |_, f, t| f.cancel_if_overlapping(t, &all_day()));
        let update = feed[0].trip_update.as_ref().unwrap();
        assert_eq!(relationship(&update.trip), TripRelationship::Canceled);
        assert!(update.stop_time_update.is_empty());
        let outside = [Window { start: 0, end: 1 }];
        assert!(run(vec![], |_, f, t| f.cancel_if_overlapping(t, &outside)).is_empty());
    }

    #[test]
    fn finished_trips_are_not_listed_for_a_closed_stop() {
        let gtfs = fixture::line();
        let closure = StopClosure {
            disruption_id: "d".into(),
            route_id: "IDFM:C01".into(),
            stop_ids: vec!["IDFM:103".into()],
            sections: Vec::new(),
            windows: all_day(),
            entire_route: false,
            no_through_traffic: false,
        };
        let mut entities = Vec::new();
        // IDFM:OP:1001 ended at 10:20
        apply(&gtfs, &mut entities, &[closure], now() + 50 * 60);
        let mut listed: Vec<&str> = entities.iter().map(|e| e.id.as_str()).collect();
        listed.sort_unstable();
        assert_eq!(listed, ["IDFM:OP:1002", "IDFM:OP:2001"]);
    }
}
