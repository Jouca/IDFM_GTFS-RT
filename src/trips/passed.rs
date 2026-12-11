//! Keeps the stops a running trip has already served in its TripUpdate until the trip ends.

use std::collections::{BTreeMap, HashMap};

use super::entity::{arrival_time, departure_time, is_skipped, relationship, TripRelationship};
use crate::pb::trip_update::StopTimeUpdate;
use crate::pb::FeedEntity;

const RETENTION_SECONDS: i64 = 30 * 60;

#[derive(Default)]
struct Trip {
    stops: BTreeMap<u32, StopTimeUpdate>,
    last_seen: i64,
}

#[derive(Default)]
pub struct PassedStopHistory {
    trips: HashMap<(String, String), Trip>,
}

fn latest_time(update: &StopTimeUpdate) -> i64 {
    arrival_time(update).unwrap_or(0).max(departure_time(update).unwrap_or(0))
}

fn is_upcoming(update: &StopTimeUpdate, now: i64) -> bool {
    !is_skipped(update) && latest_time(update) >= now
}

fn is_elapsed(update: &StopTimeUpdate, now: i64) -> bool {
    // SKIPPED stops carry no prediction and their status is worth keeping
    let latest = latest_time(update);
    !is_skipped(update) && latest > 0 && latest < now
}

/// The remembered stops before `current[first_upcoming]`, with times capped so that they never
/// overtake the present nor the next stop.
fn passed_stops(trip: &mut Trip, current: &[StopTimeUpdate], first_upcoming: usize, now: i64) -> Vec<StopTimeUpdate> {
    let next = &current[first_upcoming];
    let next_sequence = next.stop_sequence();
    let mut passed: BTreeMap<u32, StopTimeUpdate> = trip
        .stops
        .range(..next_sequence)
        .map(|(k, v)| (*k, v.clone()))
        .collect();
    // A stop known to be skipped keeps that status, whatever was predicted for it before
    for update in current[..first_upcoming].iter().filter(|u| is_skipped(u)) {
        passed.insert(update.stop_sequence(), update.clone());
    }
    let mut ceiling = now.min(arrival_time(next).or(departure_time(next)).unwrap_or(0));
    let mut result = Vec::with_capacity(passed.len());
    for (sequence, mut update) in passed.into_iter().rev() {
        for event in [&mut update.departure, &mut update.arrival].into_iter().flatten() {
            ceiling = ceiling.min(event.time.unwrap_or(0));
            event.time = Some(ceiling);
        }
        // Stored capped, so that the value does not move again on the next cycles
        trip.stops.insert(sequence, update.clone());
        result.push(update);
    }
    result.reverse();
    result
}

impl PassedStopHistory {
    fn trip(&mut self, trip_id: &str, start_date: &str, now: i64) -> &mut Trip {
        let trip = self.trips.entry((trip_id.to_owned(), start_date.to_owned())).or_default();
        trip.last_seen = now;
        trip
    }

    /// Remembers stops SIRI reports as served.
    pub fn record(&mut self, trip_id: &str, start_date: &str, observed: Vec<StopTimeUpdate>, now: i64) {
        if observed.is_empty() {
            return;
        }
        let trip = self.trip(trip_id, start_date, now);
        for update in observed {
            trip.stops.insert(update.stop_sequence(), update);
        }
    }

    /// Restores the served stops of the entity; `None` when it has nothing left to say.
    pub fn apply(&mut self, mut entity: FeedEntity, now: i64) -> Option<FeedEntity> {
        let Some(update) = entity.trip_update.as_mut() else {
            return Some(entity);
        };
        let kind = relationship(&update.trip);
        // A cancelled trip is meaningful without any stop
        if kind == TripRelationship::Canceled {
            return Some(entity);
        }
        let current = std::mem::take(&mut update.stop_time_update);
        let first_upcoming = current
            .iter()
            .position(|u| is_upcoming(u, now))
            .unwrap_or(current.len());
        #[allow(deprecated)]
        let added = kind == TripRelationship::Added;
        // The stop sequences of an added trip are renumbered every cycle: they cannot be remembered
        let result: Vec<StopTimeUpdate> = if first_upcoming == current.len() || added {
            current.into_iter().filter(|u| !is_elapsed(u, now)).collect()
        } else {
            let trip = self.trip(update.trip.trip_id(), update.trip.start_date(), now);
            let mut result = passed_stops(trip, &current, first_upcoming, now);
            for stop in current.into_iter().skip(first_upcoming) {
                if !is_elapsed(&stop, now) {
                    trip.stops.insert(stop.stop_sequence(), stop.clone());
                    result.push(stop);
                }
            }
            result
        };
        if result.is_empty() {
            return None;
        }
        update.stop_time_update = result;
        Some(entity)
    }

    pub fn expire(&mut self, now: i64) {
        self.trips.retain(|_, trip| now - trip.last_seen <= RETENTION_SECONDS);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::TripDescriptor;
    use crate::trips::entity::{event, skip, stop_update, trip_entity, update_mut};

    fn at(sequence: u32, time: i64) -> StopTimeUpdate {
        let mut update = stop_update(sequence, &format!("IDFM:{sequence}"));
        update.arrival = event(time);
        update.departure = event(time);
        update
    }

    fn entity(updates: Vec<StopTimeUpdate>) -> FeedEntity {
        let mut entity = trip_entity(
            "T",
            TripDescriptor {
                trip_id: Some("T".into()),
                start_date: Some("20260713".into()),
                ..Default::default()
            },
        );
        update_mut(&mut entity).stop_time_update = updates;
        entity
    }

    fn times(entity: &FeedEntity) -> Vec<(u32, Option<i64>)> {
        entity
            .trip_update
            .as_ref()
            .unwrap()
            .stop_time_update
            .iter()
            .map(|u| (u.stop_sequence(), arrival_time(u)))
            .collect()
    }

    #[test]
    fn served_stops_are_kept_and_never_move_to_the_future() {
        let mut history = PassedStopHistory::default();
        history.apply(entity(vec![at(1, 100), at(2, 200), at(3, 300)]), 50).unwrap();
        // At 120 the vehicle runs ahead: stop 2, predicted for 200, is already behind it.
        let result = history.apply(entity(vec![at(3, 250)]), 120).unwrap();
        assert_eq!(times(&result), [(1, Some(100)), (2, Some(120)), (3, Some(250))]);
        let later = history.apply(entity(vec![at(3, 250)]), 180).unwrap();
        assert_eq!(times(&later), [(1, Some(100)), (2, Some(120)), (3, Some(250))]);
    }

    #[test]
    fn a_trip_with_nothing_upcoming_is_dropped_unless_cancelled_or_skipped() {
        let mut history = PassedStopHistory::default();
        assert!(history.apply(entity(vec![at(1, 10)]), 100).is_none());
        let mut skipped = at(2, 10);
        skip(&mut skipped);
        assert!(history.apply(entity(vec![at(1, 10), skipped]), 100).is_some());
        let mut cancelled = entity(vec![]);
        update_mut(&mut cancelled).trip.set_schedule_relationship(TripRelationship::Canceled);
        assert!(history.apply(cancelled, 100).is_some());
    }

    #[test]
    fn history_expires() {
        let mut history = PassedStopHistory::default();
        history.record("T", "20260713", vec![at(1, 10)], 0);
        history.expire(RETENTION_SECONDS + 1);
        let result = history.apply(entity(vec![at(2, 5000)]), 4000).unwrap();
        assert_eq!(times(&result), [(2, Some(5000))]);
    }
}
