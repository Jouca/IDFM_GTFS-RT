//! Small constructors and accessors over the protobuf messages.

use crate::pb::trip_update::{stop_time_update, StopTimeEvent, StopTimeUpdate};
use crate::pb::{trip_descriptor, FeedEntity, TripDescriptor, TripUpdate};

pub use trip_descriptor::ScheduleRelationship as TripRelationship;

/// Expected error, in seconds, of a published time. SIRI gives none: these are the producer's
/// convention for how the time was obtained.
pub mod uncertainty {
    /// The vehicle was seen at the stop.
    pub const OBSERVED: i32 = 0;
    /// The operator's prediction for this stop.
    pub const PREDICTED: i32 = 60;
    /// A delay measured at another stop, applied to the timetable.
    pub const EXTRAPOLATED: i32 = 180;
    /// The last known delay of a trip SIRI no longer reports.
    pub const STALE: i32 = 300;
    /// The timetable alone.
    pub const SCHEDULED: i32 = 600;
}

pub fn event(time: i64, uncertainty: i32) -> Option<StopTimeEvent> {
    Some(StopTimeEvent {
        time: Some(time),
        uncertainty: Some(uncertainty),
        ..Default::default()
    })
}

pub fn stop_update(sequence: u32, stop_id: &str) -> StopTimeUpdate {
    StopTimeUpdate {
        stop_sequence: Some(sequence),
        stop_id: Some(stop_id.to_owned()),
        ..Default::default()
    }
}

pub fn is_skipped(update: &StopTimeUpdate) -> bool {
    update.schedule_relationship() == stop_time_update::ScheduleRelationship::Skipped
}

/// Sets SKIPPED and removes the predictions, which a skipped stop must not carry.
pub fn skip(update: &mut StopTimeUpdate) {
    update.set_schedule_relationship(stop_time_update::ScheduleRelationship::Skipped);
    update.arrival = None;
    update.departure = None;
}

pub fn arrival_time(update: &StopTimeUpdate) -> Option<i64> {
    update.arrival.and_then(|e| e.time)
}

pub fn departure_time(update: &StopTimeUpdate) -> Option<i64> {
    update.departure.and_then(|e| e.time)
}

pub fn trip_entity(id: &str, trip: TripDescriptor) -> FeedEntity {
    FeedEntity {
        id: id.to_owned(),
        trip_update: Some(TripUpdate {
            trip,
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// The trip update of an entity built by this crate.
pub fn update_mut(entity: &mut FeedEntity) -> &mut TripUpdate {
    entity.trip_update.get_or_insert_with(Default::default)
}

pub fn start_date(entity: &FeedEntity) -> &str {
    entity.trip_update.as_ref().map_or("", |u| u.trip.start_date())
}

/// `None` when unset, unlike the protobuf accessor which defaults to SCHEDULED.
pub fn relationship(trip: &TripDescriptor) -> TripRelationship {
    trip.schedule_relationship
        .and_then(|v| TripRelationship::try_from(v).ok())
        .unwrap_or(TripRelationship::Scheduled)
}
