//! Matching of real-time journeys to the trips of the static schedule.

use std::collections::{HashMap, HashSet};

use chrono::{NaiveDate, Timelike};

use super::{Gtfs, Trip, NO_TIME};
use crate::util::{day_start, paris, split_colon, yyyymmdd};

const DAY: i64 = 86_400;

/// A predicted (or timetabled) passage of a vehicle at a stop.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EstimatedCall {
    pub stop_id: String,
    /// Epoch seconds.
    pub time: i64,
}

/// What a GTFS-RT trip descriptor and the expiry logic need to know about a trip.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TripMeta {
    pub trip_id: String,
    pub route_id: String,
    pub direction_id: u32,
    /// Seconds since the start of the service day.
    pub first_time: i64,
    pub last_time: i64,
    /// `YYYYMMDD`.
    pub start_date: String,
}

/// How well a set of real-time calls agrees with a static trip.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TripFit {
    pub matched_stops: usize,
    pub total_diff_seconds: i64,
}

impl TripFit {
    pub fn mean_diff(&self) -> f64 {
        if self.matched_stops == 0 {
            f64::MAX
        } else {
            self.total_diff_seconds as f64 / self.matched_stops as f64
        }
    }

    /// More matched stops first, then the smaller mean gap.
    pub fn better_than(&self, other: &TripFit) -> bool {
        if self.matched_stops != other.matched_stops {
            self.matched_stops > other.matched_stops
        } else {
            self.mean_diff() < other.mean_diff()
        }
    }
}

/// A request to identify the trip behind a sequence of calls.
#[derive(Clone, Debug)]
pub struct Query<'a> {
    pub route_id: &'a str,
    pub calls: &'a [EstimatedCall],
    /// Compare against arrival times rather than departure times.
    pub arrival: bool,
    /// Stop the trip must reach, as terminus first, then anywhere.
    pub destination: Option<&'a str>,
    /// Mission code that must equal the trip headsign.
    pub headsign: Option<&'a str>,
    pub direction_id: Option<u32>,
    /// Trips already taken by other vehicles.
    pub excluded: &'a HashSet<String>,
}

fn seconds_of_day(epoch: i64) -> i64 {
    epoch - day_start(paris(epoch).date_naive())
}

/// Delay windows in minutes, from strict to lenient, by route type.
fn windows(route_type: i32) -> &'static [(i64, i64)] {
    match route_type {
        0 | 1 => &[(-1, 1), (-2, 3), (-3, 5), (-5, 10), (-5, 15)],
        3 => &[(-2, 2), (-3, 5), (-5, 10), (-5, 15), (-5, 20), (-5, 30)],
        _ => &[(-2, 2), (-3, 5), (-5, 10), (-5, 15), (-5, 20)],
    }
}

/// The closest scheduled time inside `[min, max]` of `real`, trying the next-day form for times past midnight.
fn best_theoretical(times: &[i64], real: i64, min: i64, max: i64) -> Option<i64> {
    let mut best: Option<(i64, i64)> = None;
    for &theo in times {
        let mut consider = |diff: i64| {
            if diff >= min && diff <= max && best.is_none_or(|(d, _)| diff.abs() < d) {
                best = Some((diff.abs(), theo));
            }
        };
        consider(theo - real);
        if theo >= DAY {
            consider(theo - (real + DAY));
        }
    }
    best.map(|(_, theo)| theo)
}

struct Candidate<'a> {
    trip: &'a Trip,
    /// `(stop, time)` for the stops that appear in the calls.
    times: Vec<(u32, i64)>,
}

/// Why [`Gtfs::find_trip`] found nothing for a journey.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unmatched {
    /// The timetable has no trip for the line.
    Line,
    /// Only one call is left to compare: the matching needs two.
    SingleCall,
    /// Fewer than two calls are at stops the timetable knows.
    UnknownStops,
    /// No trip of the line runs that day.
    Service,
    /// Trips serve the stops, none of them the destination.
    Destination,
    /// No trip serves enough of the stops.
    Stops,
    /// Trips serve the stops, at other times.
    Times,
}

impl Unmatched {
    pub fn code(self) -> &'static str {
        match self {
            Unmatched::Line => "line",
            Unmatched::SingleCall => "single_call",
            Unmatched::UnknownStops => "unknown_stops",
            Unmatched::Service => "service",
            Unmatched::Destination => "destination",
            Unmatched::Stops => "stops",
            Unmatched::Times => "times",
        }
    }
}

/// Where a trip must go for the destination SIRI gives.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Reach {
    /// It ends at that very stop.
    Terminus,
    /// It calls at that very stop.
    Stop,
    /// It calls somewhere in the station: SIRI often names another quay than the timetable.
    Station,
}

/// Total gap of a candidate within one window, `None` when it is not credible.
fn evaluate(candidate: &Candidate, calls: &[(Option<u32>, i64)], window: (i64, i64)) -> Option<i64> {
    let mut total = 0;
    let mut matched = 0;
    // At least half the stops (min 2): some SIRI stops are absent from the GTFS.
    let required = 2.max(calls.len().div_ceil(2));
    let mut at_stop = Vec::new();
    for &(stop, real) in calls {
        let Some(stop) = stop else { continue };
        at_stop.clear();
        at_stop.extend(candidate.times.iter().filter(|(s, _)| *s == stop).map(|(_, t)| *t));
        if at_stop.is_empty() {
            continue;
        }
        // The stop is in this trip but at another time: wrong trip.
        let theo = best_theoretical(&at_stop, real, window.0 * 60, window.1 * 60)?;
        total += (theo - real).abs();
        matched += 1;
    }
    (matched >= required).then_some(total)
}

impl Gtfs {
    fn candidates<'a>(
        &'a self,
        query: &Query,
        calls: &[(Option<u32>, i64)],
        direction_id: Option<u32>,
        date: NaiveDate,
        reach: Reach,
    ) -> Vec<Candidate<'a>> {
        let destination = match query.destination {
            None => None,
            Some(id) => match self.stop_number(id) {
                Some(stop) => Some(stop),
                None => return Vec::new(),
            },
        };
        let mut result = Vec::new();
        for trip in self.trips_of_route(query.route_id) {
            if query.excluded.contains(&*trip.id)
                || direction_id.is_some_and(|d| trip.direction_id != Some(d))
                || query.headsign.is_some_and(|h| !trip.headsign.eq_ignore_ascii_case(h))
                || !self.runs_on(trip, date)
            {
                continue;
            }
            let rows = self.times(trip);
            if let Some(destination) = destination {
                let reaches = match reach {
                    Reach::Terminus => rows.last().is_some_and(|r| r.stop == destination),
                    Reach::Stop => rows.iter().any(|r| r.stop == destination),
                    Reach::Station => {
                        let station = self.station_of(destination);
                        rows.iter().any(|r| self.station_of(r.stop) == station)
                    }
                };
                if !reaches {
                    continue;
                }
            }
            let times: Vec<(u32, i64)> = rows
                .iter()
                .filter(|r| calls.iter().any(|(stop, _)| *stop == Some(r.stop)))
                .map(|r| {
                    let time = if query.arrival { r.arrival } else { r.departure };
                    (r.stop, if time == NO_TIME { 0 } else { i64::from(time) })
                })
                .collect();
            if !times.is_empty() {
                result.push(Candidate { trip, times });
            }
        }
        result
    }

    /// Names the first constraint of the matching that no trip of the line satisfies.
    pub fn why_unmatched(&self, query: &Query) -> Unmatched {
        if self.trips_of_route(query.route_id).next().is_none() {
            return Unmatched::Line;
        }
        if query.calls.len() < 2 {
            return Unmatched::SingleCall;
        }
        let calls: Vec<(Option<u32>, i64)> = query
            .calls
            .iter()
            .map(|c| (self.stop_number(&c.stop_id), seconds_of_day(c.time)))
            .collect();
        let Some(first) = query.calls.first().filter(|_| calls.iter().filter(|c| c.0.is_some()).count() >= 2) else {
            return Unmatched::UnknownStops;
        };
        let day = paris(first.time).date_naive();
        let mut days = vec![day];
        if paris(first.time).hour() < 8 {
            days.extend(day.pred_opt());
        }
        if !self.trips_of_route(query.route_id).any(|t| days.iter().any(|&d| self.runs_on(t, d))) {
            return Unmatched::Service;
        }
        let required = 2.max(calls.len().div_ceil(2));
        let serving = |destination: Option<&str>| {
            let relaxed = Query { destination, headsign: None, ..query.clone() };
            days.iter().any(|&date| {
                self.candidates(&relaxed, &calls, None, date, Reach::Station).iter().any(|candidate| {
                    let served = calls.iter().filter(|(stop, _)| candidate.times.iter().any(|(s, _)| Some(*s) == *stop));
                    served.count() >= required
                })
            })
        };
        if serving(query.destination) {
            Unmatched::Times
        } else if query.destination.is_some() && serving(None) {
            Unmatched::Destination
        } else {
            Unmatched::Stops
        }
    }

    /// The trip whose schedule is closest to the calls, trying progressively looser constraints:
    /// today then yesterday (early morning), with then without the direction, and finally with the
    /// destination anywhere in the trip, then anywhere in its station.
    pub fn find_trip(&self, query: &Query) -> Option<String> {
        let first = query.calls.first()?;
        let calls: Vec<(Option<u32>, i64)> = query
            .calls
            .iter()
            .map(|c| (self.stop_number(&c.stop_id), seconds_of_day(c.time)))
            .collect();
        let day = paris(first.time).date_naive();
        let mut days = vec![day];
        if paris(first.time).hour() < 8 {
            days.extend(day.pred_opt());
        }
        let mut directions = vec![query.direction_id];
        if query.direction_id.is_some() {
            directions.push(None);
        }
        let reaches: &[Reach] = match query.destination {
            Some(_) => &[Reach::Terminus, Reach::Stop, Reach::Station],
            None => &[Reach::Terminus],
        };

        for &reach in reaches {
            for &direction in &directions {
                for &date in &days {
                    let candidates = self.candidates(query, &calls, direction, date, reach);
                    if candidates.is_empty() {
                        continue;
                    }
                    let mut best: Option<(i64, &Trip)> = None;
                    for &window in windows(self.route_type(query.route_id)) {
                        for candidate in &candidates {
                            if let Some(total) = evaluate(candidate, &calls, window) {
                                if best.is_none_or(|(b, _)| total < b) {
                                    best = Some((total, candidate.trip));
                                }
                            }
                        }
                    }
                    if let Some((_, trip)) = best {
                        return Some(trip.id.to_string());
                    }
                }
            }
        }
        None
    }

    /// Measures how well `calls` fit the schedule of `trip_id`.
    pub fn fit(&self, trip_id: &str, calls: &[EstimatedCall]) -> TripFit {
        let mut scheduled: HashMap<&str, Vec<i64>> = HashMap::new();
        for row in self.stop_rows(trip_id) {
            let times = scheduled.entry(row.stop_id).or_default();
            times.extend(row.arrival);
            times.extend(row.departure);
        }
        let mut fit = TripFit {
            matched_stops: 0,
            total_diff_seconds: 0,
        };
        for call in calls {
            let Some(times) = scheduled.get(call.stop_id.as_str()) else {
                continue;
            };
            let real = seconds_of_day(call.time);
            if let Some(best) = times
                .iter()
                .map(|t| (t - real).abs().min((t - (real + DAY)).abs()))
                .min()
            {
                fit.matched_stops += 1;
                fit.total_diff_seconds += best;
            }
        }
        fit
    }

    /// Looks the SIRI `DatedVehicleJourneyRef` (`<OPERATOR>:VehicleJourney::<id>:LOC`) up at the end
    /// of a trip id of the route, then as a trip short name when exactly one trip carries it.
    pub fn find_trip_by_vehicle_ref(&self, vehicle_ref: &str, route_id: &str) -> Option<String> {
        let parts = split_colon(vehicle_ref);
        let id = if parts.len() >= 2 { parts[parts.len() - 2] } else { vehicle_ref };
        if id.is_empty() {
            return None;
        }
        if let Some(trip) = self.trips_of_route(route_id).find(|t| ends_with_whole_id(&t.id, id)) {
            return Some(trip.id.to_string());
        }
        let mut same_name = self.trips_of_route(route_id).filter(|t| &*t.short_name == id);
        let only = same_name.next()?;
        // Ambiguous: leave it to the time-based matching.
        same_name.next().is_none().then(|| only.id.to_string())
    }

    pub fn first_stop_time(&self, trip_id: &str) -> Option<i64> {
        self.stop_rows(trip_id)
            .iter()
            .filter_map(|r| r.departure.or(r.arrival))
            .min()
    }

    pub fn last_stop_time(&self, trip_id: &str) -> Option<i64> {
        self.stop_rows(trip_id)
            .iter()
            .filter_map(|r| r.arrival.or(r.departure))
            .max()
    }

    /// Metadata of a trip that has at least one stop time.
    pub fn trip_meta(&self, trip_id: &str, start_date: &str) -> Option<TripMeta> {
        let trip = self.trip(trip_id)?;
        if self.times(trip).is_empty() {
            return None;
        }
        Some(TripMeta {
            trip_id: trip.id.to_string(),
            route_id: trip.route_id.to_string(),
            direction_id: trip.direction_id.unwrap_or(0),
            first_time: self.first_stop_time(trip_id).unwrap_or(0),
            last_time: self.last_stop_time(trip_id).unwrap_or(0),
            start_date: start_date.to_owned(),
        })
    }

    /// Trips of the route running on `date`.
    pub fn active_trips_on(&self, route_id: &str, date: NaiveDate) -> Vec<TripMeta> {
        let start_date = yyyymmdd(date);
        self.trips_of_route(route_id)
            .filter(|trip| self.runs_on(trip, date))
            .filter_map(|trip| self.trip_meta(&trip.id, &start_date))
            .collect()
    }

    /// Trips of the route running today, plus yesterday's before 8 am (overnight services).
    pub fn active_trips_today(&self, route_id: &str, now: i64) -> Vec<TripMeta> {
        let local = paris(now);
        let today = local.date_naive();
        let mut result = self.active_trips_on(route_id, today);
        if local.hour() < 8 {
            if let Some(yesterday) = today.pred_opt() {
                result.extend(self.active_trips_on(route_id, yesterday));
            }
        }
        result
    }
}

/// `trip_id` ends with `id` as a whole token, so that `2776` does not match `...:21882776`.
pub fn ends_with_whole_id(trip_id: &str, id: &str) -> bool {
    trip_id
        .strip_suffix(id)
        .is_some_and(|before| before.chars().next_back().is_none_or(|c| !c.is_alphanumeric()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gtfs::fixture;
    use crate::util::parse_instant;

    /// `HH:MM` Paris summer time on Monday 13 July 2026.
    fn at(time: &str) -> i64 {
        parse_instant(&format!("2026-07-13T{time}:00+02:00")).unwrap()
    }

    fn call(stop: &str, time: &str) -> EstimatedCall {
        EstimatedCall {
            stop_id: stop.into(),
            time: at(time),
        }
    }

    fn find(calls: &[EstimatedCall], destination: Option<&str>, direction_id: Option<u32>, excluded: &[&str]) -> Option<String> {
        let excluded = excluded.iter().map(|s| s.to_string()).collect();
        fixture::line().find_trip(&Query {
            route_id: "IDFM:C01",
            calls,
            arrival: true,
            destination,
            headsign: None,
            direction_id,
            excluded: &excluded,
        })
    }

    #[test]
    fn picks_the_closest_trip_and_honours_exclusions() {
        let calls = [call("IDFM:102", "10:06"), call("IDFM:103", "10:11")];
        assert_eq!(find(&calls, Some("IDFM:105"), Some(0), &[]).as_deref(), Some("IDFM:OP:1001"));
        assert_eq!(find(&calls, Some("IDFM:105"), Some(0), &["IDFM:OP:1001"]), None);
    }

    #[test]
    fn falls_back_on_the_other_direction_and_on_an_intermediate_destination() {
        let calls = [call("IDFM:102", "10:36"), call("IDFM:103", "10:41")];
        assert_eq!(find(&calls, Some("IDFM:104"), Some(1), &[]).as_deref(), Some("IDFM:OP:1002"));
    }

    #[test]
    fn rejects_a_trip_whose_shared_stop_is_at_another_time() {
        let calls = [call("IDFM:102", "10:05"), call("IDFM:103", "11:00")];
        assert_eq!(find(&calls, None, None, &[]), None);
    }

    #[test]
    fn vehicle_ref_matches_whole_ids_and_unique_short_names() {
        let gtfs = fixture::line();
        let by_ref = |r: &str| gtfs.find_trip_by_vehicle_ref(r, "IDFM:C01");
        assert_eq!(by_ref("OP:VehicleJourney::1001:LOC").as_deref(), Some("IDFM:OP:1001"));
        assert_eq!(by_ref("OP:VehicleJourney::N3:LOC").as_deref(), Some("IDFM:OP:2001"));
        assert_eq!(by_ref("OP:VehicleJourney::001:LOC"), None);
        assert!(ends_with_whole_id("IDFM:TN:SNCF:abc-1", "abc-1"));
        assert!(!ends_with_whole_id("IDFM:21882776", "2776"));
    }

    #[test]
    fn fit_prefers_more_stops_then_a_smaller_gap() {
        let gtfs = fixture::line();
        let calls = [call("IDFM:102", "10:07"), call("IDFM:103", "10:12")];
        let near = gtfs.fit("IDFM:OP:1001", &calls);
        let far = gtfs.fit("IDFM:OP:1002", &calls);
        assert_eq!(near.matched_stops, 2);
        assert!(near.better_than(&far) && !far.better_than(&near));
    }

    #[test]
    fn an_unmatched_journey_is_given_its_cause() {
        let gtfs = fixture::line();
        let call = |stop: &str, time: &str| EstimatedCall {
            stop_id: stop.to_owned(),
            time: crate::util::parse_instant(&format!("2026-07-13T{time}:00+02:00")).unwrap(),
        };
        let why = |route_id: &str, calls: &[EstimatedCall]| {
            gtfs.why_unmatched(&Query {
                route_id,
                calls,
                arrival: false,
                destination: None,
                headsign: None,
                direction_id: None,
                excluded: &HashSet::new(),
            })
        };
        let pair = [call("IDFM:102", "10:05"), call("IDFM:103", "10:10")];
        assert_eq!(why("IDFM:C99", &pair), Unmatched::Line);
        assert_eq!(why("IDFM:C01", &pair[..1]), Unmatched::SingleCall);
        assert_eq!(why("IDFM:C01", &[call("x", "10:05"), call("y", "10:10")]), Unmatched::UnknownStops);
        assert_eq!(why("IDFM:C01", &[call("IDFM:102", "03:00"), call("IDFM:103", "03:05")]), Unmatched::Times);
    }

    #[test]
    fn another_quay_of_the_destination_station_still_matches() {
        let gtfs = fixture::line();
        let calls = [call("IDFM:105", "11:00"), call("IDFM:103", "11:10")];
        let found = gtfs.find_trip(&Query {
            route_id: "IDFM:C01",
            calls: &calls,
            arrival: false,
            // The trip ends at IDFM:101, in the same station
            destination: Some("IDFM:111"),
            headsign: None,
            direction_id: None,
            excluded: &HashSet::new(),
        });
        assert_eq!(found.as_deref(), Some("IDFM:OP:2001"));
    }
}
