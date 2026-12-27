//! The static GTFS feed, held in memory with the indexes real-time matching needs.

pub mod enrich;
pub mod fetch;
pub mod finder;
pub mod repair;

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::Mutex;

use chrono::{Datelike, NaiveDate};
use zip::ZipArchive;

use crate::util::{date_key, Result};

/// Marker for an absent arrival or departure time.
pub const NO_TIME: i32 = -1;

/// One row of `stop_times.txt`, 16 bytes.
#[derive(Clone, Copy, Debug)]
pub struct StopTime {
    pub stop: u32,
    /// Seconds since the start of the service day (may exceed 24 h), or [`NO_TIME`].
    pub arrival: i32,
    pub departure: i32,
    pub sequence: u32,
}

/// A stop time with its stop id resolved.
#[derive(Clone, Copy, Debug)]
pub struct StopRow<'a> {
    pub stop_id: &'a str,
    pub arrival: Option<i64>,
    pub departure: Option<i64>,
    pub sequence: u32,
}

#[derive(Debug)]
pub struct Trip {
    pub id: Box<str>,
    pub route_id: Box<str>,
    service: u32,
    pub direction_id: Option<u32>,
    pub headsign: Box<str>,
    pub short_name: Box<str>,
    first_row: u32,
    row_count: u32,
}

#[derive(Debug, Default)]
struct Stop {
    id: Box<str>,
    parent: Box<str>,
    platform_code: Box<str>,
}

#[derive(Debug, Default)]
struct Service {
    /// `(start, end, weekdays)` from `calendar.txt`; bit 0 of `weekdays` is Monday.
    periods: Vec<(u32, u32, u8)>,
    added: HashSet<u32>,
    removed: HashSet<u32>,
}

/// A row of IDFM's `object_codes_extension.txt`.
#[derive(Debug)]
struct ObjectCode {
    object_type: Box<str>,
    object_id: Box<str>,
    system: Box<str>,
    code: Box<str>,
}

/// The whole static feed.
#[derive(Default)]
pub struct Gtfs {
    trips: Vec<Trip>,
    trip_index: HashMap<Box<str>, u32>,
    /// Trips of each route, ordered by trip id so that ties are settled the same way on every run.
    route_trips: HashMap<Box<str>, Vec<u32>>,
    route_types: HashMap<Box<str>, i32>,
    stop_times: Vec<StopTime>,
    stops: Vec<Stop>,
    stop_index: HashMap<Box<str>, u32>,
    /// Last `:` segment of a stop id (lower case) to the lexicographically first stop having it.
    stop_by_suffix: HashMap<String, u32>,
    /// Stops of each parent station, ordered by stop id.
    children: HashMap<Box<str>, Vec<u32>>,
    services: Vec<Service>,
    object_codes: Vec<ObjectCode>,
    codes_by_object: HashMap<Box<str>, Vec<u32>>,
    objects_by_code: HashMap<Box<str>, Vec<u32>>,
    /// Memo of [`Gtfs::resolve_stop_id`].
    resolved_codes: Mutex<HashMap<String, Option<String>>>,
}

/// A CSV record seen through the columns the caller asked for.
struct Row<'a> {
    record: &'a csv::StringRecord,
    positions: &'a [Option<usize>],
}

impl<'a> Row<'a> {
    /// Value of the `i`-th requested column, empty when the column or the field is absent.
    fn get(&self, i: usize) -> &'a str {
        self.positions[i]
            .and_then(|p| self.record.get(p))
            .unwrap_or("")
    }
}

/// Reads one CSV table of the archive. A missing table is an error only when `required`.
fn read_table(
    archive: &mut ZipArchive<BufReader<File>>,
    name: &str,
    columns: &[&str],
    required: bool,
    mut row: impl FnMut(Row<'_>),
) -> Result<()> {
    let entry = match archive.by_name(name) {
        Ok(entry) => entry,
        Err(zip::result::ZipError::FileNotFound) if !required => return Ok(()),
        Err(e) => return Err(format!("{name}: {e}").into()),
    };
    let mut reader = csv::ReaderBuilder::new().flexible(true).from_reader(entry);
    let headers = reader.headers()?.clone();
    let positions: Vec<Option<usize>> = columns
        .iter()
        .map(|column| {
            headers
                .iter()
                .position(|h| h.trim_start_matches('\u{feff}').trim() == *column)
        })
        .collect();
    let mut record = csv::StringRecord::new();
    while reader.read_record(&mut record)? {
        row(Row {
            record: &record,
            positions: &positions,
        });
    }
    Ok(())
}

/// `HH:MM:SS` (hours may exceed 23) to seconds, [`NO_TIME`] when empty or malformed.
pub fn parse_gtfs_time(value: &str) -> i32 {
    let mut parts = value.trim().split(':').map(|p| p.parse::<i32>().ok());
    match (parts.next(), parts.next(), parts.next()) {
        (Some(Some(h)), Some(Some(m)), Some(Some(s))) => h * 3600 + m * 60 + s,
        _ => NO_TIME,
    }
}

fn last_segment(id: &str) -> &str {
    id.rsplit(':').next().unwrap_or(id)
}

fn time_option(value: i32) -> Option<i64> {
    (value != NO_TIME).then_some(i64::from(value))
}

impl Gtfs {
    /// Loads the tables real-time matching needs straight from the GTFS archive.
    pub fn load(zip_path: &Path) -> Result<Gtfs> {
        let mut archive = ZipArchive::new(BufReader::new(File::open(zip_path)?))?;
        let mut gtfs = Gtfs::default();

        read_table(&mut archive, "stops.txt", &["stop_id", "parent_station", "platform_code"], true, |r| {
            gtfs.add_stop(r.get(0), r.get(1), r.get(2));
        })?;
        read_table(&mut archive, "routes.txt", &["route_id", "route_type"], true, |r| {
            gtfs.add_route(r.get(0), r.get(1).trim().parse().unwrap_or(3));
        })?;

        let mut services: HashMap<Box<str>, u32> = HashMap::new();
        let service_of = |gtfs: &mut Gtfs, services: &mut HashMap<Box<str>, u32>, id: &str| -> u32 {
            if let Some(&index) = services.get(id) {
                return index;
            }
            let index = gtfs.services.len() as u32;
            gtfs.services.push(Service::default());
            services.insert(id.into(), index);
            index
        };

        read_table(
            &mut archive,
            "calendar.txt",
            &["service_id", "start_date", "end_date", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"],
            false,
            |r| {
                let index = service_of(&mut gtfs, &mut services, r.get(0));
                let weekdays = (0..7).fold(0u8, |mask, day| {
                    mask | (u8::from(r.get(3 + day).trim() == "1") << day)
                });
                let start = r.get(1).trim().parse().unwrap_or(0);
                let end = r.get(2).trim().parse().unwrap_or(0);
                gtfs.services[index as usize].periods.push((start, end, weekdays));
            },
        )?;
        read_table(&mut archive, "calendar_dates.txt", &["service_id", "date", "exception_type"], false, |r| {
            let index = service_of(&mut gtfs, &mut services, r.get(0));
            let Ok(date) = r.get(1).trim().parse::<u32>() else {
                return;
            };
            let service = &mut gtfs.services[index as usize];
            match r.get(2).trim() {
                "1" => service.added.insert(date),
                "2" => service.removed.insert(date),
                _ => false,
            };
        })?;

        read_table(
            &mut archive,
            "trips.txt",
            &["trip_id", "route_id", "service_id", "direction_id", "trip_headsign", "trip_short_name"],
            true,
            |r| {
                let service = service_of(&mut gtfs, &mut services, r.get(2));
                gtfs.add_trip(r.get(0), r.get(1), service, r.get(3).trim().parse().ok(), r.get(4), r.get(5));
            },
        )?;

        // stop_times: collected with their trip, then grouped. 20 bytes a row while loading.
        let mut rows: Vec<(u32, StopTime)> = Vec::new();
        read_table(
            &mut archive,
            "stop_times.txt",
            &["trip_id", "stop_id", "arrival_time", "departure_time", "stop_sequence"],
            true,
            |r| {
                let (Some(&trip), Ok(sequence)) = (gtfs.trip_index.get(r.get(0)), r.get(4).trim().parse()) else {
                    return;
                };
                let stop = match gtfs.stop_index.get(r.get(1)) {
                    Some(&stop) => stop,
                    None => gtfs.add_stop(r.get(1), "", ""),
                };
                let row = StopTime {
                    stop,
                    arrival: parse_gtfs_time(r.get(2)),
                    departure: parse_gtfs_time(r.get(3)),
                    sequence,
                };
                rows.push((trip, row));
            },
        )?;
        gtfs.set_stop_times(rows);

        read_table(
            &mut archive,
            "object_codes_extension.txt",
            &["object_type", "object_id", "object_system", "object_code"],
            true,
            |r| gtfs.add_object_code(r.get(0), r.get(1), r.get(2), r.get(3)),
        )?;

        gtfs.finish();
        Ok(gtfs)
    }

    fn add_stop(&mut self, id: &str, parent: &str, platform_code: &str) -> u32 {
        if let Some(&index) = self.stop_index.get(id) {
            return index;
        }
        let index = self.stops.len() as u32;
        self.stops.push(Stop {
            id: id.into(),
            parent: parent.into(),
            platform_code: platform_code.into(),
        });
        self.stop_index.insert(id.into(), index);
        index
    }

    fn add_route(&mut self, id: &str, route_type: i32) {
        self.route_types.insert(id.into(), route_type);
    }

    fn add_trip(&mut self, id: &str, route_id: &str, service: u32, direction_id: Option<u32>, headsign: &str, short_name: &str) {
        if self.trip_index.contains_key(id) {
            return;
        }
        let index = self.trips.len() as u32;
        self.trips.push(Trip {
            id: id.into(),
            route_id: route_id.into(),
            service,
            direction_id,
            headsign: headsign.into(),
            short_name: short_name.into(),
            first_row: 0,
            row_count: 0,
        });
        self.trip_index.insert(id.into(), index);
    }

    fn set_stop_times(&mut self, mut rows: Vec<(u32, StopTime)>) {
        rows.sort_unstable_by_key(|(trip, row)| (*trip, row.sequence));
        self.stop_times = Vec::with_capacity(rows.len());
        for (trip, row) in rows {
            let trip = &mut self.trips[trip as usize];
            if trip.row_count == 0 {
                trip.first_row = self.stop_times.len() as u32;
            }
            trip.row_count += 1;
            self.stop_times.push(row);
        }
    }

    fn add_object_code(&mut self, object_type: &str, object_id: &str, system: &str, code: &str) {
        let index = self.object_codes.len() as u32;
        self.object_codes.push(ObjectCode {
            object_type: object_type.into(),
            object_id: object_id.into(),
            system: system.into(),
            code: code.into(),
        });
        self.codes_by_object.entry(object_id.into()).or_default().push(index);
        self.objects_by_code.entry(code.into()).or_default().push(index);
    }

    /// Builds the secondary indexes once every table is in.
    fn finish(&mut self) {
        let mut by_stop_id: Vec<u32> = (0..self.stops.len() as u32).collect();
        by_stop_id.sort_unstable_by(|&a, &b| self.stops[a as usize].id.cmp(&self.stops[b as usize].id));
        for index in by_stop_id {
            let stop = &self.stops[index as usize];
            if stop.id.contains(':') {
                self.stop_by_suffix
                    .entry(last_segment(&stop.id).to_ascii_lowercase())
                    .or_insert(index);
            }
            if !stop.parent.is_empty() {
                self.children.entry(stop.parent.clone()).or_default().push(index);
            }
        }
        for (index, trip) in self.trips.iter().enumerate() {
            self.route_trips.entry(trip.route_id.clone()).or_default().push(index as u32);
        }
        let trips = &self.trips;
        for list in self.route_trips.values_mut() {
            list.sort_unstable_by(|&a, &b| trips[a as usize].id.cmp(&trips[b as usize].id));
        }
    }

    pub fn trip_count(&self) -> usize {
        self.trips.len()
    }

    pub fn stop_time_count(&self) -> usize {
        self.stop_times.len()
    }

    pub fn stop_count(&self) -> usize {
        self.stops.len()
    }

    /// Whether IDFM's extension table, without which stop codes cannot be resolved, was loaded.
    pub fn has_object_codes(&self) -> bool {
        !self.object_codes.is_empty()
    }

    pub fn trip(&self, trip_id: &str) -> Option<&Trip> {
        self.trip_index.get(trip_id).map(|&i| &self.trips[i as usize])
    }

    /// Trips of a route, ordered by trip id.
    pub fn trips_of_route<'a>(&'a self, route_id: &str) -> impl Iterator<Item = &'a Trip> {
        self.route_trips
            .get(route_id)
            .into_iter()
            .flatten()
            .map(|&i| &self.trips[i as usize])
    }

    /// GTFS `route_type`, bus when the route is unknown.
    /// The `parent_station` of a stop, else the stop itself.
    pub(crate) fn station_of(&self, stop: u32) -> &str {
        let stop = &self.stops[stop as usize];
        if stop.parent.is_empty() {
            &stop.id
        } else {
            &stop.parent
        }
    }

    pub fn has_route(&self, route_id: &str) -> bool {
        self.route_types.contains_key(route_id)
    }

    pub fn route_type(&self, route_id: &str) -> i32 {
        self.route_types.get(route_id).copied().unwrap_or(3)
    }

    pub fn stop_id(&self, index: u32) -> &str {
        &self.stops[index as usize].id
    }

    pub fn stop_number(&self, stop_id: &str) -> Option<u32> {
        self.stop_index.get(stop_id).copied()
    }

    /// Stop times of a trip in stop_sequence order.
    pub fn times(&self, trip: &Trip) -> &[StopTime] {
        let start = trip.first_row as usize;
        &self.stop_times[start..start + trip.row_count as usize]
    }

    /// Stop times of a trip with their stop ids, empty for an unknown trip.
    pub fn stop_rows(&self, trip_id: &str) -> Vec<StopRow<'_>> {
        let Some(trip) = self.trip(trip_id) else {
            return Vec::new();
        };
        self.times(trip)
            .iter()
            .map(|t| StopRow {
                stop_id: self.stop_id(t.stop),
                arrival: time_option(t.arrival),
                departure: time_option(t.departure),
                sequence: t.sequence,
            })
            .collect()
    }

    /// Whether the trip runs on `date` according to `calendar.txt` and `calendar_dates.txt`.
    pub fn runs_on(&self, trip: &Trip, date: NaiveDate) -> bool {
        let service = &self.services[trip.service as usize];
        let key = date_key(date);
        if service.removed.contains(&key) {
            return false;
        }
        let day = date.weekday().num_days_from_monday();
        service.added.contains(&key)
            || service
                .periods
                .iter()
                .any(|&(start, end, days)| start <= key && key <= end && days & (1 << day) != 0)
    }

    /// The first stop (by stop id) whose id ends with `:code`.
    pub fn find_stop_by_code(&self, code: &str) -> Option<&str> {
        self.stop_by_suffix
            .get(&code.to_ascii_lowercase())
            .map(|&i| self.stop_id(i))
    }

    /// The first NeTEx ZdER quay of the extension table whose code ends with `suffix`.
    fn find_stop_by_extension(&self, suffix: &str) -> Option<&str> {
        let suffix = suffix.to_ascii_lowercase();
        self.object_codes
            .iter()
            .find(|c| {
                &*c.object_type == "stop_point"
                    && c.system.eq_ignore_ascii_case("netex_zder_quay")
                    && c.code.to_ascii_lowercase().ends_with(&suffix)
            })
            .map(|c| &*c.object_id)
    }

    /// Resolves a SIRI stop code to a GTFS stop id: stops first, then the extension table.
    pub fn resolve_stop_id(&self, code: &str) -> Option<String> {
        if code.is_empty() {
            return None;
        }
        if let Some(cached) = self.resolved_codes.lock().unwrap().get(code) {
            return cached.clone();
        }
        let resolved = self
            .find_stop_by_code(code)
            .or_else(|| self.find_stop_by_extension(code))
            .map(str::to_owned);
        self.resolved_codes
            .lock()
            .unwrap()
            .insert(code.to_owned(), resolved.clone());
        resolved
    }

    /// A quay with the given platform code among the siblings of the stop designated by `stop_code`.
    pub fn find_stop_by_platform(&self, stop_code: &str, platform: &str) -> Option<&str> {
        let platform = platform.trim().to_ascii_lowercase();
        if platform.is_empty() {
            return None;
        }
        let index = *self.stop_by_suffix.get(&stop_code.to_ascii_lowercase())?;
        let stop = &self.stops[index as usize];
        let anchor = if stop.parent.is_empty() { &stop.id } else { &stop.parent };
        self.children
            .get(anchor)?
            .iter()
            .map(|&i| &self.stops[i as usize])
            .find(|child| child.platform_code.to_ascii_lowercase().starts_with(&platform))
            .map(|child| &*child.id)
    }

    /// The station id itself plus every stop whose `parent_station` it is.
    pub fn stops_of_station<'a>(&'a self, station_id: &'a str) -> HashSet<&'a str> {
        let mut result = HashSet::new();
        if station_id.is_empty() {
            return result;
        }
        result.insert(station_id);
        if let Some(children) = self.children.get(station_id) {
            result.extend(children.iter().map(|&i| self.stop_id(i)));
        }
        result
    }

    /// SIRI code to stop id, restricted to the stops of one trip.
    pub fn siri_codes_of_trip(&self, trip_id: &str) -> HashMap<String, String> {
        let rows = self.stop_rows(trip_id);
        let mut result = HashMap::new();
        for row in &rows {
            result.insert(last_segment(row.stop_id).to_owned(), row.stop_id.to_owned());
        }
        for row in &rows {
            for &i in self.codes_by_object.get(row.stop_id).into_iter().flatten() {
                let code = &self.object_codes[i as usize];
                if &*code.object_type == "stop_point" {
                    result.insert(code.code.to_string(), code.object_id.to_string());
                }
            }
        }
        result
    }

    /// The stop of the trip that the extension table designates by `code`.
    pub fn child_stop_of_trip(&self, code: &str, trip_id: &str) -> Option<&str> {
        let trip = self.trip(trip_id)?;
        self.objects_by_code
            .get(code)?
            .iter()
            .map(|&i| &self.object_codes[i as usize])
            .filter(|c| matches!(&*c.object_type, "stop_area" | "stop_point"))
            .find(|c| {
                self.stop_number(&c.object_id)
                    .is_some_and(|stop| self.times(trip).iter().any(|t| t.stop == stop))
            })
            .map(|c| &*c.object_id)
    }
}

#[cfg(test)]
pub(crate) mod fixture {
    //! A small feed written to a real ZIP, so tests go through the same loader as production.

    use std::io::Write;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};

    use zip::write::SimpleFileOptions;

    use super::Gtfs;

    pub fn temp_path(name: &str) -> PathBuf {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!("idfm-{}-{n}-{name}", std::process::id()))
    }

    pub fn write_zip(files: &[(&str, &str)]) -> PathBuf {
        let path = temp_path("gtfs.zip");
        let mut zip = zip::ZipWriter::new(std::fs::File::create(&path).unwrap());
        for (name, content) in files {
            zip.start_file(*name, SimpleFileOptions::default()).unwrap();
            zip.write_all(content.as_bytes()).unwrap();
        }
        zip.finish().unwrap();
        path
    }

    pub fn gtfs(files: &[(&str, &str)]) -> Gtfs {
        let path = write_zip(files);
        let gtfs = Gtfs::load(&path).unwrap();
        std::fs::remove_file(path).unwrap();
        gtfs
    }

    /// One metro-like line of five stations, a trip each way, running every day of 2026.
    pub fn line() -> Gtfs {
        gtfs(&[
            ("stops.txt", "stop_id,stop_name,parent_station,platform_code\n\
                IDFM:monomodalStopPlace:1,A,,\nIDFM:101,A,IDFM:S1,1\nIDFM:102,B,IDFM:S2,\nIDFM:103,C,IDFM:S3,\n\
                IDFM:104,D,IDFM:S4,\nIDFM:105,E,IDFM:S5,\nIDFM:111,A,IDFM:S1,2B\n"),
            ("routes.txt", "route_id,route_type\nIDFM:C01,1\nIDFM:C02,3\n"),
            ("calendar.txt", "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n\
                ALL,1,1,1,1,1,1,1,20260101,20261231\nWEEK,1,1,1,1,1,0,0,20260101,20261231\n"),
            ("calendar_dates.txt", "service_id,date,exception_type\nALL,20260714,2\nSPECIAL,20260714,1\n"),
            ("trips.txt", "route_id,service_id,trip_id,trip_headsign,trip_short_name,direction_id\n\
                IDFM:C01,ALL,IDFM:OP:1001,PADA,N1,0\nIDFM:C01,ALL,IDFM:OP:1002,PADA,N2,0\n\
                IDFM:C01,ALL,IDFM:OP:2001,UZEL,N3,1\n"),
            ("stop_times.txt", "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n\
                IDFM:OP:1001,10:00:00,10:00:00,IDFM:101,1\nIDFM:OP:1001,10:05:00,10:05:30,IDFM:102,2\n\
                IDFM:OP:1001,10:10:00,10:10:30,IDFM:103,3\nIDFM:OP:1001,10:15:00,10:15:30,IDFM:104,4\n\
                IDFM:OP:1001,10:20:00,10:20:00,IDFM:105,5\n\
                IDFM:OP:1002,10:30:00,10:30:00,IDFM:101,1\nIDFM:OP:1002,10:35:00,10:35:30,IDFM:102,2\n\
                IDFM:OP:1002,10:40:00,10:40:30,IDFM:103,3\nIDFM:OP:1002,10:45:00,10:45:30,IDFM:104,4\n\
                IDFM:OP:1002,10:50:00,10:50:00,IDFM:105,5\n\
                IDFM:OP:2001,11:00:00,11:00:00,IDFM:105,1\nIDFM:OP:2001,11:10:00,11:10:00,IDFM:103,2\n\
                IDFM:OP:2001,11:20:00,11:20:00,IDFM:101,3\n"),
            ("object_codes_extension.txt", "object_type,object_id,object_system,object_code\n\
                stop_point,IDFM:102,netex_zder_quay,99002\nstop_point,IDFM:103,source,Z103\n"),
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn date(d: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 7, d).unwrap()
    }

    #[test]
    fn calendar_exceptions_remove_and_add_service_days() {
        let gtfs = fixture::line();
        let trip = gtfs.trip("IDFM:OP:1001").unwrap();
        assert!(gtfs.runs_on(trip, date(13)));
        assert!(!gtfs.runs_on(trip, date(14)), "removed by calendar_dates");
    }

    #[test]
    fn stop_codes_resolve_through_stops_then_the_extension_table() {
        let gtfs = fixture::line();
        assert_eq!(gtfs.resolve_stop_id("102").as_deref(), Some("IDFM:102"));
        assert_eq!(gtfs.resolve_stop_id("99002").as_deref(), Some("IDFM:102"));
        assert_eq!(gtfs.resolve_stop_id("424242"), None);
        assert_eq!(gtfs.find_stop_by_platform("101", "2"), Some("IDFM:111"));
        assert_eq!(gtfs.child_stop_of_trip("Z103", "IDFM:OP:1001"), Some("IDFM:103"));
    }

    #[test]
    fn stop_times_are_grouped_and_ordered_even_when_the_file_is_not() {
        let gtfs = fixture::gtfs(&[
            ("stops.txt", "stop_id\nIDFM:1\nIDFM:2\n"),
            ("routes.txt", "route_id,route_type\nR,3\n"),
            ("trips.txt", "route_id,service_id,trip_id\nR,S,T1\nR,S,T2\n"),
            ("stop_times.txt", "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n\
                T1,,,IDFM:2,2\nT2,08:00:00,08:00:00,IDFM:1,1\nT1,25:00:00,25:00:00,IDFM:1,1\n"),
            ("object_codes_extension.txt", "object_type,object_id,object_system,object_code\n"),
        ]);
        let rows = gtfs.stop_rows("T1");
        assert_eq!(rows.len(), 2);
        assert_eq!((rows[0].stop_id, rows[0].departure), ("IDFM:1", Some(90_000)));
        assert_eq!((rows[1].stop_id, rows[1].arrival), ("IDFM:2", None));
    }
}
