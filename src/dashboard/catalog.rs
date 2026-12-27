//! What the engine does not keep of the static feed: names, colours, coordinates and shapes.

use std::collections::HashMap;
use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::{Arc, Mutex};

use serde::Serialize;
use zip::ZipArchive;

use super::lock;
use crate::gtfs::{Gtfs, Trip};
use crate::util::Result;

/// Metres per degree at the latitude of Paris.
const LAT_METRES: f64 = 110_540.0;
const LON_METRES: f64 = 73_200.0;

#[derive(Default, Serialize)]
pub struct Route {
    pub id: String,
    pub short: String,
    pub long: String,
    pub kind: i32,
    pub agency: String,
    pub color: String,
    pub text_color: String,
    /// Stops served, by index.
    #[serde(skip)]
    pub stops: Vec<u32>,
}

#[derive(Default)]
pub struct Stop {
    pub id: String,
    pub name: String,
    pub lat: f64,
    pub lon: f64,
    pub parent: String,
    pub platform: String,
    pub wheelchair: bool,
}

pub struct Shape {
    points: Vec<(f32, f32)>,
    /// Metres from the first point.
    distances: Vec<f32>,
}

fn metres(a: (f32, f32), b: (f32, f32)) -> f64 {
    let y = f64::from(a.0 - b.0) * LAT_METRES;
    let x = f64::from(a.1 - b.1) * LON_METRES;
    x.hypot(y)
}

impl Shape {
    fn new(points: Vec<(f32, f32)>) -> Self {
        let mut total = 0.0;
        let distances = points
            .iter()
            .enumerate()
            .map(|(i, &p)| {
                if i > 0 {
                    total += metres(points[i - 1], p);
                }
                total as f32
            })
            .collect();
        Shape { points, distances }
    }

    /// Distance along the shape of each stop, never going backwards: a loop passes twice.
    fn project(&self, stops: &[(f64, f64)]) -> Vec<f32> {
        let (mut from, mut reached) = (0, 0.0_f32);
        stops
            .iter()
            .map(|&(lat, lon)| {
                let (mut best, mut at, mut segment) = (f64::MAX, reached, from);
                for i in from..self.points.len().saturating_sub(1) {
                    let (a, b) = (self.points[i], self.points[i + 1]);
                    let (ax, ay) = (f64::from(a.1) * LON_METRES, f64::from(a.0) * LAT_METRES);
                    let (bx, by) = (f64::from(b.1) * LON_METRES, f64::from(b.0) * LAT_METRES);
                    let (px, py) = (lon * LON_METRES, lat * LAT_METRES);
                    let (dx, dy) = (bx - ax, by - ay);
                    let length = dx * dx + dy * dy;
                    // Only what lies ahead of the previous stop
                    let span = self.distances[i + 1] - self.distances[i];
                    let lowest = if span > 0.0 { f64::from((reached - self.distances[i]) / span).clamp(0.0, 1.0) } else { 0.0 };
                    let t = if length > 0.0 { (((px - ax) * dx + (py - ay) * dy) / length).clamp(lowest, 1.0) } else { lowest };
                    let away = (px - ax - t * dx).hypot(py - ay - t * dy);
                    if away < best {
                        best = away;
                        segment = i;
                        at = self.distances[i] + (t as f32) * (self.distances[i + 1] - self.distances[i]);
                    } else if best < 60.0 && away > best + 400.0 {
                        break;
                    }
                }
                (from, reached) = (segment, at);
                at
            })
            .collect()
    }

    pub fn at(&self, distance: f32) -> Option<(f64, f64)> {
        let i = self.distances.partition_point(|&d| d < distance).clamp(1, self.points.len().checked_sub(1)?);
        let (a, b) = (self.points[i - 1], self.points[i]);
        let span = self.distances[i] - self.distances[i - 1];
        let t = if span > 0.0 { f64::from((distance - self.distances[i - 1]) / span).clamp(0.0, 1.0) } else { 0.0 };
        let mix = |a: f32, b: f32| f64::from(a) + (f64::from(b) - f64::from(a)) * t;
        Some((mix(a.0, b.0), mix(a.1, b.1)))
    }

    pub fn points(&self) -> &[(f32, f32)] {
        &self.points
    }
}

type Projections = Mutex<HashMap<(u32, Vec<u32>), Arc<Vec<f32>>>>;

#[derive(Default)]
pub struct Catalog {
    pub routes: Vec<Route>,
    pub route_index: HashMap<String, u32>,
    pub stops: Vec<Stop>,
    pub stop_index: HashMap<String, u32>,
    /// Stations (or lone stops) to the stops they gather.
    pub stations: HashMap<String, Vec<u32>>,
    /// Routes serving each stop.
    pub stop_routes: Vec<Vec<u32>>,
    pub shapes: Vec<Shape>,
    trip_shape: HashMap<String, u32>,
    projections: Projections,
}

/// Lower case without the French accents, for searching.
pub fn fold(text: &str) -> String {
    text.chars()
        .flat_map(char::to_lowercase)
        .map(|c| match c {
            'à' | 'â' | 'ä' => 'a',
            'é' | 'è' | 'ê' | 'ë' => 'e',
            'î' | 'ï' => 'i',
            'ô' | 'ö' => 'o',
            'ù' | 'û' | 'ü' => 'u',
            'ç' => 'c',
            '-' | '’' | '\'' => ' ',
            other => other,
        })
        .collect()
}

/// Calls `row` with the values of `columns`, empty when absent. A missing table is skipped.
fn table(
    archive: &mut ZipArchive<BufReader<File>>,
    name: &str,
    columns: &[&str],
    mut row: impl FnMut(&[&str]),
) -> Result<()> {
    let Ok(entry) = archive.by_name(name) else {
        return Ok(());
    };
    let mut reader = csv::ReaderBuilder::new().flexible(true).from_reader(entry);
    let headers = reader.headers()?.clone();
    let positions: Vec<Option<usize>> = columns
        .iter()
        .map(|c| headers.iter().position(|h| h.trim_start_matches('\u{feff}').trim() == *c))
        .collect();
    let mut record = csv::StringRecord::new();
    while reader.read_record(&mut record)? {
        let values: Vec<&str> = positions.iter().map(|p| p.and_then(|p| record.get(p)).unwrap_or("")).collect();
        row(&values);
    }
    Ok(())
}

impl Catalog {
    pub fn load(path: &Path, gtfs: &Gtfs) -> Result<Catalog> {
        let mut archive = ZipArchive::new(BufReader::new(File::open(path)?))?;
        let mut out = Catalog::default();
        let mut agencies = HashMap::new();
        table(&mut archive, "agency.txt", &["agency_id", "agency_name"], |v| {
            agencies.insert(v[0].to_owned(), v[1].to_owned());
        })?;
        let columns = ["route_id", "route_short_name", "route_long_name", "route_type", "agency_id", "route_color", "route_text_color"];
        table(&mut archive, "routes.txt", &columns, |v| {
            let colour = |value: &str, default: &str| {
                let valid = value.len() == 6 && value.bytes().all(|b| b.is_ascii_hexdigit());
                format!("#{}", if valid { value } else { default })
            };
            out.route_index.insert(v[0].to_owned(), out.routes.len() as u32);
            out.routes.push(Route {
                id: v[0].to_owned(),
                short: v[1].to_owned(),
                long: v[2].to_owned(),
                kind: v[3].parse().unwrap_or(3),
                agency: agencies.get(v[4]).cloned().unwrap_or_default(),
                color: colour(v[5], "666666"),
                text_color: colour(v[6], "FFFFFF"),
                stops: Vec::new(),
            });
        })?;
        let columns = ["stop_id", "stop_name", "stop_lat", "stop_lon", "parent_station", "platform_code", "location_type", "wheelchair_boarding"];
        table(&mut archive, "stops.txt", &columns, |v| {
            // Entrances and pathway nodes are not places a vehicle calls at
            if !matches!(v[6], "" | "0" | "1") {
                return;
            }
            let index = out.stops.len() as u32;
            out.stop_index.insert(v[0].to_owned(), index);
            out.stops.push(Stop {
                id: v[0].to_owned(),
                name: v[1].to_owned(),
                lat: v[2].parse().unwrap_or(0.0),
                lon: v[3].parse().unwrap_or(0.0),
                parent: v[4].to_owned(),
                platform: v[5].to_owned(),
                wheelchair: v[7] == "1",
            });
            if v[6] != "1" {
                let station = if v[4].is_empty() { v[0] } else { v[4] };
                out.stations.entry(station.to_owned()).or_default().push(index);
            }
        })?;

        let mut shape_numbers: HashMap<String, u32> = HashMap::new();
        table(&mut archive, "trips.txt", &["trip_id", "shape_id"], |v| {
            if !v[1].is_empty() {
                let next = shape_numbers.len() as u32;
                let number = *shape_numbers.entry(v[1].to_owned()).or_insert(next);
                out.trip_shape.insert(v[0].to_owned(), number);
            }
        })?;
        let mut points: Vec<Vec<(u32, f32, f32)>> = vec![Vec::new(); shape_numbers.len()];
        let columns = ["shape_id", "shape_pt_sequence", "shape_pt_lat", "shape_pt_lon"];
        table(&mut archive, "shapes.txt", &columns, |v| {
            if let (Some(&shape), Ok(sequence), Ok(lat), Ok(lon)) =
                (shape_numbers.get(v[0]), v[1].parse(), v[2].parse(), v[3].parse())
            {
                points[shape as usize].push((sequence, lat, lon));
            }
        })?;
        out.shapes = points
            .into_iter()
            .map(|mut list| {
                list.sort_unstable_by_key(|p| p.0);
                Shape::new(list.into_iter().map(|(_, lat, lon)| (lat, lon)).collect())
            })
            .collect();

        out.stop_routes = vec![Vec::new(); out.stops.len()];
        for r in 0..out.routes.len() {
            let mut served: Vec<u32> = gtfs
                .trips_of_route(&out.routes[r].id)
                .flat_map(|trip| gtfs.times(trip).iter().map(|t| t.stop))
                .collect();
            served.sort_unstable();
            served.dedup();
            let served: Vec<u32> = served.into_iter().filter_map(|s| out.stop_index.get(gtfs.stop_id(s)).copied()).collect();
            for &stop in &served {
                out.stop_routes[stop as usize].push(r as u32);
            }
            out.routes[r].stops = served;
        }
        Ok(out)
    }

    pub fn shape_of(&self, trip_id: &str) -> Option<u32> {
        self.trip_shape.get(trip_id).copied().filter(|&s| self.shapes[s as usize].points.len() > 1)
    }

    /// Distances of `stops` along a shape, computed once per stop pattern.
    pub fn distances(&self, shape: u32, stops: &[u32]) -> Arc<Vec<f32>> {
        let key = (shape, stops.to_vec());
        if let Some(known) = lock(&self.projections).get(&key) {
            return known.clone();
        }
        let places: Vec<(f64, f64)> = stops.iter().map(|&s| (self.stops[s as usize].lat, self.stops[s as usize].lon)).collect();
        let distances = Arc::new(self.shapes[shape as usize].project(&places));
        lock(&self.projections).insert(key, distances.clone());
        distances
    }

    pub fn stop_of(&self, gtfs: &Gtfs, stop: u32) -> Option<u32> {
        self.stop_index.get(gtfs.stop_id(stop)).copied()
    }

    /// Stops of a timetabled trip, as catalog indexes.
    pub fn pattern(&self, gtfs: &Gtfs, trip: &Trip) -> Vec<u32> {
        gtfs.times(trip).iter().filter_map(|t| self.stop_of(gtfs, t.stop)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stops_follow_the_shape_in_order_even_on_a_loop() {
        // Out and back along the same street
        let shape = Shape::new(vec![(48.0, 2.0), (48.0, 2.01), (48.0, 2.0)]);
        let distances = shape.project(&[(48.0, 2.0), (48.0, 2.01), (48.0, 2.0)]);
        assert!(distances[0] < 1.0);
        assert!((distances[1] - 732.0).abs() < 2.0);
        assert!((distances[2] - 1464.0).abs() < 2.0);
        let (lat, lon) = shape.at(366.0).unwrap();
        assert!((lat - 48.0).abs() < 1e-5 && (lon - 2.005).abs() < 1e-4);
    }
}
