//! Lines, stops, trips and vehicles.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use arc_swap::ArcSwapOption;
use prost::Message;
use serde_json::{json, Value};

use super::diagram::layout;
use super::catalog::{fold, Catalog};
use super::live::{alerts, destination, Alert, Call, Kind, Live, LiveTrip};
use super::lock;
use crate::gtfs::fetch::DataDir;
use crate::gtfs::{Gtfs, NO_TIME};
use crate::http::{ALERTS_FEED, TRIPS_FEED};
use crate::monitor;
use crate::pb::FeedMessage;
use crate::util::{day_start, now_epoch, paris};

pub type Store = Arc<ArcSwapOption<Gtfs>>;

const MAP_LIMIT: usize = 4000;
/// Above this many vehicles on screen they are drawn still, without their way ahead.
const TRACK_LIMIT: usize = 900;
const TRACK_STEP: i64 = 3;
const TRACK_STEPS: i64 = 10;

/// Direction and stops to the number of trips and a shape.
type Patterns = HashMap<(u32, Vec<u32>), (usize, Option<u32>)>;

/// A value derived from a file, rebuilt when the file changes.
type Cache<T> = Mutex<Option<(SystemTime, Arc<T>)>>;

struct Loaded {
    gtfs: Arc<Gtfs>,
    catalog: Arc<Catalog>,
}

pub struct Network {
    store: Store,
    work: PathBuf,
    dir: DataDir,
    loaded: Mutex<Option<Arc<Loaded>>>,
    live: Cache<Live>,
    alerts: Cache<Vec<Alert>>,
    /// Timetabled trips running now, by route, and when that was counted.
    planned: Mutex<(i64, Arc<HashMap<u32, usize>>)>,
}

/// What every view starts from.
struct View {
    loaded: Arc<Loaded>,
    live: Arc<Live>,
    alerts: Arc<Vec<Alert>>,
    now: i64,
}

fn refreshed<T>(cache: &Cache<T>, path: PathBuf, build: impl FnOnce(FeedMessage) -> T) -> Option<Arc<T>> {
    // The lock is held while building, so that concurrent requests do it once
    let mut cache = lock(cache);
    let modified = std::fs::metadata(&path).and_then(|m| m.modified()).ok()?;
    if let Some((known, value)) = cache.as_ref() {
        if *known == modified {
            return Some(value.clone());
        }
    }
    let message = FeedMessage::decode(std::fs::read(path).ok()?.as_slice()).ok()?;
    let value = Arc::new(build(message));
    *cache = Some((modified, value.clone()));
    Some(value)
}

impl Network {
    pub fn new(store: Store, work: PathBuf, dir: DataDir) -> Self {
        Network {
            store,
            work,
            dir,
            loaded: Mutex::default(),
            live: Mutex::default(),
            alerts: Mutex::default(),
            planned: Mutex::default(),
        }
    }

    /// Reads the catalog again when the engine has taken a new feed. Slow: call off the runtime.
    pub fn refresh(&self) {
        let Some(gtfs) = self.store.load_full() else {
            return;
        };
        if lock(&self.loaded).as_ref().is_some_and(|l| Arc::ptr_eq(&l.gtfs, &gtfs)) {
            return;
        }
        match Catalog::load(&self.dir.enriched(), &gtfs) {
            Ok(catalog) => {
                *lock(&self.loaded) = Some(Arc::new(Loaded { gtfs, catalog: Arc::new(catalog) }));
                *lock(&self.live) = None;
                *lock(&self.planned) = Default::default();
            }
            Err(error) => tracing::warn!("Dashboard: network not loaded: {error}"),
        }
    }

    fn view(&self) -> Option<View> {
        let loaded = lock(&self.loaded).clone()?;
        let now = now_epoch();
        let live = refreshed(&self.live, self.work.join(TRIPS_FEED), |m| Live::build(&m, &loaded.gtfs, &loaded.catalog, now))
            .unwrap_or_default();
        let alerts = refreshed(&self.alerts, self.work.join(ALERTS_FEED), |m| alerts(&m)).unwrap_or_default();
        Some(View { loaded, live, alerts, now })
    }

    fn planned(&self, view: &View) -> Arc<HashMap<u32, usize>> {
        let mut cache = lock(&self.planned);
        if view.now - cache.0 < 60 {
            return cache.1.clone();
        }
        let Loaded { gtfs, catalog } = &*view.loaded;
        let today = paris(view.now).date_naive();
        let days: Vec<_> = [today.pred_opt(), Some(today)].into_iter().flatten().map(|d| (d, day_start(d))).collect();
        let mut counts = HashMap::new();
        for (index, route) in catalog.routes.iter().enumerate() {
            let running = gtfs
                .trips_of_route(&route.id)
                .filter(|trip| {
                    let rows = gtfs.times(trip);
                    let (Some(first), Some(last)) = (rows.first(), rows.last()) else {
                        return false;
                    };
                    if first.departure == NO_TIME || last.arrival == NO_TIME {
                        return false;
                    }
                    days.iter().any(|&(date, start)| {
                        let at = view.now - start;
                        i64::from(first.departure) <= at && at <= i64::from(last.arrival) && gtfs.runs_on(trip, date)
                    })
                })
                .count();
            if running > 0 {
                counts.insert(index as u32, running);
            }
        }
        *cache = (view.now, Arc::new(counts));
        cache.1.clone()
    }

    fn line_rows(&self) -> Option<Vec<Value>> {
        let view = self.view()?;
        let planned = self.planned(&view);
        let mut alert_count: HashMap<&str, usize> = HashMap::new();
        for alert in view.alerts.iter() {
            for route in alert.routes.iter().collect::<BTreeSet<_>>() {
                *alert_count.entry(route).or_default() += 1;
            }
        }
        let rows = view.loaded.catalog.routes.iter().enumerate().map(|(index, route)| {
            let (mut tracked, mut canceled, mut added, mut delays) = (0, 0, 0, Vec::new());
            for &t in view.live.by_route.get(&(index as u32)).into_iter().flatten() {
                let trip = &view.live.trips[t as usize];
                canceled += usize::from(trip.kind == Kind::Canceled);
                if trip.running(view.now) && trip.realtime {
                    tracked += 1;
                    added += usize::from(trip.kind == Kind::Added);
                    delays.extend(trip.delay(view.now));
                }
            }
            let delay = (!delays.is_empty()).then(|| delays.iter().sum::<i64>() / delays.len() as i64);
            json!({
                "id": route.id, "short": route.short, "long": route.long, "kind": route.kind,
                "agency": route.agency, "color": route.color, "text": route.text_color,
                "planned": planned.get(&(index as u32)).copied().unwrap_or(0),
                "tracked": tracked, "canceled": canceled, "added": added, "delay": delay,
                "alerts": alert_count.get(route.id.as_str()).copied().unwrap_or(0),
            })
        });
        Some(rows.collect())
    }

    pub fn lines(&self) -> Option<Value> {
        Some(json!({ "lines": self.line_rows()? }))
    }

    pub fn line(&self, id: &str) -> Option<Value> {
        let view = self.view()?;
        let Loaded { gtfs, catalog } = &*view.loaded;
        let index = *catalog.route_index.get(id)?;
        let route = &catalog.routes[index as usize];
        let live: Vec<&LiveTrip> =
            view.live.by_route.get(&index).into_iter().flatten().map(|&t| &view.live.trips[t as usize]).collect();

        let mut patterns: Patterns = HashMap::new();
        for trip in gtfs.trips_of_route(id) {
            let pattern = catalog.pattern(gtfs, trip);
            let entry = patterns
                .entry((trip.direction_id.unwrap_or(0), pattern))
                .or_insert_with(|| (0, catalog.shape_of(&trip.id)));
            entry.0 += 1;
        }
        let shapes: BTreeSet<u32> = patterns.values().filter_map(|p| p.1).collect();
        let diagram = diagram(catalog, index, patterns, &live, view.now);
        let paths: Vec<Vec<(f32, f32)>> = shapes.into_iter().map(|s| catalog.shapes[s as usize].points().to_vec()).collect();
        let trips: Vec<Value> = {
            let mut list: Vec<&&LiveTrip> = live
                .iter()
                .filter(|t| t.span().is_none_or(|(_, last)| last >= view.now))
                .collect();
            list.sort_by_key(|t| t.span().map_or(0, |s| s.0));
            list.iter().take(150).map(|t| trip_brief(t, view.now)).collect()
        };
        Some(json!({
            "line": route, "diagram": diagram, "paths": paths, "trips": trips,
            "alerts": view.alerts.iter().filter(|a| a.routes.iter().any(|r| r == id)).map(alert_json).collect::<Vec<_>>(),
        }))
    }

    pub fn search_stops(&self, query: &str) -> Option<Value> {
        let view = self.view()?;
        let catalog = &view.loaded.catalog;
        let needle = fold(query.trim());
        let mut found: Vec<(bool, &str, &str, u32)> = Vec::new();
        if needle.len() >= 2 {
            for (station, members) in &catalog.stations {
                let head = catalog.stop_index.get(station).or_else(|| members.first());
                let Some(&head) = head else { continue };
                let name = &catalog.stops[head as usize].name;
                let folded = fold(name);
                if folded.contains(&needle) || station.contains(query.trim()) {
                    found.push((!folded.starts_with(&needle), name, station, head));
                }
            }
        }
        // Busiest first among the names starting alike
        let mut found: Vec<_> = found
            .into_iter()
            .map(|f| (f.0, station_lines(catalog, f.2), f.1, f.2))
            .filter(|f| !f.1.is_empty())
            .collect();
        found.sort_by(|a, b| (a.0, std::cmp::Reverse(a.1.len()), a.2).cmp(&(b.0, std::cmp::Reverse(b.1.len()), b.2)));
        let stops: Vec<Value> =
            found.iter().take(300).map(|(_, lines, name, id)| station_json(catalog, id, name, lines)).collect();
        Some(json!({ "stops": stops }))
    }

    /// Stations within walking distance, nearest first.
    pub fn near(&self, lat: f64, lon: f64) -> Option<Value> {
        let view = self.view()?;
        let catalog = &view.loaded.catalog;
        let mut found: Vec<(u32, &str, u32)> = catalog
            .stations
            .iter()
            .filter_map(|(station, members)| {
                let head = catalog.stop_index.get(station).or_else(|| members.first()).copied()?;
                let stop = &catalog.stops[head as usize];
                let metres = ((stop.lat - lat) * 110_540.0).hypot((stop.lon - lon) * 73_200.0);
                (metres <= 1500.0).then_some((metres as u32, station.as_str(), head))
            })
            .collect();
        found.sort_unstable();
        let stops: Vec<Value> = found
            .into_iter()
            .filter_map(|(metres, station, head)| {
                let lines = station_lines(catalog, station);
                let mut value = station_json(catalog, station, &catalog.stops[head as usize].name, &lines);
                value["metres"] = json!(metres);
                (!lines.is_empty()).then_some(value)
            })
            .take(60)
            .collect();
        Some(json!({ "stops": stops }))
    }

    pub fn stop(&self, id: &str) -> Option<Value> {
        let view = self.view()?;
        let Loaded { gtfs, catalog } = &*view.loaded;
        // A platform leads to its station
        let station = match catalog.stop_index.get(id) {
            Some(&s) if !catalog.stops[s as usize].parent.is_empty() => catalog.stops[s as usize].parent.clone(),
            _ => id.to_owned(),
        };
        let members = catalog.stations.get(&station)?;
        let routes: BTreeSet<u32> = members.iter().flat_map(|&s| catalog.stop_routes[s as usize].iter().copied()).collect();
        let (from, until) = (view.now - 60, view.now + 90 * 60);
        let mut passages: Vec<(i64, Value)> = Vec::new();
        let passage = |time: i64, trip: &str, route: u32, headsign: &str, call: &Call, kind: Kind, live: bool| {
            let quay = call.quay.unwrap_or(call.stop);
            (time, json!({
                "trip": trip, "line": badge(catalog, route), "headsign": headsign,
                "planned": call.planned_departure, "expected": call.departure,
                "predicted": call.predicted, "skipped": call.skipped, "live": live,
                "canceled": kind == Kind::Canceled, "added": kind == Kind::Added,
                "quay": catalog.stops[quay as usize].platform,
            }))
        };
        let here = |stop: u32| members.contains(&stop);
        for &route in &routes {
            for &t in view.live.by_route.get(&route).into_iter().flatten() {
                let trip = &view.live.trips[t as usize];
                for (i, call) in trip.calls.iter().enumerate() {
                    let time = call.departure.max(call.planned_departure);
                    // Nothing leaves a terminus
                    if here(call.stop) && i + 1 < trip.calls.len() && (from..=until).contains(&time) {
                        passages.push(passage(time, &trip.id, route, &trip.headsign, call, trip.kind, true));
                    }
                }
            }
            let today = paris(view.now).date_naive();
            for date in [today.pred_opt(), Some(today)].into_iter().flatten() {
                let start = day_start(date);
                for trip in gtfs.trips_of_route(&catalog.routes[route as usize].id) {
                    if view.live.by_id.contains_key(&*trip.id) {
                        continue;
                    }
                    let rows = gtfs.times(trip);
                    for row in &rows[..rows.len().saturating_sub(1)] {
                        let time = start + i64::from(row.departure);
                        if row.departure == NO_TIME || !(from..=until).contains(&time) {
                            continue;
                        }
                        let Some(stop) = catalog.stop_of(gtfs, row.stop).filter(|&s| here(s)) else {
                            continue;
                        };
                        if !gtfs.runs_on(trip, date) {
                            continue;
                        }
                        let call = Call {
                            stop,
                            planned_arrival: time,
                            planned_departure: time,
                            arrival: time,
                            departure: time,
                            predicted: false,
                            skipped: false,
                            quay: None,
                        };
                        let terminus = rows.last().and_then(|r| catalog.stop_of(gtfs, r.stop));
                        let headsign = destination(&trip.headsign, terminus.map(|s| catalog.stops[s as usize].name.as_str()));
                        passages.push(passage(time, &trip.id, route, &headsign, &call, Kind::Scheduled, false));
                    }
                }
            }
        }
        passages.sort_by_key(|p| p.0);
        passages.truncate(400);
        let head = catalog.stop_index.get(&station).or_else(|| members.first()).copied()?;
        let ids: Vec<&str> = members.iter().map(|&s| catalog.stops[s as usize].id.as_str()).chain([station.as_str()]).collect();
        Some(json!({
            "id": station, "name": catalog.stops[head as usize].name,
            "lat": catalog.stops[head as usize].lat, "lon": catalog.stops[head as usize].lon,
            "lines": routes.iter().map(|&r| badge(catalog, r)).collect::<Vec<_>>(),
            "quays": members.iter().map(|&s| {
                let q = &catalog.stops[s as usize];
                json!({ "id": q.id, "name": q.name, "platform": q.platform, "wheelchair": q.wheelchair, "lat": q.lat, "lon": q.lon })
            }).collect::<Vec<_>>(),
            "passages": passages.into_iter().map(|p| p.1).collect::<Vec<_>>(),
            "alerts": view.alerts.iter().filter(|a| a.stops.iter().any(|s| ids.contains(&s.as_str()))).map(alert_json).collect::<Vec<_>>(),
        }))
    }

    pub fn trip(&self, id: &str) -> Option<Value> {
        let view = self.view()?;
        let Loaded { gtfs, catalog } = &*view.loaded;
        let calls_json = |calls: &[Call]| -> Vec<Value> {
            calls
                .iter()
                .map(|c| {
                    let mut value = stop_brief(catalog, c.stop);
                    let platform = &catalog.stops[c.quay.unwrap_or(c.stop) as usize].platform;
                    value["quay"] = json!(platform);
                    value["plannedArrival"] = json!(c.planned_arrival);
                    value["plannedDeparture"] = json!(c.planned_departure);
                    value["arrival"] = json!(c.arrival);
                    value["departure"] = json!(c.departure);
                    value["predicted"] = json!(c.predicted);
                    value["skipped"] = json!(c.skipped);
                    value
                })
                .collect()
        };
        // What else calls at the station of each stop, rail first
        let connect = |calls: &[Call], own: Option<u32>, mut values: Vec<Value>| -> Vec<Value> {
            for (call, value) in calls.iter().zip(&mut values) {
                let stop = &catalog.stops[call.stop as usize];
                let station = if stop.parent.is_empty() { &stop.id } else { &stop.parent };
                let mut routes: Vec<u32> = catalog
                    .stations
                    .get(station)
                    .into_iter()
                    .flatten()
                    .flat_map(|&s| catalog.stop_routes[s as usize].iter().copied())
                    .filter(|&r| Some(r) != own)
                    .collect();
                let rank = |r: u32| [1, 2, 0].iter().position(|&k| k == catalog.routes[r as usize].kind).unwrap_or(3);
                routes.sort_by_key(|&r| (rank(r), catalog.routes[r as usize].short.len(), catalog.routes[r as usize].short.clone(), r));
                routes.dedup_by(|a, b| catalog.routes[*a as usize].short == catalog.routes[*b as usize].short);
                value["more"] = json!(routes.len().saturating_sub(8));
                value["lines"] = json!(routes.iter().take(8).map(|&r| badge(catalog, r)).collect::<Vec<_>>());
            }
            values
        };
        if let Some(&t) = view.live.by_id.get(id) {
            let trip = &view.live.trips[t as usize];
            let mut value = trip_brief(trip, view.now);
            value["line"] = trip.route.map_or(Value::Null, |r| badge(catalog, r));
            value["position"] = json!(trip.running(view.now).then(|| trip.position(catalog, view.now)).flatten());
            value["calls"] = json!(connect(&trip.calls, trip.route, calls_json(&trip.calls)));
            value["inFeed"] = json!(true);
            value["path"] = json!(trip.shape.map(|s| catalog.shapes[s as usize].points()));
            return Some(value);
        }
        let trip = gtfs.trip(id)?;
        let day = day_start(paris(view.now).date_naive());
        let time = |s: i32| if s == NO_TIME { 0 } else { day + i64::from(s) };
        let calls: Vec<Call> = gtfs
            .times(trip)
            .iter()
            .filter_map(|row| {
                Some(Call {
                    stop: catalog.stop_of(gtfs, row.stop)?,
                    planned_arrival: time(row.arrival),
                    planned_departure: time(row.departure),
                    arrival: time(row.arrival),
                    departure: time(row.departure),
                    predicted: false,
                    skipped: false,
                    quay: None,
                })
            })
            .collect();
        let route = catalog.route_index.get(&*trip.route_id).copied();
        let line = route.map(|r| badge(catalog, r));
        Some(json!({
            "trip": id, "line": line, "headsign": destination(&trip.headsign, calls.last().map(|c| catalog.stops[c.stop as usize].name.as_str())), "vehicle": "", "inFeed": false,
            "calls": connect(&calls, route, calls_json(&calls)),
        }))
    }

    /// Vehicles inside `bbox` (south, west, north, east), and the stops when it is small.
    pub fn map(&self, bbox: [f64; 4], line: Option<&str>, kinds: &[i32], stops: bool) -> Option<Value> {
        let view = self.view()?;
        let catalog = &view.loaded.catalog;
        let inside = |lat: f64, lon: f64| lat >= bbox[0] && lat <= bbox[2] && lon >= bbox[1] && lon <= bbox[3];
        let only = line.and_then(|l| catalog.route_index.get(l).copied());
        // No kind asked for means all of them
        let wanted = |r: u32| kinds.is_empty() || kinds.contains(&catalog.routes[r as usize].kind);
        let mut shown = Vec::new();
        let mut total = 0;
        for trip in &view.live.trips {
            if !trip.realtime || (only.is_some() && trip.route != only) || !trip.running(view.now) {
                continue;
            }
            let (Some(route), Some((lat, lon))) = (trip.route, trip.position(catalog, view.now)) else {
                continue;
            };
            total += 1;
            if wanted(route) && inside(lat, lon) && shown.len() < MAP_LIMIT {
                shown.push((trip, route, lat, lon));
            }
        }
        let moving = shown.len() <= TRACK_LIMIT;
        // Five decimals is about a metre
        let round = |v: f64| (v * 1e5).round() / 1e5;
        let vehicles: Vec<Value> = shown
            .into_iter()
            .map(|(trip, route, lat, lon)| {
                let r = &catalog.routes[route as usize];
                let track: Vec<[f64; 2]> = if moving {
                    let ahead = trip.track(catalog, view.now, TRACK_STEP, TRACK_STEPS);
                    ahead.into_iter().map(|(a, o)| [round(a), round(o)]).collect()
                } else {
                    Vec::new()
                };
                json!([trip.id, round(lat), round(lon), r.short, r.color, r.text_color, trip.delay(view.now), trip.headsign, r.id, track])
            })
            .collect();
        let mut places = Vec::new();
        if stops {
            for (index, stop) in catalog.stops.iter().enumerate() {
                if places.len() >= 1500 {
                    break;
                }
                let serves = &catalog.stop_routes[index];
                if inside(stop.lat, stop.lon) && serves.iter().any(|&r| wanted(r)) && only.is_none_or(|r| serves.contains(&r)) {
                    places.push(json!([stop.id, stop.lat, stop.lon, stop.name]));
                }
            }
        }
        Some(json!({ "vehicles": vehicles, "total": total, "stops": places, "step": TRACK_STEP }))
    }

    /// What the feed is missing or doing badly.
    pub fn quality(&self) -> Option<Value> {
        let rows = self.line_rows()?;
        let view = self.view()?;
        let catalog = &view.loaded.catalog;
        let number = |row: &Value, key: &str| row[key].as_i64().unwrap_or(0);
        let pick = |keep: &dyn Fn(&Value) -> bool, key: &str| {
            let mut list: Vec<&Value> = rows.iter().filter(|r| keep(r)).collect();
            list.sort_by_key(|r| std::cmp::Reverse(number(r, key)));
            list.into_iter().cloned().collect::<Vec<_>>()
        };
        let silent = pick(&|r| number(r, "planned") > 0 && number(r, "tracked") == 0, "planned");
        let late = pick(&|r| number(r, "tracked") >= 3 && number(r, "delay") > 60, "delay");
        let canceled = pick(&|r| number(r, "canceled") > 0, "canceled");
        let quality = monitor::quality();
        let issues = |list: &[monitor::Issue]| {
            list.iter()
                .map(|i| {
                    let line = catalog.route_index.get(&i.line).map(|&r| badge(catalog, r));
                    let destination = i.destination.as_ref().and_then(|d| catalog.stop_index.get(d));
                    json!({
                        "line": line, "lineId": i.line, "vehicle": i.vehicle, "delay": i.delay_minutes, "reason": i.reason,
                        "destination": destination.map(|&s| &catalog.stops[s as usize].name),
                    })
                })
                .collect::<Vec<_>>()
        };
        Some(json!({
            "at": quality.at, "journeys": quality.journeys, "duplicates": quality.duplicates, "dropped": quality.dropped,
            "unmatchedTotal": quality.unmatched_total, "unmatched": issues(&quality.unmatched), "implausible": issues(&quality.implausible),
            "lineJourneys": quality.line_journeys,
            "silent": silent, "late": late, "canceled": canceled,
        }))
    }
}

/// The plan of a line: its stops by name, the usual ways through them and the vehicles on it.
/// The changes drawn under one stop of a plan, the others being counted.
const CHANGES: usize = 10;

fn diagram(catalog: &Catalog, route: u32, patterns: Patterns, live: &[&LiveTrip], now: i64) -> Value {
    let mut patterns: Vec<(u32, Vec<u32>, usize)> = patterns.into_iter().map(|((d, p), (n, _))| (d, p, n)).collect();
    // The most travelled first: it makes the trunk
    patterns.sort_by(|a, b| (b.2 * b.1.len(), b.1.len(), &a.1).cmp(&(a.2 * a.1.len(), a.1.len(), &b.1)));
    let mut totals: HashMap<u32, usize> = HashMap::new();
    patterns.iter().for_each(|p| *totals.entry(p.0).or_default() += p.2);
    // Depot runs and other rare variants would clutter the plan
    let mut kept: HashMap<u32, usize> = HashMap::new();
    patterns.retain(|p| {
        let kept = kept.entry(p.0).or_default();
        let usual = *kept == 0 || (*kept < 8 && p.2 >= (totals[&p.0] / 20).max(2));
        *kept += usize::from(usual);
        usual
    });

    // Both sides of a street are one stop. A name met twice on a way (a loop) is two.
    let mut keys: HashMap<(String, usize), usize> = HashMap::new();
    let mut members: Vec<Vec<u32>> = Vec::new();
    let mut node_of: HashMap<u32, usize> = HashMap::new();
    let mut paths: Vec<Vec<usize>> = Vec::new();
    let mut reversed: Vec<bool> = Vec::new();
    // Read from west to east, or from north to south for a line that runs that way
    let tall = runs_north_south(catalog, patterns.iter().flat_map(|p| p.1.iter().copied()));
    let along = |stop: u32| {
        let stop = &catalog.stops[stop as usize];
        if tall { -stop.lat } else { stop.lon }
    };
    for (_, pattern, _) in &patterns {
        let mut met: HashMap<String, usize> = HashMap::new();
        let mut path: Vec<usize> = pattern
            .iter()
            .map(|&s| {
                let name = fold(&catalog.stops[s as usize].name);
                let times = met.entry(name.clone()).or_default();
                let node = *keys.entry((name, *times)).or_insert_with(|| {
                    members.push(Vec::new());
                    members.len() - 1
                });
                *times += 1;
                if !members[node].contains(&s) {
                    members[node].push(s);
                }
                node_of.insert(s, node);
                node
            })
            .collect();
        // A way going against the trunk is turned around
        let trunk: HashMap<usize, usize> =
            paths.first().into_iter().flatten().enumerate().map(|(i, &n)| (n, i)).collect();
        let places: Vec<usize> = path.iter().filter_map(|n| trunk.get(n).copied()).collect();
        let back = if places.len() < 2 {
            // Nothing in common with the trunk to go by: the map tells
            let ends = path.first().zip(path.last());
            ends.is_some_and(|(&a, &b)| along(members[b][0]) < along(members[a][0]))
        } else {
            places.windows(2).filter(|w| w[1] < w[0]).count() * 2 > places.len() - 1
        };
        if back {
            path.reverse();
        }
        reversed.push(back);
        paths.push(path);
    }
    merge_termini(catalog, &mut paths, &reversed, &mut members, &mut node_of);
    // Turned a quarter, a north to south line has the east at the top
    let south: Vec<f64> = members
        .iter()
        .map(|stops| {
            let stop = &catalog.stops[stops[0] as usize];
            if tall { -stop.lon } else { -stop.lat }
        })
        .collect();
    let plan = layout(&paths, members.len(), &south);

    let two_ways = reversed.contains(&true) && reversed.contains(&false);
    let nodes: Vec<Value> = members
        .iter()
        .enumerate()
        .map(|(node, stops)| {
            let ways: BTreeSet<bool> =
                paths.iter().zip(&reversed).filter(|(p, _)| p.contains(&node)).map(|(_, &r)| r).collect();
            let only = (two_ways && ways.len() == 1).then(|| if ways.contains(&true) { "back" } else { "forward" });
            // Rail and tram changes, at the station of any side. The plan of a bus line names
            // the buses too, those of the night only on a night line.
            let night = |short: &str| short.strip_prefix('N').is_some_and(|n| n.starts_with(|c: char| c.is_ascii_digit()));
            let own = &catalog.routes[route as usize];
            let mut changes: BTreeMap<(usize, usize, &str), u32> = BTreeMap::new();
            for &s in stops {
                let stop = &catalog.stops[s as usize];
                let station = if stop.parent.is_empty() { &stop.id } else { &stop.parent };
                for &member in catalog.stations.get(station).into_iter().flatten() {
                    for &r in &catalog.stop_routes[member as usize] {
                        let other = &catalog.routes[r as usize];
                        let bus = own.kind == 3 && other.kind == 3 && other.short != own.short;
                        let rank = [1, 2, 0].iter().position(|&k| k == other.kind).or_else(|| {
                            (bus && (night(&own.short) || !night(&other.short))).then_some(3)
                        });
                        if let Some(rank) = rank.filter(|_| r != route) {
                            changes.insert((rank, other.short.len(), &other.short), r);
                        }
                    }
                }
            }
            let stop = &catalog.stops[stops[0] as usize];
            json!({
                "id": stop.id, "name": stop.name, "column": plan.column[node], "lane": plan.lane[node], "only": only,
                "lines": changes.values().take(CHANGES).map(|&r| badge(catalog, r)).collect::<Vec<_>>(),
                "more": changes.len().saturating_sub(CHANGES),
            })
        })
        .collect();

    let vehicles: Vec<Value> = live
        .iter()
        .filter(|t| t.running(now))
        .filter_map(|trip| {
            let progress = trip.progress(now)?;
            let from = *node_of.get(&trip.calls[progress.from].stop)?;
            let next = trip.next_call(progress.from).and_then(|i| node_of.get(&trip.calls[i].stop).copied());
            // At the last stop, the way it came tells where it heads
            let previous = trip.calls[..progress.from].iter().rev().find_map(|c| node_of.get(&c.stop).copied());
            let forward = match (next, previous) {
                (Some(next), _) => plan.column[next] >= plan.column[from],
                (None, Some(previous)) => plan.column[from] >= plan.column[previous],
                (None, None) => true,
            };
            Some(json!({
                "trip": trip.id, "from": from, "to": next.unwrap_or(from), "ratio": progress.ratio, "forward": forward,
                "delay": trip.delay(now), "headsign": trip.headsign, "realtime": trip.realtime,
            }))
        })
        .collect();
    json!({ "nodes": nodes, "edges": plan.edges, "vehicles": vehicles })
}

/// Whether the stops of a line spread more from north to south than from west to east.
fn runs_north_south(catalog: &Catalog, stops: impl Iterator<Item = u32>) -> bool {
    let (mut south, mut north, mut west, mut east) = (f64::MAX, f64::MIN, f64::MAX, f64::MIN);
    for stop in stops {
        let stop = &catalog.stops[stop as usize];
        (south, north) = (south.min(stop.lat), north.max(stop.lat));
        (west, east) = (west.min(stop.lon), east.max(stop.lon));
    }
    // A degree of longitude is shorter at this latitude
    north - south > (east - west) * 0.66
}

/// An end of the line is often two stops a short walk apart, one to leave from and one to arrive
/// at, under different names. Drawn apart they would look like two branches.
fn merge_termini(
    catalog: &Catalog,
    paths: &mut [Vec<usize>],
    reversed: &[bool],
    members: &mut Vec<Vec<u32>>,
    node_of: &mut HashMap<u32, usize>,
) {
    let metres = |a: u32, b: u32| {
        let (a, b) = (&catalog.stops[a as usize], &catalog.stops[b as usize]);
        ((a.lat - b.lat) * 111_000.0).hypot((a.lon - b.lon) * 73_000.0)
    };
    let mut same: Vec<usize> = (0..members.len()).collect();
    for first in [true, false] {
        let served = |back: bool| -> BTreeSet<usize> {
            paths.iter().zip(reversed).filter(|p| *p.1 == back).flat_map(|p| p.0.iter().copied()).collect()
        };
        let ends = |back: bool| -> BTreeSet<usize> {
            let paths = paths.iter().zip(reversed).filter(|p| *p.1 == back);
            paths.filter_map(|p| if first { p.0.first() } else { p.0.last() }.copied()).collect()
        };
        let (ahead, behind) = (served(false), served(true));
        for &b in ends(true).difference(&ahead) {
            let near = ends(false).difference(&behind).copied().find(|&a| metres(members[a][0], members[b][0]) < 300.0);
            if let Some(a) = near {
                same[b] = a;
            }
        }
    }
    // The nodes left are numbered again
    let mut number = vec![0; members.len()];
    let mut kept: Vec<Vec<u32>> = Vec::new();
    for node in (0..members.len()).filter(|&n| same[n] == n) {
        number[node] = kept.len();
        kept.push(members[node].clone());
    }
    for node in (0..members.len()).filter(|&n| same[n] != n) {
        number[node] = number[same[node]];
        kept[number[node]].extend(members[node].iter().copied());
    }
    paths.iter_mut().flatten().for_each(|n| *n = number[*n]);
    node_of.values_mut().for_each(|n| *n = number[*n]);
    *members = kept;
}

fn station_lines(catalog: &Catalog, station: &str) -> BTreeSet<u32> {
    catalog.stations[station].iter().flat_map(|&s| catalog.stop_routes[s as usize].iter().copied()).collect()
}

fn station_json(catalog: &Catalog, id: &str, name: &str, lines: &BTreeSet<u32>) -> Value {
    // Rail lines first, then by number
    let mut lines: Vec<u32> = lines.iter().copied().collect();
    lines.sort_by_key(|&r| {
        let route = &catalog.routes[r as usize];
        let rank = [1, 2, 0].iter().position(|&k| k == route.kind).unwrap_or(3);
        (rank, route.short.len(), route.short.clone())
    });
    let head = catalog.stop_index.get(id).or_else(|| catalog.stations[id].first()).map(|&s| &catalog.stops[s as usize]);
    json!({
        "id": id, "name": name, "lat": head.map(|s| s.lat), "lon": head.map(|s| s.lon),
        "lines": lines.iter().map(|&r| badge(catalog, r)).collect::<Vec<_>>(),
    })
}

fn badge(catalog: &Catalog, route: u32) -> Value {
    let r = &catalog.routes[route as usize];
    json!({ "id": r.id, "short": r.short, "color": r.color, "text": r.text_color, "kind": r.kind })
}

fn stop_brief(catalog: &Catalog, stop: u32) -> Value {
    let s = &catalog.stops[stop as usize];
    json!({ "id": s.id, "name": s.name, "lat": s.lat, "lon": s.lon })
}

fn trip_brief(trip: &LiveTrip, now: i64) -> Value {
    let span = trip.span();
    json!({
        "trip": trip.id, "headsign": trip.headsign, "vehicle": trip.vehicle, "realtime": trip.realtime,
        "canceled": trip.kind == Kind::Canceled, "added": trip.kind == Kind::Added,
        "start": span.map(|s| s.0), "end": span.map(|s| s.1), "delay": trip.delay(now), "running": trip.running(now),
    })
}

fn alert_json(alert: &Alert) -> Value {
    json!({ "header": alert.header, "description": alert.description, "effect": alert.effect })
}
