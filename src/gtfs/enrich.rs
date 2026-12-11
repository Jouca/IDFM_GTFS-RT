//! Completes the published archive: platform codes and missing quays from IDFM's NeTEx
//! referential, elevator pathways from the open data portal, and GTFS-Fares v2.

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::sync::LazyLock;
use std::time::Duration;

use quick_xml::events::{BytesStart, Event};
use quick_xml::name::{Namespace, ResolveResult};
use quick_xml::{NsReader, XmlVersion};
use regex::Regex;
use serde_json::Value;

use super::repair::{open, read_entry, rewrite_zip, start_entry};
use crate::config::Config;
use crate::util::{http_get, join_csv_line, parse_csv_line, Result};

const NETEX_NS: &str = "http://www.netex.org.uk/netex";
const GML_NS: &str = "http://www.opengis.net/gml/3.2";

static NETEX_ID: LazyLock<Regex> = LazyLock::new(|| Regex::new(r":(\d+):[A-Z0-9]+$").unwrap());
static TARIFF_ZONE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"TariffZone:(\d+):").unwrap());
static STATION_LETTERS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[a-zA-ZÀ-ÿ]{4,}").unwrap());
static NAMED_PLATFORM: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(?:voie|quai)\s+([A-Za-z0-9]{1,3})\s*$").unwrap());

#[derive(Debug, Default)]
pub struct Quay {
    id: String,
    name: String,
    /// `(lat, lon)`, already formatted.
    position: Option<(String, String)>,
    tariff_zone: String,
    /// `ParentZoneRef`: the monomodal stop place of the quay.
    zone: String,
    public_code: String,
}

#[derive(Debug, Default)]
pub struct StopPlace {
    name: String,
    position: Option<(String, String)>,
    parent_site: String,
}

#[derive(Debug, Default)]
pub struct Netex {
    /// In document order.
    quays: Vec<Quay>,
    quay_index: HashMap<String, usize>,
    stop_places: HashMap<String, StopPlace>,
}

fn numeric_id(id: &str) -> String {
    NETEX_ID.captures(id).map_or_else(String::new, |c| c[1].to_owned())
}

fn attribute(element: &BytesStart, name: &str) -> String {
    element
        .try_get_attribute(name)
        .ok()
        .flatten()
        .and_then(|a| a.normalized_value(XmlVersion::Implicit1_0).ok().map(|v| v.into_owned()))
        .unwrap_or_default()
}

/// Inverse Lambert Conformal Conic of Lambert 93 (EPSG:2154): `(latitude, longitude)` in degrees.
pub fn lambert93_to_wgs84(x: f64, y: f64) -> (f64, f64) {
    let f: f64 = 1.0 / 298.257222101;
    let a = 6_378_137.0;
    let e = (2.0 * f - f * f).sqrt();
    let m = |phi: f64| phi.cos() / (1.0 - e * e * phi.sin() * phi.sin()).sqrt();
    let correction = |phi: f64| ((1.0 - e * phi.sin()) / (1.0 + e * phi.sin())).powf(e / 2.0);
    let t = |phi: f64| (std::f64::consts::FRAC_PI_4 - phi / 2.0).tan() / correction(phi);
    let (phi1, phi2, phi0) = (44f64.to_radians(), 49f64.to_radians(), 46.5f64.to_radians());

    let n = (m(phi1).ln() - m(phi2).ln()) / (t(phi1).ln() - t(phi2).ln());
    let big_f = m(phi1) / (n * t(phi1).powf(n));
    let rho0 = a * big_f * t(phi0).powf(n);
    let dx = x - 700_000.0;
    let dy = rho0 - (y - 6_600_000.0);
    let rho = (dx * dx + dy * dy).sqrt().copysign(n);
    let t_prime = (rho / (a * big_f)).powf(1.0 / n);
    let mut phi = std::f64::consts::FRAC_PI_2 - 2.0 * t_prime.atan();
    for _ in 0..10 {
        phi = std::f64::consts::FRAC_PI_2 - 2.0 * (t_prime * correction(phi)).atan();
    }
    (phi.to_degrees(), (dx.atan2(dy) / n + 3f64.to_radians()).to_degrees())
}

fn position(gml_pos: Option<&str>) -> Option<(String, String)> {
    let mut parts = gml_pos?.split_whitespace().map(str::parse::<f64>);
    let (x, y) = (parts.next()?.ok()?, parts.next()?.ok()?);
    let (lat, lon) = lambert93_to_wgs84(x, y);
    Some((format!("{lat:.7}"), format!("{lon:.7}")))
}

/// An element being read, with what its descendants have told so far.
#[derive(Default)]
struct Open {
    depth: usize,
    id: String,
    name: Option<String>,
    public_code: String,
    pos: Option<String>,
    tariff_zone: Option<String>,
    reference: String,
}

pub fn parse_netex(input: impl BufRead) -> Result<Netex> {
    let mut reader = NsReader::from_reader(input);
    let mut netex = Netex::default();
    let mut buffer = Vec::new();
    let mut text = String::new();
    let mut depth = 0;
    let (mut quay, mut place): (Option<Open>, Option<Open>) = (None, None);

    loop {
        buffer.clear();
        let (namespace, event) = reader.read_resolved_event_into(&mut buffer)?;
        let is_netex = matches!(namespace, ResolveResult::Bound(Namespace(ns)) if ns == NETEX_NS);
        let is_gml = matches!(namespace, ResolveResult::Bound(Namespace(ns)) if ns == GML_NS);
        let (start, end) = match &event {
            Event::Start(e) => (Some(e), false),
            Event::Empty(e) => (Some(e), true),
            Event::End(_) => (None, true),
            Event::Text(t) => {
                text.push_str(&t.xml_content(XmlVersion::Implicit1_0));
                continue;
            }
            Event::CData(t) => {
                text.push_str(&t.xml_content(XmlVersion::Implicit1_0));
                continue;
            }
            Event::GeneralRef(r) => {
                if let Some(c) = r.resolve_char_ref()? {
                    text.push(c);
                } else {
                    text.push_str(match r.xml_content(XmlVersion::Implicit1_0).as_ref() {
                        "amp" => "&",
                        "lt" => "<",
                        "gt" => ">",
                        "quot" => "\"",
                        "apos" => "'",
                        _ => "",
                    });
                }
                continue;
            }
            Event::Eof => break,
            _ => continue,
        };

        let local: String = match &event {
            Event::Start(e) | Event::Empty(e) => e.local_name().as_ref().to_owned(),
            Event::End(e) => e.local_name().as_ref().to_owned(),
            _ => String::new(),
        };

        if let Some(element) = start {
            depth += 1;
            text.clear();
            if is_netex {
                match local.as_str() {
                    "Quay" => quay = Some(Open { depth, id: numeric_id(&attribute(element, "id")), ..Default::default() }),
                    "StopPlace" => {
                        place = Some(Open { depth, id: numeric_id(&attribute(element, "id")), ..Default::default() });
                    }
                    "ParentSiteRef" => {
                        if let Some(place) = &mut place {
                            place.reference = numeric_id(&attribute(element, "ref"));
                        }
                    }
                    "ParentZoneRef" => {
                        if let Some(quay) = &mut quay {
                            quay.reference = numeric_id(&attribute(element, "ref"));
                        }
                    }
                    "TariffZoneRef" => {
                        if let Some(quay) = quay.as_mut().filter(|q| q.tariff_zone.is_none()) {
                            let zone = attribute(element, "ref");
                            quay.tariff_zone = Some(TARIFF_ZONE.captures(&zone).map_or_else(String::new, |c| c[1].to_owned()));
                        }
                    }
                    _ => {}
                }
            }
        }

        if end {
            let value = text.trim();
            for open in [&mut quay, &mut place].into_iter().flatten() {
                let direct_child = depth == open.depth + 1;
                if is_netex && direct_child && local == "Name" && open.name.is_none() {
                    open.name = Some(value.to_owned());
                }
                if is_netex && direct_child && local == "PublicCode" {
                    open.public_code = value.to_owned();
                }
                if is_gml && local == "pos" && open.pos.is_none() {
                    open.pos = Some(value.to_owned());
                }
            }
            if let Some(done) = quay.take_if(|q| is_netex && local == "Quay" && q.depth == depth) {
                netex.add_quay(done);
            }
            if let Some(done) = place.take_if(|p| is_netex && local == "StopPlace" && p.depth == depth) {
                if !done.id.is_empty() {
                    netex.stop_places.insert(
                        done.id,
                        StopPlace {
                            name: done.name.unwrap_or_default(),
                            position: position(done.pos.as_deref()),
                            parent_site: done.reference,
                        },
                    );
                }
            }
            depth -= 1;
            text.clear();
        }
    }
    Ok(netex)
}

impl Netex {
    fn add_quay(&mut self, open: Open) {
        if open.id.is_empty() {
            return;
        }
        let quay = Quay {
            id: open.id,
            name: open.name.unwrap_or_default(),
            position: position(open.pos.as_deref()),
            tariff_zone: open.tariff_zone.unwrap_or_default(),
            zone: open.reference,
            public_code: open.public_code,
        };
        match self.quay_index.get(&quay.id) {
            Some(&index) => self.quays[index] = quay,
            None => {
                self.quay_index.insert(quay.id.clone(), self.quays.len());
                self.quays.push(quay);
            }
        }
    }

    fn quay(&self, id: &str) -> Option<&Quay> {
        self.quay_index.get(id).map(|&i| &self.quays[i])
    }

    pub fn quay_count(&self) -> usize {
        self.quays.len()
    }
}

pub fn fetch_netex(config: &Config) -> Result<Netex> {
    let headers: Vec<(&str, &str)> = config.api_key.iter().map(|k| ("apiKey", k.as_str())).collect();
    let body = http_get(&config.netex_url, &headers, Duration::from_secs(30), Duration::from_secs(600))?;
    parse_netex(BufReader::new(body))
}

/// The state of every elevator, keeping the entries that name a lift and a station.
pub fn fetch_elevators(config: &Config) -> Result<Vec<Value>> {
    let authorization = config.ods_token.as_ref().map(|token| format!("Apikey {token}"));
    let mut headers = vec![("Accept", "application/json")];
    if let Some(value) = &authorization {
        headers.push(("Authorization", value));
    }
    let body = http_get(&config.elevators_url, &headers, Duration::from_secs(30), Duration::from_secs(120))?;
    let mut elevators: Vec<Value> = serde_json::from_reader(BufReader::new(body))?;
    elevators.retain(|e| !text_of(e, "liftid").trim().is_empty() && !text_of(e, "zdcid").trim().is_empty());
    Ok(elevators)
}

fn text_of(node: &Value, field: &str) -> String {
    match node.get(field) {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        _ => String::new(),
    }
}

/// Whether a `PublicCode` is a station name rather than a platform code.
fn is_station_name(code: &str) -> bool {
    code.is_empty() || code == "-" || code.contains(' ') || code.contains('/') || STATION_LETTERS.is_match(code)
}

fn platform_code(quay: &Quay) -> String {
    if !is_station_name(&quay.public_code) {
        return quay.public_code.clone();
    }
    NAMED_PLATFORM.captures(&quay.name).map_or_else(String::new, |c| c[1].to_owned())
}

/// A CSV table held in memory, its header trimmed.
struct Table {
    header_line: String,
    columns: Vec<String>,
    rows: Vec<String>,
}

impl Table {
    fn parse(text: &str) -> Option<Table> {
        let mut lines = text.lines();
        let header_line = lines.next()?.trim_start_matches('\u{feff}').to_owned();
        Some(Table {
            columns: parse_csv_line(&header_line).iter().map(|c| c.trim().to_owned()).collect(),
            header_line,
            rows: lines.filter(|l| !l.trim().is_empty()).map(str::to_owned).collect(),
        })
    }

    fn column(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c == name)
    }

    /// A row with the given values in the columns the table has.
    fn row(&self, values: &[(&str, &str)]) -> String {
        let fields: Vec<&str> = self
            .columns
            .iter()
            .map(|c| values.iter().find(|(name, _)| name == c).map_or("", |(_, value)| *value))
            .collect();
        join_csv_line(&fields)
    }

    fn to_text(&self) -> String {
        let mut text = self.header_line.clone();
        text.push('\n');
        for row in &self.rows {
            text.push_str(row);
            text.push('\n');
        }
        text
    }
}

fn field(fields: &[String], index: Option<usize>) -> &str {
    index.and_then(|i| fields.get(i)).map_or("", |f| f.trim())
}

/// Sets platform codes and appends the quays (and stations) that `stops.txt` lacks.
fn enrich_stops(stops: &mut Table, netex: &Netex) {
    let platform_column = stops.column("platform_code").unwrap_or_else(|| {
        stops.header_line.push_str(",platform_code");
        stops.columns.push("platform_code".to_owned());
        stops.columns.len() - 1
    });
    let Some(id_column) = stops.column("stop_id") else {
        return;
    };
    let parent_column = stops.column("parent_station");
    let type_column = stops.column("location_type");

    let mut quays_present: HashSet<String> = HashSet::new();
    let mut ids: HashSet<String> = HashSet::new();
    let mut stations: HashSet<String> = HashSet::new();
    // A "monomodalStopPlace" stop is itself a location_type=0 child of the real station: new
    // quays must be its siblings, not its children.
    let mut zone_parents: HashMap<String, String> = HashMap::new();
    let mut enriched = 0;
    for row in &mut stops.rows {
        let mut fields = parse_csv_line(row);
        let id = field(&fields, Some(id_column)).to_owned();
        if field(&fields, type_column) == "1" {
            stations.insert(id.clone());
        }
        if let Some(zone) = id.strip_prefix("IDFM:monomodalStopPlace:") {
            let parent = field(&fields, parent_column);
            if !parent.is_empty() {
                zone_parents.insert(zone.to_owned(), parent.to_owned());
            }
        }
        if let Some(number) = id.strip_prefix("IDFM:").filter(|n| crate::util::is_digits(n)) {
            quays_present.insert(number.to_owned());
            let code = netex.quay(number).map(platform_code).unwrap_or_default();
            if !code.is_empty() && platform_column < fields.len() {
                fields[platform_column] = code;
                *row = join_csv_line(&fields);
                enriched += 1;
            }
        }
        ids.insert(id);
    }

    let mut new_rows = Vec::new();
    let (mut created, mut created_stations) = (0, 0);
    for quay in &netex.quays {
        let Some((lat, lon)) = &quay.position else {
            continue;
        };
        if quays_present.contains(&quay.id) || quay.zone.is_empty() {
            continue;
        }
        let parent = match zone_parents.get(&quay.zone) {
            Some(parent) => parent.clone(),
            None => {
                let site_id = netex.stop_places.get(&quay.zone).map_or("", |p| &p.parent_site);
                let station_id = format!("IDFM:{site_id}");
                let site = netex.stop_places.get(site_id);
                if let Some((site, (lat, lon))) = site.and_then(|s| s.position.as_ref().map(|p| (s, p))) {
                    if !ids.contains(&station_id) {
                        new_rows.push(stops.row(&[
                            ("stop_id", &station_id), ("stop_name", &site.name), ("stop_lat", lat), ("stop_lon", lon),
                            ("location_type", "1"), ("stop_timezone", "Europe/Paris"), ("wheelchair_boarding", "0"),
                        ]));
                        ids.insert(station_id.clone());
                        stations.insert(station_id.clone());
                        created_stations += 1;
                    }
                }
                // Never reference a station that has no row
                if stations.contains(&station_id) { station_id } else { String::new() }
            }
        };
        new_rows.push(stops.row(&[
            ("stop_id", &format!("IDFM:{}", quay.id)), ("stop_name", &quay.name), ("stop_lat", lat), ("stop_lon", lon),
            ("zone_id", &quay.tariff_zone), ("location_type", "0"), ("parent_station", &parent),
            ("stop_timezone", "Europe/Paris"), ("wheelchair_boarding", "0"), ("platform_code", &platform_code(quay)),
        ]));
        created += 1;
    }
    stops.rows.append(&mut new_rows);
    tracing::info!("stops.txt: {enriched} platform code(s), {created} new stop(s), {created_stations} new station(s)");
}

fn haversine(from: (f64, f64), to: (f64, f64)) -> f64 {
    let d_lat = (to.0 - from.0).to_radians();
    let d_lon = (to.1 - from.1).to_radians();
    let a = (d_lat / 2.0).sin().powi(2)
        + from.0.to_radians().cos() * to.0.to_radians().cos() * (d_lon / 2.0).sin().powi(2);
    6_371_000.0 * 2.0 * a.sqrt().atan2((1.0 - a).sqrt())
}

#[derive(Clone)]
struct Place {
    id: String,
    at: (f64, f64),
    location_type: u32,
}

/// Adds an elevator pathway from the nearest entrance to the nearest platform of each lift's
/// station. Returns the pathway rows, and appends to `stops` the entrances that had to be made.
fn elevator_pathways(stops: &mut Table, elevators: &[Value]) -> Vec<Vec<String>> {
    let id = stops.column("stop_id");
    let (lat, lon) = (stops.column("stop_lat"), stops.column("stop_lon"));
    let (kind, parent) = (stops.column("location_type"), stops.column("parent_station"));
    let mut stations: HashMap<String, Vec<Place>> = HashMap::new();
    for row in &stops.rows {
        let fields = parse_csv_line(row);
        let (Ok(latitude), Ok(longitude)) = (field(&fields, lat).parse(), field(&fields, lon).parse()) else {
            continue;
        };
        let stop_id = field(&fields, id);
        let station = Some(field(&fields, parent)).filter(|p| !p.is_empty()).unwrap_or(stop_id);
        stations.entry(station.to_owned()).or_default().push(Place {
            id: stop_id.to_owned(),
            at: (latitude, longitude),
            location_type: field(&fields, kind).parse().unwrap_or(0),
        });
    }

    let mut pathways: Vec<Vec<String>> = Vec::new();
    let mut used_ids = HashSet::new();
    let mut used_pairs = HashSet::new();
    let mut created = HashSet::new();
    for elevator in elevators {
        let lift: String = text_of(elevator, "liftid")
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' })
            .collect();
        let zone = text_of(elevator, "zdcid");
        let coordinate = |name: &str| {
            let value = elevator.pointer(&format!("/centroidzdc/{name}"))?;
            value.as_f64().or_else(|| value.as_str()?.parse().ok())
        };
        let (Some(latitude), Some(longitude)) = (coordinate("lat"), coordinate("lon")) else {
            continue;
        };
        let station = format!("IDFM:{zone}");
        let Some(places) = stations.get_mut(&station).filter(|_| !lift.trim().is_empty() && !zone.trim().is_empty())
        else {
            continue;
        };
        let at = (latitude, longitude);
        let nearest = |location_type: u32| {
            places
                .iter()
                .filter(|p| p.location_type == location_type)
                .min_by(|a, b| haversine(at, a.at).total_cmp(&haversine(at, b.at)))
                .cloned()
        };
        let Some(platform) = nearest(0) else {
            continue;
        };
        let entrance = nearest(2).unwrap_or_else(|| {
            let entrance = Place { id: format!("IDFM:elevator:{lift}"), at, location_type: 2 };
            if created.insert(entrance.id.clone()) {
                stops.rows.push(stops.row(&[
                    ("stop_id", &entrance.id), ("stop_name", "Ascenseur"),
                    ("stop_lat", &format!("{latitude:.8}")), ("stop_lon", &format!("{longitude:.8}")),
                    ("location_type", "2"), ("parent_station", &station),
                    ("stop_timezone", "Europe/Paris"), ("wheelchair_boarding", "1"),
                ]));
                places.push(entrance.clone());
            }
            entrance
        });
        if !used_pairs.insert((entrance.id.clone(), platform.id.clone())) {
            continue;
        }
        let mut pathway_id = format!("elevator_{lift}");
        if used_ids.contains(&pathway_id) {
            pathway_id = format!("{pathway_id}_{}", pathways.len());
        }
        used_ids.insert(pathway_id.clone());
        let length = haversine(entrance.at, platform.at);
        pathways.push(vec![
            pathway_id,
            entrance.id,
            platform.id,
            "5".to_owned(),
            "1".to_owned(),
            format!("{length:.1}"),
            ((length / 0.5).round() as i64).max(30).to_string(),
        ]);
    }
    pathways
}

/// The existing `pathways.txt` completed with the rows whose id it does not have yet.
fn merged_pathways(existing: Option<&str>, added: Vec<Vec<String>>) -> String {
    const HEADER: &str = "pathway_id,from_stop_id,to_stop_id,pathway_mode,is_bidirectional,length,traversal_time";
    let table = existing.and_then(Table::parse).filter(|t| !t.header_line.trim().is_empty());
    let header = table.as_ref().map_or(HEADER, |t| t.header_line.as_str());
    let width = parse_csv_line(header).len();
    let mut rows: Vec<Vec<String>> = table.iter().flat_map(|t| &t.rows).map(|r| parse_csv_line(r)).collect();
    let ids: HashSet<String> = rows.iter().filter_map(|r| r.first().cloned()).collect();
    rows.extend(added.into_iter().filter(|r| !ids.contains(&r[0])));
    let mut text = format!("{header}\n");
    for mut row in rows {
        row.resize(row.len().max(width), String::new());
        text.push_str(&join_csv_line(&row));
        text.push('\n');
    }
    text
}

const FARE_PRODUCTS: &str = "fare_product_id,fare_product_name,amount,currency
ticket_bus_tram,Ticket Bus/Tram,2.05,EUR
ticket_metro_train_rer,Ticket Métro/Train/RER,2.55,EUR
ticket_airport,Ticket Aéroport,14.00,EUR
ticket_free,Gratuit,0.00,EUR
ticket_magical_shuttle,Navette Villages Nature,24.00,EUR
";
const NETWORKS: &str = "network_id,network_name
network_bus_tram,Bus et Tram
network_metro_train_rer,Métro / Train / RER
network_airport_express,Express Aéroport
network_free,Gratuit
network_magical_shuttle,Navette Villages Nature
";
const AREAS: &str = "area_id,area_name
zone_airport,Zone Aéroport
zone_default,Zone Standard
";
const STOP_AREAS: &str = "area_id,stop_id
zone_airport,IDFM:monomodalStopPlace:462398
zone_airport,IDFM:monomodalStopPlace:473364
zone_airport,IDFM:490908
zone_airport,IDFM:490917
";
const FARE_LEG_RULES: &str = "leg_group_id,network_id,from_area_id,to_area_id,fare_product_id,rule_priority
bus_tram,network_bus_tram,,,ticket_bus_tram,0
metro_default,network_metro_train_rer,,,ticket_metro_train_rer,0
metro_from_airport,network_metro_train_rer,zone_airport,,ticket_airport,1
metro_to_airport,network_metro_train_rer,,zone_airport,ticket_airport,1
airport_express,network_airport_express,,,ticket_airport,0
free,network_free,,,ticket_free,0
magical_shuttle,network_magical_shuttle,,,ticket_magical_shuttle,0
";
/// Fare entries replaced or dropped (the legacy v1 files included).
const FARE_ENTRIES: [&str; 8] = [
    "fare_attributes.txt", "fare_rules.txt", "fare_products.txt", "networks.txt",
    "route_networks.txt", "areas.txt", "stop_areas.txt", "fare_leg_rules.txt",
];

fn network_of(short_name: &str, route_type: &str) -> &'static str {
    match short_name {
        "CDG VAL" | "N1" | "N2" => "network_free",
        "Selected" | "Orly" | "CDG" => "network_magical_shuttle",
        "ROISSYBUS" | "ORLYVAL" => "network_airport_express",
        "T1" | "T2" | "T3a" | "T3b" | "T4" | "T5" | "T6" | "T7" | "T8" | "T9" | "T10" => "network_bus_tram",
        _ if route_type == "3" => "network_bus_tram",
        _ => "network_metro_train_rer",
    }
}

/// Applies the display overrides of a few routes and returns `route_networks.txt`.
fn route_networks(routes: &mut Table) -> String {
    let id = routes.column("route_id");
    let short = routes.column("route_short_name");
    let kind = routes.column("route_type");
    let long = routes.column("route_long_name");
    let color = routes.column("route_color");
    let text_color = routes.column("route_text_color");
    let mut result = String::from("route_id,network_id\n");
    for row in &mut routes.rows {
        let mut fields = parse_csv_line(row);
        let short_name = field(&fields, short).to_owned();
        let network = network_of(&short_name, field(&fields, kind));
        result.push_str(&join_csv_line(&[field(&fields, id), network]));
        result.push('\n');

        let (name, colors) = match short_name.as_str() {
            "Selected" => (Some("Villages Nature"), Some(("EB212D", "FFFFFF"))),
            "Orly" => (Some("Orly"), Some(("EB212D", "FFFFFF"))),
            "CDG" => (Some("CDG"), Some(("EB212D", "FFFFFF"))),
            "CDG VAL" => (None, Some(("1857B6", "FFFFFF"))),
            "ORLYVAL" => (None, Some(("2E4D5C", "FFFFFF"))),
            _ => continue,
        };
        let mut set = |column: Option<usize>, value: &str| {
            if let Some(slot) = column.and_then(|i| fields.get_mut(i)) {
                *slot = value.to_owned();
            }
        };
        if let Some(name) = name {
            set(long, name);
        }
        if let Some((background, foreground)) = colors {
            set(color, background);
            set(text_color, foreground);
        }
        *row = join_csv_line(&fields);
    }
    result
}

/// Writes `output` as the enriched form of `input`.
pub fn enrich(input: &Path, output: &Path, netex: &Netex, elevators: &[Value]) -> Result<()> {
    let mut archive = open(input)?;
    let mut stops = read_entry(&mut archive, "stops.txt")?
        .as_deref()
        .and_then(Table::parse)
        .ok_or("stops.txt is missing or empty")?;
    enrich_stops(&mut stops, netex);

    let mut replaced = vec!["stops.txt"];
    let mut added: Vec<(&str, String)> = Vec::new();

    let pathways = elevator_pathways(&mut stops, elevators);
    if !pathways.is_empty() {
        tracing::info!("Adding {} elevator pathway(s)", pathways.len());
        let existing = read_entry(&mut archive, "pathways.txt")?;
        replaced.push("pathways.txt");
        added.push(("pathways.txt", merged_pathways(existing.as_deref(), pathways)));
    }

    match read_entry(&mut archive, "routes.txt")?.as_deref().and_then(Table::parse) {
        Some(mut routes) => {
            let networks = route_networks(&mut routes);
            replaced.push("routes.txt");
            replaced.extend(FARE_ENTRIES);
            added.push(("routes.txt", routes.to_text()));
            added.push(("fare_products.txt", FARE_PRODUCTS.to_owned()));
            added.push(("networks.txt", NETWORKS.to_owned()));
            added.push(("route_networks.txt", networks));
            added.push(("areas.txt", AREAS.to_owned()));
            added.push(("stop_areas.txt", STOP_AREAS.to_owned()));
            added.push(("fare_leg_rules.txt", FARE_LEG_RULES.to_owned()));
        }
        None => tracing::warn!("routes.txt is missing: fares not added"),
    }
    added.push(("stops.txt", stops.to_text()));

    rewrite_zip(input, output, &replaced, |writer| {
        for (name, content) in &added {
            start_entry(writer, name)?;
            writer.write_all(content.as_bytes())?;
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gtfs::fixture::{temp_path, write_zip};
    use serde_json::json;

    const NETEX: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<PublicationDelivery xmlns="http://www.netex.org.uk/netex" xmlns:gml="http://www.opengis.net/gml/3.2">
  <StopPlace id="FR::monomodalStopPlace:900:FR1"><Name>Gare &amp; Cie</Name>
    <ParentSiteRef ref="FR::multimodalStopPlace:500:FR1"/></StopPlace>
  <StopPlace id="FR::multimodalStopPlace:500:FR1"><Name>Pôle</Name>
    <Centroid><Location><gml:pos>700000 6600000</gml:pos></Location></Centroid></StopPlace>
  <Quay id="FR::Quay:101:FR1"><Name>Quai A voie 2</Name><PublicCode>Gare du Nord</PublicCode></Quay>
  <Quay id="FR::Quay:202:FR1"><Name>Nouveau</Name><PublicCode>7B</PublicCode>
    <Centroid><Location><gml:pos>652000 6862000</gml:pos></Location></Centroid>
    <tariffZones><TariffZoneRef ref="FR1:TariffZone:4:LOC"/></tariffZones>
    <ParentZoneRef ref="FR::monomodalStopPlace:900:FR1"/></Quay>
</PublicationDelivery>"#;

    fn entry(path: &Path, name: &str) -> String {
        read_entry(&mut open(path).unwrap(), name).unwrap().unwrap_or_default()
    }

    #[test]
    fn lambert_origin_converts_to_its_geographic_origin() {
        let (lat, lon) = lambert93_to_wgs84(700_000.0, 6_600_000.0);
        assert!((lat - 46.5).abs() < 1e-7 && (lon - 3.0).abs() < 1e-7, "{lat} {lon}");
    }

    #[test]
    fn platform_codes_prefer_the_public_code_unless_it_is_a_name() {
        let netex = parse_netex(NETEX.as_bytes()).unwrap();
        assert_eq!(platform_code(netex.quay("101").unwrap()), "2");
        assert_eq!(platform_code(netex.quay("202").unwrap()), "7B");
        assert_eq!(netex.stop_places["900"].name, "Gare & Cie");
        assert_eq!(netex.stop_places["900"].parent_site, "500");
    }

    #[test]
    fn the_archive_gains_platforms_missing_quays_pathways_and_fares() {
        let input = write_zip(&[
            ("stops.txt", "stop_id,stop_name,stop_lat,stop_lon,zone_id,location_type,parent_station\n\
                IDFM:101,A,48.85,2.35,,0,IDFM:S1\n"),
            ("routes.txt", "route_id,route_short_name,route_long_name,route_type,route_color,route_text_color\n\
                R1,CDG VAL,x,0,000000,000000\nR2,42,y,3,,\nR3,A,z,2,,\n"),
            ("fare_rules.txt", "old\n"),
            ("agency.txt", "agency_id\n1\n"),
        ]);
        let output = temp_path("enriched.zip");
        let netex = parse_netex(NETEX.as_bytes()).unwrap();
        let lift = json!({"liftid": "L 1", "zdcid": "S1", "centroidzdc": {"lat": 48.851, "lon": 2.35}});
        enrich(&input, &output, &netex, &[lift]).unwrap();

        let stops = entry(&output, "stops.txt");
        assert!(stops.starts_with("stop_id,stop_name,stop_lat,stop_lon,zone_id,location_type,parent_station,platform_code\n"));
        assert!(stops.contains("IDFM:101,A,48.85,2.35,,0,IDFM:S1\n"), "a short row is left alone: {stops}");
        assert!(stops.contains("IDFM:500,Pôle,46.5000000,3.0000000,,1,,"), "{stops}");
        assert!(stops.lines().any(|l| l.starts_with("IDFM:202,Nouveau,") && l.ends_with(",4,0,IDFM:500,7B")), "{stops}");
        assert!(stops.contains("IDFM:elevator:L_1,Ascenseur,48.85100000,2.35000000,,2,IDFM:S1,"), "{stops}");
        assert!(entry(&output, "pathways.txt").contains("elevator_L_1,IDFM:elevator:L_1,IDFM:101,5,1,111.2,222"));
        assert!(entry(&output, "routes.txt").contains("R1,CDG VAL,x,0,1857B6,FFFFFF"));
        assert_eq!(
            entry(&output, "route_networks.txt"),
            "route_id,network_id\nR1,network_free\nR2,network_bus_tram\nR3,network_metro_train_rer\n"
        );
        assert_eq!(entry(&output, "fare_rules.txt"), "");
        assert_eq!(entry(&output, "agency.txt"), "agency_id\n1\n");
        std::fs::remove_file(input).unwrap();
        std::fs::remove_file(output).unwrap();
    }
}
