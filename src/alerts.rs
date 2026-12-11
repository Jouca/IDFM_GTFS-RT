//! Service alerts from IDFM disruptions and elevator outages, and the stop closures they imply.

use std::collections::HashMap;
use std::sync::LazyLock;

use chrono::NaiveDateTime;
use regex::Regex;
use serde_json::Value;

use crate::pb::{alert, feed_header, translated_string, Alert, EntitySelector, FeedEntity, FeedHeader, FeedMessage, TimeRange, TranslatedString};
use crate::util::paris_local_epoch;

/// A time span in epoch seconds, bounds included.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    pub start: i64,
    pub end: i64,
}

impl Window {
    pub fn contains(&self, time: i64) -> bool {
        time >= self.start && time <= self.end
    }
}

/// "No service between `from` and `to`", as parent station ids.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Section {
    pub from: String,
    pub to: String,
}

/// What a blocking disruption closes on one route.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StopClosure {
    pub disruption_id: String,
    pub route_id: String,
    pub stop_ids: Vec<String>,
    pub sections: Vec<Section>,
    pub windows: Vec<Window>,
    pub entire_route: bool,
    /// The wording says the traffic is interrupted: vehicles cannot pass the section.
    pub no_through_traffic: bool,
}

struct RouteImpact {
    route_id: String,
    line_impacted: bool,
    stop_ids: Vec<String>,
    sections: Vec<Section>,
    line_names: Vec<String>,
}

static SINGLE_LINE_TITLE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^(?:Bus|Tram|Métro|Metro|Noctilien)\s+(\S+)\s*:").unwrap());

fn array<'a>(node: &'a Value, field: &str) -> &'a [Value] {
    node.get(field).and_then(Value::as_array).map_or(&[], Vec::as_slice)
}

fn string(node: &Value, field: &str) -> Option<String> {
    match node.get(field)? {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

/// `line:IDFM:C01` → `IDFM:C01`.
fn strip_namespace(id: &str) -> String {
    id.split_once(':').map_or("", |(_, rest)| rest).trim_end_matches(':').replace('"', "")
}

fn application_periods(disruption: &Value) -> Vec<Window> {
    let epoch = |period: &Value, field: &str| {
        let text = period.get(field)?.as_str()?;
        NaiveDateTime::parse_from_str(text, "%Y%m%dT%H%M%S").ok().map(paris_local_epoch)
    };
    array(disruption, "applicationPeriods")
        .iter()
        .filter_map(|p| Some(Window { start: epoch(p, "begin")?, end: epoch(p, "end")? }))
        .collect()
}

/// Disruptions with an id and application periods, in payload order, the last of a repeated id winning.
fn disruptions(data: &Value) -> Vec<(String, &Value)> {
    let mut result: Vec<(String, &Value)> = Vec::new();
    let mut index = HashMap::new();
    for disruption in array(data, "disruptions") {
        let Some(id) = string(disruption, "id").filter(|_| disruption.get("applicationPeriods").is_some()) else {
            tracing::warn!("Skipping disruption due to missing mandatory fields: id or applicationPeriods");
            continue;
        };
        match index.get(&id) {
            Some(&i) => result[i] = (id, disruption),
            None => {
                index.insert(id.clone(), result.len());
                result.push((id, disruption));
            }
        }
    }
    result
}

/// For each line, the impacted objects of each disruption id.
struct Lines<'a> {
    lines: Vec<&'a Value>,
    by_disruption: HashMap<&'a str, Vec<usize>>,
}

impl<'a> Lines<'a> {
    fn new(data: &'a Value) -> Self {
        let lines: Vec<&Value> = array(data, "lines").iter().collect();
        let mut by_disruption: HashMap<&str, Vec<usize>> = HashMap::new();
        for (index, line) in lines.iter().enumerate() {
            let ids = array(line, "impactedObjects").iter().flat_map(|o| array(o, "disruptionIds"));
            for id in ids.filter_map(Value::as_str) {
                let entry = by_disruption.entry(id).or_default();
                if entry.last() != Some(&index) {
                    entry.push(index);
                }
            }
        }
        Lines { lines, by_disruption }
    }

    fn impacts(&self, disruption_id: &str, disruption: &Value) -> Vec<RouteImpact> {
        // Lines named by the sections only are impacted too
        let sections = array(disruption, "impactedSections");
        let mut candidates: Vec<usize> = self.by_disruption.get(disruption_id).cloned().unwrap_or_default();
        for section in sections {
            let Some(line_id) = section.get("lineId").and_then(Value::as_str) else {
                continue;
            };
            let route = strip_namespace(line_id);
            for (index, line) in self.lines.iter().enumerate() {
                if line.get("id").and_then(Value::as_str).is_some_and(|id| strip_namespace(id) == route) {
                    candidates.push(index);
                }
            }
        }
        candidates.sort_unstable();
        candidates.dedup();

        candidates
            .into_iter()
            .filter_map(|index| {
                let line = self.lines[index];
                let route_id = strip_namespace(line.get("id")?.as_str()?);
                let mut line_impacted = false;
                let mut stop_ids = Vec::new();
                let concerned = array(line, "impactedObjects").iter().filter(|o| {
                    array(o, "disruptionIds").iter().any(|id| id.as_str() == Some(disruption_id))
                });
                for object in concerned {
                    match object.get("type").and_then(Value::as_str) {
                        Some("line") => line_impacted = true,
                        Some("stop_point" | "stop_area") => {
                            if let Some(id) = object.get("id").and_then(Value::as_str) {
                                stop_ids.push(strip_namespace(id));
                            }
                        }
                        _ => {}
                    }
                }
                let sections: Vec<Section> = sections
                    .iter()
                    .filter_map(|s| {
                        if strip_namespace(s.get("lineId")?.as_str()?) != route_id {
                            return None;
                        }
                        Some(Section {
                            from: strip_namespace(s.pointer("/from/id")?.as_str()?),
                            to: strip_namespace(s.pointer("/to/id")?.as_str()?),
                        })
                    })
                    .collect();
                (line_impacted || !stop_ids.is_empty() || !sections.is_empty()).then(|| RouteImpact {
                    route_id,
                    line_impacted,
                    stop_ids,
                    sections,
                    line_names: ["name", "shortName"].iter().filter_map(|f| string(line, f)).collect(),
                })
            })
            .collect()
    }
}

/// A title such as "Bus 12 : ..." naming a line other than the impacted one.
fn title_designates_another_line(title: &str, impact: &RouteImpact) -> bool {
    if impact.line_impacted {
        return false;
    }
    let Some(designated) = SINGLE_LINE_TITLE.captures(title.trim()).and_then(|c| c.get(1)) else {
        return false;
    };
    let designated = designated.as_str().to_lowercase();
    !impact.line_names.iter().any(|n| n.to_lowercase() == designated)
}

fn effect(severity: Option<&str>) -> alert::Effect {
    match severity {
        Some("BLOQUANTE") => alert::Effect::NoService,
        Some("PERTURBEE") => alert::Effect::ReducedService,
        Some("INFORMATION") => alert::Effect::NoEffect,
        _ => alert::Effect::UnknownEffect,
    }
}

fn severity_level(severity: Option<&str>) -> alert::SeverityLevel {
    match severity {
        Some("BLOQUANTE") => alert::SeverityLevel::Severe,
        Some("PERTURBEE") => alert::SeverityLevel::Warning,
        Some("INFORMATION") => alert::SeverityLevel::Info,
        _ => alert::SeverityLevel::UnknownSeverity,
    }
}

fn cause(cause: Option<&str>) -> alert::Cause {
    match cause {
        Some("TRAVAUX") => alert::Cause::Construction,
        Some("PERTURBATION") => alert::Cause::TechnicalProblem,
        _ => alert::Cause::UnknownCause,
    }
}

fn french(text: String) -> TranslatedString {
    TranslatedString {
        translation: vec![translated_string::Translation {
            text,
            language: Some("fr".to_owned()),
        }],
    }
}

fn time_range(start: i64, end: Option<i64>) -> TimeRange {
    TimeRange {
        start: Some(start as u64),
        end: end.map(|e| e as u64),
    }
}

#[allow(deprecated)] // `active_period` is what consumers of this feed read
fn disruption_alert(id: &str, disruption: &Value, lines: &Lines) -> Alert {
    let impacts = lines.impacts(id, disruption);
    let mut result = Alert {
        active_period: application_periods(disruption)
            .iter()
            .map(|w| time_range(w.start, Some(w.end)))
            .collect(),
        description_text: Some(french(string(disruption, "message").unwrap_or_default())),
        header_text: string(disruption, "title").map(french),
        ..Default::default()
    };
    for impact in &impacts {
        let route = |stop_id: Option<String>| EntitySelector {
            route_id: Some(impact.route_id.clone()),
            stop_id,
            ..Default::default()
        };
        if !impact.sections.is_empty() || impact.stop_ids.is_empty() {
            result.informed_entity.push(route(None));
        } else {
            result.informed_entity.extend(impact.stop_ids.iter().map(|s| route(Some(s.clone()))));
        }
    }
    let severity = string(disruption, "severity");
    let mut effect = effect(severity.as_deref());
    if effect == alert::Effect::NoService && impacts.iter().any(|i| !i.sections.is_empty()) {
        effect = alert::Effect::ModifiedService;
    }
    result.set_cause(cause(string(disruption, "cause").as_deref()));
    result.set_effect(effect);
    result.set_severity_level(severity_level(severity.as_deref()));
    result
}

/// Informs about something and has not entirely ended.
#[allow(deprecated)]
fn is_publishable(alert: &Alert, now: i64) -> bool {
    let all_ended = !alert.active_period.is_empty()
        && alert.active_period.iter().all(|p| p.end.is_some_and(|end| (end as i64) < now));
    !alert.informed_entity.is_empty() && !all_ended
}

fn alert_entity(id: String, alert: Alert) -> FeedEntity {
    FeedEntity {
        id,
        alert: Some(alert),
        ..Default::default()
    }
}

/// One alert per station with at least one elevator out of service.
#[allow(deprecated)]
pub fn elevator_alerts(elevators: &[Value], now: i64) -> Vec<FeedEntity> {
    struct Station {
        id: String,
        name: String,
        total: usize,
        down: usize,
    }
    let mut stations: Vec<Station> = Vec::new();
    let mut index: HashMap<String, usize> = HashMap::new();
    for elevator in elevators {
        let Some(id) = string(elevator, "zdcid").filter(|id| !id.trim().is_empty()) else {
            continue;
        };
        let position = *index.entry(id.clone()).or_insert_with(|| {
            stations.push(Station {
                id,
                name: string(elevator, "zdcname").unwrap_or_else(|| "Gare inconnue".to_owned()),
                total: 0,
                down: 0,
            });
            stations.len() - 1
        });
        stations[position].total += 1;
        stations[position].down += usize::from(string(elevator, "liftstatus").as_deref() == Some("notavailable"));
    }
    stations
        .into_iter()
        .filter(|s| s.down > 0)
        .map(|Station { id, name, total, down }| {
            let (header, description) = if down == total {
                (
                    format!("Tous les ascenseurs sont hors service — {name}"),
                    "Tous les ascenseurs de cette station sont actuellement hors service.".to_owned(),
                )
            } else if down == 1 {
                (
                    format!("1 ascenseur hors service — {name}"),
                    format!("1 ascenseur sur {total} est actuellement hors service dans cette station."),
                )
            } else {
                (
                    format!("{down} ascenseurs sur {total} hors service — {name}"),
                    format!("{down} ascenseurs sur {total} sont actuellement hors service dans cette station."),
                )
            };
            let mut result = Alert {
                active_period: vec![time_range(now, None)],
                informed_entity: vec![EntitySelector {
                    stop_id: Some(format!("IDFM:{id}")),
                    ..Default::default()
                }],
                header_text: Some(french(header)),
                description_text: Some(french(description)),
                ..Default::default()
            };
            result.set_cause(alert::Cause::TechnicalProblem);
            result.set_effect(alert::Effect::AccessibilityIssue);
            result.set_severity_level(alert::SeverityLevel::Warning);
            alert_entity(format!("elevator_station_{id}"), result)
        })
        .collect()
}

/// The alerts feed: one entity per disruption, then the elevator outages.
pub fn build_feed(data: &Value, elevators: &[Value], now: i64) -> FeedMessage {
    let lines = Lines::new(data);
    let mut entity: Vec<FeedEntity> = disruptions(data)
        .into_iter()
        .filter_map(|(id, disruption)| {
            let alert = disruption_alert(&id, disruption, &lines);
            is_publishable(&alert, now).then(|| alert_entity(id, alert))
        })
        .collect();
    entity.extend(elevator_alerts(elevators, now));
    let mut header = FeedHeader {
        gtfs_realtime_version: "2.0".to_owned(),
        timestamp: Some(now as u64),
        ..Default::default()
    };
    header.set_incrementality(feed_header::Incrementality::FullDataset);
    FeedMessage { header, entity }
}

/// The closures implied by the blocking disruptions.
pub fn stop_closures(data: &Value) -> Vec<StopClosure> {
    let lines = Lines::new(data);
    let mut closures = Vec::new();
    for (id, disruption) in disruptions(data) {
        // Only "no service" means the stop is skipped
        if effect(string(disruption, "severity").as_deref()) != alert::Effect::NoService {
            continue;
        }
        let windows = application_periods(disruption);
        if windows.is_empty() {
            continue;
        }
        let title = string(disruption, "title").unwrap_or_default();
        let wording = format!("{title} {}", string(disruption, "message").unwrap_or_default());
        let interrupted = wording.to_lowercase().contains("interrompu");
        for impact in lines.impacts(&id, disruption) {
            if title_designates_another_line(&title, &impact) {
                continue;
            }
            let mut closure = StopClosure {
                disruption_id: id.clone(),
                route_id: impact.route_id,
                stop_ids: Vec::new(),
                sections: Vec::new(),
                windows: windows.clone(),
                entire_route: false,
                no_through_traffic: false,
            };
            // Sections are the most reliable: the per-stop list often names merely delayed stops
            if !impact.sections.is_empty() {
                closure.sections = impact.sections;
                closure.no_through_traffic = interrupted;
            } else if !impact.stop_ids.is_empty() {
                closure.stop_ids = impact.stop_ids;
            } else {
                closure.entire_route = true;
            }
            closures.push(closure);
        }
    }
    closures
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use super::*;
    use serde_json::json;

    fn data(severity: &str, title: &str, objects: Value, sections: Value) -> Value {
        json!({
            "disruptions": [{"id": "D1", "cause": "TRAVAUX", "severity": severity, "title": title, "message": "Trafic interrompu",
                "applicationPeriods": [{"begin": "20260713T000000", "end": "20260713T230000"}], "impactedSections": sections}],
            "lines": [{"id": "line:IDFM:C01", "name": "12", "shortName": "12", "impactedObjects": objects}]
        })
    }

    fn object(kind: &str, id: &str) -> Value {
        json!({"type": kind, "id": id, "disruptionIds": ["D1"]})
    }

    fn now() -> i64 {
        crate::util::parse_instant("2026-07-13T10:00:00+02:00").unwrap()
    }

    #[test]
    fn a_disruption_becomes_an_alert_with_its_stops() {
        let data = data("BLOQUANTE", "Arrêt fermé", json!([object("stop_point", "stop_point:IDFM:101")]), json!([]));
        let feed = build_feed(&data, &[], now());
        let alert = feed.entity[0].alert.as_ref().unwrap();
        assert_eq!(feed.entity[0].id, "D1");
        assert_eq!(alert.informed_entity[0].route_id(), "IDFM:C01");
        assert_eq!(alert.informed_entity[0].stop_id(), "IDFM:101");
        assert_eq!(alert.effect(), alert::Effect::NoService);
        assert_eq!(alert.cause(), alert::Cause::Construction);
        assert_eq!(alert.active_period[0].start, Some((now() - 36_000) as u64));
        let closures = stop_closures(&data);
        assert_eq!(closures[0].stop_ids, ["IDFM:101"]);
        assert!(!closures[0].entire_route);
    }

    #[test]
    fn sections_turn_no_service_into_modified_service_and_carry_the_interruption() {
        let sections = json!([{"lineId": "line:IDFM:C01", "from": {"id": "stop_area:IDFM:S1"}, "to": {"id": "stop_area:IDFM:S3"}}]);
        let data = data("BLOQUANTE", "Travaux", json!([]), sections);
        let alert = build_feed(&data, &[], now()).entity[0].alert.clone().unwrap();
        assert_eq!(alert.effect(), alert::Effect::ModifiedService);
        let closures = stop_closures(&data);
        assert_eq!(closures[0].sections, [Section { from: "IDFM:S1".into(), to: "IDFM:S3".into() }]);
        assert!(closures[0].no_through_traffic);
    }

    #[test]
    fn a_line_alone_closes_the_route_and_reduced_service_closes_nothing() {
        let line = json!([object("line", "line:IDFM:C01")]);
        assert!(stop_closures(&data("BLOQUANTE", "x", line.clone(), json!([])))[0].entire_route);
        assert!(stop_closures(&data("PERTURBEE", "x", line, json!([]))).is_empty());
    }

    #[test]
    fn a_title_naming_another_line_closes_nothing_here() {
        let stops = json!([object("stop_point", "stop_point:IDFM:101")]);
        assert!(stop_closures(&data("BLOQUANTE", "Bus 99 : arrêt fermé", stops.clone(), json!([]))).is_empty());
        assert_eq!(stop_closures(&data("BLOQUANTE", "Bus 12 : arrêt fermé", stops, json!([]))).len(), 1);
    }

    #[test]
    fn ended_or_targetless_alerts_are_not_published() {
        let stops = json!([object("stop_point", "stop_point:IDFM:101")]);
        assert!(build_feed(&data("BLOQUANTE", "x", stops, json!([])), &[], now() + 90_000).entity.is_empty());
        assert!(build_feed(&data("BLOQUANTE", "x", json!([]), json!([])), &[], now()).entity.is_empty());
    }

    #[test]
    fn elevator_outages_are_grouped_by_station() {
        let lift = |station: u32, status: &str| json!({"zdcid": station.to_string(), "zdcname": "Gare", "liftstatus": status});
        let entities = elevator_alerts(&[lift(1, "notavailable"), lift(1, "available"), lift(2, "available")], now());
        assert_eq!(entities.len(), 1);
        assert_eq!(entities[0].id, "elevator_station_1");
        let alert = entities[0].alert.as_ref().unwrap();
        assert_eq!(alert.header_text.as_ref().unwrap().translation[0].text, "1 ascenseur hors service — Gare");
        assert_eq!(alert.informed_entity[0].stop_id(), "IDFM:1");
    }
}
