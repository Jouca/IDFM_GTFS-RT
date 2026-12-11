//! Counts what two TripUpdate feeds contain, and compares the platform assignments of the stops
//! they both predict, which does not depend on when each feed was captured.
//!
//! `cargo run --release --example feed_stats -- before.pb after.pb`

use std::collections::HashMap;

use idfm_gtfs_rt::pb::trip_update::stop_time_update::ScheduleRelationship;
use idfm_gtfs_rt::pb::trip_update::StopTimeUpdate;
use idfm_gtfs_rt::pb::FeedMessage;
use prost::Message;

/// `(trip_id, start_date, stop_sequence)`.
type Key = (String, String, u32);

fn quay(update: &StopTimeUpdate) -> Option<&str> {
    update.stop_time_properties.as_ref()?.assigned_stop_id.as_deref()
}

fn percent(part: usize, whole: usize) -> f64 {
    100.0 * part as f64 / whole.max(1) as f64
}

/// Prints the counts of a feed and returns its upcoming stops with their quay.
fn describe(path: &str) -> Result<HashMap<Key, Option<String>>, Box<dyn std::error::Error>> {
    let feed = FeedMessage::decode(std::fs::read(path)?.as_slice())?;
    let now = feed.header.timestamp.unwrap_or(0) as i64;
    let mut upcoming = HashMap::new();
    let (mut total, mut skipped, mut assigned, mut past, mut past_assigned, mut ahead_assigned) = (0, 0, 0, 0, 0, 0);
    for update in feed.entity.iter().filter_map(|e| e.trip_update.as_ref()) {
        for stop in &update.stop_time_update {
            total += 1;
            let has_quay = quay(stop).is_some();
            assigned += usize::from(has_quay);
            if stop.schedule_relationship() == ScheduleRelationship::Skipped {
                skipped += 1;
                continue;
            }
            let time = stop.departure.as_ref().or(stop.arrival.as_ref()).and_then(|e| e.time).unwrap_or(0);
            if time < now {
                past += 1;
                past_assigned += usize::from(has_quay);
                continue;
            }
            ahead_assigned += usize::from(has_quay);
            let key = (
                update.trip.trip_id().to_owned(),
                update.trip.start_date().to_owned(),
                stop.stop_sequence(),
            );
            upcoming.insert(key, quay(stop).map(str::to_owned));
        }
    }
    println!("{path}");
    println!("  header timestamp   {now}");
    println!("  entities           {}", feed.entity.len());
    println!("  stop_time_updates  {total} ({skipped} SKIPPED)");
    println!("  with a quay        {assigned} ({:.1} %)", percent(assigned, total));
    println!("  past stops         {past}, {:.1} % with a quay", percent(past_assigned, past));
    println!("  upcoming stops     {}, {:.1} % with a quay", upcoming.len(), percent(ahead_assigned, upcoming.len()));
    Ok(upcoming)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let paths: Vec<String> = std::env::args().skip(1).collect();
    let [first, second] = paths.as_slice() else {
        return Err("usage: feed_stats <first.pb> <second.pb>".into());
    };
    let before = describe(first)?;
    let after = describe(second)?;

    let (mut common, mut both, mut lost, mut gained, mut changed) = (0, 0, 0, 0, 0);
    let mut examples = Vec::new();
    for (key, old) in &before {
        let Some(new) = after.get(key) else {
            continue;
        };
        common += 1;
        match (old, new) {
            (Some(old), Some(new)) => {
                both += 1;
                changed += usize::from(old != new);
            }
            (Some(old), None) => {
                lost += 1;
                if examples.len() < 10 {
                    examples.push(format!("{} {} seq {}: {old}", key.0, key.1, key.2));
                }
            }
            (None, Some(_)) => gained += 1,
            (None, None) => {}
        }
    }
    println!("Upcoming stops present in both feeds: {common}");
    println!("  quay in both       {both} ({changed} of them with a different quay)");
    println!("  only in the first  {lost}");
    println!("  only in the second {gained}");
    for example in examples {
        println!("    lost: {example}");
    }
    Ok(())
}
