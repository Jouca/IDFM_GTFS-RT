//! Real GPS positions published by a few small networks, fetched only while someone looks.

use std::io::Read;
use std::sync::Mutex;
use std::time::Duration;

use prost::Message;
use serde_json::{json, Value};

use super::lock;
use crate::pb::FeedMessage;
use crate::util::{http_get, now_epoch};

const SOURCES: [(&str, &str); 7] = [
    ("GPSO", "https://zenbus.net/gtfs/rt/poll.proto?dataset=gpso-rt"),
    ("Paris-Saclay", "https://zenbus.net/gtfs/rt/poll.proto?dataset=caee"),
    ("Clichy", "https://api.pysae.com/api/v4/groups/clichy/gtfs-rt"),
    ("Houilles", "https://api.pysae.com/api/v4/groups/keolis-ph48/gtfs-rt"),
    ("Seine-Oise Est", "https://api.pysae.com/api/v4/groups/keolis-seine-oise-est-8Bw7/gtfs-rt"),
    ("Vallée Sud", "https://api.pysae.com/api/v4/groups/Transdev-Cr92/gtfs-rt"),
    ("CDG Express", "https://proxy.transport.data.gouv.fr/resource/cdg-express-gtfs-rt-vehicle-position"),
];
const KEPT_FOR: i64 = 30;
/// Positions older than this are no longer where the vehicle is.
const MAX_AGE: i64 = 600;

#[derive(Default)]
pub struct Gps(Mutex<(i64, Value)>);

fn fetch(network: &str, url: &str, now: i64) -> crate::util::Result<Vec<Value>> {
    let mut body = Vec::new();
    http_get(url, &[], Duration::from_secs(3), Duration::from_secs(6))?.take(8 << 20).read_to_end(&mut body)?;
    let message = FeedMessage::decode(body.as_slice())?;
    Ok(message
        .entity
        .iter()
        .filter_map(|e| {
            let vehicle = e.vehicle.as_ref()?;
            let position = vehicle.position.as_ref()?;
            let at = vehicle.timestamp.map_or(now, |t| t as i64);
            let label = vehicle.vehicle.as_ref().and_then(|v| v.label.clone().or_else(|| v.id.clone()));
            let line = vehicle.trip.as_ref().and_then(|t| t.route_id.clone());
            (now - at <= MAX_AGE).then(|| {
                json!({
                    "network": network, "label": label, "route": line, "at": at,
                    "lat": position.latitude, "lon": position.longitude,
                })
            })
        })
        .collect())
}

impl Gps {
    /// Slow on a cold cache: call off the runtime.
    pub fn read(&self) -> Value {
        let mut cache = lock(&self.0);
        let now = now_epoch();
        if now - cache.0 < KEPT_FOR {
            return cache.1.clone();
        }
        let results: Vec<_> = std::thread::scope(|scope| {
            let jobs: Vec<_> = SOURCES.iter().map(|&(n, url)| (n, scope.spawn(move || fetch(n, url, now)))).collect();
            jobs.into_iter()
                .map(|(n, job)| (n, job.join().unwrap_or_else(|_| Err("panic".into()))))
                .collect()
        });
        let mut vehicles = Vec::new();
        let mut networks = Vec::new();
        for (network, result) in results {
            match result {
                Ok(list) => {
                    networks.push(json!({ "name": network, "count": list.len(), "error": null }));
                    vehicles.extend(list);
                }
                Err(error) => networks.push(json!({ "name": network, "count": 0, "error": error.to_string() })),
            }
        }
        *cache = (now, json!({ "vehicles": vehicles, "networks": networks }));
        cache.1.clone()
    }
}
