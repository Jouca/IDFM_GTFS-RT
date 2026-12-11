//! Settings from the environment, completed by a `.env` file.

use std::path::Path;
use std::time::Duration;

use crate::trips::DEFAULT_MAX_DELAY_MINUTES;

const GTFS_URL: &str = "https://data.iledefrance-mobilites.fr/explore/dataset/offre-horaires-tc-gtfs-idfm/files/a925e164271e4bca93433756d6a340d1/download/";
const SIRI_URL: &str = "https://prim.iledefrance-mobilites.fr/marketplace/estimated-timetable?LineRef=ALL";
const ALERTS_URL: &str = "https://prim.iledefrance-mobilites.fr/marketplace/disruptions_bulk/disruptions/v2";
const ELEVATORS_URL: &str = "https://data.iledefrance-mobilites.fr/api/explore/v2.1/catalog/datasets/etat-des-ascenseurs/exports/json";
const NETEX_URL: &str = "https://prim.iledefrance-mobilites.fr/marketplace/icar/getData?method=getAll&GeneralGroupOfEntities=true&multimodalStopPlace=true&monomodalStopPlace=true&Quay_FR1=true&Quay_LOC=true&StopPlaceEntrance=true&destinations=true";

#[derive(Clone, Debug)]
pub struct Config {
    pub port: u16,
    pub api_key: Option<String>,
    pub ods_token: Option<String>,
    pub gtfs_url: String,
    pub siri_url: String,
    pub alerts_url: String,
    pub elevators_url: String,
    pub netex_url: String,
    /// One PRIM call per trips cycle; the account quota is 1500 requests a day.
    pub trips_interval: Duration,
    pub alerts_interval: Duration,
    pub max_delay_minutes: i64,
    /// Write `entities_trips.json` next to the feed.
    pub debug_dump: bool,
    /// Expose the debug endpoints.
    pub debug: bool,
}

impl Config {
    /// Adds `.env` (working directory, else `/app`) to the environment, which wins.
    pub fn load_env_file() {
        if dotenvy::from_path(".env").is_err() {
            let _ = dotenvy::from_path(Path::new("/app/.env"));
        }
    }

    pub fn load() -> Config {
        Config::from_lookup(|name| std::env::var(name).ok())
    }

    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Config {
        let text = |name: &str| lookup(name).map(|v| v.trim().to_owned()).filter(|v| !v.is_empty());
        let or = |name: &str, default: &str| text(name).unwrap_or_else(|| default.to_owned());
        let number = |name: &str, default: u64| match text(name) {
            None => default,
            Some(value) => value.parse().ok().filter(|&n| n > 0).unwrap_or_else(|| {
                tracing::warn!("Ignoring invalid {name}={value}, using {default}");
                default
            }),
        };
        Config {
            port: u16::try_from(number("SERVER_PORT", 8507)).unwrap_or(8507),
            api_key: text("API_KEY"),
            ods_token: text("ODS_TOKEN"),
            gtfs_url: or("GTFS_URL", GTFS_URL),
            siri_url: or("SIRI_URL", SIRI_URL),
            alerts_url: or("ALERTS_URL", ALERTS_URL),
            elevators_url: or("ELEVATORS_URL", ELEVATORS_URL),
            netex_url: or("NETEX_URL", NETEX_URL),
            trips_interval: Duration::from_millis(number("GTFSRT_TRIPS_INTERVAL_MS", 90_000)),
            alerts_interval: Duration::from_millis(number("GTFSRT_ALERTS_INTERVAL_MS", 30_000)),
            max_delay_minutes: number("GTFSRT_PLAUSIBILITY_MAX_DELAY_MINUTES", DEFAULT_MAX_DELAY_MINUTES as u64) as i64,
            debug_dump: text("GTFSRT_DEBUG_DUMP").is_some_and(|v| v.eq_ignore_ascii_case("true")),
            debug: text("SPRING_PROFILES_ACTIVE").is_some_and(|v| v.split(',').any(|p| p.trim() == "debug")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_apply_to_missing_or_invalid_values() {
        let config = Config::from_lookup(|name| match name {
            "SERVER_PORT" => Some("9000".into()),
            "GTFSRT_TRIPS_INTERVAL_MS" => Some("soon".into()),
            "GTFS_URL" => Some(String::new()),
            "SPRING_PROFILES_ACTIVE" => Some("prod,debug".into()),
            _ => None,
        });
        assert_eq!(config.port, 9000);
        assert_eq!(config.trips_interval, Duration::from_secs(90));
        assert_eq!(config.gtfs_url, GTFS_URL);
        assert!(config.debug);
        assert!(config.api_key.is_none());
    }
}
