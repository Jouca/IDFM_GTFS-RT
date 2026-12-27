//! Wires everything: the HTTP server, and one thread per periodic job so that none overlaps itself.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use arc_swap::ArcSwapOption;
use chrono::{NaiveDate, NaiveDateTime, TimeZone, Timelike};
use prost::Message;
use serde_json::Value;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;

use crate::alerts::{self, StopClosure};
use crate::cached::Cached;
use crate::config::Config;
use crate::gtfs::fetch::{self, DataDir};
use crate::gtfs::{enrich, Gtfs};
use crate::http::{self, Files, ALERTS_FEED, TRIPS_FEED};
use crate::json::Node;
use crate::monitor;
use crate::trips::{self, siri, Generator};
use crate::util::{http_get, now_epoch, write_atomically, Result};

const BETA_FEED: &str = "gtfs-rt-trips-idfm-beta.pb";
const ALERTS_DATA: &str = "alerts_data.json";
/// Local hours at which the static feed is checked again.
const REFRESH_HOURS: [u32; 4] = [3, 8, 13, 17];

/// The static feed in use, replaced as a whole when a new one is ready.
type Store = Arc<ArcSwapOption<Gtfs>>;

/// The alerts job: disruptions plus elevator outages.
pub struct AlertsJob {
    config: Config,
    work: PathBuf,
    elevators: Cached<Arc<Vec<Value>>>,
}

impl AlertsJob {
    pub fn new(config: Config, work: PathBuf) -> Self {
        AlertsJob {
            config,
            work,
            elevators: Cached::new(Duration::from_secs(180), Duration::from_secs(3600)),
        }
    }

    pub fn run(&mut self) -> Result<()> {
        let mut headers = vec![("Accept", "application/json")];
        if let Some(key) = &self.config.api_key {
            headers.push(("apiKey", key));
        }
        let (data, body) = monitor::upstream("disruptions", || {
            let mut body = Vec::new();
            std::io::copy(
                &mut http_get(&self.config.alerts_url, &headers, Duration::from_secs(10), Duration::from_secs(60))?,
                &mut body,
            )?;
            Ok((serde_json::from_slice::<Value>(&body)?, body))
        })?;
        write_atomically(&self.work.join(ALERTS_DATA), &body)?;

        let elevators = self
            .elevators
            .get(Instant::now(), || {
                monitor::upstream("elevators", || enrich::fetch_elevators(&self.config)).map(Arc::new)
            })
            .unwrap_or_else(|e| {
                tracing::warn!("Elevator alerts unavailable: {e}");
                Arc::default()
            });
        let feed = alerts::build_feed(&data, &elevators, now_epoch());
        write_atomically(&self.work.join(ALERTS_FEED), &feed.encode_to_vec())?;
        tracing::info!("[Alerts] {} entities published", feed.entity.len());
        Ok(())
    }
}

/// The closures of the last disruptions fetched, none before the first success.
fn active_closures(work: &Path) -> Vec<StopClosure> {
    std::fs::read(work.join(ALERTS_DATA))
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .map_or_else(Vec::new, |data| alerts::stop_closures(&data))
}

/// The SIRI payload, and the bytes it was read from.
fn fetch_siri(config: &Config) -> Result<(Node, Vec<u8>)> {
    let mut headers = vec![("Accept", "application/json")];
    if let Some(key) = &config.api_key {
        headers.push(("apiKey", key));
    }
    monitor::upstream("siri", || {
        let mut body = Vec::new();
        std::io::copy(
            &mut http_get(&config.siri_url, &headers, Duration::from_secs(5), Duration::from_secs(20))?,
            &mut body,
        )?;
        Ok((serde_json::from_slice(&body)?, body))
    })
}

/// The trip updates job.
pub struct TripsJob {
    config: Config,
    work: PathBuf,
    generator: Generator,
}

impl TripsJob {
    pub fn new(config: Config, work: PathBuf) -> Self {
        let mut generator = Generator::new(config.max_delay_minutes);
        generator.keep_debug = config.debug_dump;
        TripsJob { config, work, generator }
    }

    pub fn run(&mut self, gtfs: &Gtfs) -> Result<()> {
        if !gtfs.has_object_codes() {
            tracing::warn!("[Trips] object codes missing from the GTFS, cycle skipped");
            return Ok(());
        }
        let started = Instant::now();
        let mut raw = Vec::new();
        let fetched = fetch_siri(&self.config).map(|(payload, body)| {
            raw = body;
            payload
        });
        if let Err(error) = &fetched {
            tracing::error!("[Trips] SIRI fetch failed: {error}");
        }
        let closures = active_closures(&self.work);
        let Some((payload, feeds, degraded)) = self.generator.cycle(gtfs, fetched, &closures, now_epoch())? else {
            return Ok(());
        };
        if !degraded {
            write_atomically(&self.work.join("sirilite_data.json"), &raw)?;
        }
        write_atomically(&self.work.join(BETA_FEED), &feeds.beta.encode_to_vec())?;
        write_atomically(&self.work.join(TRIPS_FEED), &feeds.main.encode_to_vec())?;
        if self.config.debug_dump {
            write_atomically(&self.work.join("entities_trips.json"), &serde_json::to_vec(&feeds.debug)?)?;
        }
        let journeys = siri::journeys(&payload).len();
        tracing::info!(
            "{}",
            trips::cycle_summary(journeys, &feeds.main, degraded, started.elapsed().as_millis())
        );
        Ok(())
    }
}

/// Runs a job, logging an error or a panic so that the next run still happens.
fn guarded(name: &'static str, job: impl FnOnce() -> Result<()>) -> bool {
    let started = Instant::now();
    let (usable, error) = match catch_unwind(AssertUnwindSafe(job)) {
        Ok(Ok(())) => (true, None),
        Ok(Err(error)) => {
            tracing::error!("{name} failed: {error}");
            (true, Some(error.to_string()))
        }
        Err(_) => {
            tracing::error!("{name} panicked");
            (false, Some("panic".to_owned()))
        }
    };
    monitor::job(name, started, error);
    usable
}

/// Sleeps to the next multiple of `interval` after `*due`, skipping the ticks already missed.
fn wait_next_tick(due: &mut Instant, interval: Duration) {
    *due += interval;
    let now = Instant::now();
    while *due <= now {
        *due += interval;
    }
    thread::sleep(*due - now);
}

/// The first of [`REFRESH_HOURS`] strictly after `now`.
fn next_refresh<Z: TimeZone>(now: &chrono::DateTime<Z>) -> NaiveDateTime {
    let local = now.naive_local();
    let at = |date: NaiveDate, hour| date.and_hms_opt(hour, 0, 0).expect("valid hour");
    REFRESH_HOURS
        .iter()
        .find(|&&hour| hour > local.hour())
        .map_or_else(
            || at(local.date().succ_opt().unwrap_or_else(|| local.date()), REFRESH_HOURS[0]),
            |&hour| at(local.date(), hour),
        )
}

fn refresh_static(config: &Config, dir: &DataDir, store: &Store) {
    guarded("GTFS refresh", || {
        if let Some(gtfs) = fetch::refresh(config, dir, store.load().is_some())? {
            store.store(Some(Arc::new(gtfs)));
        }
        Ok(())
    });
}

fn start_jobs(config: Config, work: PathBuf, dir: DataDir, store: Store) {
    // Set once the alerts have been tried a first time: the trip updates read their closures
    let first_alerts: Arc<OnceLock<()>> = Arc::default();

    let (static_config, static_store) = (config.clone(), store.clone());
    thread::spawn(move || {
        if let Some(gtfs) = dir.load_existing() {
            static_store.store(Some(Arc::new(gtfs)));
        }
        loop {
            refresh_static(&static_config, &dir, &static_store);
            if static_store.load().is_none() {
                // Nothing to work with yet: do not wait for the next scheduled hour
                thread::sleep(Duration::from_secs(300));
                continue;
            }
            let now = chrono::Local::now();
            let wait = (next_refresh(&now) - now.naive_local()).to_std().unwrap_or(Duration::from_secs(3600));
            thread::sleep(wait);
        }
    });

    let (alerts_config, alerts_work, alerts_done) = (config.clone(), work.clone(), first_alerts.clone());
    thread::spawn(move || {
        let mut job = AlertsJob::new(alerts_config.clone(), alerts_work.clone());
        let mut due = Instant::now();
        loop {
            if !guarded("Alerts generation", || job.run()) {
                job = AlertsJob::new(alerts_config.clone(), alerts_work.clone());
            }
            let _ = alerts_done.set(());
            wait_next_tick(&mut due, alerts_config.alerts_interval);
        }
    });

    thread::spawn(move || {
        first_alerts.wait();
        let gtfs = loop {
            match store.load_full() {
                Some(gtfs) => break gtfs,
                None => thread::sleep(Duration::from_secs(1)),
            }
        };
        let mut job = TripsJob::new(config.clone(), work.clone());
        let mut run = |gtfs: &Gtfs| {
            if !guarded("Trip updates generation", || job.run(gtfs)) {
                job = TripsJob::new(config.clone(), work.clone());
            }
        };
        let mut due = Instant::now();
        run(&gtfs);
        drop(gtfs); // keeping it would hold a replaced feed in memory
        loop {
            wait_next_tick(&mut due, config.trips_interval);
            if let Some(gtfs) = store.load_full() {
                run(&gtfs);
            }
        }
    });
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

pub fn run() -> std::result::Result<(), Box<dyn std::error::Error>> {
    Config::load_env_file(); // before the logger, which reads RUST_LOG
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer().with_target(false).with_ansi(false))
        .with(monitor::LogLayer)
        .init();
    let config = Config::load();
    if config.api_key.is_none() {
        tracing::warn!("API_KEY is not set: PRIM will refuse SIRI, disruptions and NeTEx requests");
    }
    let dir = DataDir(PathBuf::from("gtfs-data"));
    std::fs::create_dir_all(&dir.0)?;
    let work = PathBuf::from(".");

    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
    runtime.block_on(async {
        let files = Files {
            work: work.clone(),
            enriched_gtfs: dir.enriched(),
        };
        let listener = tokio::net::TcpListener::bind(("0.0.0.0", config.port)).await?;
        tracing::info!("Listening on port {}", config.port);
        let router = http::router(files, config.debug);
        let store = Store::default();
        let router = crate::dashboard::attach(router, work.clone(), dir.clone(), store.clone());
        start_jobs(config, work, dir, store);
        axum::serve(listener, router).with_graceful_shutdown(shutdown_signal()).await?;
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn next(hour: u32, minute: u32) -> String {
        let now = chrono::Utc.with_ymd_and_hms(2026, 3, 31, hour, minute, 0).unwrap();
        next_refresh(&now).to_string()
    }

    #[test]
    fn the_static_feed_is_checked_at_fixed_hours() {
        assert_eq!(next(0, 0), "2026-03-31 03:00:00");
        assert_eq!(next(3, 0), "2026-03-31 08:00:00");
        assert_eq!(next(16, 59), "2026-03-31 17:00:00");
        assert_eq!(next(17, 30), "2026-04-01 03:00:00");
    }
}
