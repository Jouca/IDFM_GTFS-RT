//! Downloads the static feed, repairs and enriches it, and loads it.

use std::fs::{self, File};
use std::io::{self, BufReader};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

use super::{enrich, repair, Gtfs};
use crate::config::Config;
use crate::monitor;
use crate::util::{http_get, write_atomically, Result};

/// Bumped whenever the repair or enrichment changes, so that an unchanged source is rebuilt.
const IMPORT_LOGIC_VERSION: u32 = 4;
/// An unchanged source is still rebuilt daily, the NeTEx and elevator data moving on their own.
const MAX_BUILD_AGE: Duration = Duration::from_secs(20 * 3600);

/// The files kept in the data directory.
#[derive(Clone, Debug)]
pub struct DataDir(pub PathBuf);

impl DataDir {
    pub fn source(&self) -> PathBuf {
        self.0.join("IDFM-gtfs.zip")
    }

    pub fn enriched(&self) -> PathBuf {
        self.0.join("IDFM-gtfs-enriched.zip")
    }

    fn fingerprint(&self) -> PathBuf {
        self.0.join("gtfs-source.fingerprint")
    }

    /// The feed left by a previous run, if any is readable.
    pub fn load_existing(&self) -> Option<Gtfs> {
        [self.enriched(), self.source()].iter().filter(|p| p.exists()).find_map(|path| {
            load(path).map_err(|e| tracing::warn!("Could not load {}: {e}", path.display())).ok()
        })
    }
}

fn load(path: &Path) -> Result<Gtfs> {
    let started = Instant::now();
    let gtfs = Gtfs::load(path)?;
    tracing::info!(
        "Loaded {}: {} trips, {} stop times, {} stops in {:.1} s",
        path.display(),
        gtfs.trip_count(),
        gtfs.stop_time_count(),
        gtfs.stop_count(),
        started.elapsed().as_secs_f64()
    );
    Ok(gtfs)
}

fn fingerprint(path: &Path) -> Result<String> {
    let mut hasher = Sha256::new();
    io::copy(&mut BufReader::new(File::open(path)?), &mut hasher)?;
    Ok(format!("{IMPORT_LOGIC_VERSION}:{:x}", hasher.finalize()))
}

fn up_to_date(record: &Path, current: &str) -> bool {
    let recent = fs::metadata(record)
        .and_then(|m| m.modified())
        .is_ok_and(|m| m.elapsed().is_ok_and(|age| age < MAX_BUILD_AGE));
    recent && fs::read_to_string(record).is_ok_and(|r| r.trim() == current)
}

fn download(url: &str, target: &Path) -> Result<()> {
    let part = target.with_extension("zip.download");
    let mut body = http_get(url, &[], Duration::from_secs(30), Duration::from_secs(900))?;
    let result = io::copy(&mut body, &mut File::create(&part)?)
        .map_err(Into::into)
        // A truncated or non-ZIP answer must not replace a good archive
        .and_then(|_| repair::open(&part).map(drop))
        .and_then(|()| Ok(fs::rename(&part, target)?));
    if result.is_err() {
        let _ = fs::remove_file(&part);
    }
    result
}

fn build_enriched(config: &Config, source: &Path, enriched: &Path) -> Result<()> {
    let netex = monitor::upstream("netex", || enrich::fetch_netex(config))?;
    tracing::info!("Fetched {} quays from NeTEx", netex.quay_count());
    let elevators = monitor::upstream("elevators", || enrich::fetch_elevators(config)).unwrap_or_else(|e| {
        tracing::warn!("Elevator data unavailable, no pathways added: {e}");
        Vec::new()
    });
    enrich::enrich(source, enriched, &netex, &elevators)
}

/// Brings the data directory up to date. `Ok(None)` means the feed in use (`loaded`) is current.
pub fn refresh(config: &Config, dir: &DataDir, loaded: bool) -> Result<Option<Gtfs>> {
    fs::create_dir_all(&dir.0)?;
    let source = dir.source();
    let enriched = dir.enriched();
    if let Err(error) = monitor::upstream("gtfs", || download(&config.gtfs_url, &source)) {
        tracing::error!("GTFS download failed: {error}");
        if loaded && enriched.exists() {
            return Ok(None);
        }
        if !source.exists() {
            return Err(error);
        }
    }
    let current = fingerprint(&source)?;
    if loaded && enriched.exists() && up_to_date(&dir.fingerprint(), &current) {
        tracing::info!("GTFS source unchanged, keeping the current build");
        return Ok(None);
    }

    if let Err(error) = repair::repair_pathways(&source) {
        tracing::warn!("pathways.txt repair failed: {error}");
    }
    if let Err(error) = repair::repair_stop_times(&source) {
        tracing::warn!("stop_times.txt repair failed: {error}");
    }

    match build_enriched(config, &source, &enriched) {
        Ok(()) => {
            let gtfs = load(&enriched)?;
            write_atomically(&dir.fingerprint(), current.as_bytes())?;
            Ok(Some(gtfs))
        }
        Err(error) => {
            tracing::error!("GTFS enrichment failed, serving the source archive: {error}");
            let gtfs = load(&source)?;
            let part = enriched.with_extension("zip.copy");
            fs::copy(&source, &part)?;
            fs::rename(&part, &enriched)?;
            Ok(Some(gtfs))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gtfs::fixture::temp_path;

    #[test]
    fn the_fingerprint_follows_the_content_and_the_record_must_match() {
        let (file, record) = (temp_path("source"), temp_path("record"));
        fs::write(&file, "abc").unwrap();
        let first = fingerprint(&file).unwrap();
        assert_eq!(first, "4:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
        assert!(!up_to_date(&record, &first));
        fs::write(&record, &first).unwrap();
        assert!(up_to_date(&record, &first));
        fs::write(&file, "abd").unwrap();
        assert!(!up_to_date(&record, &fingerprint(&file).unwrap()));
        fs::remove_file(file).unwrap();
        fs::remove_file(record).unwrap();
    }
}
