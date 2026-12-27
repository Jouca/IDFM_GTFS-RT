//! Memory and CPU of the container, read from the cgroup and `/proc`.

use std::fs;
use std::time::Instant;

use serde::Serialize;

#[derive(Serialize)]
pub struct Memory {
    pub used: Option<u64>,
    pub limit: Option<u64>,
    pub resident: Option<u64>,
    pub peak: Option<u64>,
}

fn number(path: &str) -> Option<u64> {
    fs::read_to_string(path).ok()?.trim().parse().ok()
}

/// The value of `name` in a `name value [unit]` listing.
fn field(listing: &str, name: &str) -> Option<u64> {
    listing.lines().find_map(|line| line.strip_prefix(name)?.split_whitespace().next()?.parse().ok())
}

pub fn memory() -> Memory {
    let status = fs::read_to_string("/proc/self/status").unwrap_or_default();
    let kib = |name| field(&status, name).map(|v| v * 1024);
    let resident = kib("VmRSS:");
    // The page cache of the archives can be reclaimed: it does not count towards the need
    let cache = fs::read_to_string("/sys/fs/cgroup/memory.stat").ok().and_then(|s| field(&s, "inactive_file "));
    let used = number("/sys/fs/cgroup/memory.current").map(|v| v.saturating_sub(cache.unwrap_or(0)));
    Memory {
        used: used.or(resident),
        limit: number("/sys/fs/cgroup/memory.max"),
        resident,
        peak: kib("VmHWM:"),
    }
}

/// Mean number of cores busy between two readings.
#[derive(Default)]
pub struct CpuMeter(Option<(Instant, u64)>);

impl CpuMeter {
    pub fn cores(&mut self) -> Option<f64> {
        let stat = fs::read_to_string("/sys/fs/cgroup/cpu.stat").ok()?;
        let micros = field(&stat, "usage_usec ")?;
        let now = Instant::now();
        let (then, before) = self.0.replace((now, micros))?;
        let elapsed = now.duration_since(then).as_micros();
        (elapsed > 0).then(|| micros.saturating_sub(before) as f64 / elapsed as f64)
    }
}
