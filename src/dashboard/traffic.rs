//! Who asks for what: the last requests in detail, and counts per minute over a day.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use axum::extract::{Request, State};
use axum::http::HeaderMap;
use axum::middleware::Next;
use axum::response::Response;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{lock, Dashboard};
use crate::util::now_epoch;

const RECENT_SIZE: usize = 1000;
const SHOWN: usize = 200;
const BUCKET_SECONDS: i64 = 600;
const BUCKETS: usize = 144;

#[derive(Clone, Serialize)]
pub struct Entry {
    at: i64,
    ip: String,
    method: String,
    path: String,
    query: Option<String>,
    status: u16,
    millis: u64,
    agent: Option<String>,
    referer: Option<String>,
    country: Option<String>,
    origin: Option<String>,
    accept: Option<String>,
    forwarded_for: Option<String>,
    request_id: Option<String>,
}

#[derive(Default, Serialize, Deserialize, Clone)]
pub struct Bucket {
    at: i64,
    ok: u64,
    errors: u64,
}

/// What survives a restart: counts, never addresses.
#[derive(Default, Serialize, Deserialize)]
pub struct Totals {
    total: u64,
    buckets: VecDeque<Bucket>,
}

#[derive(Default)]
pub struct Traffic {
    total: u64,
    recent: VecDeque<Entry>,
    buckets: VecDeque<Bucket>,
}

/// Client-supplied text is cut, so that it cannot fill the memory.
fn text(headers: &HeaderMap, name: &str) -> Option<String> {
    let value = headers.get(name)?.to_str().ok()?.trim();
    (!value.is_empty()).then(|| value.chars().take(300).collect())
}

pub async fn record(State(dashboard): State<Arc<Dashboard>>, request: Request, next: Next) -> Response {
    let headers = request.headers();
    let forwarded_for = text(headers, "x-forwarded-for");
    let ip = text(headers, "cf-connecting-ip")
        .or_else(|| forwarded_for.as_deref().and_then(|v| v.split(',').next()).map(|v| v.trim().to_owned()))
        .or_else(|| text(headers, "x-real-ip"))
        .unwrap_or_else(|| "direct".to_owned());
    let mut entry = Entry {
        at: 0,
        ip,
        method: request.method().to_string(),
        path: request.uri().path().chars().take(300).collect(),
        query: request.uri().query().map(|q| q.chars().take(300).collect()),
        status: 0,
        millis: 0,
        agent: text(headers, "user-agent"),
        referer: text(headers, "referer"),
        country: text(headers, "cf-ipcountry"),
        origin: text(headers, "origin"),
        accept: text(headers, "accept"),
        forwarded_for,
        request_id: text(headers, "x-request-id"),
    };
    let started = Instant::now();
    let response = next.run(request).await;
    entry.at = now_epoch();
    entry.status = response.status().as_u16();
    entry.millis = started.elapsed().as_millis() as u64;
    lock(&dashboard.traffic).add(entry);
    response
}

/// The ten most frequent values.
fn top<'a>(values: impl Iterator<Item = &'a str>) -> Vec<(&'a str, u64)> {
    let mut counts: HashMap<&str, u64> = HashMap::new();
    for value in values {
        *counts.entry(value).or_default() += 1;
    }
    let mut sorted: Vec<_> = counts.into_iter().collect();
    sorted.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
    sorted.truncate(10);
    sorted
}

/// Scheme and host of a referer: the rest may name a visitor's page.
fn site_of(referer: &str) -> &str {
    let start = referer.find("://").map_or(0, |i| i + 3);
    referer[start..].find('/').map_or(referer, |i| &referer[..start + i])
}

impl Traffic {
    fn add(&mut self, entry: Entry) {
        self.total += 1;
        let at = entry.at - entry.at.rem_euclid(BUCKET_SECONDS);
        if self.buckets.back().is_none_or(|b| b.at < at) {
            self.buckets.push_back(Bucket { at, ..Bucket::default() });
            while self.buckets.len() > BUCKETS {
                self.buckets.pop_front();
            }
        }
        if let Some(bucket) = self.buckets.back_mut() {
            if entry.status >= 400 {
                bucket.errors += 1;
            } else {
                bucket.ok += 1;
            }
        }
        self.recent.push_front(entry);
        self.recent.truncate(RECENT_SIZE);
    }

    pub fn totals(&self) -> Totals {
        Totals { total: self.total, buckets: self.buckets.clone() }
    }

    pub fn restore(&mut self, saved: Totals) {
        self.total = saved.total;
        self.buckets = saved.buckets;
    }

    pub fn report(&self, now: i64) -> Value {
        let recent = &self.recent;
        let count = recent.len();
        let mut durations: Vec<u64> = recent.iter().map(|e| e.millis).collect();
        durations.sort_unstable();
        let percentile = |p: usize| durations.get((count * p / 100).min(count.saturating_sub(1))).copied();
        let routes: Vec<String> = recent.iter().map(|e| format!("{} {}", e.method, e.path)).collect();
        let statuses: Vec<String> = recent.iter().map(|e| e.status.to_string()).collect();
        // Every slot of the last day, the quiet ones included
        let last = now - now.rem_euclid(BUCKET_SECONDS);
        let series: Vec<Bucket> = (0..BUCKETS as i64)
            .rev()
            .map(|i| last - i * BUCKET_SECONDS)
            .map(|at| {
                let known = self.buckets.iter().find(|b| b.at == at);
                known.cloned().unwrap_or(Bucket { at, ..Bucket::default() })
            })
            .collect();
        json!({
            "total": self.total,
            "window": count,
            "unique_ips": recent.iter().map(|e| e.ip.as_str()).collect::<HashSet<_>>().len(),
            "errors": recent.iter().filter(|e| e.status >= 400).count(),
            "not_modified": recent.iter().filter(|e| e.status == 304).count(),
            "median_millis": percentile(50),
            "p95_millis": percentile(95),
            "series": series,
            "endpoints": top(routes.iter().map(String::as_str)),
            "statuses": top(statuses.iter().map(String::as_str)),
            "ips": top(recent.iter().map(|e| e.ip.as_str())),
            "countries": top(recent.iter().filter_map(|e| e.country.as_deref())),
            "referers": top(recent.iter().filter_map(|e| e.referer.as_deref()).map(site_of)),
            "agents": top(recent.iter().filter_map(|e| e.agent.as_deref())),
            "recent": recent.iter().take(SHOWN).collect::<Vec<_>>(),
        })
    }
}
