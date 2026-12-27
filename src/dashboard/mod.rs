//! Web dashboard. The network and the published feeds are public; the traffic, the system and the
//! log are for the administrator, who holds the `DASHBOARD_TOKEN` key.

mod catalog;
mod diagram;
mod feeds;
mod gps;
mod live;
mod network;
mod notify;
mod persist;
mod pictos;
mod system;
mod traffic;

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{middleware, Router};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use tower_http::compression::CompressionLayer;

use crate::gtfs::fetch::DataDir;
use crate::monitor;
use crate::util::now_epoch;
use network::{Network, Store};

const COOKIE: &str = "dashboard_session";
const SAMPLE_EVERY: Duration = Duration::from_secs(60);
/// A day of samples.
const HISTORY_SIZE: usize = 1440;

/// One point of the history charts.
#[derive(Clone, Serialize, Deserialize)]
struct Sample {
    at: i64,
    trips: Option<usize>,
    realtime: Option<usize>,
    canceled: Option<usize>,
    added: Option<usize>,
    alerts: Option<usize>,
    memory: Option<u64>,
    cpu: Option<f64>,
    #[serde(default)]
    unmatched: Option<usize>,
}

struct Dashboard {
    /// Digest of the session cookie, none when the key is not configured.
    session: Option<String>,
    started: i64,
    feeds: feeds::Feeds,
    network: Network,
    gps: gps::Gps,
    /// Where history and counters are kept.
    state_file: PathBuf,
    traffic: Mutex<traffic::Traffic>,
    history: Mutex<VecDeque<Sample>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn hex_digest(value: &str) -> String {
    Sha256::digest(value.as_bytes()).iter().map(|byte| format!("{byte:02x}")).collect()
}

fn session_of(key: &str) -> String {
    hex_digest(&format!("dashboard:{key}"))
}

fn usable_key(key: &str) -> bool {
    !key.is_empty() && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Records the traffic of `router` and adds the dashboard routes, which are not recorded.
pub fn attach(router: Router, work: PathBuf, dir: DataDir, store: Store) -> Router {
    let key = std::env::var("DASHBOARD_TOKEN").ok().map(|k| k.trim().to_owned()).filter(|k| !k.is_empty());
    let key = key.filter(|k| {
        let usable = usable_key(k);
        if !usable {
            tracing::warn!("DASHBOARD_TOKEN may only hold letters, digits, - and _: administration disabled");
        }
        usable
    });
    if key.is_none() {
        tracing::info!("No usable DASHBOARD_TOKEN: administration disabled");
    }
    let dashboard = Arc::new(Dashboard {
        session: key.as_deref().map(session_of),
        started: now_epoch(),
        network: Network::new(store, work.clone(), dir.clone()),
        gps: gps::Gps::default(),
        state_file: dir.0.join("dashboard-state.json"),
        feeds: feeds::Feeds::new(work, dir),
        traffic: Mutex::default(),
        history: Mutex::default(),
    });
    persist::load(&dashboard, &dashboard.state_file);
    tokio::spawn(sample(dashboard.clone()));
    tokio::spawn(maintain(dashboard.clone()));
    build(router, dashboard)
}

fn build(router: Router, dashboard: Arc<Dashboard>) -> Router {
    let pages = Router::new()
        .route("/dashboard", get(page))
        .route("/dashboard/admin", get(admin))
        .route("/dashboard/login", post(login).layer(DefaultBodyLimit::max(1024)))
        .route("/dashboard/logout", post(logout))
        .route("/dashboard/api/data", get(data))
        .route("/dashboard/api/{view}", get(api))
        .route("/dashboard/{asset}", get(asset))
        .route("/dashboard/picto/{line}", get(picto))
        .layer(CompressionLayer::new())
        .with_state(dashboard.clone());
    router.layer(middleware::from_fn_with_state(dashboard, traffic::record)).merge(pages)
}

/// Keeps the network loaded, saves the state and sends the notifications.
async fn maintain(dashboard: Arc<Dashboard>) {
    let webhook = std::env::var("DASHBOARD_WEBHOOK").ok().filter(|u| u.starts_with("https://"));
    let mut known = std::collections::BTreeSet::new();
    let mut ticks = tokio::time::interval(Duration::from_secs(20));
    loop {
        ticks.tick().await;
        let (worker, webhook, before) = (dashboard.clone(), webhook.clone(), known.clone());
        let done = tokio::task::spawn_blocking(move || {
            worker.network.refresh();
            persist::save(&worker, &worker.state_file);
            let Some(url) = webhook else {
                return before;
            };
            let problems = notify::problems(&worker.feeds.files(), now_epoch(), worker.started);
            for problem in problems.difference(&before) {
                notify::send(&url, &format!("⚠️ GTFS-RT : {problem}"));
            }
            // During the grace period after a restart the silence means nothing
            if now_epoch() - worker.started >= 900 {
                for solved in before.difference(&problems) {
                    notify::send(&url, &format!("✅ GTFS-RT : rétabli — {solved}"));
                }
            }
            problems
        })
        .await;
        if let Ok(problems) = done {
            known = problems;
        }
    }
}

async fn api(
    State(dashboard): State<Arc<Dashboard>>,
    Path(view): Path<String>,
    Query(query): Query<std::collections::HashMap<String, String>>,
) -> Response {
    let answer = tokio::task::spawn_blocking(move || {
        let text = |name: &str| query.get(name).map(String::as_str).unwrap_or_default();
        let network = &dashboard.network;
        match view.as_str() {
            "lines" => network.lines(),
            "line" => network.line(text("id")),
            "stops" => match text("near").split_once(',').and_then(|(a, o)| Some((a.parse().ok()?, o.parse().ok()?))) {
                Some((lat, lon)) => network.near(lat, lon),
                None => network.search_stops(text("q")),
            },
            "stop" => network.stop(text("id")),
            "trip" => network.trip(text("id")),
            "quality" => network.quality(),
            // Written by the validator container, when it runs
            "validation" => std::fs::read(dashboard.state_file.with_file_name("validation.json"))
                .ok()
                .and_then(|bytes| serde_json::from_slice(&bytes).ok()),
            "gps" => Some(dashboard.gps.read()),
            "pictos" => Some(json!(pictos::PICTOS.iter().map(|p| p.0).collect::<Vec<_>>())),
            "map" => {
                let mut bbox = [-90.0, -180.0, 90.0, 180.0];
                for (slot, value) in bbox.iter_mut().zip(text("bbox").split(',')) {
                    *slot = value.parse().unwrap_or(*slot);
                }
                let line = query.get("line").map(String::as_str).filter(|l| !l.is_empty());
                let kinds: Vec<i32> = text("kinds").split(',').filter_map(|k| k.parse().ok()).collect();
                network.map(bbox, line, &kinds, text("stops") == "1")
            }
            _ => None,
        }
    })
    .await;
    match answer {
        Ok(Some(value)) => {
            let headers = [(header::CONTENT_TYPE, "application/json"), (header::CACHE_CONTROL, "no-store")];
            (headers, value.to_string()).into_response()
        }
        // Unknown item, or the network is still loading
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

async fn picto(Path(line): Path<String>) -> Response {
    let Some(&(_, kind, image)) = pictos::PICTOS.iter().find(|p| p.0 == line) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    ([(header::CONTENT_TYPE, kind), (header::CACHE_CONTROL, "max-age=86400")], image).into_response()
}

async fn asset(Path(asset): Path<String>) -> Response {
    let (kind, body) = match asset.as_str() {
        "leaflet.js" => ("text/javascript", include_str!("leaflet.js")),
        "leaflet.css" => ("text/css", include_str!("leaflet.css")),
        "network.js" => ("text/javascript", include_str!("network.js")),
        "map.js" => ("text/javascript", include_str!("map.js")),
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    ([(header::CONTENT_TYPE, kind), (header::CACHE_CONTROL, "no-cache")], body).into_response()
}

async fn sample(dashboard: Arc<Dashboard>) {
    let mut ticks = tokio::time::interval(SAMPLE_EVERY);
    let mut cpu = system::CpuMeter::default();
    loop {
        ticks.tick().await;
        let feeds = dashboard.clone();
        let Ok(state) = tokio::task::spawn_blocking(move || feeds.feeds.read()).await else {
            continue;
        };
        let trips = state.trips.as_ref();
        let sample = Sample {
            at: now_epoch(),
            trips: trips.map(|t| t.entities),
            realtime: trips.map(|t| t.realtime),
            canceled: trips.map(|t| t.canceled),
            added: trips.map(|t| t.added),
            alerts: state.alerts.as_ref().map(|a| a.entities),
            memory: system::memory().used,
            cpu: cpu.cores(),
            unmatched: Some(monitor::quality()).filter(|q| q.at > 0).map(|q| q.unmatched_total),
        };
        let mut history = lock(&dashboard.history);
        history.push_back(sample);
        while history.len() > HISTORY_SIZE {
            history.pop_front();
        }
    }
}

fn authorised(dashboard: &Dashboard, headers: &HeaderMap) -> bool {
    let Some(session) = &dashboard.session else {
        return false;
    };
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        // Digests are compared, so that the timing tells nothing about the cookie
        .any(|(name, value)| name == COOKIE && hex_digest(value) == hex_digest(session))
}

fn html(status: StatusCode, body: &str) -> Response {
    let headers = [
        (header::CONTENT_TYPE, "text/html; charset=UTF-8"),
        (header::CACHE_CONTROL, "no-store"),
        (header::REFERRER_POLICY, "no-referrer"),
        (header::X_FRAME_OPTIONS, "DENY"),
        (
            header::CONTENT_SECURITY_POLICY,
            "default-src 'none'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; connect-src 'self'; img-src 'self' data: https://tile.openstreetmap.org; form-action 'self'; base-uri 'none'",
        ),
    ];
    (status, headers, body.to_owned()).into_response()
}

fn login_page(status: StatusCode, message: &str) -> Response {
    html(status, &include_str!("login.html").replace("__MESSAGE__", message))
}

fn cookie(value: &str, max_age: u32, request: &HeaderMap) -> String {
    let https = request.get("x-forwarded-proto").is_some_and(|v| v == "https");
    let secure = if https { "; Secure" } else { "" };
    format!("{COOKIE}={value}; Path=/dashboard; Max-Age={max_age}; HttpOnly; SameSite=Strict{secure}")
}

async fn open_session(dashboard: &Dashboard, key: &str, request: &HeaderMap) -> Response {
    let Some(session) = &dashboard.session else {
        return login_page(StatusCode::SERVICE_UNAVAILABLE, "Tableau de bord désactivé : DASHBOARD_TOKEN non configuré.");
    };
    if session_of(key) != *session {
        tokio::time::sleep(Duration::from_secs(1)).await;
        return login_page(StatusCode::UNAUTHORIZED, "Clé incorrecte.");
    }
    let cookie = cookie(session, 30 * 86_400, request);
    ([(header::SET_COOKIE, cookie)], Redirect::to("/dashboard#Trafic")).into_response()
}

async fn page(
    State(dashboard): State<Arc<Dashboard>>,
    Query(query): Query<Vec<(String, String)>>,
    headers: HeaderMap,
) -> Response {
    // The old `?token=` links still work, then leave the address bar
    if let Some((_, key)) = query.iter().find(|(name, _)| name == "token") {
        return open_session(&dashboard, key, &headers).await;
    }
    html(StatusCode::OK, include_str!("page.html"))
}

/// The door of the administration: the form, or straight in with a session.
async fn admin(State(dashboard): State<Arc<Dashboard>>, headers: HeaderMap) -> Response {
    if dashboard.session.is_none() {
        return login_page(StatusCode::SERVICE_UNAVAILABLE, "Administration désactivée : DASHBOARD_TOKEN non configuré.");
    }
    if !authorised(&dashboard, &headers) {
        return login_page(StatusCode::UNAUTHORIZED, "");
    }
    Redirect::to("/dashboard#Trafic").into_response()
}

async fn login(State(dashboard): State<Arc<Dashboard>>, headers: HeaderMap, body: String) -> Response {
    let key = body.split('&').find_map(|pair| pair.strip_prefix("token=")).unwrap_or_default();
    open_session(&dashboard, key, &headers).await
}

async fn logout(headers: HeaderMap) -> Response {
    ([(header::SET_COOKIE, cookie("", 0, &headers))], Redirect::to("/dashboard")).into_response()
}

/// What the page refreshes. The server's own affairs are added for the administrator only.
async fn data(State(dashboard): State<Arc<Dashboard>>, headers: HeaderMap) -> Response {
    let admin = authorised(&dashboard, &headers);
    let reader = dashboard.clone();
    let Ok((feeds, files)) = tokio::task::spawn_blocking(move || (reader.feeds.read(), reader.feeds.files())).await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let mut history: Vec<Sample> = lock(&dashboard.history).iter().cloned().collect();
    if !admin {
        history.iter_mut().for_each(|sample| (sample.memory, sample.cpu) = (None, None));
    }
    let mut body = json!({
        "admin": admin,
        "now": now_epoch(),
        "started": dashboard.started,
        "version": env!("CARGO_PKG_VERSION"),
        "feeds": feeds,
        "files": files,
        "history": history,
    });
    if admin {
        let (jobs, upstream, logs) = monitor::snapshot();
        body["jobs"] = json!(jobs);
        body["upstream"] = json!(upstream);
        body["logs"] = json!(logs);
        body["traffic"] = lock(&dashboard.traffic).report(now_epoch());
        body["memory"] = json!(system::memory());
    }
    let headers = [(header::CONTENT_TYPE, "application/json"), (header::CACHE_CONTROL, "no-store")];
    (headers, body.to_string()).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    fn site() -> Router {
        let dashboard = Arc::new(Dashboard {
            network: Network::new(Store::default(), PathBuf::from("/nonexistent"), DataDir(PathBuf::from("/nonexistent"))),
            gps: gps::Gps::default(),
            state_file: PathBuf::from("/nonexistent"),
            session: Some(session_of("secret-key")),
            started: 0,
            feeds: feeds::Feeds::new(PathBuf::from("/nonexistent"), DataDir(PathBuf::from("/nonexistent"))),
            traffic: Mutex::default(),
            history: Mutex::default(),
        });
        build(Router::new().route("/feed", get(|| async { "ok" })), dashboard)
    }

    async fn call(site: &Router, method: &str, uri: &str, cookie: &str, body: &str) -> (StatusCode, HeaderMap, String) {
        let request = Request::builder().method(method).uri(uri).header(header::COOKIE, cookie);
        let response = site.clone().oneshot(request.body(Body::from(body.to_owned())).unwrap()).await.unwrap();
        let (parts, body) = response.into_parts();
        let body = axum::body::to_bytes(body, usize::MAX).await.unwrap();
        (parts.status, parts.headers, String::from_utf8_lossy(&body).into_owned())
    }

    async fn read(site: &Router, cookie: &str) -> serde_json::Value {
        let (status, _, body) = call(site, "GET", "/dashboard/api/data", cookie, "").await;
        assert_eq!(status, StatusCode::OK);
        serde_json::from_str(&body).unwrap()
    }

    #[tokio::test]
    async fn the_server_side_needs_the_cookie_given_for_the_key() {
        let site = site();
        assert_eq!(call(&site, "GET", "/dashboard", "", "").await.0, StatusCode::OK);
        assert_eq!(call(&site, "GET", "/dashboard/admin", "", "").await.0, StatusCode::UNAUTHORIZED);
        for cookie in ["", "dashboard_session=secret-key", "dashboard_session=nope"] {
            let data = read(&site, cookie).await;
            assert_eq!(data["admin"], false);
            assert!(data.get("files").is_some());
            for private in ["traffic", "logs", "jobs", "upstream", "memory"] {
                assert!(data.get(private).is_none(), "{private} given to anyone");
            }
        }
        let (status, _, _) = call(&site, "POST", "/dashboard/login", "", "token=wrong").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, headers, _) = call(&site, "POST", "/dashboard/login", "", "token=secret-key").await;
        assert_eq!(status, StatusCode::SEE_OTHER);
        let set = headers[header::SET_COOKIE].to_str().unwrap();
        assert!(set.contains("HttpOnly") && !set.contains("secret-key"));
        let cookie = set.split(';').next().unwrap();
        let data = read(&site, cookie).await;
        assert_eq!(data["admin"], true);
        assert!(data.get("traffic").is_some() && data.get("logs").is_some());
    }

    #[tokio::test]
    async fn only_the_other_routes_are_recorded() {
        let site = site();
        call(&site, "GET", "/feed?x=1", "", "").await;
        call(&site, "GET", "/dashboard?token=secret-key", "", "").await;
        let cookie = format!("{COOKIE}={}", session_of("secret-key"));
        let body = call(&site, "GET", "/dashboard/api/data", &cookie, "").await.2;
        let data: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(data["traffic"]["total"], 1);
        assert_eq!(data["traffic"]["recent"][0]["query"], "x=1");
    }
}
