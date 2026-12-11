//! Serves the feeds and the enriched GTFS, with validators so that unchanged files cost nothing.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::{Query, Request, State};
use axum::http::{header, Extensions, HeaderMap, HeaderValue, StatusCode, Version};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use serde::Serializer as _;
use tower::ServiceExt;
use tower_http::compression::predicate::{Predicate, SizeAbove};
use tower_http::compression::CompressionLayer;
use tower_http::services::ServeFile;

use crate::json::Node;

pub const ALERTS_FEED: &str = "gtfs-rt-alerts-idfm.pb";
pub const TRIPS_FEED: &str = "gtfs-rt-trips-idfm.pb";

/// Where the served files are.
pub struct Files {
    /// Directory of the feeds and debug dumps.
    pub work: PathBuf,
    pub enriched_gtfs: PathBuf,
}

pub fn router(files: Files, debug: bool) -> Router {
    let mut router = Router::new()
        .route("/gtfs-rt-alerts-idfm", get(alerts_feed))
        .route("/gtfs-rt-trips-idfm", get(trips_feed))
        .route("/gtfs", get(enriched_gtfs));
    if debug {
        router = router
            .route("/getEntities", post(entities))
            .route("/alerts-data", get(alerts_data))
            .route("/siri-lite", get(siri_lite));
    }
    // The archive is already compressed, so only the feeds and JSON are worth it
    let worth_compressing = |_: StatusCode, _: Version, headers: &HeaderMap, _: &Extensions| {
        headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|t| t.starts_with("application/x-protobuf") || t.starts_with("application/json"))
    };
    router
        .layer(CompressionLayer::new().compress_when(SizeAbove::new(1024).and(worth_compressing)))
        .with_state(Arc::new(files))
}

struct Validators {
    etag: String,
    modified: SystemTime,
    last_modified: String,
}

impl Validators {
    async fn of(path: &Path, weak: bool) -> Option<Validators> {
        let metadata = tokio::fs::metadata(path).await.ok()?;
        let modified = metadata.modified().ok()?;
        let millis = modified.duration_since(UNIX_EPOCH).ok()?.as_millis();
        let prefix = if weak { "W/" } else { "" };
        Some(Validators {
            etag: format!("{prefix}\"{millis:x}-{:x}\"", metadata.len()),
            modified,
            last_modified: httpdate::fmt_http_date(modified),
        })
    }

    /// Whether the client's copy is current. `If-None-Match` prevails over `If-Modified-Since`.
    fn matches(&self, request: &HeaderMap) -> bool {
        let text = |name| request.get(name).and_then(|v: &HeaderValue| v.to_str().ok());
        if let Some(candidates) = text(header::IF_NONE_MATCH) {
            let opaque = |tag: &str| tag.trim().trim_start_matches("W/").to_owned();
            return candidates.split(',').any(|c| c.trim() == "*" || opaque(c) == opaque(&self.etag));
        }
        let whole_seconds = |t: SystemTime| t.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
        text(header::IF_MODIFIED_SINCE)
            .and_then(|v| httpdate::parse_http_date(v).ok())
            .is_some_and(|since| whole_seconds(self.modified) <= whole_seconds(since))
    }

    fn apply(&self, headers: &mut HeaderMap) {
        for (name, value) in [
            (header::ETAG, self.etag.as_str()),
            (header::LAST_MODIFIED, self.last_modified.as_str()),
            (header::CACHE_CONTROL, "no-cache"),
        ] {
            if let Ok(value) = HeaderValue::from_str(value) {
                headers.insert(name, value);
            }
        }
    }

    fn not_modified(&self) -> Response {
        let mut response = StatusCode::NOT_MODIFIED.into_response();
        self.apply(response.headers_mut());
        response
    }
}

async fn serve_feed(path: PathBuf, request: HeaderMap) -> Response {
    // Validators first: a feed replaced in between is merely fetched again next time
    let Some(validators) = Validators::of(&path, true).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if validators.matches(&request) {
        return validators.not_modified();
    }
    let Ok(bytes) = tokio::fs::read(&path).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut response = ([(header::CONTENT_TYPE, "application/x-protobuf")], bytes).into_response();
    validators.apply(response.headers_mut());
    response
}

async fn alerts_feed(State(files): State<Arc<Files>>, headers: HeaderMap) -> Response {
    serve_feed(files.work.join(ALERTS_FEED), headers).await
}

async fn trips_feed(State(files): State<Arc<Files>>, headers: HeaderMap) -> Response {
    serve_feed(files.work.join(TRIPS_FEED), headers).await
}

async fn enriched_gtfs(State(files): State<Arc<Files>>, mut request: Request) -> Response {
    let Some(validators) = Validators::of(&files.enriched_gtfs, false).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let headers = request.headers_mut();
    if validators.matches(headers) {
        return validators.not_modified();
    }
    // A range of a version that is gone must not be glued to the old part
    if let Some(condition) = headers.remove(header::IF_RANGE) {
        if condition != validators.etag.as_str() && condition != validators.last_modified.as_str() {
            headers.remove(header::RANGE);
        }
    }
    headers.remove(header::IF_NONE_MATCH);
    headers.remove(header::IF_MODIFIED_SINCE);
    // ServeFile brings streaming, ranges and HEAD
    let Ok(served) = ServeFile::new(&files.enriched_gtfs).oneshot(request).await;
    let mut response = served.map(Body::new);
    if response.status().is_success() {
        validators.apply(response.headers_mut());
        let headers = response.headers_mut();
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/zip"));
        headers.insert(
            header::CONTENT_DISPOSITION,
            HeaderValue::from_static("attachment; filename=IDFM-gtfs-enriched.zip"),
        );
    }
    response
}


async fn entities(State(files): State<Arc<Files>>, Query(query): Query<Vec<(String, String)>>) -> Response {
    let Some(dump) = read_json(&files.work.join("entities_trips.json")).await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let mut selected: Vec<(&str, &Node)> = Vec::new();
    let ids = query.iter().filter(|(name, _)| name == "tripIds").flat_map(|(_, ids)| ids.split(','));
    for id in ids.map(str::trim) {
        if let Some(journey) = dump.get(id).filter(|_| selected.iter().all(|(known, _)| *known != id)) {
            selected.push((id, journey));
        }
    }
    let mut body = Vec::new();
    if serde_json::Serializer::new(&mut body).collect_map(selected).is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    ([(header::CONTENT_TYPE, "application/json")], body).into_response()
}

/// Read as a compact tree: these files reach hundreds of megabytes.
async fn read_json(path: &Path) -> Option<Node> {
    serde_json::from_slice(&tokio::fs::read(path).await.ok()?).ok()
}

/// A JSON file of the working directory, indented, as a download.
async fn pretty_download(files: &Files, name: &str) -> Response {
    let path = files.work.join(name);
    if !path.exists() {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Some(value) = read_json(&path).await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let mut body = Vec::new();
    let formatter = serde_json::ser::PrettyFormatter::with_indent(b"    ");
    let mut serializer = serde_json::Serializer::with_formatter(&mut body, formatter);
    if serde::Serialize::serialize(&value, &mut serializer).is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    (
        [
            (header::CONTENT_TYPE, "application/json; charset=UTF-8".to_owned()),
            (header::CONTENT_DISPOSITION, format!("attachment; filename={name}")),
        ],
        body,
    )
        .into_response()
}

async fn alerts_data(State(files): State<Arc<Files>>) -> Response {
    pretty_download(&files, "alerts_data.json").await
}

async fn siri_lite(State(files): State<Arc<Files>>) -> Response {
    pretty_download(&files, "sirilite_data.json").await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gtfs::fixture::temp_path;
    use std::time::Duration;

    const ZIP: &[u8] = b"PK-fake-gtfs-archive";

    struct Site {
        dir: PathBuf,
        router: Router,
    }

    impl Drop for Site {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    impl Site {
        fn new() -> Site {
            let dir = temp_path("site");
            std::fs::create_dir_all(&dir).unwrap();
            let enriched_gtfs = dir.join("enriched.zip");
            let files = Files { work: dir.clone(), enriched_gtfs };
            Site { router: router(files, false), dir }
        }

        /// Writes a file dated `seconds` after 2026-11-16T08:00:00Z.
        fn write(&self, name: &str, content: &[u8], seconds: u64) {
            let path = self.dir.join(name);
            std::fs::write(&path, content).unwrap();
            let time = UNIX_EPOCH + Duration::from_secs(1_794_816_000 + seconds);
            std::fs::File::options().write(true).open(path).unwrap().set_modified(time).unwrap();
        }

        async fn call(&self, method: &str, uri: &str, headers: &[(&str, &str)]) -> (StatusCode, HeaderMap, Vec<u8>) {
            let mut request = Request::builder().method(method).uri(uri);
            for (name, value) in headers {
                request = request.header(*name, *value);
            }
            let response = self.router.clone().oneshot(request.body(Body::empty()).unwrap()).await.unwrap();
            let (parts, body) = response.into_parts();
            let body = axum::body::to_bytes(body, usize::MAX).await.unwrap().to_vec();
            (parts.status, parts.headers, body)
        }
    }

    #[tokio::test]
    async fn a_feed_has_validators_and_answers_not_modified_until_it_changes() {
        let site = Site::new();
        assert_eq!(site.call("GET", "/gtfs-rt-trips-idfm", &[]).await.0, StatusCode::NOT_FOUND);
        site.write(TRIPS_FEED, b"trips-v1", 0);
        let (status, headers, body) = site.call("GET", "/gtfs-rt-trips-idfm", &[]).await;
        assert_eq!((status, body.as_slice()), (StatusCode::OK, b"trips-v1".as_slice()));
        assert_eq!(headers[header::CONTENT_TYPE], "application/x-protobuf");
        assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
        let etag = headers[header::ETAG].to_str().unwrap().to_owned();
        assert!(etag.starts_with("W/\""), "weak, so that gzip stays possible");

        let (status, _, body) = site.call("GET", "/gtfs-rt-trips-idfm", &[("if-none-match", &etag)]).await;
        assert_eq!((status, body.len()), (StatusCode::NOT_MODIFIED, 0));

        site.write(TRIPS_FEED, b"trips-v2-longer", 60);
        let (status, headers, _) = site.call("GET", "/gtfs-rt-trips-idfm", &[("if-none-match", &etag)]).await;
        assert_eq!(status, StatusCode::OK);
        assert_ne!(headers[header::ETAG].to_str().unwrap(), etag);
    }

    #[tokio::test]
    async fn only_large_feeds_are_compressed_and_never_the_archive() {
        let site = Site::new();
        site.write(ALERTS_FEED, &[7; 4096], 0);
        site.write("enriched.zip", &[7; 4096], 0);
        let gzip = [("accept-encoding", "gzip")];
        let (_, headers, body) = site.call("GET", "/gtfs-rt-alerts-idfm", &gzip).await;
        assert_eq!(headers[header::CONTENT_ENCODING], "gzip");
        assert!(body.len() < 4096);
        let (_, headers, body) = site.call("GET", "/gtfs", &gzip).await;
        assert!(!headers.contains_key(header::CONTENT_ENCODING));
        assert_eq!(body.len(), 4096);
    }

    #[tokio::test]
    async fn the_archive_supports_head_conditions_and_ranges() {
        let site = Site::new();
        assert_eq!(site.call("GET", "/gtfs", &[]).await.0, StatusCode::NOT_FOUND);
        site.write("enriched.zip", ZIP, 180);
        let (status, headers, body) = site.call("GET", "/gtfs", &[]).await;
        assert_eq!((status, body.as_slice()), (StatusCode::OK, ZIP));
        assert_eq!(headers[header::CONTENT_TYPE], "application/zip");
        assert_eq!(headers[header::LAST_MODIFIED], "Mon, 16 Nov 2026 08:03:00 GMT");
        let etag = headers[header::ETAG].to_str().unwrap().to_owned();
        let date = headers[header::LAST_MODIFIED].to_str().unwrap().to_owned();

        let (status, head, body) = site.call("HEAD", "/gtfs", &[]).await;
        assert_eq!((status, body.len()), (StatusCode::OK, 0));
        assert_eq!(head[header::ETAG].to_str().unwrap(), etag);
        assert_eq!(head[header::CONTENT_LENGTH], ZIP.len().to_string().as_str());

        for condition in [("if-none-match", etag.as_str()), ("if-modified-since", date.as_str())] {
            assert_eq!(site.call("GET", "/gtfs", &[condition]).await.0, StatusCode::NOT_MODIFIED);
        }

        let (status, headers, body) = site.call("GET", "/gtfs", &[("range", "bytes=0-1")]).await;
        assert_eq!((status, body.as_slice()), (StatusCode::PARTIAL_CONTENT, b"PK".as_slice()));
        assert!(headers[header::CONTENT_RANGE].to_str().unwrap().starts_with("bytes 0-1/"));

        let stale = [("range", "bytes=0-1"), ("if-range", "\"gone\"")];
        assert_eq!(site.call("GET", "/gtfs", &stale).await.0, StatusCode::OK);
    }

    #[tokio::test]
    async fn debug_endpoints_are_absent_by_default() {
        let site = Site::new();
        site.write("alerts_data.json", b"{}", 0);
        assert_eq!(site.call("GET", "/alerts-data", &[]).await.0, StatusCode::NOT_FOUND);
    }
}
