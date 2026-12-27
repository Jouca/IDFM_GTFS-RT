<div align="center">
  <img src="logo.png" alt="IDFM GTFS-RT Bridge logo" width="320"/>

  # 🚆 IDFM GTFS-RT Bridge

  **Real-time public transport of Île-de-France, as GTFS-Realtime.**

  <a href="https://github.com/Jouca/IDFM_GTFS-RT/actions/workflows/build.yml"><img src="https://img.shields.io/github/actions/workflow/status/Jouca/IDFM_GTFS-RT/build.yml?branch=main&style=for-the-badge&label=build" alt="Build"></a>
  <a href="https://github.com/Jouca/IDFM_GTFS-RT/actions/workflows/docker-publish.yml"><img src="https://img.shields.io/github/actions/workflow/status/Jouca/IDFM_GTFS-RT/docker-publish.yml?branch=main&style=for-the-badge&label=docker&logo=docker&logoColor=white" alt="Docker image"></a>
  <a href="https://gtfsidfm.clarifygdps.com/dashboard"><img src="https://img.shields.io/website?url=https%3A%2F%2Fgtfsidfm.clarifygdps.com%2Fdashboard&style=for-the-badge&label=public%20instance&up_message=online&down_message=offline" alt="Public instance status"></a>
  <br>
  <img src="https://img.shields.io/badge/Rust-stable-orange?style=for-the-badge&logo=rust" alt="Rust">
  <img src="https://img.shields.io/badge/License-MIT-blue?style=for-the-badge" alt="MIT license">
  <img src="https://img.shields.io/github/last-commit/Jouca/IDFM_GTFS-RT?display_timestamp=committer&style=for-the-badge&color=ffA500" alt="Last commit">

  [🌐 Public instance](#-public-instance) · [✨ Features](#-what-you-get) · [🚀 Install](#-run-your-own) · [📡 Endpoints](#-http-endpoints) · [🔧 Configuration](#-configuration) · [💻 Development](#-development)
</div>

IDFM (Île-de-France Mobilités) publishes its real-time data as SIRI-Lite. This service matches it to the static timetable and serves standard GTFS-Realtime feeds, an enriched GTFS and a web dashboard, from a single Rust binary with no database.

## 🌐 Public instance

Free to use, no key needed:

| What | URL |
|---|---|
| 🚌 Trip updates (GTFS-RT) | <https://gtfsidfm.clarifygdps.com/gtfs-rt-trips-idfm> |
| 🚨 Alerts (GTFS-RT) | <https://gtfsidfm.clarifygdps.com/gtfs-rt-alerts-idfm> |
| 🗺️ Enriched static GTFS | <https://gtfsidfm.clarifygdps.com/gtfs> |
| 📊 Dashboard | <https://gtfsidfm.clarifygdps.com/dashboard> |

> [!TIP]
> Use the trip updates with the enriched GTFS of the same instance, so that platform assignments resolve.

## ✨ What you get

**🚌 Trip updates**
- ⏱️ Predicted times and delays for metro, RER, train, tram and bus
- ❌ Cancellations, extra trips and closed stops
- 🚉 Platform or track assignments, when the operator gives them

**🚨 Alerts**
- ⚠️ IDFM service disruptions
- 🛗 Out-of-service elevators, as `ACCESSIBILITY_ISSUE`

**🗺️ Enriched GTFS**
- 🔢 `platform_code` in `stops.txt`, and the quays missing from the IDFM archive
- 🛗 Elevators in `pathways.txt`
- 🎫 GTFS-Fares v2 files

**📊 Dashboard**
- 🗺️ Lines with their plan and vehicles, stops and next departures, a map
- 🔎 Data quality: what could not be matched and why, and the validator report

<div align="center">
  <img src="docs/line-plan.png" alt="Plan of line P in the dashboard, with its vehicles" width="800">
</div>

### 📈 A day of real time

<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/realtime-dark.svg">
    <img src="docs/realtime-light.svg" alt="Trips with real-time data over 26 and 27 December 2026: from about 8,700 in the early evening down to about 500 at night" width="800">
  </picture>
</div>

## 🚀 Run your own

You need Docker and a [PRIM](https://prim.iledefrance-mobilites.fr/) API key. Count 4 GB of free memory.

```bash
git clone https://github.com/Jouca/IDFM_GTFS-RT.git
cd IDFM_GTFS-RT
cp .env.example .env    # set API_KEY
```

`docker-compose.yml` is the one of the public instance: it sits behind Traefik, on an external `proxy` network, and publishes no port. To run it locally, create that network and publish the port in a `docker-compose.override.yml`:

```yaml
services:
  app:
    ports: ["8507:8507"]
```

```bash
docker network create proxy
docker compose up -d --build
```

Then open <http://localhost:8507/dashboard>.

> [!NOTE]
> The first start downloads and enriches the GTFS, so the trip updates take a few minutes to appear.

<details>
<summary>Without Compose, or without Docker</summary>

With the published image:

```bash
docker run -d --name gtfs_app --env-file .env \
  -v gtfs_data:/app/gtfs-data -p 8507:8507 \
  ghcr.io/jouca/idfm_gtfs-rt:latest
```

From source, with a Rust toolchain:

```bash
cargo run --release
```

Runtime files are written in the working directory, the GTFS archives in `gtfs-data/`.
</details>

## 📡 HTTP endpoints

| Endpoint | Response |
|---|---|
| `GET /gtfs-rt-trips-idfm` | Trip updates, Protocol Buffers |
| `GET /gtfs-rt-alerts-idfm` | Alerts, Protocol Buffers |
| `GET /gtfs` | Enriched GTFS, ZIP (range requests accepted) |
| `GET /dashboard` | Dashboard |

With `SPRING_PROFILES_ACTIVE=debug`, three more are exposed: `GET /siri-lite` and `GET /alerts-data` return the last payloads received from IDFM, and `POST /getEntities?tripIds=a,b` returns the entities of those trips (it also needs `GTFSRT_DEBUG_DUMP=true`).

## 🧾 Reading the trip updates

- ⏱️ **Delay:** times of scheduled trips carry their `delay`, in seconds, next to the absolute time.
- 🆕 **New trips:** a journey matching no scheduled trip has `schedule_relationship = NEW`.
- 🚉 **Platforms:** `stop_time_properties.assigned_stop_id` gives the real-time quay; the scheduled `stop_id` is unchanged.
- 🚧 **Disruptions:** trips that skip a closed stop are listed until 15 minutes after their last scheduled stop.
- 🎯 **Uncertainty**, in seconds. SIRI gives no error margin, so these values are a convention of this producer:

  | Value | Meaning |
  |---|---|
  | 🟢 0 | Seen at the stop |
  | 🔵 60 | Predicted by the operator |
  | 🟡 180 | Delay carried over from another stop |
  | 🟠 300 | Last known delay |
  | ⚪ 600 | Timetable only |

## 🔧 Configuration

Environment variables, completed by a `.env` file in the working directory (or `/app/.env`). Real environment variables win.

| Variable | Default | Role |
|---|---|---|
| `API_KEY` | none | PRIM API key, required for real-time data |
| `ODS_TOKEN` | none | data.iledefrance-mobilites.fr token, for the elevators |
| `DASHBOARD_TOKEN` | none | Key of the dashboard administration (letters, digits, `-` and `_`) |
| `DASHBOARD_WEBHOOK` | none | Discord or Slack webhook told when a feed or a source stops working |
| `SERVER_PORT` | `8507` | HTTP port |
| `GTFSRT_TRIPS_INTERVAL_MS` | `90000` | Trip updates cycle. One PRIM call each, for a daily quota of 1500 |
| `GTFSRT_ALERTS_INTERVAL_MS` | `30000` | Alerts cycle |
| `GTFSRT_PLAUSIBILITY_MAX_DELAY_MINUTES` | `180` | Delay beyond which a journey is not published |
| `GTFS_URL` | IDFM | Static GTFS archive |
| `SIRI_URL`, `ALERTS_URL`, `ELEVATORS_URL`, `NETEX_URL` | IDFM | Other data sources, e.g. recordings |
| `SPRING_PROFILES_ACTIVE` | none | `debug` exposes the debug endpoints |
| `GTFSRT_DEBUG_DUMP` | `false` | Write `entities_trips.json` |
| `RUST_LOG` | `info` | Log level |

### 🔐 Dashboard administration

The dashboard is public. Request traffic, system state and log are reserved to the administrator, who signs in at `/dashboard/admin` with `DASHBOARD_TOKEN`; without it, the administration is disabled. Use a long random key, for instance `openssl rand -hex 24`.

> [!IMPORTANT]
> The request log holds IP addresses. It stays in memory and is never written to disk.

## 🔄 How it works

```mermaid
flowchart LR
    subgraph IDFM["🏛️ IDFM sources"]
        static["🗓️ Static GTFS"]
        ref["📍 Stops and elevators"]
        siri["📶 SIRI-Lite"]
        disruptions["📢 Disruptions"]
    end
    subgraph bridge["🦀 GTFS-RT Bridge"]
        memory[("🧠 Timetable in memory")]
        match["🔗 Trip matching"]
        alerts["🚨 Alert building"]
    end
    static --> memory
    ref --> memory
    siri --> match
    memory --> match
    disruptions --> alerts
    ref --> alerts
    memory --> gtfs["🗺️ /gtfs"]
    match --> trips["🚌 /gtfs-rt-trips-idfm"]
    alerts --> feed["🚨 /gtfs-rt-alerts-idfm"]
    alerts -- "closed stops" --> match
```

1. The static GTFS is downloaded, repaired, enriched and loaded into indexed memory. It is checked at startup, then at 03:00, 08:00, 13:00 and 17:00 (container time, UTC by default), and swapped without interrupting requests.
2. Each cycle, every SIRI-Lite journey is matched to a scheduled trip, from its reference or from its line, direction, destination and times.
3. Disruptions become alerts. Blocking ones also mark the closed stops `SKIPPED` in the trip updates.

If the enrichment fails, the source archive is served as is. If SIRI is unavailable for 10 cycles in a row, the feed is published without real-time data.

## 🛠️ Operations

### 🧠 Memory

In production in December 2026 (14.4 million stop times, about 7,800 SIRI-Lite journeys a cycle), the service takes about 2 GB: 1.9 GB as a median and 2.5 GB at most over 21 hours, sampled every minute.

Allow for more: short peaks can escape the sampling, and the old and the new timetable are both in memory while one replaces the other. An earlier stress test with 30,000 journeys reached 3.4 GB. Keep 4 GB free; `docker-compose.yml` sets the limit at 6 GB.

### ✅ Feed validation

An optional container runs the [MobilityData validator](https://github.com/MobilityData/gtfs-realtime-validator) on both feeds every 6 hours, and the dashboard shows the result.

> [!WARNING]
> Each run takes up to 7 GB of memory for about three minutes.

To enable it, add `COMPOSE_PROFILES=validator` to `.env`, then `docker compose up -d`. The container also accepts `VALIDATION_HOURS` and `VALIDATION_HEAP`.

### 🔍 Troubleshooting

| Symptom | Check |
|---|---|
| Empty feeds | `API_KEY` is set and valid; the logs show no HTTP error; `GTFS_URL`, if set, is a valid archive |
| Container killed | The memory limit leaves room for the peak of a GTFS replacement |
| Need more detail | Set `RUST_LOG=debug` |

## 💻 Development

```bash
cargo test
cargo clippy --all-targets -- -D warnings

# without a local toolchain
docker run --rm -v "$PWD:/app" -w /app rust:1-bookworm cargo test
```

```
src/
├── main.rs, app.rs   entry point and periodic jobs
├── config.rs         environment settings
├── http.rs           endpoints, caching, compression
├── alerts.rs         disruption and elevator alerts
├── gtfs/             download, repair, enrichment, in-memory timetable, trip matching
├── trips/            SIRI-Lite to trip updates, stop closures
├── dashboard/        web dashboard
├── monitor.rs        job runs and warnings, for the dashboard
└── pb/               generated GTFS-Realtime types
validator/            optional feed validation
```

`src/pb/transit_realtime.rs` is generated by `prost-build` from `proto/gtfs-realtime.proto` and committed, so that building needs no `protoc`.

Contributions are welcome: open an [issue](https://github.com/Jouca/IDFM_GTFS-RT/issues) or a pull request.

## 🙏 Credits

- [@Jouca](https://github.com/Jouca), author
- [Arno Cellarier](mailto:bonjour@arnocellarier.fr), for a better matching of RATP lines
- [Île-de-France Mobilités](https://www.iledefrance-mobilites.fr/), for the data ([next departures](https://prim.iledefrance-mobilites.fr/en/apis/idfm-ivtr-requete_globale) and [disruptions](https://prim.iledefrance-mobilites.fr/en/apis/idfm-disruptions_bulk) APIs)
- [MobilityData](https://mobilitydata.org/), for the [GTFS-Realtime specification](https://gtfs.org/realtime/) and its validator

Released under the [MIT license](LICENSE). This is an unofficial project, not affiliated with IDFM or Île-de-France Mobilités.
