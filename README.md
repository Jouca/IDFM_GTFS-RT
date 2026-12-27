<div align="center">
  <img src="logo.png" alt="IDFM GTFS-RT Bridge Logo" width="400"/>
</div>

<div align="center">
   <img src="https://img.shields.io/github/last-commit/Jouca/IDFM_GTFS-RT?display_timestamp=committer&style=for-the-badge&color=ffA500" alt="Last Commit"></img>
   <img src="https://img.shields.io/github/commit-activity/w/Jouca/IDFM_GTFS-RT?style=for-the-badge" alt="Commit Activity"></img>
   <img src="https://img.shields.io/github/commits-since/Jouca/IDFM_GTFS-RT/latest?style=for-the-badge" alt="Commits Since Latest"></img>
   <img src="https://img.shields.io/github/created-at/Jouca/IDFM_GTFS-RT?style=for-the-badge" alt="Created At"></img>
</div>

<div align="center">
   <img src="https://img.shields.io/badge/Rust-stable-orange?style=for-the-badge&logo=rust" alt="Rust"></img>
   <img src="https://img.shields.io/badge/License-MIT-blue?style=for-the-badge" alt="License"></img>
</div>

# IDFM GTFS-RT Bridge

A Rust service that bridges IDFM (Île-de-France Mobilités) real-time transit data to GTFS-Realtime.

## 📋 Overview

This service fetches real-time transit information from the IDFM network and converts it into standardized GTFS-Realtime Protocol Buffer files. It provides REST endpoints to access:

- **GTFS-RT Alerts**: Service disruptions, delays, and transit alerts
- **GTFS-RT Trip Updates**: Real-time vehicle positions, estimated arrival/departure times, and schedule adherence

## 🌐 Free Online Usage

If you want to **directly get feeds messages online**, you can use my **own HTTP links containing the GTFS-RT feeds** !

> #### GTFS-RT Trip Updates : http://gtfsidfm.clarifygdps.com/gtfs-rt-trips-idfm

> #### GTFS-RT Alerts : http://gtfsidfm.clarifygdps.com/gtfs-rt-alerts-idfm

> #### Enriched GTFS Static : http://gtfsidfm.clarifygdps.com/gtfs

## ✨ Features

- 🚆 **Real-time Transit Data**: Automatic fetching and processing of IDFM transit data
- 📡 **Multiple Format Support**: GTFS-Realtime (Protocol Buffers) and SIRI-Lite (JSON)
- 🔄 **Scheduled Updates**: Periodic data synchronization with configurable intervals
- 🐋 **Docker Support**: Easy deployment with Docker and Docker Compose
- 📊 **Trip Matching**: Intelligent matching of real-time data with scheduled GTFS trips
- 🧠 **In-memory GTFS**: The static feed is loaded straight from the ZIP into indexed memory structures, with no database
- ⚡ **High Performance**: Optimized for handling large transit networks
- 🚉 **Platform/Track Assignment**: Real-time platform codes via `stop_time_properties.assigned_stop_id` sourced from SIRI Lite `ExpectedQuayRef`, included directly in the main trip updates feed
- 🗺️ **Enriched GTFS Static**: `stops.txt` enriched with `platform_code` and missing quay stops created from IDFM open-data
- 🛗 **Elevator Pathways**: `pathways.txt` generated with elevator connections (pathway_mode=5) from IDFM `etat-des-ascenseurs` open-data
- ♿ **Elevator Outage Alerts**: Out-of-service elevators published as `ACCESSIBILITY_ISSUE` alerts in the GTFS-RT alerts feed

## 🛠️ Technology Stack

- **Rust** (stable): a single native binary
- **tokio** + **axum**: HTTP server
- **prost**: GTFS-Realtime Protocol Buffers, generated from the official `proto/gtfs-realtime.proto`
- **rayon**: parallel trip matching
- **ureq**, **zip**, **csv**, **quick-xml**, **serde_json**: fetching and parsing
- **Docker**: containerization

## 📦 Prerequisites

- Docker & Docker Compose, or a Rust toolchain to build from source
- An IDFM PRIM API key (required for real-time data)
- About 4 GB of free memory: the SIRI payload and the static GTFS are held in memory (see [Memory](#memory))

## 🚀 Quick Start

There is no database to set up: the application downloads the GTFS, enriches it and loads it into memory by itself.

### Using Pre-built Docker Image from GitHub Container Registry (Recommended)

1. **Create a `.env` file** from `.env.example`

2. **Run the container**
   ```bash
   docker run -d \
     --name gtfs_app \
     --env-file .env \
     -v gtfs_data:/app/gtfs-data \
     -p 8507:8507 \
     ghcr.io/jouca/idfm_gtfs-rt:latest
   ```

> The application will be available at `http://localhost:8507`

### Using Docker Compose (Build from Source)

```bash
git clone https://github.com/Jouca/IDFM_GTFS-RT.git
cd IDFM_GTFS-RT
cp .env.example .env   # then edit it
docker compose up -d
```

The provided `docker-compose.yml` is the one of the public instance: it relies on an external `proxy` network (Traefik) and publishes no port. Adapt it to your setup.

### Manual Installation

```bash
cargo build --release
./target/release/idfm-gtfs-rt
```

Runtime files are written in the working directory, the GTFS archives in `gtfs-data/`.

## 🔧 Configuration

Settings come from environment variables, completed by a `.env` file in the working directory (or `/app/.env`). Real environment variables win.

| Variable | Default | Role |
|---|---|---|
| `API_KEY` | none | PRIM API key |
| `ODS_TOKEN` | none | data.iledefrance-mobilites.fr token (elevator dataset) |
| `SERVER_PORT` | `8507` | HTTP port |
| `GTFS_URL` | IDFM GTFS | Static GTFS ZIP |
| `GTFSRT_TRIPS_INTERVAL_MS` | `90000` | Trip updates cycle (PRIM quota: 1500 requests a day) |
| `GTFSRT_ALERTS_INTERVAL_MS` | `30000` | Alerts cycle |
| `GTFSRT_PLAUSIBILITY_MAX_DELAY_MINUTES` | `180` | Delay beyond which a journey is not published |
| `SPRING_PROFILES_ACTIVE` | none | `debug` exposes the debug endpoints (name kept for compatibility) |
| `GTFSRT_DEBUG_DUMP` | `false` | Write `entities_trips.json`, used by `/getEntities` |
| `SIRI_URL`, `ALERTS_URL`, `ELEVATORS_URL`, `NETEX_URL` | IDFM | Override the data sources, e.g. to test against recordings |
| `DASHBOARD_TOKEN` | none | Key of the dashboard administration (letters, digits, `-` and `_`) |
| `DASHBOARD_WEBHOOK` | none | Discord or Slack webhook told when a feed or a source stops working |
| `RUST_LOG` | `info` | Log level |

The static GTFS is checked at startup, then at 03:00, 08:00, 13:00 and 17:00 (container local time, UTC by default). An unchanged source is rebuilt once a day at most.

## ✅ Feed validation

An optional container runs the [MobilityData GTFS-RT validator](https://github.com/MobilityData/gtfs-realtime-validator) on both feeds every 6 hours; the dashboard shows the result under « Qualité ». Each run takes about 7 GB of memory for a minute or two. Add `COMPOSE_PROFILES=validator` to `.env`, then `docker compose up -d`. `VALIDATION_HOURS` and `VALIDATION_HEAP` can be set on the container.

## 🧾 Conventions of the TripUpdate feed

- Times of scheduled trips carry their `delay`, in seconds, next to the absolute time.
- Trips affected by a disruption are listed until 15 minutes after their last scheduled stop.
- Trips matching no scheduled trip are published with `schedule_relationship = NEW`.
- `uncertainty`, in seconds: 0 seen at the stop, 60 predicted by the operator, 180 delay applied from another stop, 300 last known delay, 600 timetable only. SIRI gives no error margin: these are the producer's convention.

## 📊 Dashboard

`/dashboard` is public: state of the published files, lines and their plans, stops, a map of the vehicles (positions estimated from the timetable) and data quality.

The request traffic, the system and the log are reserved to the administrator, who signs in at `/dashboard/admin` with `DASHBOARD_TOKEN`. Without a key the administration is disabled. Use a long random one, for instance `openssl rand -hex 24`.

The request log holds IP addresses. It stays in memory and is never written to disk.

## 📡 API Endpoints

### GET `/gtfs-rt-alerts-idfm`
Download GTFS-RT alerts feed (Protocol Buffer format)

**Response**: Binary `.pb` file containing two types of alerts:
- **Service disruptions**: delays, cancellations, and transit alerts from IDFM
- **Elevator outages**: `ACCESSIBILITY_ISSUE` alerts (cause `TECHNICAL_PROBLEM`, severity `WARNING`) for each elevator with status `notavailable`, sourced from the IDFM `etat-des-ascenseurs` open-data. Each alert references the parent station via `informed_entity.stop_id = "IDFM:{zdcid}"`.

**Example**:
```bash
curl -O http://localhost:8507/gtfs-rt-alerts-idfm
```

---

### GET `/gtfs-rt-trips-idfm`
Download GTFS-RT trip updates feed (Protocol Buffer format)

**Response**: Binary `.pb` file containing trip updates with `stop_time_properties.assigned_stop_id` set on each `StopTimeUpdate` where SIRI Lite provides an `ExpectedQuayRef`. This field indicates the real-time platform or track assignment without altering the scheduled `stop_id`.

Use this feed together with the enriched GTFS from `/gtfs` to display platform/track numbers to passengers.

**Example**:
```bash
curl -O http://localhost:8507/gtfs-rt-trips-idfm
```

---

### POST `/getEntities`
Retrieve specific trip entities by their IDs

**Parameters**:
- `tripIds` (required): Comma-separated list of trip IDs

**Example**:
```bash
curl -X POST "http://localhost:8507/getEntities?tripIds=trip1,trip2,trip3"
```

**Response**: JSON object mapping trip IDs to their entity data

---

### GET `/gtfs`
Download the enriched GTFS static ZIP file

**Response**: A ZIP file equivalent to the standard IDFM GTFS feed with the following enrichments:

**`stops.txt`**
- `platform_code` column populated for existing quay-level stops (e.g. `IDFM:471134`) from the IDFM NeTEx stop referential (PRIM)
- New rows appended for quay stops present in the referential but missing from the standard GTFS feed, with coordinates and `parent_station`
- Virtual elevator stops (`location_type=2`, `stop_id=IDFM:elevator:{id}`) added for stations where no entrance node already exists

**`pathways.txt`** *(generated)*
- Elevator pathways (`pathway_mode=5`, `is_bidirectional=1`) connecting elevator stops to the nearest platform in the same station, with traversal time estimated from distance at 0.5 m/s (minimum 30 s), sourced from the IDFM `etat-des-ascenseurs` open-data dataset

This file is intended to be used alongside `/gtfs-rt-trips-idfm` so consumers can resolve `assigned_stop_id` values to their platform codes.

**Example**:
```bash
curl -O http://localhost:8507/gtfs
```

---

### GET `/siri-lite` *(debug profile only)*
Download the raw SIRI-Lite data as pretty-printed JSON

**Response**: JSON file containing the last SIRI-Lite response fetched from IDFM, formatted with 4-space indentation. Only available when the application is started with `SPRING_PROFILES_ACTIVE=debug`.

---

### GET `/alerts-data` *(debug profile only)*
Download the raw alerts data as pretty-printed JSON

**Response**: JSON file containing the last alerts response fetched from IDFM, formatted with 4-space indentation. Only available when the application is started with `SPRING_PROFILES_ACTIVE=debug`.

## 🏗️ Project Structure

```
src/
├── main.rs, app.rs     # Entry point, HTTP server and periodic jobs
├── config.rs           # Environment settings
├── http.rs             # Endpoints, validators, compression
├── alerts.rs           # Disruption and elevator alerts, stop closures
├── monitor.rs          # Job runs, upstream calls and warnings, for the dashboard
├── dashboard/          # Web dashboard (Leaflet is vendored, see LEAFLET-LICENSE)
├── gtfs/
│   ├── mod.rs          # In-memory GTFS and its indexes
│   ├── fetch.rs        # Download, rebuild decision, loading
│   ├── repair.rs       # Fixes of known defects of the archive
│   ├── enrich.rs       # Platform codes, missing quays, elevator pathways, fares
│   └── finder.rs       # Matching real-time calls to scheduled trips
├── trips/              # SIRI-Lite to TripUpdates
└── pb/                 # Generated GTFS-Realtime types
```

## 🔄 How It Works

1. The static GTFS is downloaded, repaired and enriched into `gtfs-data/IDFM-gtfs-enriched.zip`:
   - `platform_code` and missing quays in `stops.txt`, from the IDFM NeTEx referential
   - elevator entrances and `pathways.txt` (`pathway_mode=5`), from `etat-des-ascenseurs`
   - GTFS-Fares v2 files
2. It is loaded into memory and swapped in atomically, so requests and cycles are never interrupted.
3. Each cycle, SIRI-Lite journeys are matched to scheduled trips and published as TripUpdates, with `stop_time_properties.assigned_stop_id` where a platform is known.
4. Disruptions become alerts; blocking ones also mark the closed stops `SKIPPED` in the TripUpdates.
5. Out-of-service elevators become `ACCESSIBILITY_ISSUE` alerts.

If the enrichment fails, the source archive is served as is. If SIRI is unavailable for 10 cycles in a row, the feed is published without real-time data.

## 🐳 Docker Deployment

`docker-compose.yml` sets a 6 GB memory limit and 8 CPUs, on port 8507.

### Memory

Measured with the IDFM feed (14.5 million stop times) and a simulated SIRI-Lite payload of 30,000 journeys (270 MB of JSON): between 1.6 and 2.8 GB while running, with peaks up to 3.4 GB across runs when the static GTFS is replaced, the old and the new one being in memory together. The peak follows the size of the SIRI payload.

```bash
make deploy              # build, restart and drop the dangling images
docker compose logs -f   # follow the logs
docker compose down      # stop
```

## 🧪 Testing

```bash
cargo test
cargo clippy --all-targets
```

Without a local toolchain:

```bash
docker run --rm -v "$PWD:/app" -w /app rust:1-bookworm cargo test
```

## 📝 Development

`src/pb/transit_realtime.rs` is generated with `prost-build` from `proto/gtfs-realtime.proto` and committed, so that building needs no `protoc`. Regenerate it only when the specification changes.

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

1. Fork the repository
2. Create your feature branch (`git checkout -b feature/AmazingFeature`)
3. Commit your changes (`git commit -m 'Add some AmazingFeature'`)
4. Push to the branch (`git push origin feature/AmazingFeature`)
5. Open a Pull Request

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 👤 Author

[@Jouca](https://github.com/Jouca)

## 🙏 Acknowledgments

- [Arno Cellarier](mailto:bonjour@arnocellarier.fr) for contribution & helping with a better matching algorithm for RATP lines.

- [IDFM (Île-de-France Mobilités)](https://www.iledefrance-mobilites.fr/) for providing transit data
- [MobilityData](https://mobilitydata.org/) for GTFS-Realtime specifications

## 📚 Resources

- [GTFS-Realtime Specification](https://gtfs.org/realtime/)
- [SIRI-Lite Documentation](https://www.siri-cen.eu/)
- [API for GTFS-RT Trips: Next Departures (Île-de-France Mobilités platform) – Global Query](https://prim.iledefrance-mobilites.fr/en/apis/idfm-ivtr-requete_globale)
- [API for GTFS-RT Alerts: Traffic Info Messages – Global Query](https://prim.iledefrance-mobilites.fr/en/apis/idfm-disruptions_bulk)

## 🔍 Troubleshooting

**No data in the feeds**
- Check that `API_KEY` is set and valid, and read the logs for HTTP errors
- Trip updates start once the static GTFS is loaded; the first start downloads and enriches it
- Check that `GTFS_URL`, if set, points to a valid GTFS ZIP

**The container is killed**
- Check that `mem_limit` leaves room for the peak during a GTFS replacement (about 3.5 GB, see [Memory](#memory))

**Debug logging**: set `RUST_LOG=debug`.

## 🐛 Issues

If you encounter any issues, please file a bug report on the [GitHub Issues](https://github.com/Jouca/IDFM_GTFS-RT/issues) page.

---

**Note**: This is an unofficial project and is not affiliated with IDFM or Île-de-France Mobilités.
