//! GTFS-Realtime messages, generated once from `proto/gtfs-realtime.proto` with prost-build so that
//! building the project needs no `protoc`. Do not edit `transit_realtime.rs` by hand.

#[allow(deprecated, clippy::all)]
#[rustfmt::skip]
mod transit_realtime;

pub use transit_realtime::*;
