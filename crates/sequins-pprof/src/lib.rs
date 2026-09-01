//! sequins-pprof — pprof binary format parser for Sequins
//!
//! Isolates the `pprof`, `prost`, and `prost-types` dependencies so that
//! crates that don't need profile parsing don't pull in those heavy deps.

#[cfg(not(target_os = "windows"))]
pub mod pprof_parser;
/// Windows stub for the pprof parser API
#[cfg(target_os = "windows")]
#[path = "pprof_parser_stub.rs"]
pub mod pprof_parser;
