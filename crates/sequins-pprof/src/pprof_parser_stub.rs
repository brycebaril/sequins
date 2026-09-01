//! Windows-compatible stub for pprof parsing.
//!
//! The `pprof` crate does not compile on Windows (its signal/thread code pulls
//! in nix/pthread types even with default features disabled), so on Windows we
//! keep the public API available and return a clear runtime error instead of
//! failing to compile the whole workspace. The OSS tree does not invoke the
//! parser directly; profile ingestion is handled by sequins-pro deployments,
//! which run on Unix.

use sequins_traits::{Error, Result};
use sequins_types::models::{ProfileId, ProfileSample, ProfileType, Timestamp, TraceId};

/// Windows stub — mirrors [`crate::pprof_parser::parse_pprof_to_samples`].
pub fn parse_pprof_to_samples(
    _profile_id: &ProfileId,
    _service_name: &str,
    _profile_type: &ProfileType,
    _data: &[u8],
    _timestamp: Timestamp,
    _trace_id: Option<&TraceId>,
) -> Result<Vec<ProfileSample>> {
    Err(Error::Other(
        "pprof parsing is not supported on Windows builds".to_string(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn returns_clear_windows_error() {
        let profile_id = ProfileId::new();
        let profile_type = ProfileType::Cpu;
        let timestamp = Timestamp::from_nanos(0);
        let result =
            parse_pprof_to_samples(&profile_id, "svc", &profile_type, &[], timestamp, None);
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("not supported on Windows"));
    }
}
