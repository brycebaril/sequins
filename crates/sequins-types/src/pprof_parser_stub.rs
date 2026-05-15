//! Windows-compatible stub for pprof parsing.
//!
//! Sequins' current parser depends on the `pprof` crate, which is not yet
//! buildable in this workspace on Windows. We keep the public API available
//! and return a clear runtime error instead of failing to compile the whole
//! workspace.

use crate::error::{Error, Result};
use crate::models::{ProfileId, ProfileSample, ProfileType, Timestamp, TraceId};

pub fn parse_pprof_to_samples(
    _profile_id: &ProfileId,
    _service_name: &str,
    _profile_type: &ProfileType,
    _data: &[u8],
    _timestamp: Timestamp,
    _trace_id: Option<&TraceId>,
) -> Result<Vec<ProfileSample>> {
    Err(Error::Other(
        "pprof parsing is not currently supported on Windows builds".to_string(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn returns_clear_windows_error() {
        let profile_id = ProfileId::new();
        let err = parse_pprof_to_samples(
            &profile_id,
            "test-service",
            &ProfileType::Cpu,
            b"data",
            Timestamp::from_secs(1),
            None,
        )
        .unwrap_err();

        assert!(
            err.to_string()
                .contains("not currently supported on Windows"),
            "unexpected error: {err}"
        );
    }
}
