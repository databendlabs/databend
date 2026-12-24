// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::io::Read;

/// Drain stderr while pip runs. Keep a bounded tail even for long build logs,
/// and never echo arbitrary index URLs, credentials or build output into SQL.
pub(crate) fn failure_reason(mut stderr: impl Read) -> &'static str {
    const LIMIT: usize = 16 * 1024;
    let mut tail = Vec::with_capacity(LIMIT);
    let mut buf = [0; 4096];
    loop {
        let n = match stderr.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return "could not read pip diagnostics",
        };
        tail.drain(..(tail.len() + n).saturating_sub(LIMIT));
        tail.extend_from_slice(&buf[..n]);
    }

    // pip also reports 'No matching distribution' after exhausting retries.
    let text = String::from_utf8_lossy(&tail);
    if text.contains("CERTIFICATE_VERIFY_FAILED") {
        "TLS certificate verification failed"
    } else if text.contains("401 Client Error")
        || text.contains("403 Client Error")
        || text.contains("401 Error")
    {
        "package index access denied"
    } else if text.contains("Retrying (")
        || text.contains("ConnectionError")
        || text.contains("timed out")
    {
        "package download or index connection failed"
    } else if text.contains("No matching distribution found") {
        "no matching distribution found for the package, version and platform"
    } else if text.contains("ResolutionImpossible") {
        "conflicting dependencies"
    } else if text.contains("Failed building wheel") || text.contains("Failed to build") {
        "package build failed"
    } else {
        "pip reported an unrecognized error"
    }
}

#[cfg(test)]
mod tests {
    use super::failure_reason;

    #[test]
    fn distinguishes_download_failure_from_missing_distribution() {
        let mut log =
            b"WARNING: Retrying (Retry(total=0)) https://private.example/token\n".to_vec();
        let missing = b"ERROR: No matching distribution found for example\n";
        log.extend_from_slice(missing);
        assert_eq!(
            failure_reason(&log[..]),
            "package download or index connection failed"
        );
        assert!(failure_reason(&missing[..]).starts_with("no matching distribution"));
    }

    #[test]
    fn ignores_stale_diagnostics_and_private_output() {
        let mut log = b"Retrying (".to_vec();
        log.resize(100_000, b'x');
        log.extend_from_slice(b"\xffERROR: ResolutionImpossible https://private.example/token");
        assert_eq!(failure_reason(&log[..]), "conflicting dependencies");
    }
}
