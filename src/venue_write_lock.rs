use std::{
    fs,
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Result, bail};
use std::io::Write;

const STALE_AFTER: Duration = Duration::from_secs(30);
// Short retry interval lets a waiting process win the brief gap another
// writer leaves between consecutive local writes.
const RETRY_INTERVAL: Duration = Duration::from_millis(1);

/// Cross-process lock for serializing perpetual venue writes.
///
/// The local perpetual ledger binds a new engine sequence immediately after an
/// amend, before the ingestor has necessarily applied a fill that preceded the
/// amend. A fill landing between those two steps is rejected as
/// `UnknownSequence` and moves the target close-only. The maker and simulator
/// run on the same host, so they serialize perp submit/amend/cancel/take work
/// through this lease to keep fills and sequence rebinds ordered.
pub struct VenueWriteLock {
    path: PathBuf,
    token: String,
}

impl VenueWriteLock {
    pub async fn acquire(path: impl AsRef<Path>, timeout: Duration) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let token = format!(
            "{}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |duration| duration.as_nanos()),
            std::thread::current().name().unwrap_or("worker")
        );
        let deadline = Instant::now() + timeout;
        loop {
            match fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
            {
                Ok(mut file) => {
                    if let Err(error) = file.write_all(token.as_bytes()) {
                        let _ = fs::remove_file(&path);
                        return Err(error.into());
                    }
                    return Ok(Self { path, token });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    if is_stale(&path) {
                        let _ = fs::remove_file(&path);
                        continue;
                    }
                    if Instant::now() >= deadline {
                        bail!("venue write lock wait exceeded for {}", path.display());
                    }
                    tokio::time::sleep(RETRY_INTERVAL).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
}

fn is_stale(path: &Path) -> bool {
    fs::metadata(path)
        .ok()
        .and_then(|metadata| metadata.modified().ok())
        .and_then(|modified| modified.elapsed().ok())
        .is_some_and(|age| age > STALE_AFTER)
}

impl Drop for VenueWriteLock {
    fn drop(&mut self) {
        // Only remove the file if it is still our lease. A stale lease could
        // have been reclaimed by another process while this one was stopping.
        if fs::read_to_string(&self.path)
            .ok()
            .is_some_and(|content| content == self.token)
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub fn default_venue_lock_path(target: &str) -> PathBuf {
    let sanitized: String = target
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') {
                ch
            } else {
                '_'
            }
        })
        .collect();
    std::env::temp_dir().join(format!("liquidity-rs-{sanitized}.venue.lock"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn lock_is_exclusive_and_reusable_after_drop() {
        let path = std::env::temp_dir().join(format!(
            "liquidity-rs-lock-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |duration| duration.as_nanos())
        ));
        let first = VenueWriteLock::acquire(&path, Duration::from_millis(500))
            .await
            .unwrap();
        assert!(
            VenueWriteLock::acquire(&path, Duration::from_millis(50))
                .await
                .is_err()
        );
        drop(first);
        let second = VenueWriteLock::acquire(&path, Duration::from_millis(500))
            .await
            .unwrap();
        drop(second);
        assert!(!path.exists());
    }
}
