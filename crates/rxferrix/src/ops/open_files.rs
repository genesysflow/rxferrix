//! The process's limit on open files, which `serve` raises: every connection takes one, and a server that runs out can't
//! accept any, HTTP and health checks included. The soft limit is often 1,024 (a login shell, some container hosts)
//! under a hard limit in the hundreds of thousands, and a process may raise the one to the other without privileges.

/// Open files `serve` wants besides its WebSockets: HTTP connections, the database's connections, storage, logs.
const BESIDES_SOCKETS: u64 = 512;

/// More than this is never asked for: some hosts' hard limit is a billion, and children that close every possible
/// descriptor take minutes with it.
const ENOUGH: u64 = 1 << 20;

/// macOS refuses a limit above this for some hard limits it reports (`OPEN_MAX`).
const FALLBACK: u64 = 10_240;

/// The soft limit to set, if it should be raised.
fn target(soft: u64, hard: u64, wanted: u64) -> Option<u64> {
    let target = hard.min(ENOUGH.max(wanted));
    (target > soft).then_some(target)
}

/// The open files a server with this `max_sockets` (0: no limit) needs.
fn wanted(max_sockets: usize) -> u64 {
    (max_sockets as u64).saturating_add(BESIDES_SOCKETS)
}

/// Raise the soft limit towards the hard one; the limit now in effect.
fn raise(wanted: u64) -> nix::Result<u64> {
    use nix::sys::resource::{Resource::RLIMIT_NOFILE, getrlimit, setrlimit};

    // `rlim_t` is 64 bits wide on some targets only.
    #[allow(clippy::unnecessary_cast)]
    let (soft, hard) = getrlimit(RLIMIT_NOFILE).map(|(s, h)| (s as u64, h as u64))?;
    let Some(target) = target(soft, hard, wanted) else { return Ok(soft) };
    for limit in [target, target.min(FALLBACK)] {
        if limit > soft && setrlimit(RLIMIT_NOFILE, limit as _, hard as _).is_ok() {
            return Ok(limit);
        }
    }
    Ok(soft)
}

/// Raise the limit for a server with this `max_sockets`, and (with `warn`) warn if it stays too low for them.
pub(crate) fn raise_for(max_sockets: usize, warn: bool) {
    let wanted = wanted(max_sockets);
    match raise(wanted) {
        Ok(limit) if limit < wanted && warn => tracing::warn!(
            "this process can open {limit} files, too few for the {max_sockets} WebSockets --max-sockets allows: at the \
             limit the server accepts no connections at all. Raise the hard limit (LimitNOFILE= in systemd, `docker run \
             --ulimit nofile=65536`), or lower --max-sockets"
        ),
        Ok(limit) => tracing::debug!(limit, "open files"),
        Err(e) => tracing::debug!("reading the open file limit failed: {e}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_soft_limit_goes_up_to_the_hard_one_within_reason() {
        let wanted = wanted(10_000);
        assert_eq!(wanted, 10_512);
        assert_eq!(target(1024, 524_288, wanted), Some(524_288));
        assert_eq!(target(1024, 4096, wanted), Some(4096), "as far as it goes");
        assert_eq!(target(524_288, 524_288, wanted), None);
        assert_eq!(target(1024, u64::MAX, wanted), Some(ENOUGH), "no hard limit");
        assert_eq!(target(u64::MAX, u64::MAX, wanted), None, "never lowered");
        assert_eq!(target(1024, u64::MAX, 5_000_000), Some(5_000_000), "more sockets than that are allowed");
    }

    /// In a process of its own: the limit is the whole process's, and other tests may run in this one.
    #[test]
    fn a_low_limit_is_raised() {
        use nix::sys::resource::{Resource::RLIMIT_NOFILE, getrlimit, setrlimit};

        const CHILD: &str = "RXFERRIX_TEST_OPEN_FILES_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let name = "ops::open_files::tests::a_low_limit_is_raised";
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            let output = child.args([name, "--exact"]).env(CHILD, "1").output().unwrap();
            let log = String::from_utf8_lossy(&output.stdout);
            assert!(output.status.success() && log.contains("1 passed"), "{log}");
            return;
        }
        let (_, hard) = getrlimit(RLIMIT_NOFILE).unwrap();
        setrlimit(RLIMIT_NOFILE, 256, hard).unwrap();
        let limit = raise(wanted(10_000)).unwrap();
        assert!(limit > 256, "{limit}");
        #[allow(clippy::unnecessary_cast)]
        let now = getrlimit(RLIMIT_NOFILE).unwrap().0 as u64;
        assert_eq!(now, limit);
    }
}
