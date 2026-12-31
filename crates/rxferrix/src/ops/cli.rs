//! Command line of the operations features: the flags `serve` takes ([`OpsServeArgs`]) and the `backup`, `restore`,
//! `export` and `import` commands. `crate::cli` wires them in.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context;
use clap::Args;

use super::backup::{self, BackupSpec, BackupTarget, RestoreOptions, ScheduledBackup, SnapshotSource};
use super::export::{self, ExportFormat, ExportOptions, ImportMode, ImportOptions};
use super::tls::{AcmeSettings, Listen};
use crate::runtime::{App, AppOptions};
use crate::storage::{StorageBackend, StorageConfig};

/// Operations flags of `serve`: metrics, scheduled backups, TLS.
#[derive(Args, Debug, Clone)]
pub struct OpsServeArgs {
    /// Serve Prometheus metrics at /metrics.
    #[arg(long, env = "RXFERRIX_METRICS")]
    pub metrics: bool,
    /// With --metrics: require `Authorization: Bearer <TOKEN>` on /metrics.
    #[arg(long, env = "RXFERRIX_METRICS_TOKEN", value_name = "TOKEN", hide_env_values = true)]
    pub metrics_token: Option<String>,

    /// Take a backup this often, e.g. `6h`, `1d`, `30m` (runs as the cron `rxferrix-backup`).
    #[arg(long, value_name = "DURATION", value_parser = super::parse_duration)]
    pub backup_every: Option<Duration>,
    /// With --backup-every: how many scheduled backups to keep.
    #[arg(long, value_name = "N", default_value_t = 7)]
    pub backup_keep: u32,
    /// Where backups go (scheduled ones and those made from the dashboard): a directory, file:///dir or
    /// s3://bucket/prefix (credentials from the AWS_* variables). Default: <dir>/backups.
    #[arg(long, env = "RXFERRIX_BACKUP_TO", value_name = "LOCATION")]
    pub backup_to: Option<String>,
    /// Include aux.db (the execution log and the job history) in scheduled backups.
    #[arg(long)]
    pub backup_with_aux: bool,
    /// Include the blobs of stored files (local storage only) in scheduled backups.
    #[arg(long)]
    pub backup_with_files: bool,

    /// Replicate continuously to a directory, file:///dir or s3://bucket/prefix: every commit is journaled and
    /// shipped in segments, with periodic snapshots, for point-in-time restores (`restore --from`).
    #[arg(long, env = "RXFERRIX_REPLICATE_TO", value_name = "LOCATION")]
    pub replicate_to: Option<String>,
    /// With --replicate-to: ship new commits this often (e.g. `1s`, `10s`).
    #[arg(long, value_name = "DURATION", default_value = "1s", value_parser = super::parse_duration)]
    pub replicate_every: Duration,
    /// With --replicate-to: while the only new commits are the scheduler's own progress (crons firing, jobs running
    /// and finishing), ship them at most this often (e.g. `60s`, `5m`; `0s` ships them like any other commit).
    #[arg(long, value_name = "DURATION", default_value = "60s", value_parser = super::parse_duration)]
    pub replicate_jobs_every: Duration,
    /// With --replicate-to: take a snapshot this often (e.g. `24h`, `6h`).
    #[arg(long, value_name = "DURATION", default_value = "24h", value_parser = super::parse_duration)]
    pub snapshot_every: Duration,
    /// With --replicate-to: how far back point-in-time restores reach (older snapshots and segments are deleted).
    #[arg(long, value_name = "DURATION", default_value = "7d", value_parser = super::parse_duration)]
    pub replicate_keep: Duration,
    /// With --replicate-to: journal kept locally while the target is unreachable before it is dropped (a new
    /// generation starts when the target is back), e.g. `1GB`, `200MB`.
    #[arg(long, value_name = "SIZE", default_value = "1GB", value_parser = crate::cli::parse_size)]
    pub replicate_max_pending: u64,

    /// Let other servers follow this one (`--follow`), which then answer queries and live subscriptions from a copy of
    /// the data: listen for them on this address, e.g. `0.0.0.0:8091`. The connections are encrypted, and only servers
    /// with the same `auth_secret.key` get anything.
    #[arg(long, env = "RXFERRIX_FOLLOWERS", value_name = "ADDR")]
    pub followers: Option<SocketAddr>,
    /// Follow the server with this --followers address: serve queries and live subscriptions from a copy of its data,
    /// and pass everything else on to it: mutations and actions, signing in, files. The data directory needs the
    /// primary's `auth_secret.key`.
    #[arg(long, env = "RXFERRIX_FOLLOW", value_name = "HOST:PORT", value_parser = host_port)]
    #[arg(conflicts_with_all = ["followers", "backup_every", "olap"])]
    pub follow: Option<String>,
    /// With --follow: /api/health answers 503 while this server's data is more than this far behind the primary's (it
    /// can't reach the primary, or doesn't keep up with it). `0s`: never.
    #[arg(long, env = "RXFERRIX_FOLLOW_STALE_AFTER", value_name = "DURATION", default_value = "60s")]
    #[arg(value_parser = super::parse_duration)]
    pub follow_stale_after: Duration,

    /// With --followers or --servers: how long the changes are kept for a server that is away. One that comes back later
    /// gets a new copy of the database, by itself.
    #[arg(long, env = "RXFERRIX_FOLLOWER_GRACE", value_name = "DURATION", default_value = "1h")]
    #[arg(value_parser = super::parse_duration)]
    pub follower_grace: Duration,
    /// With --followers or --servers: at most how much of changes is kept for them, on the disk of each server.
    #[arg(long, env = "RXFERRIX_FOLLOWER_MAX_PENDING", value_name = "SIZE", default_value = "1GB")]
    #[arg(value_parser = crate::cli::parse_size)]
    pub follower_max_pending: u64,

    /// One of three or more servers that elect a primary among them: `a=10.0.0.1:8091,b=10.0.0.2:8091,c=10.0.0.3:8091`,
    /// each with its name and the address where the others reach it, the same names on every server. All answer
    /// everything, like a primary (--followers) and those that follow it; when the primary is gone, another one takes
    /// its place, with every write that was answered: a write is answered once a majority of the servers has it on disk.
    /// The first server's database is the one they start with. A server that isn't in the list and says where it is
    /// (--server-address) joins them, as with --join. All need the same `auth_secret.key`. Without
    /// --storage, each has all stored files in its data directory.
    #[arg(long, env = "RXFERRIX_SERVERS", value_name = "NAME=HOST:PORT", value_delimiter = ',', value_parser = server)]
    #[arg(requires = "server_name", conflicts_with_all = ["followers", "follow"])]
    pub servers: Vec<(String, String)>,
    /// Be one more of the servers of --servers, which go on meanwhile: the address of any of them (or several, should one
    /// be gone). It gets a copy of everything, then counts like the others. Only with the same version of the app and
    /// the same `auth_secret.key`. Once it has joined, this changes nothing: it can stay. `servers remove` is the way
    /// back.
    #[arg(long, env = "RXFERRIX_JOIN", value_name = "HOST:PORT", value_delimiter = ',', value_parser = host_port)]
    #[arg(requires = "server_name", requires = "server_address")]
    #[arg(conflicts_with_all = ["servers", "followers", "follow"])]
    pub join: Vec<String>,
    /// With --servers: how long the primary may be silent before the others elect another one. Too short a time loses
    /// nothing, but has them change for no reason.
    #[arg(long, env = "RXFERRIX_PRIMARY_AFTER", value_name = "DURATION", default_value = "5s")]
    #[arg(value_parser = super::parse_duration)]
    pub primary_after: Duration,

    /// With --follow, for an app with a database per org: have orgs on this server too, which are then read and written
    /// here. Every server serves every org, wherever it is, and orgs move between servers while they are used. A name
    /// for this server that no other has, and that it keeps. With --servers: which of them this is. With --join: a new
    /// name.
    #[arg(long, env = "RXFERRIX_SERVER_NAME", value_name = "NAME")]
    pub server_name: Option<String>,
    /// With --server-name: listen for the other servers on this address, e.g. `0.0.0.0:8092`. Encrypted like
    /// --followers, and only for servers with the same `auth_secret.key`. With --servers, this isn't needed: by default
    /// the port of this server's address in the list, on every interface.
    #[arg(long, env = "RXFERRIX_PEERS", value_name = "ADDR", requires = "server_name")]
    pub peers: Option<SocketAddr>,
    /// With --server-name: where the other servers reach --peers, if that isn't an address of one interface. With
    /// --servers, by default the address in the list. When it changes, start this server with the new one: it tells the
    /// others.
    #[arg(long, env = "RXFERRIX_SERVER_ADDRESS", value_name = "HOST:PORT", requires = "server_name")]
    #[arg(value_parser = host_port)]
    pub server_address: Option<String>,
    /// With --server-name or --followers: the group of servers this one is in (`ctx.orgs.set_group`), such as `quiet`
    /// for few orgs that pay for it. Default: `default`, which also has the orgs that aren't in another group.
    #[arg(long, env = "RXFERRIX_SERVER_GROUP", value_name = "GROUP")]
    pub server_group: Option<String>,
    /// With --server-name or --followers: the most orgs this server gets (1: one that has a server to itself).
    #[arg(long, env = "RXFERRIX_SERVER_MAX_ORGS", value_name = "N")]
    pub server_max_orgs: Option<u32>,

    /// Keep an analytics copy of the data in DuckDB (`<data dir>/olap.duckdb`) for read-only SQL from actions
    /// (`ctx.olap`). Needs a binary built with the `olap` feature. With --servers, each server has one of its own.
    #[arg(long, env = "RXFERRIX_OLAP")]
    pub olap: bool,
    /// With --olap: DuckDB's memory limit, e.g. `2GB` (default: a quarter of the memory; of the container's limit
    /// when that is less).
    #[arg(long, value_name = "SIZE", requires = "olap", value_parser = crate::cli::parse_size)]
    pub olap_memory: Option<u64>,
    /// With --olap: DuckDB's worker threads (default: half the cores).
    #[arg(long, value_name = "N", requires = "olap")]
    pub olap_threads: Option<usize>,
    /// With --olap: the most a query may spill to disk (`<data dir>/olap.duckdb.tmp`) when it doesn't fit in memory.
    #[arg(long, value_name = "SIZE", default_value = "4GB", value_parser = crate::cli::parse_size)]
    pub olap_temp_limit: u64,
    /// With --olap: the longest an analytics query takes, waiting for a free slot included (then it is interrupted).
    #[arg(long, value_name = "DURATION", default_value = "30s", value_parser = super::parse_duration)]
    pub olap_timeout: Duration,
    /// With --olap: past this much journal waiting to be applied, rebuild the copy instead of following it.
    #[arg(long, value_name = "SIZE", default_value = "512MB", value_parser = crate::cli::parse_size)]
    pub olap_max_lag: u64,

    /// Serve HTTPS for DOMAIN (comma-separated for several) with automatic Let's Encrypt certificates.
    #[arg(long, value_name = "DOMAIN", value_delimiter = ',', env = "RXFERRIX_HTTPS")]
    pub https: Vec<String>,
    /// With --https or --tls-cert: the HTTPS address.
    #[arg(long, value_name = "ADDR", default_value = "0.0.0.0:443")]
    pub https_addr: SocketAddr,
    /// With --https or --tls-cert: a plain-HTTP address that redirects to HTTPS, or `off`. Default: 0.0.0.0:80 with
    /// --https, off with --tls-cert.
    #[arg(long, value_name = "ADDR|off")]
    pub http_redirect: Option<String>,
    /// With --https: contact email for the Let's Encrypt account (repeatable).
    #[arg(long, env = "RXFERRIX_ACME_EMAIL", value_name = "EMAIL")]
    pub acme_email: Vec<String>,
    /// With --https: use Let's Encrypt's staging directory (untrusted test certificates).
    #[arg(long)]
    pub acme_staging: bool,
    /// With --https: where certificates are cached. Default: <dir>/acme.
    #[arg(long, value_name = "DIR")]
    pub acme_cache: Option<PathBuf>,
    /// Serve HTTPS with this PEM certificate chain (with --tls-key).
    #[arg(long, value_name = "PEM", requires = "tls_key", conflicts_with = "https")]
    pub tls_cert: Option<PathBuf>,
    /// The PEM private key of --tls-cert.
    #[arg(long, value_name = "PEM", requires = "tls_cert")]
    pub tls_key: Option<PathBuf>,
    /// With --tls-cert: re-read the certificate and key this often and use them for new connections when they
    /// changed (renewals without a restart; a pair that doesn't load is ignored and logged). `0` turns it off.
    #[arg(long, value_name = "DURATION", default_value = "30s", value_parser = super::parse_duration)]
    pub tls_reload_every: Duration,
    /// With --https or --tls-cert: don't send `Strict-Transport-Security` (sent by default, for a year, so browsers
    /// stop trying plain HTTP). For a certificate browsers don't trust, such as a self-signed one in a test setup.
    #[arg(long, env = "RXFERRIX_NO_HSTS")]
    pub no_hsts: bool,
    /// Let administrators restart the server from the dashboard, to apply a staged restore or a new server key: it shuts
    /// down gracefully and exits with CODE, for a supervisor to start it again (systemd: `Restart=on-failure` or
    /// `RestartForceExitStatus=CODE`; Docker: a restart policy). Without it, both wait for a manual restart.
    #[arg(long, env = "RXFERRIX_RESTART_EXIT_CODE", value_name = "CODE", value_parser = clap::value_parser!(i32).range(1..=255))]
    pub restart_exit_code: Option<i32>,
}

fn server(s: &str) -> Result<(String, String), String> {
    let (name, address) = s.trim().split_once('=').ok_or("expected NAME=HOST:PORT")?;
    Ok((name.trim().to_string(), host_port(address)?))
}

fn host_port(s: &str) -> Result<String, String> {
    match s.trim().rsplit_once(':') {
        Some((host, port)) if !host.is_empty() && port.parse::<u16>().is_ok_and(|p| p > 0) => Ok(s.trim().to_string()),
        _ => Err("expected HOST:PORT".into()),
    }
}

impl OpsServeArgs {
    pub(crate) fn feed(&self) -> super::follow::FeedOptions {
        let (grace, max_pending) = (self.follower_grace, self.follower_max_pending);
        super::follow::FeedOptions { grace, max_pending, ..Default::default() }
    }

    /// Apply metrics and backup settings to the app's options (scheduled backups become a cron).
    pub fn apply(&self, options: &mut AppOptions) {
        if self.metrics {
            options.ops.metrics.enabled = true;
        }
        if let Some(token) = self.metrics_token.clone().filter(|t| !t.is_empty()) {
            options.ops.metrics.token = Some(token);
        }
        if let Some(to) = self.backup_to.clone().filter(|t| !t.trim().is_empty()) {
            options.ops.backup_target = Some(to);
        }
        if self.restart_exit_code.is_some() {
            options.ops.restart = super::restore::RestartHandle::new(self.restart_exit_code);
        }
        if let Some(to) = self.replicate_to.clone().filter(|t| !t.trim().is_empty()) {
            let mut replication = super::replicate::ReplicationOptions::new(to);
            replication.every = self.replicate_every.max(Duration::from_millis(10));
            replication.jobs_every = self.replicate_jobs_every;
            replication.snapshot_every = self.snapshot_every.max(Duration::from_secs(60));
            replication.keep = self.replicate_keep;
            replication.max_pending_bytes = self.replicate_max_pending;
            options.ops.replication = Some(replication);
        }
        if self.olap {
            options.olap.enabled = true;
            options.olap.memory_limit = self.olap_memory;
            options.olap.threads = self.olap_threads;
            options.olap.query_timeout = self.olap_timeout.max(Duration::from_millis(100));
            options.olap.max_lag_bytes = self.olap_max_lag;
            options.olap.max_temp_bytes = self.olap_temp_limit;
        }
        if self.followers.is_some() {
            options.role = super::follow::Role::Primary;
        }
        if self.follow.is_some() {
            options.role = super::follow::Role::Follower;
        }
        // (A follower's has an id too, which is in its data directory: `crate::cli::serve_follower`.)
        if self.followers.is_some() && options.orgs.is_some() {
            use crate::orgs::servers::PRIMARY;
            options.org_server = Some(self.org_server(PRIMARY, PRIMARY));
        }
        if let Some(every) = self.backup_every {
            let schedule = ScheduledBackup {
                to: None,
                keep: self.backup_keep.max(1),
                include_aux: self.backup_with_aux,
                include_files: self.backup_with_files,
            };
            options.scheduler.crons.push(schedule.cron(every));
        }
    }

    /// One of several servers that elect their primary.
    pub(crate) fn elects(&self) -> bool {
        !self.servers.is_empty() || !self.join.is_empty()
    }

    /// `--servers` or `--join`, `--server-name` and `--primary-after`.
    pub(crate) fn cluster(&self) -> crate::Result<super::cluster::Options> {
        let name = self.server_name.clone().unwrap_or_default();
        let listed = self.servers.iter().find(|(of, _)| *of == name).map(|(_, address)| address);
        let (mut servers, mut join) = (self.servers.clone(), self.join.clone());
        // One more than those that begin, with the same command line: it says where it is.
        if listed.is_none() && self.server_address.is_some() {
            join.extend(servers.drain(..).map(|(_, address)| address));
        }
        let options = super::cluster::Options {
            address: self.server_address.as_ref().or(listed).cloned().unwrap_or_default(),
            name,
            servers,
            join,
            after: self.primary_after,
        };
        options.check()?;
        Ok(options)
    }

    /// With `--servers`: where to listen for the others.
    pub(crate) fn peers_address(&self, cluster: &super::cluster::Options) -> crate::Result<SocketAddr> {
        let port = cluster.address.rsplit_once(':').and_then(|(_, port)| port.parse().ok());
        let port: u16 = port.context("--servers: this server's address has no port")?;
        Ok(self.peers.unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], port))))
    }

    /// What this server is among those that have orgs.
    pub(crate) fn org_server(&self, name: &str, id: &str) -> crate::orgs::servers::ServerOptions {
        let mut server = crate::orgs::servers::ServerOptions::new(name, id);
        server.address = self.server_address.clone().or(self.peers.map(|addr| addr.to_string()));
        if let Some(group) = &self.server_group {
            server.group = group.clone();
        }
        server.max_orgs = self.server_max_orgs;
        server
    }

    /// What clap can't check.
    pub(crate) fn check(&self, orgs: bool) -> crate::Result<()> {
        use crate::orgs::{servers::PRIMARY, valid_name};
        anyhow::ensure!(
            self.follow.is_none() || self.replicate_to.is_none() || self.server_name.is_some(),
            "--replicate-to with --follow is for the orgs of a server with a --server-name; the main database's \
             replica is made by the primary"
        );
        if self.elects() {
            self.cluster()?;
            anyhow::ensure!(
                self.backup_every.is_none() || self.backup_to.as_ref().is_some_and(|to| !to.trim().is_empty()),
                "--backup-every with --servers needs --backup-to: a bucket, or a directory that all servers share. The \
                 primary makes the backups, and which server that is changes"
            );
        } else if let Some(name) = &self.server_name {
            anyhow::ensure!(
                self.follow.is_some() && self.peers.is_some(),
                "--server-name is for --servers, or for --follow with --peers"
            );
            anyhow::ensure!(orgs, "--server-name is for an app with a database per org (RxFerrix::orgs)");
            anyhow::ensure!(
                valid_name(name) && name != PRIMARY,
                "--server-name: 1 to 63 lowercase letters, digits and dashes, and not `{PRIMARY}` (the primary)"
            );
            anyhow::ensure!(
                self.server_address.is_some() || self.peers.is_some_and(|a| !a.ip().is_unspecified() && a.port() > 0),
                "--peers listens on every interface: say where the other servers reach it with --server-address"
            );
        }
        if self.server_group.is_some() || self.server_max_orgs.is_some() {
            anyhow::ensure!(
                self.server_name.is_some() || self.followers.is_some(),
                "--server-group and --server-max-orgs are for a server among several (--server-name, --followers)"
            );
        }
        if let Some(group) = &self.server_group {
            anyhow::ensure!(valid_name(group), "--server-group: 1 to 63 lowercase letters, digits and dashes");
        }
        Ok(())
    }

    fn redirect(&self, default_on: bool) -> crate::Result<Option<SocketAddr>> {
        match self.http_redirect.as_deref().map(str::trim) {
            Some("off") | Some("") => Ok(None),
            Some(addr) => Ok(Some(addr.parse().with_context(|| format!("--http-redirect: invalid address `{addr}`"))?)),
            None if default_on => Ok(Some(SocketAddr::from(([0, 0, 0, 0], 80)))),
            None => Ok(None),
        }
    }

    fn domains(&self) -> Vec<String> {
        self.https.iter().map(|d| d.trim().to_ascii_lowercase()).filter(|d| !d.is_empty()).collect()
    }

    /// How to listen: plain HTTP on `http`, or one of the TLS modes.
    pub fn listen(&self, http: SocketAddr, dir: &Path) -> crate::Result<Listen> {
        let domains = self.domains();
        if !domains.is_empty() {
            return Ok(Listen::Acme {
                https: self.https_addr,
                redirect: self.redirect(true)?,
                public_port: None,
                acme: AcmeSettings {
                    domains,
                    emails: self.acme_email.clone(),
                    staging: self.acme_staging,
                    cache_dir: self.acme_cache.clone().unwrap_or_else(|| dir.join("acme")),
                },
            });
        }
        if let (Some(cert), Some(key)) = (&self.tls_cert, &self.tls_key) {
            return Ok(Listen::CertFiles {
                https: self.https_addr,
                redirect: self.redirect(false)?,
                public_port: None,
                cert: cert.clone(),
                key: key.clone(),
                reload_every: (!self.tls_reload_every.is_zero()).then_some(self.tls_reload_every),
            });
        }
        Ok(Listen::Http(http))
    }

    /// The public URL implied by `--https` (`https://<first domain>[:port]`).
    pub fn public_url(&self) -> Option<String> {
        let domain = self.domains().into_iter().next()?;
        let port = self.https_addr.port();
        Some(if port == 443 { format!("https://{domain}") } else { format!("https://{domain}:{port}") })
    }
}

fn runtime() -> crate::Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_multi_thread().enable_all().build()?)
}

fn storage_config(flag: Option<&str>, mut config: StorageConfig) -> crate::Result<StorageConfig> {
    if let Some(location) = flag.filter(|l| !l.trim().is_empty()) {
        config.backend = StorageBackend::parse(location)?;
    }
    Ok(config)
}

// ---------------------------------------------------------------------------------------------------------------------
// backup / restore
// ---------------------------------------------------------------------------------------------------------------------

/// `backup`: take a consistent snapshot (works while the server runs).
#[derive(Args, Debug, Clone)]
pub struct BackupArgs {
    /// Data directory.
    #[arg(long, default_value = "fx_data")]
    pub dir: PathBuf,
    /// Write the archive to this file. Default: <dir>/backups/rxferrix-<time>.tar.zst (or --to).
    #[arg(long, value_name = "FILE", conflicts_with = "to")]
    pub out: Option<PathBuf>,
    /// Store the archive in a directory, file:///dir or s3://bucket/prefix instead.
    #[arg(long, value_name = "LOCATION")]
    pub to: Option<String>,
    /// Back up only this org's database (an app with a database per org). Without it, the main database and every org's
    /// are backed up, each in an archive of its own (`orgs/<directory>/` of the destination).
    #[arg(long, value_name = "NAME")]
    pub org: Option<String>,
    /// Include aux.db (the execution log and the job history).
    #[arg(long)]
    pub with_aux: bool,
    /// Include the blobs of stored files (local storage only).
    #[arg(long)]
    pub with_files: bool,
    /// Include auth_secret.key. Anyone with the archive can then forge sessions and upload URLs.
    #[arg(long)]
    pub include_secret: bool,
    /// Where uploaded files are stored, if not <dir>/storage (as for `serve`).
    #[arg(long, env = "RXFERRIX_STORAGE", value_name = "LOCATION")]
    pub storage: Option<String>,
}

/// The database of the data directory `dir`, or of the org whose directory is `org`.
fn source_of(dir: &std::path::Path, org: Option<&str>, storage: &StorageConfig) -> SnapshotSource {
    let Some(org) = org else { return SnapshotSource::new(dir, storage) };
    let storage_dir = match &storage.backend {
        crate::storage::StorageBackend::Local(Some(shared)) => Some(crate::orgs::keep::path(shared, org)),
        backend => backup::local_storage_dir(&crate::orgs::keep::path(dir, org), backend),
    };
    SnapshotSource { dir: crate::orgs::keep::path(dir, org), storage_dir }
}

pub fn run_backup(args: BackupArgs, storage: StorageConfig) -> crate::Result<()> {
    let storage = storage_config(args.storage.as_deref(), storage)?;
    let org = args.org.as_deref().map(|name| crate::orgs::keep::find(&args.dir, name)).transpose()?;
    let source = source_of(&args.dir, org.as_deref(), &storage);
    let spec =
        BackupSpec { include_aux: args.with_aux, include_files: args.with_files, include_secret: args.include_secret };
    if spec.include_secret {
        eprintln!(
            "warning: the archive includes auth_secret.key: anyone holding it can forge sessions and upload URLs. Keep it safe."
        );
    }
    let now = crate::db::wall_clock_ms();
    let name = backup::archive_name(now, false);
    match (&args.out, &args.to) {
        (Some(out), _) => {
            let manifest = backup::write_archive(&source, &spec, out, now)?;
            println!("Wrote {} (ts {}, {} bytes)", out.display(), manifest.ts, std::fs::metadata(out)?.len());
            if org.is_none() && crate::orgs::keep::list(&args.dir).is_ok_and(|orgs| !orgs.is_empty()) {
                eprintln!("note: this is the main database only; without --out, every org's is backed up too");
            }
        }
        (None, to) => {
            let target = match to {
                Some(t) => BackupTarget::parse(t, &args.dir)?,
                None => BackupTarget::default_for(&args.dir)?,
            };
            let work = tempfile::Builder::new().prefix(".rxferrix-backup-").tempdir_in(&args.dir)?;
            let local = work.path().join(&name);
            let runtime = runtime()?;
            let write = |source: &SnapshotSource, target: &BackupTarget| {
                let _ = std::fs::remove_file(&local);
                let manifest = backup::write_archive(source, &spec, &local, now)?;
                let bytes = std::fs::metadata(&local)?.len();
                let name = backup::archive_name_with_ts(now, false, manifest.ts);
                runtime.block_on(target.upload_file(&local, &name))?;
                println!("Wrote {name} to {} (ts {}, {bytes} bytes)", target.location, manifest.ts);
                Ok::<_, crate::Error>(())
            };
            if let Some(dir) = &org {
                return write(&source, &target.child(&crate::orgs::keep::under(dir)));
            }
            write(&source, &target)?;
            // After the main database: every org it lists has its database by then.
            for (_, dir) in crate::orgs::keep::list(&args.dir)? {
                let source = source_of(&args.dir, Some(&dir), &storage);
                if source.dir.join("data.db").exists() {
                    write(&source, &target.child(&crate::orgs::keep::under(&dir)))?;
                }
            }
        }
    }
    Ok(())
}

/// `restore`: replace the data directory's database with a backup, or with a point in time from a replication
/// target (offline).
#[derive(Args, Debug, Clone)]
pub struct RestoreArgs {
    /// The archive: a file, or s3://bucket/path/to/rxferrix-….tar.zst.
    #[arg(required_unless_present_any = ["cancel", "from"])]
    pub backup: Option<String>,
    /// Cancel the restore staged from the dashboard (it would otherwise be applied at the next start).
    #[arg(long, conflicts_with_all = ["backup", "skip_verify", "storage_dir", "from"])]
    pub cancel: bool,
    /// Restore a point in time from a replication target (what `serve --replicate-to` wrote): a directory,
    /// file:///dir or s3://bucket/prefix. Default point: the newest replicated commit.
    #[arg(long, value_name = "LOCATION", conflicts_with = "backup")]
    pub from: Option<String>,
    /// With --from: the commit ts to restore.
    #[arg(long, value_name = "TS", requires = "from", conflicts_with = "to_time")]
    pub to_ts: Option<u64>,
    /// With --from: the time to restore (RFC 3339, e.g. 2026-10-09T12:00:00Z): the state after the last commit
    /// at or before it.
    #[arg(long, value_name = "TIME", requires = "from", value_parser = super::parse_time)]
    pub to_time: Option<f64>,
    /// With --from: the generation to restore from (default: the newest, or the one live at --to-time).
    #[arg(long, value_name = "ID", requires = "from")]
    pub generation: Option<String>,
    /// With --from: list the generations and restorable ranges of the target, and restore nothing.
    #[arg(long, requires = "from")]
    pub list: bool,
    /// Data directory.
    #[arg(long, default_value = "fx_data")]
    pub dir: PathBuf,
    /// Restore only this org's database (an app with a database per org), from an archive of it, or with --from the
    /// location the whole server replicates to. The server may go on running if the org isn't open.
    #[arg(long, value_name = "NAME")]
    pub org: Option<String>,
    /// Where to put restored file blobs. Default: the local storage directory (<dir>/storage).
    #[arg(long, value_name = "DIR")]
    pub storage_dir: Option<PathBuf>,
    /// Don't open the restored database with this binary's tables to check its schema and indexes.
    #[arg(long)]
    pub skip_verify: bool,
}

pub fn run_restore(mut args: RestoreArgs, storage: StorageConfig) -> crate::Result<()> {
    let org = args.org.as_deref().map(|name| crate::orgs::keep::find(&args.dir, name)).transpose()?;
    let storage_dir = args.storage_dir.clone().or_else(|| source_of(&args.dir, org.as_deref(), &storage).storage_dir);
    if let Some(org) = &org {
        args.dir = crate::orgs::keep::path(&args.dir, org);
    }
    let options = RestoreOptions { storage_dir, skip_verify: args.skip_verify };
    if args.cancel {
        let _lock = super::DirLock::acquire(&args.dir)
            .context("cancel the staged restore from the dashboard while the server runs")?;
        match super::restore::cancel(&args.dir)? {
            true => println!("Canceled the staged restore of {}.", args.dir.display()),
            false => println!("No restore is staged in {}.", args.dir.display()),
        }
        return Ok(());
    }
    if let Some(p) = super::restore::pending(&args.dir)?.filter(|_| !args.list) {
        anyhow::bail!(
            "a restore of {} is staged in {} (from the dashboard) and would replace this one at the next start; cancel \
             it first with `restore --cancel`",
            p.source,
            args.dir.display()
        );
    }
    if let Some(from) = &args.from {
        return runtime()?.block_on(restore_from_replica(&args, from, &options));
    }
    let given = args.backup.clone().context("which backup to restore?")?;
    runtime()?.block_on(async {
        super::backup::create_private_dir_all(&args.dir)?;
        let work = tempfile::Builder::new().prefix(".rxferrix-download-").tempdir_in(&args.dir)?;
        let archive = match given.strip_prefix("s3://") {
            Some(rest) => {
                let (location, name) = rest.rsplit_once('/').context("expected s3://bucket/path/rxferrix-….tar.zst")?;
                let target = BackupTarget::parse(&format!("s3://{location}"), &args.dir)?;
                let local = work.path().join(name);
                target.download(name, &local).await?;
                local
            }
            None => PathBuf::from(&given),
        };
        let report = backup::restore(&archive, &args.dir, &options).await?;
        println!(
            "Restored {} into {} (snapshot ts {}, taken {}).",
            given,
            args.dir.display(),
            report.manifest.ts,
            super::file_timestamp(report.manifest.created_at)
        );
        if let Some(previous) = report.previous {
            println!("The previous database files are in {} (delete them once you're happy).", previous.display());
        }
        if report.blobs_restored > 0 {
            println!("Restored {} file blob(s).", report.blobs_restored);
        }
        warn_about_secret(&args.dir, &report.manifest);
        go_on_among_servers(&args)
    })
}

/// The directory is one of several servers' (`serve --servers`).
fn go_on_among_servers(args: &RestoreArgs) -> crate::Result<()> {
    if args.org.is_none() && super::cluster::is_one(&args.dir) {
        super::cluster::begin_with_restored(&args.dir)?;
        println!(
            "This is one of several servers: all go on with the restored database once this one is started. (Stop the \
             others before that: if they go on, this one gets a copy of theirs instead.)"
        );
    }
    Ok(())
}

/// After a restore that didn't bring the server secret (an archive made without `--include-secret`, or a replica):
/// without one the server creates a new key at startup, so the restored sessions and signed URLs stop working and the
/// secrets saved in the dashboard settings (SMTP password, OAuth client secrets) can't be decrypted. A key already in
/// the directory stays, which is right only if the backup was made with it.
fn warn_about_secret(dir: &std::path::Path, restored: &backup::Manifest) {
    if restored.files.iter().any(|f| f.path == crate::auth::tokens::SECRET_FILE) {
        return;
    }
    let secret = dir.join(crate::auth::tokens::SECRET_FILE);
    if secret.exists() {
        eprintln!(
            "note: kept the existing {}: the backup has no auth_secret.key (backups have it only with \
             --include-secret, replicas never). If it isn't the key the backup was made with, copy the original over \
             it (mode 0600) before starting the server, or the restored sessions and the secrets saved in the \
             dashboard settings won't work.",
            secret.display()
        );
    } else {
        eprintln!(
            "warning: {} has no auth_secret.key (backups have it only with --include-secret, replicas never). The \
             server will create a new one: the restored sessions and signed URLs stop working, and SMTP or OAuth \
             secrets saved in the dashboard settings can't be decrypted (enter them again). To keep them, copy the \
             original auth_secret.key to {} (mode 0600) before starting the server.",
            dir.display(),
            secret.display()
        );
    }
}

fn time_str(ms: f64) -> String {
    chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms as i64)
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .unwrap_or_else(|| "?".into())
}

/// `restore --from <replica> [--to-ts N | --to-time T] [--generation G] [--list]`.
async fn restore_from_replica(args: &RestoreArgs, from: &str, options: &RestoreOptions) -> crate::Result<()> {
    super::backup::create_private_dir_all(&args.dir)?;
    let mut target = BackupTarget::parse(from, &args.dir)?;
    if args.org.is_some()
        && let Some(dir) = args.dir.file_name().and_then(|dir| dir.to_str())
    {
        target = target.child(&crate::orgs::keep::under(dir));
    }
    if args.list {
        let generations = super::replicate::list_generations(&target).await?;
        if generations.is_empty() {
            println!("No replicated data in {}.", target.location);
        }
        for g in &generations {
            let (Some(from_ts), Some(to_ts)) = (g.oldest_ts(), g.newest_ts()) else {
                println!("generation {} (started {}): no snapshot, not restorable", g.id, time_str(g.created_at));
                continue;
            };
            println!(
                "generation {} (started {}): ts {from_ts}..={to_ts}, {} snapshot(s), {} segment(s)",
                g.id,
                time_str(g.created_at),
                g.snapshots.len(),
                g.segments.len()
            );
            for s in &g.snapshots {
                println!("  snapshot {} (ts {}, taken {})", s.name, s.ts, time_str(s.created_at));
            }
        }
        return Ok(());
    }
    let point =
        super::replicate::PointInTime { to_ts: args.to_ts, to_time: args.to_time, generation: args.generation.clone() };
    let (report, info) = super::replicate::restore_point_in_time(&target, &args.dir, &point, options).await?;
    println!(
        "Restored ts {} (committed {}) of generation {} into {}: snapshot ts {} plus {} replayed commit(s) from {} segment(s).",
        info.ts,
        time_str(info.time),
        info.generation,
        args.dir.display(),
        info.snapshot_ts,
        info.replayed,
        info.segments
    );
    if !info.reached {
        println!("The point asked for is beyond the newest replicated commit; restored that one instead.");
    }
    if let Some(previous) = report.previous {
        println!("The previous database files are in {} (delete them once you're happy).", previous.display());
    }
    warn_about_secret(&args.dir, &report.manifest);
    go_on_among_servers(args)
}

// ---------------------------------------------------------------------------------------------------------------------
// export / import
// ---------------------------------------------------------------------------------------------------------------------

/// `export`: write tables as JSONL or CSV (works while the server runs).
#[derive(Args, Debug, Clone)]
pub struct ExportArgs {
    /// Data directory.
    #[arg(long, default_value = "fx_data")]
    pub dir: PathBuf,
    /// Tables to export (comma-separated; system tables allowed). Default: every app table.
    #[arg(long, value_delimiter = ',')]
    pub tables: Vec<String>,
    #[arg(long, value_enum, default_value = "jsonl")]
    pub format: ExportFormat,
    /// Output directory. Default: export-<time>.
    #[arg(long, value_name = "DIR")]
    pub out: Option<PathBuf>,
    /// Don't copy the blobs of exported `_storage` documents.
    #[arg(long)]
    pub no_files: bool,
    /// Where uploaded files are stored, if not <dir>/storage (as for `serve`).
    #[arg(long, env = "RXFERRIX_STORAGE", value_name = "LOCATION")]
    pub storage: Option<String>,
}

pub fn run_export(args: ExportArgs, storage: StorageConfig) -> crate::Result<()> {
    let storage = storage_config(args.storage.as_deref(), storage)?;
    let out = args
        .out
        .clone()
        .unwrap_or_else(|| PathBuf::from(format!("export-{}", super::file_timestamp(crate::db::wall_clock_ms()))));
    let options = ExportOptions {
        tables: (!args.tables.is_empty()).then(|| args.tables.clone()),
        format: args.format,
        include_files: !args.no_files,
    };
    runtime()?.block_on(async {
        let blobs = export::BlobStore::from_config(&storage, &args.dir).ok();
        let manifest = export::export_to_dir(&args.dir, blobs, &out, &options).await?;
        for t in &manifest.tables {
            println!("{:<24} {:>8} document(s)  {}", t.name, t.documents, out.join(&t.file).display());
        }
        if manifest.files > 0 || manifest.missing_files > 0 {
            println!(
                "{} file blob(s) in {} ({} missing)",
                manifest.files,
                out.join("files").display(),
                manifest.missing_files
            );
        }
        println!("Exported at ts {} into {}", manifest.ts, out.display());
        Ok(())
    })
}

/// `import`: load JSONL or CSV through the normal write path (offline: the server must not be running).
#[derive(Args, Debug, Clone)]
pub struct ImportArgs {
    /// An export directory, a directory of <table>.jsonl / <table>.csv files, or one .jsonl or .csv file.
    pub path: PathBuf,
    /// Data directory.
    #[arg(long, default_value = "fx_data")]
    pub dir: PathBuf,
    #[arg(long, value_enum, default_value = "insert")]
    pub mode: ImportMode,
    /// With a single file: the table (default: the file name without its extension). With a directory: only this
    /// table.
    #[arg(long)]
    pub table: Option<String>,
    /// jsonl or csv (as `export --format csv` writes it: a header, values typed with the table's shape). Default:
    /// from the file extension (.csv is CSV), or the export's manifest.
    #[arg(long, value_enum)]
    pub format: Option<ExportFormat>,
    /// Documents per transaction.
    #[arg(long, default_value_t = export::DEFAULT_BATCH_SIZE)]
    pub batch_size: usize,
    /// Where uploaded files are stored, if not <dir>/storage (as for `serve`).
    #[arg(long, env = "RXFERRIX_STORAGE", value_name = "LOCATION")]
    pub storage: Option<String>,
}

pub fn run_import(args: ImportArgs, mut options: AppOptions) -> crate::Result<()> {
    options.storage = storage_config(args.storage.as_deref(), options.storage)?;
    let _lock = super::DirLock::acquire(&args.dir).context(
        "import runs offline; to import into a running server use POST /api/admin/import/{table} (docs/CONTRACT.md §4.2)",
    )?;
    runtime()?.block_on(async {
        let app = App::open(&args.dir, options).await?;
        let import = ImportOptions {
            mode: args.mode,
            batch_size: args.batch_size,
            allow_system_tables: true,
            format: args.format,
        };
        let imported = export::import_path(&app, &args.path, args.table.as_deref(), &import).await;
        if imported.is_err() {
            // The uploads it left unfinished are aborted in tasks of their own, which end with this runtime.
            export::finish_aborts(std::time::Duration::from_secs(15)).await;
        }
        let report = imported?;
        for t in &report.tables {
            println!(
                "{:<24} {:>8} document(s) written ({} replaced, {} deleted first)",
                t.table, t.documents, t.replaced, t.deleted
            );
            if !t.dropped_fields.is_empty() {
                println!("{:<24} left out fields the table doesn't define: {}", "", t.dropped_fields.join(", "));
            }
        }
        if report.files > 0 || report.missing_files > 0 {
            println!("{} file blob(s) stored ({} documents without a blob)", report.files, report.missing_files);
        }
        if report.remapped_ids {
            println!("Ids were rewritten: some tables have different numbers in this database.");
        }
        app.logs().flush().await?;
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[derive(Parser, Debug)]
    struct T {
        #[command(flatten)]
        ops: OpsServeArgs,
    }

    fn parse(args: &[&str]) -> Result<OpsServeArgs, clap::Error> {
        T::try_parse_from(std::iter::once("app").chain(args.iter().copied())).map(|t| t.ops)
    }

    #[test]
    fn serve_flags() {
        let http: SocketAddr = "127.0.0.1:8090".parse().unwrap();
        let dir = Path::new("data");
        // Defaults: plain HTTP, no metrics, no scheduled backups.
        let ops = parse(&[]).unwrap();
        assert!(matches!(ops.listen(http, dir).unwrap(), Listen::Http(a) if a == http));
        let mut options = AppOptions::default();
        ops.apply(&mut options);
        assert!(!options.ops.metrics.enabled && options.scheduler.crons.is_empty() && ops.public_url().is_none());

        let ops = parse(&[
            "--metrics",
            "--metrics-token",
            "t",
            "--backup-every",
            "6h",
            "--backup-keep",
            "3",
            "--backup-to",
            "s3://b/p",
        ])
        .unwrap();
        let mut options = AppOptions::default();
        ops.apply(&mut options);
        assert!(options.ops.metrics.enabled && options.ops.metrics.token.as_deref() == Some("t"));
        assert_eq!(options.ops.backup_target.as_deref(), Some("s3://b/p"));
        assert_eq!(options.scheduler.crons.iter().map(|c| c.name()).collect::<Vec<_>>(), [backup::CRON_NAME]);

        // --https: ACME on :443, redirect from :80, cache in <dir>/acme, public URL.
        let ops =
            parse(&["--https", "Example.com,www.example.com", "--acme-email", "a@b.c", "--acme-staging"]).unwrap();
        let Listen::Acme { https, redirect, acme, .. } = ops.listen(http, dir).unwrap() else { panic!("acme") };
        assert_eq!(https, "0.0.0.0:443".parse().unwrap());
        assert_eq!(redirect, Some("0.0.0.0:80".parse().unwrap()));
        assert_eq!(acme.domains, ["example.com", "www.example.com"]);
        assert!(acme.staging && acme.cache_dir == dir.join("acme") && acme.emails == ["a@b.c"]);
        assert_eq!(ops.public_url().as_deref(), Some("https://example.com"));
        let ops = parse(&["--https", "example.com", "--https-addr", "0.0.0.0:8443", "--http-redirect", "off"]).unwrap();
        assert!(matches!(ops.listen(http, dir).unwrap(), Listen::Acme { redirect: None, .. }));
        assert_eq!(ops.public_url().as_deref(), Some("https://example.com:8443"));

        // Certificate files: both needed, not with --https; no redirect unless asked.
        let ops = parse(&["--tls-cert", "c.pem", "--tls-key", "k.pem"]).unwrap();
        assert!(
            matches!(ops.listen(http, dir).unwrap(), Listen::CertFiles { redirect: None, reload_every: Some(d), .. } if d == Duration::from_secs(30))
        );
        let ops = parse(&["--tls-cert", "c.pem", "--tls-key", "k.pem", "--tls-reload-every", "0"]).unwrap();
        assert!(matches!(ops.listen(http, dir).unwrap(), Listen::CertFiles { reload_every: None, .. }));
        let ops = parse(&["--tls-cert", "c.pem", "--tls-key", "k.pem", "--http-redirect", "127.0.0.1:8080"]).unwrap();
        assert!(matches!(ops.listen(http, dir).unwrap(), Listen::CertFiles { redirect: Some(_), .. }));
        assert!(parse(&["--tls-cert", "c.pem"]).is_err());
        assert!(parse(&["--tls-cert", "c.pem", "--tls-key", "k.pem", "--https", "example.com"]).is_err());
        assert!(parse(&["--https", "example.com", "--http-redirect", "nope"]).unwrap().listen(http, dir).is_err());
        assert!(parse(&["--backup-every", "soon"]).is_err());

        // Replication: off by default; the flags fill `ops.replication`.
        assert!(options.ops.replication.is_none());
        let ops = parse(&[
            "--replicate-to",
            "s3://b/r",
            "--replicate-every",
            "10s",
            "--replicate-jobs-every",
            "5m",
            "--snapshot-every",
            "6h",
            "--replicate-keep",
            "3d",
            "--replicate-max-pending",
            "200MB",
        ])
        .unwrap();
        let mut options = AppOptions::default();
        ops.apply(&mut options);
        let r = options.ops.replication.unwrap();
        assert_eq!(
            (r.target.as_str(), r.every, r.snapshot_every, r.keep),
            ("s3://b/r", Duration::from_secs(10), Duration::from_secs(6 * 3600), Duration::from_secs(3 * 86400))
        );
        assert_eq!(r.max_pending_bytes, 200 << 20);
        assert_eq!(r.jobs_every, Duration::from_secs(300));
        let defaults = parse(&["--replicate-to", "/r"]).unwrap();
        assert_eq!(
            (defaults.replicate_every, defaults.replicate_jobs_every, defaults.snapshot_every, defaults.replicate_keep),
            (
                Duration::from_secs(1),
                Duration::from_secs(60),
                Duration::from_secs(86400),
                Duration::from_secs(7 * 86400)
            )
        );
    }

    #[test]
    fn flags_of_a_server_with_orgs() {
        let member = |rest: &[&str]| {
            let name = ["--follow", "main:8091", "--server-name", "quiet-1"];
            parse(&name.iter().chain(rest).copied().collect::<Vec<_>>())
        };
        let refused = |ops: OpsServeArgs, why: &str| {
            let e = ops.check(true).unwrap_err().to_string();
            assert!(e.contains(why), "{e}");
        };

        let ops = member(&["--peers", "10.0.0.3:8092", "--server-group", "quiet", "--server-max-orgs", "1"]).unwrap();
        ops.check(true).unwrap();
        let server = ops.org_server("quiet-1", "id");
        assert_eq!((server.name.as_str(), server.id.as_str(), server.group.as_str()), ("quiet-1", "id", "quiet"));
        assert_eq!((server.address.as_deref(), server.max_orgs), (Some("10.0.0.3:8092"), Some(1)));
        // Not for an app without orgs.
        assert!(ops.check(false).is_err());

        // The others have to be told an address that leads here.
        refused(member(&["--peers", "0.0.0.0:8092"]).unwrap(), "--server-address");
        let ops = member(&["--peers", "0.0.0.0:8092", "--server-address", "b.internal:8092"]).unwrap();
        ops.check(true).unwrap();
        assert_eq!(ops.org_server("quiet-1", "id").address.as_deref(), Some("b.internal:8092"));

        // A name goes with both; `main` is the primary's.
        refused(member(&[]).unwrap(), "--server-name is for");
        refused(parse(&["--server-name", "b"]).unwrap(), "--server-name is for");
        assert!(parse(&["--follow", "main:8091", "--peers", "10.0.0.3:8092"]).is_err());
        for name in ["main", "Quiet", "a b"] {
            let args = ["--follow", "main:8091", "--server-name", name, "--peers", "10.0.0.3:8092"];
            refused(parse(&args).unwrap(), "--server-name: 1 to 63");
        }

        // The primary has a group and a limit as well; a server alone doesn't, nor does a plain follower.
        parse(&["--followers", "10.0.0.1:8091", "--server-max-orgs", "5"]).unwrap().check(true).unwrap();
        refused(parse(&["--server-group", "quiet"]).unwrap(), "among several");
        refused(parse(&["--follow", "main:8091", "--server-max-orgs", "5"]).unwrap(), "among several");
        refused(member(&["--peers", "10.0.0.3:8092", "--server-group", "Very quiet"]).unwrap(), "--server-group");

        // Only a server with orgs of its own has something to replicate next to the primary.
        refused(parse(&["--follow", "main:8091", "--replicate-to", "/r"]).unwrap(), "made by the primary");
        member(&["--peers", "10.0.0.3:8092", "--replicate-to", "/r"]).unwrap().check(true).unwrap();
    }

    #[test]
    fn flags_of_servers_that_elect_their_primary() {
        let three = "a=10.0.0.1:8091,b=10.0.0.2:8091,c=[::1]:8092";
        let one = |name, servers| parse(&["--servers", servers, "--server-name", name]);
        let ops = one("b", three).unwrap();
        ops.check(false).unwrap();
        ops.check(true).unwrap();
        let cluster = ops.cluster().unwrap();
        assert_eq!((cluster.address.as_str(), cluster.after), ("10.0.0.2:8091", Duration::from_secs(5)));
        assert_eq!(ops.peers_address(&cluster).unwrap().to_string(), "0.0.0.0:8091");
        let ops = parse(&["--servers", three, "--server-name", "c", "--peers", "10.0.0.3:9000"]).unwrap();
        assert_eq!(ops.peers_address(&ops.cluster().unwrap()).unwrap().to_string(), "10.0.0.3:9000");

        for (name, servers, why) in [
            ("d", three, "doesn't have this server"),
            ("a", "a=x:1,b=y:1", "three or more"),
            ("a", "a=x:1,b=y:1,a=z:1", "twice"),
            ("a", "a=x:1,b=y:1,main=z:1", "`main`"),
        ] {
            let e = one(name, servers).unwrap().check(false).unwrap_err().to_string();
            assert!(e.contains(why), "{e}");
        }
        assert!(one("a", "a,b=y:1,c=z:1").is_err());
        // Backups go to where the next primary finds them.
        let backups = |to: &[&str]| {
            let args = ["--servers", three, "--server-name", "a", "--backup-every", "1h"];
            parse(&[&args, to].concat()).unwrap().check(false)
        };
        assert!(backups(&[]).unwrap_err().to_string().contains("needs --backup-to"));
        backups(&["--backup-to", "s3://bucket/backups"]).unwrap();
        assert!(parse(&["--servers", three]).is_err());
        // One that has moved says so.
        let ops = parse(&["--servers", three, "--server-name", "c", "--server-address", "c.internal:9000"]).unwrap();
        let cluster = ops.cluster().unwrap();
        assert_eq!(cluster.address, "c.internal:9000");
        assert_eq!(ops.peers_address(&cluster).unwrap().port(), 9000);
        // One that isn't in the list and says where it is joins them.
        let ops = parse(&["--servers", three, "--server-name", "d", "--server-address", "d.internal:8091"]).unwrap();
        ops.check(false).unwrap();
        let cluster = ops.cluster().unwrap();
        assert_eq!((cluster.servers.len(), cluster.join.len(), cluster.address.as_str()), (0, 3, "d.internal:8091"));
        // One that joins says who it is, and where.
        let join = ["--join", "a.internal:8091,b.internal:8091", "--server-name", "d"];
        assert!(parse(&join).is_err());
        let ops = parse(&[&join[..], &["--server-address", "d.internal:8091"]].concat()).unwrap();
        ops.check(false).unwrap();
        let cluster = ops.cluster().unwrap();
        assert_eq!((cluster.join.len(), cluster.name.as_str(), cluster.address.as_str()), (2, "d", "d.internal:8091"));
        assert!(parse(&[&join[..], &["--server-address", "d:1", "--servers", three]].concat()).is_err());
        for other in [["--followers", "10.0.0.1:8091"], ["--follow", "main:8091"]] {
            assert!(parse(&[&["--servers", three, "--server-name", "a"], &other[..]].concat()).is_err());
        }
    }
}
