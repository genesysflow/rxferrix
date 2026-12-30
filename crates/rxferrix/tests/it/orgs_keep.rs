//! What is kept of orgs outside their directories: replicas, backups, files in a bucket (`rxferrix::orgs`).

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use futures::TryStreamExt;
use object_store::ObjectStore;
use rxferrix::ops::{BackupTarget, ReplicationOptions, ScheduledBackup};
use rxferrix::orgs::OrgsConfig;
use rxferrix::runtime::{App, AppOptions};
use rxferrix::storage::StorageConfig;
use rxferrix::testing::TestApp;

use crate::orgs::{app, config, options, org_dir, until};
use crate::replication::FlakyStore;

pub fn replicated(orgs: OrgsConfig, store: &Arc<FlakyStore>) -> AppOptions {
    let mut options = options(orgs);
    let mut replication = ReplicationOptions::with_target(BackupTarget::object_store(store.clone(), "replica"));
    replication.every = Duration::from_millis(50);
    options.ops.replication = Some(replication);
    options
}

async fn started(options: AppOptions) -> TestApp {
    let t = TestApp::with_options(options).await.unwrap();
    t.start_scheduler().await.unwrap();
    t
}

async fn create(t: &TestApp, name: &str, text: &str) {
    t.mutation::<app::create_empty>((name.to_string(),)).await.unwrap();
    add(t, name, text).await;
}

async fn add(t: &TestApp, name: &str, text: &str) {
    t.app().org_app(name).await.unwrap().mutation::<app::add>((text.to_string(),)).await.unwrap();
}

async fn notes(app: &App, name: &str) -> Vec<String> {
    app.org_app(name).await.unwrap().query::<app::notes>(()).await.unwrap()
}

async fn all_closed(t: &TestApp) {
    until("closed", async || t.app().org_stats().open == 0).await;
}

/// The keys of the store that contain `part`.
pub async fn keys(store: &FlakyStore, part: &str) -> Vec<String> {
    let all: Vec<_> = store.inner.list(None).map_ok(|m| m.location.to_string()).try_collect().await.unwrap();
    all.into_iter().filter(|key| key.contains(part)).collect()
}

/// The server is lost with its disk: with the main database restored, each org comes back when it is used, with
/// everything written before it was closed, and its jobs run.
#[tokio::test(flavor = "multi_thread")]
async fn orgs_come_back_from_their_replicas_after_the_server_is_lost() {
    let store = Arc::new(FlakyStore::default());
    let t = started(replicated(config().idle(Duration::from_millis(30)), &store)).await;
    create(&t, "acme", "one").await;
    all_closed(&t).await;
    // Opened again, it goes on in the generation it has.
    add(&t, "acme", "two").await;
    create(&t, "globex", "other").await;
    let org = t.app().org_app("globex").await.unwrap();
    org.mutation::<app::add_later>(("job".to_string(), 3_600_000)).await.unwrap();
    drop(org);
    all_closed(&t).await;
    let acme = org_dir(&t, "acme").file_name().unwrap().to_str().unwrap().to_string();
    let target = BackupTarget::object_store(store.clone(), format!("replica/orgs/{acme}"));
    assert_eq!(rxferrix::ops::replicate::list_generations(&target).await.unwrap().len(), 1);
    t.app().replication().unwrap().sync_now(t.app()).await.unwrap();
    drop(t);

    let new = tempfile::tempdir().unwrap();
    let main = BackupTarget::object_store(store.clone(), "replica");
    let (point, how) = (Default::default(), Default::default());
    rxferrix::ops::replicate::restore_point_in_time(&main, new.path(), &point, &how).await.unwrap();
    let again = App::open(new.path(), replicated(config().idle(Duration::from_millis(30)), &store)).await.unwrap();
    again.start_scheduler().await.unwrap();
    assert_eq!(notes(&again, "acme").await, ["one", "two"]);
    assert_eq!(notes(&again, "globex").await, ["other"]);
    until("closed", async || again.org_stats().open == 0).await;
    let opened = again.org_stats().opened;
    again.db().clock().advance(Duration::from_secs(3601));
    until("opened for its job", async || again.org_stats().opened > opened).await;
    until("closed again", async || again.org_stats().open == 0).await;
    assert_eq!(notes(&again, "globex").await, ["other", "job"]);
    again.close_orgs().await;
}

/// A bucket that can't be reached doesn't keep an org open or lose its commits: they are shipped once it is back,
/// though nobody uses the org.
#[tokio::test(flavor = "multi_thread")]
async fn what_couldnt_be_shipped_is_shipped_later() {
    let store = Arc::new(FlakyStore::default());
    let t = started(replicated(config().idle(Duration::from_millis(30)), &store)).await;
    create(&t, "acme", "one").await;
    all_closed(&t).await;
    let shipped = keys(&store, "/orgs/acme.").await.len();
    assert!(shipped > 0);
    store.mode.store(1, Ordering::SeqCst);
    add(&t, "acme", "two").await;
    all_closed(&t).await;
    assert_eq!(keys(&store, "/orgs/acme.").await.len(), shipped);
    store.mode.store(0, Ordering::SeqCst);
    let opened = t.app().org_stats().opened;
    t.app().db().clock().advance(Duration::from_secs(61));
    until("opened again", async || t.app().org_stats().opened > opened).await;
    all_closed(&t).await;
    assert!(keys(&store, "/orgs/acme.").await.len() > shipped);
    std::fs::remove_dir_all(org_dir(&t, "acme")).unwrap();
    assert_eq!(notes(t.app(), "acme").await, ["one", "two"]);
    t.app().close_orgs().await;
}

async fn upload(t: &TestApp, name: &str) -> String {
    t.app().org_app(name).await.unwrap().action::<app::save>(()).await.unwrap().to_string()
}

/// Deleting an org deletes its files in a bucket and its replica, but only once no restore can need them, and never
/// those of an org whose name begins the same, nor the main database's.
#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_orgs_files_and_replica_go_after_the_replication_window() {
    let store = Arc::new(FlakyStore::default());
    for replicate in [true, false] {
        let mut options = replicated(config().idle(Duration::from_millis(30)), &store);
        if !replicate {
            options.ops.replication = None;
        }
        options.storage = StorageConfig::object_store(store.clone(), "files");
        let t = started(options).await;
        let mains = t.storage().store(b"main".to_vec(), None).await.unwrap().to_string();
        let mut files = Vec::new();
        for name in ["a", "a-b"] {
            create(&t, name, name).await;
            files.push(upload(&t, name).await);
        }
        all_closed(&t).await;
        t.mutation::<app::delete>(("a".to_string(),)).await.unwrap();
        until("deleted", async || t.query::<app::orgs>(()).await.unwrap() == 1).await;
        if replicate {
            t.app().db().clock().advance(Duration::from_secs(6 * 24 * 3600));
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(keys(&store, &files[0]).await.len(), 1, "a restore to yesterday needs it");
            assert!(!keys(&store, "replica/orgs/a.").await.is_empty());
            t.app().db().clock().advance(Duration::from_secs(2 * 24 * 3600));
        }
        until("its files are gone", async || keys(&store, "files/orgs/a.").await.is_empty()).await;
        until("its replica is gone", async || !replicate || keys(&store, "replica/orgs/a.").await.is_empty()).await;
        assert_eq!(keys(&store, &files[1]).await.len(), 1);
        assert_eq!(keys(&store, &mains).await.len(), 1);
        assert_eq!(notes(t.app(), "a-b").await, ["a-b"]);
        t.app().close_orgs().await;
    }
}

fn archives(dir: &Path) -> Vec<String> {
    let entries = std::fs::read_dir(dir).into_iter().flatten().flatten();
    let mut names: Vec<String> = entries.map(|e| e.file_name().into_string().unwrap()).collect();
    names.retain(|name| name.ends_with(".tar.zst"));
    names.sort();
    names
}

/// A scheduled backup backs up the orgs that changed, without opening them; one org is restored alone, while the
/// server runs; and the backups of a deleted org go when the main database's from its time have.
#[tokio::test(flavor = "multi_thread")]
async fn orgs_are_backed_up_and_restored_one_by_one() {
    let to = tempfile::tempdir().unwrap();
    let mut options = options(config().idle(Duration::from_millis(30)));
    options.ops.backup_target = Some(to.path().to_str().unwrap().into());
    let t = started(options).await;
    create(&t, "acme", "one").await;
    create(&t, "globex", "other").await;
    t.mutation::<app::create_empty>(("unused".to_string(),)).await.unwrap();
    all_closed(&t).await;
    let opened = t.app().org_stats().opened;
    let back_up = async || {
        t.app().db().clock().advance(Duration::from_secs(60));
        let schedule = ScheduledBackup { to: None, keep: 2, include_aux: false, include_files: false };
        t.action::<rxferrix::ops::backup::run_scheduled>((schedule,)).await.unwrap();
    };
    let of = |org: &Path| archives(&to.path().join("orgs").join(org.file_name().unwrap()));
    let (acme, globex) = (org_dir(&t, "acme"), org_dir(&t, "globex"));
    back_up().await;
    assert_eq!((archives(to.path()).len(), of(&acme).len(), of(&globex).len()), (1, 1, 1));
    assert_eq!(std::fs::read_dir(to.path().join("orgs")).unwrap().count(), 2, "none of an org without a database");
    assert_eq!(t.app().org_stats().opened, opened);
    add(&t, "acme", "two").await;
    all_closed(&t).await;
    back_up().await;
    assert_eq!((archives(to.path()).len(), of(&acme).len(), of(&globex).len()), (2, 2, 1));

    // The first of acme's, over what it has now.
    let archive = to.path().join("orgs").join(acme.file_name().unwrap()).join(&of(&acme)[0]);
    let args = rxferrix::ops::cli::RestoreArgs {
        backup: Some(archive.to_str().unwrap().into()),
        cancel: false,
        from: None,
        to_ts: None,
        to_time: None,
        generation: None,
        list: false,
        dir: t.dir().to_path_buf(),
        org: Some("acme".into()),
        storage_dir: None,
        skip_verify: false,
    };
    let restore = args.clone();
    let run = move || rxferrix::ops::cli::run_restore(restore, StorageConfig::default());
    let held = t.app().org_app("acme").await.unwrap();
    tokio::task::spawn_blocking(run.clone()).await.unwrap().expect_err("it is open");
    drop(held);
    all_closed(&t).await;
    tokio::task::spawn_blocking(run).await.unwrap().unwrap();
    assert_eq!(notes(t.app(), "acme").await, ["one"]);
    assert_eq!(notes(t.app(), "globex").await, ["other"]);

    all_closed(&t).await;
    t.mutation::<app::delete>(("globex".to_string(),)).await.unwrap();
    until("deleted", async || t.query::<app::orgs>(()).await.unwrap() == 2).await;
    back_up().await;
    assert_eq!(of(&globex).len(), 1, "the main database's second backup still has the org");
    back_up().await;
    assert_eq!((of(&globex).len(), archives(to.path()).len()), (0, 2));
    t.app().close_orgs().await;
}

/// Closing an org folds its WAL into the database file; closing all of them, as the server stops, leaves that to whoever
/// opens them next, with everything written: there may be a thousand, and the next server waits.
#[tokio::test(flavor = "multi_thread")]
async fn a_stopping_server_leaves_the_wals_to_the_next() {
    let t = started(options(config().idle(Duration::from_millis(30)))).await;
    let wal = |dir: &Path, file: &str| std::fs::metadata(dir.join(format!("{file}-wal"))).map_or(0, |m| m.len());
    create(&t, "acme", "one").await;
    all_closed(&t).await;
    let dir = org_dir(&t, "acme");
    until("folded in", async || wal(&dir, "data.db") == 0 && wal(&dir, "aux.db") == 0).await;
    add(&t, "acme", "two").await;
    t.app().close_orgs().await;
    assert!(wal(&dir, "data.db") > 0);
    let again = t.restart().await.unwrap();
    again.start_scheduler().await.unwrap();
    assert_eq!(notes(again.app(), "acme").await, ["one", "two"]);
    all_closed(&again).await;
    assert_eq!(wal(&dir, "data.db"), 0);
    again.app().close_orgs().await;
}

/// A restore over an org whose WAL a stopped server left behind: what is in that WAL must not come back over the
/// restored file, and is kept with the file it belongs to.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_replaces_the_wal_a_stopped_server_left() {
    let to = tempfile::tempdir().unwrap();
    let t = started(options(config())).await;
    create(&t, "acme", "one").await;
    let archive = to.path().join("acme.tar.zst");
    let dir = org_dir(&t, "acme");
    let source = rxferrix::ops::backup::SnapshotSource::new(&dir, &StorageConfig::default());
    rxferrix::ops::backup::write_archive(&source, &Default::default(), &archive, 1e12).unwrap();
    add(&t, "acme", "two").await;
    t.app().close_orgs().await;
    let wal = |dir: &Path| std::fs::metadata(dir.join("data.db-wal")).map_or(0, |m| m.len());
    let left = wal(&dir);
    assert!(left > 0);
    let report = rxferrix::ops::backup::restore(&archive, &dir, &Default::default()).await.unwrap();
    assert_eq!((wal(&dir), wal(&report.previous.unwrap())), (0, left));
    let again = t.restart().await.unwrap();
    again.start_scheduler().await.unwrap();
    assert_eq!(notes(again.app(), "acme").await, ["one"]);
    again.app().close_orgs().await;
}
