//! Replacing the key from the dashboard: the steps of [`super`], which the servers take themselves.
//!
//! Nothing keeps track of it. What there is to do next follows from the keys that each server goes by and those in its
//! file ([`plan`]), so whoever asks can stop and go on at any time, also with another primary. It does one thing each
//! time it is asked ([`go_on`]): change the files, or restart one server.
//!
//! **The new key never leaves the server it was made on.** Not in an answer to an administrator, and not to another
//! server either: what the servers know each other by is the old key, so whoever has that could ask for the new one, and
//! have it. A person copies the file; from then on each server changes its own.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::json;

use super::super::cluster::Cluster;
use super::super::cluster::list::Part;
use super::super::cluster::members::{Leads, NEAR, Reply, Request, Status, ask_one};
use crate::auth::AuthFailure;
use crate::auth::keyfile::{KeyFile, KeyIds, Stage, path_in};
use crate::runtime::App;

/// How long another server may take to answer.
const ANSWER: Duration = Duration::from_secs(5);

/// A step that a server takes by itself: what it needs is in its file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Step {
    Use,
    Finish,
}

/// What a server says of its own key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Own {
    /// Since it started.
    runs: KeyIds,
    /// From its next start on.
    file: KeyIds,
    path: String,
    /// Why it can't change the file.
    fixed: Option<String>,
    /// It can start again by itself.
    restarts: bool,
}

impl Own {
    /// Nothing changes with a restart.
    pub(crate) fn is_in_use(&self) -> bool {
        self.runs == self.file
    }
}

/// The key of the server whose data directory is `dir`.
pub(crate) fn own(dir: &Path, runs: &KeyIds, restarts: bool) -> crate::Result<Own> {
    let path = path_in(dir);
    let file = KeyFile::read(&path)?.ok_or_else(|| anyhow::anyhow!("there is no {}", path.display()))?;
    let fixed = fixed(&path);
    let path = std::path::absolute(&path)?.display().to_string();
    Ok(Own { runs: runs.clone(), file: file.ids(), path, fixed, restarts })
}

/// Why the file at `path` can't be replaced, as far as can be told: a Kubernetes secret, for example.
fn fixed(path: &Path) -> Option<String> {
    let why = || -> std::io::Result<Option<String>> {
        let path = std::fs::canonicalize(path)?;
        let Some(dir) = path.parent() else { return Ok(None) };
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if std::fs::metadata(&path)?.dev() != std::fs::metadata(dir)?.dev() {
                return Ok(Some("it is mounted by itself".into()));
            }
        }
        // (Without a name: nothing of it stays.)
        tempfile::tempfile_in(dir).map(|_| None)
    };
    why().unwrap_or_else(|e| Some(e.to_string()))
}

/// Take `step` with the own file, if that and the keys in use are still `from`.
pub(crate) fn take(dir: &Path, runs: &KeyIds, step: Step, from: &KeyIds) -> crate::Result<()> {
    let path = path_in(dir);
    let file = KeyFile::read(&path)?.ok_or_else(|| anyhow::anyhow!("there is no {}", path.display()))?;
    // (Two steps without a restart in between would leave out the others.)
    anyhow::ensure!(file.ids() == *from && runs == from, "its key has changed meanwhile");
    let next = match step {
        Step::Use => file.switch()?,
        Step::Finish => file.finish()?,
    };
    next.replace(&path)
}

/// One of the servers, as the primary sees it.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Server {
    name: String,
    /// `None`: the only one.
    address: Option<String>,
    primary: bool,
    /// `None`: it doesn't answer.
    key: Option<Own>,
    /// What there is to wait for before anything is done.
    waits: Option<String>,
}

/// What there is to do next.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "do", rename_all = "lowercase")]
pub(crate) enum Next {
    /// The key isn't being replaced, and can be.
    Begin,
    /// A person copies the file of `from` to the servers `to`.
    Copy {
        from: String,
        to: Vec<String>,
    },
    /// These take the step with their own files.
    Write {
        step: Step,
        servers: Vec<String>,
    },
    Restart {
        server: String,
        /// Else a person does.
        itself: bool,
    },
    Wait {
        why: String,
    },
    /// Not from here.
    Hand {
        why: String,
    },
}

fn hand(why: impl Into<String>) -> Next {
    Next::Hand { why: why.into() }
}

/// How far `ids` is on the way from the key `old` to `new`: 0 to 3.
fn position(ids: &KeyIds, old: &str, new: &str) -> Option<usize> {
    match (ids.stage, ids.uses.as_str(), ids.accepts.as_deref()) {
        (Stage::One, uses, None) if uses == old => Some(0),
        (Stage::Added, uses, Some(next)) if (uses, next) == (old, new) => Some(1),
        (Stage::Used, uses, Some(previous)) if (uses, previous) == (new, old) => Some(2),
        (Stage::One, uses, None) if uses == new => Some(3),
        _ => None,
    }
}

/// What to do next. Servers go together while they are at most one stage apart.
fn plan(servers: &[Server]) -> Next {
    let mut all = Vec::new();
    for server in servers {
        match (&server.waits, &server.key) {
            (Some(why), _) => return Next::Wait { why: why.clone() },
            (_, None) => return Next::Wait { why: format!("{} doesn't answer", server.name) },
            (_, Some(key)) => all.push((server, key)),
        }
    }
    let every = || all.iter().flat_map(|(_, key)| [&key.runs, &key.file]);
    let restart = |server: &Server, key: &Own| Next::Restart { server: server.name.clone(), itself: key.restarts };
    if let [(server, key)] = all[..]
        && key.runs != key.file
    {
        return restart(server, key);
    }
    let fixed = all.iter().find_map(|(server, key)| Some((server, key.fixed.as_ref()?)));
    let fixed = fixed.map(|(server, why)| hand(format!("{} can't change its auth_secret.key ({why})", server.name)));
    let ways = every().find_map(|ids| match (ids.stage, &ids.accepts) {
        (Stage::Added, Some(new)) => Some((ids.uses.clone(), new.clone())),
        (Stage::Used, Some(old)) => Some((old.clone(), ids.uses.clone())),
        _ => None,
    });
    let Some((old, new)) = ways else {
        let first = every().next();
        return match every().find(|ids| Some(*ids) != first) {
            Some(_) => hand("the servers have different keys"),
            None => fixed.unwrap_or(Next::Begin),
        };
    };
    let mut at = Vec::new();
    for (server, key) in &all {
        match (position(&key.runs, &old, &new), position(&key.file, &old, &new)) {
            (Some(runs), Some(file)) if runs <= file => at.push((*server, *key, runs, file)),
            (Some(_), Some(_)) => return hand(format!("{} has the file of an earlier step", server.name)),
            _ => return hand(format!("{} has another key than the others", server.name)),
        }
    }
    let slowest = at.iter().map(|(_, _, runs, _)| *runs).min().unwrap_or(0);
    let (least, most) = at.iter().fold((3, 0), |(least, most), (_, _, _, file)| (least.min(*file), most.max(*file)));
    if least == 0 && most > 0 {
        if let Some(fixed) = fixed {
            return fixed;
        }
        let from = at.iter().find(|(_, _, _, file)| *file == most).expect("the most of them").0.name.clone();
        let to = at.iter().filter(|(_, _, _, file)| *file == 0).map(|(server, ..)| server.name.clone()).collect();
        return Next::Copy { from, to };
    }
    // One at a time: the primary is the last, so that another one takes over only once.
    let may = |name: &str, file: usize| at.iter().all(|(other, _, runs, _)| other.name == name || file <= runs + 1);
    let mut behind: Vec<_> =
        at.iter().filter(|(server, _, runs, file)| runs < file && may(&server.name, *file)).collect();
    behind.sort_by_key(|(server, ..)| server.primary);
    if let Some((server, key, ..)) = behind.first() {
        return restart(server, key);
    }
    if slowest < least {
        return hand("the servers are more than one step apart");
    }
    match (fixed, least) {
        (Some(fixed), 0..=2) => fixed,
        (_, 1 | 2) => {
            let step = if least == 1 { Step::Use } else { Step::Finish };
            let servers = at.iter().filter(|(_, _, _, file)| *file == least);
            Next::Write { step, servers: servers.map(|(server, ..)| server.name.clone()).collect() }
        }
        // (With the old key gone everywhere, no server says that there was one.)
        _ => Next::Begin,
    }
}

/// How the replacement stands: never the keys themselves, only their ids.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Standing {
    several: bool,
    servers: Vec<Server>,
    next: Next,
}

fn waits_for(server: &Status) -> Option<String> {
    let name = &server.name;
    match (server.part, server.connected, server.behind) {
        (Part::Joining, ..) => Some(format!("{name} is joining")),
        (Part::Leaving, ..) => Some(format!("{name} is leaving")),
        (_, false, _) => Some(format!("{name} isn't there: start it, or remove it from the servers")),
        (_, _, None) => Some(format!("{name} isn't following yet")),
        (_, _, Some(behind)) if behind > NEAR => Some(format!("{name} is getting the commits it doesn't have")),
        _ => None,
    }
}

async fn ask(cluster: &Cluster, server: &Status, request: &Request) -> crate::Result<Reply> {
    if server.primary {
        return cluster.about_key(request);
    }
    match tokio::time::timeout(ANSWER, ask_one(&cluster.tls, &server.address, request)).await {
        Ok(reply) => reply,
        Err(_) => anyhow::bail!("{} takes too long to answer", server.name),
    }
}

fn failed(e: crate::Error) -> AuthFailure {
    tracing::error!("replacing the key: {e:#}");
    AuthFailure::new(500, "server_error", format!("{e:#}"))
}

fn becoming(e: impl std::fmt::Display) -> AuthFailure {
    tracing::debug!("the servers' keys: {e:#}");
    AuthFailure::new(503, "primary_unavailable", "Another server is becoming the primary: try again")
}

async fn members(app: &App, leads: &Leads) -> Result<(Arc<Cluster>, Vec<Status>), AuthFailure> {
    let cluster = leads.cluster().ok_or_else(|| becoming("this one stops"))?;
    match leads.ask(app, Request::List).await {
        Ok(Reply::Servers(all)) => Ok((cluster, all)),
        Ok(other) => Err(failed(anyhow::anyhow!("an answer to something else: {other:?}"))),
        Err(e) => Err(becoming(e)),
    }
}

pub(crate) async fn standing(app: &App) -> Result<Standing, AuthFailure> {
    if let Some(leads) = app.leads().get() {
        let (cluster, all) = members(app, leads).await?;
        let asking = all.iter().map(async |status| {
            let key = match ask(&cluster, status, &Request::Key).await {
                Ok(Reply::Key(own)) => Some(own),
                other => {
                    tracing::debug!(server = status.name, "no word on its key: {other:?}");
                    None
                }
            };
            Server {
                name: status.name.clone(),
                address: Some(status.address.clone()),
                primary: status.primary,
                key,
                waits: waits_for(status),
            }
        });
        let servers = futures::future::join_all(asking).await;
        return Ok(Standing { several: true, next: plan(&servers), servers });
    }
    let options = app.options();
    // (It would apply that one as well.)
    let staged = super::super::restore::pending(app.dir()).map_err(failed)?.is_some();
    let restarts = options.ops.restart.exit_code().is_some();
    let key = own(app.dir(), app.auth().key_ids(), restarts).map_err(failed)?;
    let waits = staged.then(|| "a restore is staged: apply or cancel it first (Backups)".to_string());
    let server = Server { name: "this server".into(), address: None, primary: true, key: Some(key), waits };
    let servers = vec![server];
    let next = match plan(&servers) {
        next @ (Next::Wait { .. } | Next::Hand { .. }) => next,
        _ if options.role == crate::ops::follow::Role::Primary => {
            hand("this server has followers, which need the key too")
        }
        next => next,
    };
    Ok(Standing { several: false, servers, next })
}

/// Make a new key. The only server has replaced the old one with it once it restarts; of several, they are to accept
/// both first.
pub(crate) async fn begin(app: &App) -> Result<serde_json::Value, AuthFailure> {
    let now = standing(app).await?;
    if now.next != Next::Begin {
        let why = "The key can't be replaced now, or is being replaced already: look at how it stands";
        return Err(AuthFailure::new(409, "key_not_ready", why));
    }
    let (dir, several, runs) = (app.dir().to_path_buf(), now.several, app.auth().key_ids().clone());
    let make = move || {
        let path = path_in(&dir);
        let file = KeyFile::read(&path)?.ok_or_else(|| anyhow::anyhow!("there is no {}", path.display()))?;
        // (Two may ask at the same time.)
        anyhow::ensure!(file.ids() == runs, "the key is being replaced already");
        let added = file.add()?;
        let to = added.other_id();
        let next = if several { added } else { added.switch()?.finish()? };
        next.replace(&path)?;
        Ok(json!({ "from": file.id(), "to": to }))
    };
    static ONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _one = ONE.lock().await;
    let made = tokio::task::spawn_blocking(make).await.map_err(|e| failed(e.into()))?;
    made.map_err(failed)
}

/// Do what [`plan`] says, if it is for the servers to do. Returns what was done, for the audit log.
pub(crate) async fn go_on(app: &App) -> Result<Option<(&'static str, serde_json::Value)>, AuthFailure> {
    let now = standing(app).await?;
    match &now.next {
        Next::Write { step, servers } => {
            let action = if *step == Step::Use { "key_use" } else { "key_finish" };
            for server in now.servers.iter().filter(|server| servers.contains(&server.name)) {
                let Some(key) = &server.key else { continue };
                let said = match app.leads().get() {
                    Some(leads) => {
                        let request = Request::KeyStep { step: *step, from: key.file.clone() };
                        ask_named(app, leads, &server.name, &request).await?
                    }
                    None => {
                        take(app.dir(), app.auth().key_ids(), *step, &key.file).map(|()| Reply::Done).map_err(failed)?
                    }
                };
                done(&server.name, said)?;
            }
            Ok(Some((action, json!({ "servers": servers }))))
        }
        Next::Restart { server, itself: true } => {
            let told = ("key_restart", json!({ "server": server }));
            match app.leads().get() {
                Some(leads) => done(server, ask_named(app, leads, server, &Request::KeyRestart).await?)?,
                None => {
                    let handle = app.options().ops.restart.clone();
                    // (Whoever asked gets an answer first.)
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        handle.request();
                    });
                }
            }
            Ok(Some(told))
        }
        _ => Ok(None),
    }
}

async fn ask_named(app: &App, leads: &Leads, name: &str, request: &Request) -> Result<Reply, AuthFailure> {
    let (cluster, all) = members(app, leads).await?;
    let server = all.iter().find(|server| server.name == name).ok_or_else(|| becoming("it is gone"))?;
    ask(&cluster, server, request).await.map_err(becoming)
}

fn done(server: &str, reply: Reply) -> Result<(), AuthFailure> {
    match reply {
        Reply::Done => Ok(()),
        Reply::Refused(why) => Err(AuthFailure::new(400, "key_step_refused", format!("{server}: {why}"))),
        other => Err(failed(anyhow::anyhow!("an answer to something else: {other:?}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fake {
        /// What it runs with, and what is in its file.
        keys: [KeyFile; 2],
        restarts: bool,
        fixed: bool,
    }

    fn first() -> KeyFile {
        KeyFile::parse(&"ab".repeat(32)).unwrap()
    }

    fn fakes(n: usize) -> Vec<Fake> {
        (0..n).map(|_| Fake { keys: [first(), first()], restarts: true, fixed: false }).collect()
    }

    const NAMES: [&str; 3] = ["a", "b", "c"];

    fn seen(fakes: &[Fake], primary: usize) -> Vec<Server> {
        let one = |(i, fake): (usize, &Fake)| {
            let [runs, file] = fake.keys.each_ref().map(KeyFile::ids);
            let fixed = fake.fixed.then(|| "read-only".to_string());
            let key = Own { runs, file, path: "/data/auth_secret.key".into(), fixed, restarts: fake.restarts };
            let name = NAMES[i].to_string();
            Server { name, address: None, primary: i == primary, key: Some(key), waits: None }
        };
        fakes.iter().enumerate().map(one).collect()
    }

    fn index(name: &str) -> usize {
        NAMES.iter().position(|n| *n == name).unwrap()
    }

    fn step(file: &KeyFile, step: Step) -> KeyFile {
        match step {
            Step::Use => file.switch().unwrap(),
            Step::Finish => file.finish().unwrap(),
        }
    }

    /// Whether two servers that go by these take each other's connections.
    fn connect(a: &KeyIds, b: &KeyIds) -> bool {
        let takes = |a: &KeyIds, b: &KeyIds| a.uses == b.uses || a.accepts.as_ref() == Some(&b.uses);
        takes(a, b) && takes(b, a)
    }

    /// From the first key to the end, also when only some of the files were changed each time.
    #[test]
    fn it_goes_on_to_the_end_and_the_servers_stay_together() {
        for part in [1, 2, 3] {
            let mut servers = fakes(3);
            let old = servers[0].keys[0].ids().uses;
            assert_eq!(plan(&seen(&servers, 1)), Next::Begin);
            servers[1].keys[1] = first().add().unwrap();
            let mut restarted = Vec::new();
            for turn in 0.. {
                assert!(turn < 40, "it doesn't end");
                match plan(&seen(&servers, 1)) {
                    Next::Copy { from, to } => {
                        assert!(restarted.is_empty() && !to.contains(&from));
                        let file = servers[index(&from)].keys[1].clone();
                        to.iter().take(part).for_each(|name| servers[index(name)].keys[1] = file.clone());
                    }
                    Next::Write { step: which, servers: names } => {
                        for name in names.iter().take(part) {
                            let keys = &mut servers[index(name)].keys;
                            assert!(keys[0] == keys[1], "it has restarted since the step before");
                            keys[1] = step(&keys[1], which);
                        }
                    }
                    Next::Restart { server, itself } => {
                        assert!(itself);
                        let keys = &mut servers[index(&server)].keys;
                        keys[0] = keys[1].clone();
                        restarted.push(server);
                    }
                    Next::Begin => break,
                    other => panic!("{other:?}"),
                }
                let runs: Vec<KeyIds> = servers.iter().map(|s| s.keys[0].ids()).collect();
                assert!(runs.iter().all(|a| runs.iter().all(|b| connect(a, b))), "{runs:?}");
            }
            assert_eq!(restarted.len(), 9, "each once per step: {restarted:?}");
            if part == 3 {
                assert_eq!(restarted[..3], ["a", "c", "b"], "the primary is the last");
            }
            let keys = seen(&servers, 1);
            assert!(keys.iter().all(|s| s.key.as_ref().unwrap().runs.uses != old && s.key == keys[0].key));
        }
    }

    #[test]
    fn it_waits_or_leaves_it_to_a_person() {
        let is = |servers: &[Fake], what: &str| match plan(&seen(servers, 0)) {
            Next::Hand { why } => assert!(why.contains(what), "{why}"),
            other => panic!("{other:?}"),
        };
        let mut servers = fakes(3);
        servers[2].fixed = true;
        is(&servers, "c can't change its auth_secret.key (read-only)");
        // (Its file is a secret of Kubernetes: which changes it everywhere, and restarts.)
        servers[0].keys[1] = first().add().unwrap();
        is(&servers, "read-only");
        let mut servers = fakes(3);
        servers[1].keys = [another(), another()];
        is(&servers, "different keys");
        let added = first().add().unwrap();
        let mut servers = fakes(3);
        servers.iter_mut().for_each(|s| s.keys = [added.clone(), added.clone()]);
        servers[1].keys[1] = first();
        is(&servers, "b has the file of an earlier step");
        // Two people have each made one.
        servers[1].keys = [first(), first().add().unwrap()];
        is(&servers, "b has another key than the others");
        // Taken by hand: the others catch up first, and if they can't, it is too far.
        servers[1].keys = [added.clone(), step(&step(&added, Step::Use), Step::Finish)];
        let others = vec!["a".to_string(), "c".to_string()];
        assert_eq!(plan(&seen(&servers, 0)), Next::Write { step: Step::Use, servers: others });
        let used = step(&added, Step::Use);
        (servers[0].keys, servers[2].keys) = ([used.clone(), used.clone()], [used.clone(), used]);
        assert_eq!(plan(&seen(&servers, 0)), Next::Restart { server: "b".into(), itself: true });
        servers.iter_mut().for_each(|s| s.keys = [first(), servers_done(&added)]);
        is(&servers, "different keys");

        let mut all = seen(&fakes(3), 0);
        all[1].waits = Some("b isn't there".into());
        assert_eq!(plan(&all), Next::Wait { why: "b isn't there".into() });
        (all[1].waits, all[1].key) = (None, None);
        assert_eq!(plan(&all), Next::Wait { why: "b doesn't answer".into() });
    }

    fn servers_done(added: &KeyFile) -> KeyFile {
        step(&step(added, Step::Use), Step::Finish)
    }

    fn another() -> KeyFile {
        KeyFile::parse(&"cd".repeat(32)).unwrap()
    }

    /// The only server: all at once, or what was begun with the command.
    #[test]
    fn one_server() {
        let mut one = fakes(1);
        assert_eq!(plan(&seen(&one, 0)), Next::Begin);
        let done = step(&step(&first().add().unwrap(), Step::Use), Step::Finish);
        one[0].keys[1] = done.clone();
        one[0].restarts = false;
        assert_eq!(plan(&seen(&one, 0)), Next::Restart { server: "a".into(), itself: false });
        one[0].keys[0] = done;
        assert_eq!(plan(&seen(&one, 0)), Next::Begin);
        let added = first().add().unwrap();
        one[0].keys = [added.clone(), added];
        assert_eq!(plan(&seen(&one, 0)), Next::Write { step: Step::Use, servers: vec!["a".into()] });
    }

    /// Nothing that is said to an administrator or to another server has a key in it.
    #[test]
    fn only_ids_are_told() {
        let dir = tempfile::tempdir().unwrap();
        let path = path_in(dir.path());
        std::fs::write(&path, first().render()).unwrap();
        let added = first().add().unwrap();
        added.replace(&path).unwrap();
        let own = own(dir.path(), &first().ids(), true).unwrap();
        assert_eq!((own.fixed.as_ref(), own.file.stage), (None, Stage::Added));
        let told = serde_json::to_string(&Reply::Key(own)).unwrap();
        for line in added.render().lines() {
            let key = line.split(' ').next_back().unwrap();
            assert!(!told.contains(key) && !told.contains(&key[..16]), "{told}");
        }
        // A step is only taken once the server has restarted with the one before.
        let refused = take(dir.path(), &first().ids(), Step::Use, &added.ids());
        assert!(refused.unwrap_err().to_string().contains("changed meanwhile"));
        take(dir.path(), &added.ids(), Step::Use, &added.ids()).unwrap();
        assert_eq!(KeyFile::read(&path).unwrap().unwrap().stage(), Stage::Used);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1, "nothing is left over");
    }
}
