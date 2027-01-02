//! The `key` command: replacing `auth_secret.key` while the servers go on (`crate::auth::keyfile`).

use std::path::{Path, PathBuf};

use anyhow::{Context, bail, ensure};
use clap::{Args, Subcommand};

use super::cluster::members::{Reply, Request, Status, ask_from};
use crate::auth::keyfile::{KeyFile, Stage, path_in};

pub(crate) mod online;

#[derive(Subcommand, Debug)]
pub(crate) enum KeyCommand {
    /// Which key is in use, whether it is being replaced, and what comes next.
    Status {
        /// Data directory.
        #[arg(long, default_value = "fx_data")]
        dir: PathBuf,
    },
    /// Replace the key of the only server, which has no followers: at once. Restart it afterwards (or start it again with
    /// `serve --takeover`).
    Replace(KeyArgs),
    /// For several servers, first: make a new key, which is accepted next to the one in use. Copy the file to all of
    /// them and restart them one after another.
    New(KeyArgs),
    /// Second: use the new key, the old one is still accepted. Change the file of all servers this way, and restart
    /// them one after another.
    Use(KeyArgs),
    /// Third: the old key isn't accepted any more. Change the file of all servers this way, and restart them one after
    /// another. With the last one, whoever has only the old key is locked out.
    Finish(KeyArgs),
}

#[derive(Args, Debug, Clone)]
pub(crate) struct KeyArgs {
    /// Data directory.
    #[arg(long, default_value = "fx_data")]
    dir: PathBuf,
    /// Leave the file as it is and print what it is to be, e.g. for a Kubernetes secret. It holds the key: don't have it
    /// end up in a log.
    #[arg(long)]
    print: bool,
    /// Although a server isn't there, or not that far. It can't connect to the others until it has their file.
    #[arg(long)]
    force: bool,
}

pub(crate) fn run(command: KeyCommand) -> crate::Result<()> {
    let (args, step): (_, fn(&KeyFile) -> crate::Result<KeyFile>) = match &command {
        KeyCommand::Status { dir } => {
            let file = read(dir)?;
            println!("{}", describe(&file));
            return Ok(());
        }
        KeyCommand::Replace(args) => (args, |file| file.add()?.switch()?.finish()),
        KeyCommand::New(args) => (args, KeyFile::add),
        KeyCommand::Use(args) => (args, KeyFile::switch),
        KeyCommand::Finish(args) => (args, KeyFile::finish),
    };
    let file = read(&args.dir)?;
    let next = step(&file).map_err(|e| anyhow::anyhow!("{e}. {}", describe(&file)))?;
    if !args.force {
        check(&command, &args.dir, &file)?;
    }
    if args.print {
        print!("{}", next.render());
    } else {
        next.replace(&path_in(&args.dir)).context(
            "the file wasn't changed (where it can't be, as in Kubernetes: --print, and put the output in its place)",
        )?;
    }
    let restart = "restart them one after another, each once the one before is back";
    let what = match &command {
        KeyCommand::Replace(_) => "Restart the server (or start it again with `serve --takeover`): until then it goes \
                                   on with the old key."
            .to_string(),
        KeyCommand::New(_) => format!("Copy the file to all servers, and {restart}. Then: `key use`."),
        KeyCommand::Use(_) => format!("Do the same to the file of every server, and {restart}. Then: `key finish`."),
        _ => format!("Do the same to the file of every server, and {restart}. The old key is locked out after that."),
    };
    // (With --print, the output is the file.)
    eprintln!("{}\n{what}", describe(&next));
    Ok(())
}

fn read(dir: &Path) -> crate::Result<KeyFile> {
    let path = path_in(dir);
    KeyFile::read(&path)?.with_context(|| format!("there is no {}: a server makes it when it starts", path.display()))
}

fn describe(file: &KeyFile) -> String {
    let (id, other) = (file.id(), file.other_id().unwrap_or_default());
    match file.stage() {
        Stage::One => format!("The key is {id}."),
        Stage::Added => format!("The key is {id}. The new one, {other}, is accepted (next: `key use`)."),
        Stage::Used => format!("The new key, {id}, is in use. The old one, {other}, is accepted (next: `key finish`)."),
    }
}

/// Whether all servers are as far as they have to be, before one goes ahead.
fn check(command: &KeyCommand, dir: &Path, file: &KeyFile) -> crate::Result<()> {
    if !super::cluster::is_one(dir) {
        let follows = dir.join(super::follow::MARKER).exists();
        ensure!(
            !follows || !matches!(command, KeyCommand::Replace(_)),
            "this server follows another one: use `key new`, `key use` and `key finish`"
        );
        if matches!(command, KeyCommand::Replace(_)) {
            let followers = super::follow::known(dir)
                .context("whether this server has followers can't be told (--force: go on anyway)")?;
            ensure!(
                followers.is_empty(),
                "this server has followers ({}), which would lose it: use `key new`, `key use` and `key finish`",
                followers.join(", ")
            );
        }
        return Ok(());
    }
    ensure!(
        !matches!(command, KeyCommand::Replace(_)),
        "this is one of several servers, which would lose each other: use `key new`, `key use` and `key finish`"
    );
    let asking = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    let all: Vec<Status> = match asking.block_on(ask_from(dir, &[], &Request::List)) {
        Ok(Reply::Servers(all)) => all,
        Ok(other) => bail!("an answer to something else: {other:?}"),
        Err(e) => return Err(e.context("whether all servers are ready for this can't be told (--force: go on anyway)")),
    };
    let (id, other) = (file.id(), file.other_id());
    for server in all {
        let name = &server.name;
        let ready = match (command, &server.key) {
            (_, None) => bail!("{name} isn't there. It will need the others' file before it is back (then --force)"),
            // All have the same one, and none is still being replaced.
            (KeyCommand::New(_), Some(key)) => key.uses == id && key.accepts.is_none(),
            (KeyCommand::Use(_), Some(key)) => other.as_ref() == Some(&key.uses) || other == key.accepts,
            (_, Some(key)) => key.uses == id,
        };
        ensure!(
            ready,
            "{name} isn't that far ({}): give it the same file as this one, and restart it",
            server.key.as_ref().map(ToString::to_string).unwrap_or_default()
        );
    }
    Ok(())
}
