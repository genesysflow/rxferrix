//! What `auth_secret.key` holds, and how its key is replaced ([`super::tokens`] says what the key is for).
//!
//! The file's first line is the key (hex): with it the server signs, seals, hashes and proves itself to other servers.
//! While the key is being replaced, and after, there are more lines:
//!
//! ```text
//! <hex>            the key in use
//! next <hex>       the one that comes: accepted like the key in use, but nothing is made with it yet
//! previous <hex>   the one that goes: still accepted, nothing is made with it any more
//! stored <hex>     of an earlier key only what reads the database (`Keys::from_file`): with it nobody signs anything
//! ```
//!
//! The file goes through these stages, and the servers of an app are restarted one after another in between:
//!
//! | | makes with | accepts | reads |
//! |---|---|---|---|
//! | [`Stage::One`] | old | old | old |
//! | [`Stage::Added`] | old | old, new | old, new |
//! | [`Stage::Used`] | new | new, old | new, old |
//! | [`Stage::One`] again | new | new | new, old |
//!
//! A server at one stage accepts whatever one at the stage before or after makes, so all of them go on meanwhile.
//! Nothing about it is in the database, nor sent to another server: who has the old key could read it there. What was
//! stored with the old key isn't stored again: whoever has the old key and that database has read it already.

use std::path::Path;

use anyhow::{Context, bail, ensure};
use data_encoding::HEXLOWER;

use super::tokens::SECRET_FILE;

/// Which part of a replacement the file is at.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Stage {
    /// None: there is one key.
    One,
    /// The new key is accepted.
    Added,
    /// The new key is in use, and the old one still accepted.
    Used,
}

/// What of a key that isn't accepted any more reads the database.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Stored {
    pub(super) hash: [u8; 32],
    pub(super) settings: [u8; 32],
    pub(super) orgs: [u8; 32],
}

impl Stored {
    fn hex(&self) -> String {
        HEXLOWER.encode(&[self.hash, self.settings, self.orgs].concat())
    }

    fn parse(hex: &str) -> crate::Result<Stored> {
        let bytes = HEXLOWER.decode(hex.as_bytes()).context("not valid hex")?;
        ensure!(bytes.len() == 96, "`stored` takes 96 bytes");
        let part = |n: usize| bytes[n * 32..][..32].try_into().expect("32 bytes");
        Ok(Stored { hash: part(0), settings: part(1), orgs: part(2) })
    }
}

/// The parsed file. (No `Debug`: it would print the key.)
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct KeyFile {
    pub(super) current: Vec<u8>,
    pub(super) next: Option<Vec<u8>>,
    pub(super) previous: Option<Vec<u8>>,
    /// The latest first.
    pub(super) stored: Vec<Stored>,
}

/// Which keys a server goes by ([`id_of`]).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct KeyIds {
    pub(crate) uses: String,
    /// As well, while the key is being replaced.
    pub(crate) accepts: Option<String>,
    pub(crate) stage: Stage,
}

impl std::fmt::Display for KeyIds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "key {}", self.uses)?;
        self.accepts.iter().try_for_each(|other| write!(f, ", accepts {other}"))
    }
}

fn new_secret() -> Vec<u8> {
    rand::random::<[u8; 64]>().to_vec()
}

/// Which key it is, to tell people: nothing follows from it.
pub(crate) fn id_of(secret: &[u8]) -> String {
    HEXLOWER.encode(&blake3::derive_key("rxferrix auth v1 server secret id", secret)[..4])
}

impl KeyFile {
    pub(super) fn generate() -> KeyFile {
        KeyFile::one(new_secret())
    }

    pub(super) fn one(current: Vec<u8>) -> KeyFile {
        KeyFile { current, next: None, previous: None, stored: Vec::new() }
    }

    pub(crate) fn parse(text: &str) -> crate::Result<KeyFile> {
        let secret = |hex: &str| -> crate::Result<Vec<u8>> {
            let bytes = HEXLOWER.decode(hex.as_bytes()).context("not valid hex")?;
            ensure!(bytes.len() >= 32, "at least 32 bytes of secret are needed");
            Ok(bytes)
        };
        let mut lines = text.trim().lines().map(str::trim);
        let mut file = KeyFile::one(secret(lines.next().unwrap_or_default())?);
        for line in lines.filter(|line| !line.is_empty()) {
            match line.split_once(' ') {
                Some(("next", hex)) if file.next.is_none() => file.next = Some(secret(hex.trim())?),
                Some(("previous", hex)) if file.previous.is_none() => file.previous = Some(secret(hex.trim())?),
                Some(("stored", hex)) => file.stored.push(Stored::parse(hex.trim())?),
                // (Never the line itself: it may be a key.)
                _ => bail!("a line that isn't `next`, `previous` or `stored` with a key, or a second one of them"),
            }
        }
        ensure!(file.next.is_none() || file.previous.is_none(), "`next` and `previous` can't both be there");
        Ok(file)
    }

    /// `None` without a file.
    pub(crate) fn read(path: &Path) -> crate::Result<Option<KeyFile>> {
        match std::fs::read(path) {
            Ok(bytes) => {
                let file = KeyFile::parse(&String::from_utf8_lossy(&bytes));
                Ok(Some(file.with_context(|| format!("{} can't be used", path.display()))?))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
        }
    }

    pub(crate) fn render(&self) -> String {
        let mut lines = vec![HEXLOWER.encode(&self.current)];
        lines.extend(self.next.iter().map(|key| format!("next {}", HEXLOWER.encode(key))));
        lines.extend(self.previous.iter().map(|key| format!("previous {}", HEXLOWER.encode(key))));
        lines.extend(self.stored.iter().map(|key| format!("stored {}", key.hex())));
        match lines.len() {
            // (As it always was.)
            1 => lines.remove(0),
            _ => lines.join("\n") + "\n",
        }
    }

    /// Take the place of the file at `path`, whole or not at all. Whoever may read that one may read this one.
    pub(crate) fn replace(&self, path: &Path) -> crate::Result<()> {
        // (Where a link to it points, so that whoever else reads that file has it too.)
        let path = &std::fs::canonicalize(path).with_context(|| format!("finding {}", path.display()))?;
        let part = path.with_extension("key.new");
        let _ = std::fs::remove_file(&part);
        super::tokens::write_new_secret(&part, &self.render())?;
        let done = same_owner(path, &part)
            .and_then(|()| std::fs::rename(&part, path).with_context(|| format!("replacing {}", path.display())));
        if done.is_err() {
            let _ = std::fs::remove_file(&part);
        }
        done?;
        if let Some(dir) = path.parent()
            && let Ok(dir) = std::fs::File::open(dir)
        {
            // (Some filesystems can't.)
            let _ = dir.sync_all();
        }
        Ok(())
    }

    pub(crate) fn stage(&self) -> Stage {
        match (&self.next, &self.previous) {
            (Some(_), _) => Stage::Added,
            (_, Some(_)) => Stage::Used,
            _ => Stage::One,
        }
    }

    /// Of the key in use.
    pub(crate) fn id(&self) -> String {
        id_of(&self.current)
    }

    /// Of the other key that is accepted.
    pub(crate) fn other_id(&self) -> Option<String> {
        self.next.as_deref().or(self.previous.as_deref()).map(id_of)
    }

    pub(crate) fn ids(&self) -> KeyIds {
        KeyIds { uses: self.id(), accepts: self.other_id(), stage: self.stage() }
    }

    /// Have a new key, which is accepted from then on.
    pub(crate) fn add(&self) -> crate::Result<KeyFile> {
        ensure!(self.stage() == Stage::One, "the key is being replaced already");
        Ok(KeyFile { next: Some(new_secret()), ..self.clone() })
    }

    /// Use the new key.
    pub(crate) fn switch(&self) -> crate::Result<KeyFile> {
        match (&self.next, &self.previous) {
            (Some(next), _) => {
                Ok(KeyFile { current: next.clone(), next: None, previous: Some(self.current.clone()), ..self.clone() })
            }
            (_, Some(_)) => bail!("the new key is in use already"),
            _ => bail!("there is no new key yet"),
        }
    }

    /// The old key isn't accepted any more.
    pub(crate) fn finish(&self) -> crate::Result<KeyFile> {
        match (&self.next, &self.previous) {
            (_, Some(previous)) => {
                let mut stored = self.stored.clone();
                stored.insert(0, super::tokens::stored_part(previous));
                Ok(KeyFile { previous: None, stored, ..self.clone() })
            }
            (Some(_), _) => bail!("the new key isn't in use yet"),
            _ => bail!("no key is being replaced"),
        }
    }

    /// Whether all that was stored with a key of `other` can be read with this one.
    pub(crate) fn covers(&self, other: &KeyFile) -> bool {
        let ours = self.reads();
        other.reads().iter().all(|key| ours.contains(key))
    }

    fn reads(&self) -> Vec<Stored> {
        let whole = std::iter::once(&self.current).chain(&self.next).chain(&self.previous);
        whole.map(|key| super::tokens::stored_part(key)).chain(self.stored.iter().cloned()).collect()
    }
}

#[cfg(unix)]
fn same_owner(from: &Path, to: &Path) -> crate::Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let (old, new) = (std::fs::metadata(from)?, std::fs::metadata(to)?);
    if (old.uid(), old.gid()) != (new.uid(), new.gid()) {
        // (Else a server that runs as another user than this command couldn't read it any more.)
        std::os::unix::fs::chown(to, Some(old.uid()), Some(old.gid()))
            .with_context(|| format!("giving the new file to the owner of {}", from.display()))?;
    }
    let mode = old.permissions().mode() & 0o640;
    Ok(std::fs::set_permissions(to, std::fs::Permissions::from_mode(mode))?)
}

#[cfg(not(unix))]
fn same_owner(_: &Path, _: &Path) -> crate::Result<()> {
    Ok(())
}

/// The file in the data directory `dir`.
pub(crate) fn path_in(dir: &Path) -> std::path::PathBuf {
    dir.join(SECRET_FILE)
}

#[cfg(test)]
mod tests {
    use super::super::tokens::{AccessClaims, Keys};
    use super::*;

    /// The file at every stage, from the first key to the end of its replacement.
    fn stages() -> [KeyFile; 4] {
        let old = KeyFile::generate();
        let added = old.add().unwrap();
        let used = added.switch().unwrap();
        let done = used.finish().unwrap();
        [old, added, used, done]
    }

    #[test]
    fn a_file_is_read_as_it_was_written() {
        for file in stages() {
            assert!(KeyFile::parse(&file.render()).unwrap() == file);
        }
        assert_eq!(stages()[0].render().len(), 128, "one key: as it always was");
    }

    #[test]
    fn a_later_file_covers_the_earlier_ones() {
        let files = stages();
        for (n, file) in files.iter().enumerate() {
            for (m, other) in files.iter().enumerate() {
                // (From the first step on there are both keys.)
                assert_eq!(file.covers(other), n > 0 || m == 0, "{n} covers {m}");
            }
            assert!(!file.covers(&stages()[0]), "another server's");
        }
        let again = files[3].add().unwrap().switch().unwrap().finish().unwrap();
        assert!(files.iter().all(|file| again.covers(file) && !file.covers(&again)));
    }

    /// Servers at stages next to each other take what the other one signed, and nobody takes what the old key signed once
    /// it is replaced. What was stored at any stage can be read from the one before on.
    #[test]
    fn neighbouring_stages_go_together() {
        let files = stages();
        let keys = files.each_ref().map(Keys::from_file);
        let orgs = keys.each_ref().map(|keys| keys.of_org("acme.1"));
        for all in [&keys, &orgs] {
            for (made, by) in all.iter().enumerate() {
                let token = by.sign(&AccessClaims::new("u".into(), "s".into(), false, 1000, 900));
                let (sealed, cookie) = (by.secret_box().seal("x", b"secret"), by.oauth_box().seal("c", b"flow"));
                let hash = by.hash_token("token");
                for (read, with) in all.iter().enumerate() {
                    let is = |fine: bool, what: &str| assert!(fine, "{what} of stage {made} at stage {read}");
                    // (Made with the old key at stages 0 and 1; stage 0 doesn't have the new one.)
                    let (old, near) = (made < 2, if made < 2 { read < 3 } else { read > 0 });
                    is(with.verify(&token, 1000).is_ok() == near, "a token");
                    is(with.oauth_box().open("c", &cookie).is_ok() == near, "a cookie");
                    let stored = old || read > 0;
                    is(with.secret_box().open("x", &sealed).is_ok() == stored, "a secret");
                    is(with.stored_hashes("token").contains(&hash) == stored, "a hash");
                    is(with.storage_keys().contains(&by.storage_keys()[0]) == near, "a file's URL");
                }
            }
        }
        assert_eq!(keys[1].hash_token("x"), keys[0].hash_token("x"));
        assert_ne!(keys[2].next_refresh_token("x"), keys[0].next_refresh_token("x"));
        let (next, hash) = &keys[3].given_successors("x")[1];
        assert_eq!((next, hash), (&keys[0].next_refresh_token("x"), &keys[0].hash_token(next)));
    }
}
