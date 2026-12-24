//! Password hashing with argon2id (the `argon2` crate's defaults: m = 19 MiB, t = 2, p = 1, per OWASP). Hashing runs
//! on the blocking pool, never inside a mutation (which would hold the writer lock), and within a memory budget
//! ([`super::hashing`], which everything but tests goes through).
//!
//! **Imported hashes.** Verification also accepts bcrypt hashes (`$2a$`, `$2b$`, `$2y$`: Laravel, Devise, Supabase,
//! ...), so users imported from another system keep their passwords. A successful user sign-in with one replaces it
//! with an argon2id hash ([`needs_rehash`]). Until then, a bcrypt account answers in bcrypt's time instead of argon2's,
//! so timing tells it apart from an unknown email.

use std::sync::LazyLock;

use argon2::password_hash::phc::{Output, ParamsString, PasswordHash, Salt};
use argon2::{Algorithm, Argon2, Block, Params, Version};

use crate::UserError;

pub const MIN_PASSWORD_LEN: usize = 8;
/// Upper bound so a huge "password" can't be used to burn CPU.
pub const MAX_PASSWORD_LEN: usize = 256;

/// Reject passwords that are too short or too long (by characters).
pub fn check_password_policy(password: &str) -> Result<(), UserError> {
    let len = password.chars().count();
    if len < MIN_PASSWORD_LEN {
        return Err(UserError::new(
            "weak_password",
            format!("Password must be at least {MIN_PASSWORD_LEN} characters"),
        ));
    }
    if len > MAX_PASSWORD_LEN {
        return Err(UserError::new(
            "invalid_password",
            format!("Password must be at most {MAX_PASSWORD_LEN} characters"),
        ));
    }
    Ok(())
}

/// The memory one hash made here takes, in KiB.
pub(crate) const OWN_COST_KIB: u32 = Params::DEFAULT_M_COST;

/// The memory checking a password against `stored` takes, in KiB. bcrypt takes next to none, but as much CPU as any:
/// it counts like a hash made here, and so does one that can't be read ([`verify_blocking`] refuses it).
pub(crate) fn cost_kib(stored: Option<&str>) -> u32 {
    stored
        .filter(|s| !is_bcrypt(s))
        .and_then(|s| PasswordHash::new(s).ok())
        .and_then(|h| Params::try_from(&h).ok())
        .map_or(OWN_COST_KIB, |p| p.m_cost())
}

/// The memory of one argon2 computation: mapped for it and unmapped after it. An allocator may keep freed blocks this
/// large for the thread that had them (mimalloc, which generated apps use, does), and hashing hops between the threads
/// of the blocking pool: the process would grow by a hash per thread, whatever the budget of those running.
#[cfg(unix)]
struct Blocks {
    ptr: std::ptr::NonNull<Block>,
    len: usize,
}

#[cfg(unix)]
impl Blocks {
    fn new(len: usize) -> crate::Result<Blocks> {
        use nix::sys::mman::{MapFlags, ProtFlags, mmap_anonymous};
        let bytes = len.checked_mul(Block::SIZE).and_then(std::num::NonZeroUsize::new);
        let bytes = bytes.ok_or_else(|| anyhow::anyhow!("invalid argon2 memory size"))?;
        // SAFETY: a new private mapping at an address the kernel picks: it aliases no existing memory.
        let ptr =
            unsafe { mmap_anonymous(None, bytes, ProtFlags::PROT_READ | ProtFlags::PROT_WRITE, MapFlags::MAP_PRIVATE) };
        let ptr = ptr.map_err(|e| anyhow::anyhow!("no memory to hash a password: {e}"))?;
        Ok(Blocks { ptr: ptr.cast(), len })
    }
}

#[cfg(unix)]
impl AsMut<[Block]> for Blocks {
    fn as_mut(&mut self) -> &mut [Block] {
        // SAFETY: the mapping is `len` blocks long, page-aligned (a block needs 64 bytes) and only reachable through
        // `self`. A block is an array of `u64`, for which the zeros of a fresh mapping are valid.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
    }
}

#[cfg(unix)]
impl Drop for Blocks {
    fn drop(&mut self) {
        // SAFETY: exactly what `new` mapped; the borrows `as_mut` gave out have ended.
        let _ = unsafe { nix::sys::mman::munmap(self.ptr.cast(), self.len * Block::SIZE) };
    }
}

#[cfg(not(unix))]
struct Blocks(Vec<Block>);

#[cfg(not(unix))]
impl Blocks {
    fn new(len: usize) -> crate::Result<Blocks> {
        Ok(Blocks(vec![Block::default(); len]))
    }
}

#[cfg(not(unix))]
impl AsMut<[Block]> for Blocks {
    fn as_mut(&mut self) -> &mut [Block] {
        &mut self.0
    }
}

fn argon2(
    password: &[u8],
    salt: &[u8],
    algorithm: Algorithm,
    version: Version,
    params: Params,
) -> crate::Result<Output> {
    let failed = |e: &dyn std::fmt::Display| anyhow::anyhow!("password hashing failed: {e}");
    let mut out = [0u8; Output::MAX_LENGTH];
    let len = params.output_len().unwrap_or(Params::DEFAULT_OUTPUT_LEN);
    let out = out.get_mut(..len).ok_or_else(|| failed(&"output too long"))?;
    let blocks = Blocks::new(params.block_count())?;
    Argon2::new(algorithm, version, params)
        .hash_password_into_with_memory(password, salt, out, blocks)
        .map_err(|e| failed(&e))?;
    Output::new(out).map_err(|e| failed(&e))
}

/// Hash a password into an argon2id PHC string. Requests go through [`super::hashing`], which bounds how many run.
pub(crate) fn hash_blocking(password: &str) -> crate::Result<String> {
    let failed = |e: &dyn std::fmt::Display| anyhow::anyhow!("password hashing failed: {e}");
    let (algorithm, version, params) = (Algorithm::default(), Version::default(), Params::default());
    let salt = Salt::new(&rand::random::<[u8; 16]>()).map_err(|e| failed(&e))?;
    let hash = argon2(password.as_bytes(), &salt, algorithm, version, params.clone())?;
    let phc = PasswordHash {
        algorithm: algorithm.ident(),
        version: Some(version.into()),
        params: ParamsString::try_from(&params).map_err(|e| failed(&e))?,
        salt: Some(salt),
        hash: Some(hash),
    };
    Ok(phc.to_string())
}

/// Whether `password` is the one behind the stored hash. With `stored = None` (unknown account), a dummy hash is
/// verified instead, so the response time doesn't reveal whether the account exists. An error: the password was not
/// checked (no memory).
pub(crate) fn verify_blocking(password: &str, stored: Option<&str>) -> crate::Result<bool> {
    let phc = stored.unwrap_or(DUMMY_HASH.as_str());
    if is_bcrypt(phc) {
        return Ok(bcrypt::verify(password.as_bytes(), phc).unwrap_or(false));
    }
    let Some((algorithm, version, params, salt, hash)) = parse(phc) else { return Ok(false) };
    // `Output` compares in constant time.
    let ok = argon2(password.as_bytes(), &salt, algorithm, version, params)? == hash;
    Ok(ok && stored.is_some())
}

/// The parts of an argon2 PHC string; `None` for anything else.
fn parse(phc: &str) -> Option<(Algorithm, Version, Params, Salt, Output)> {
    let h = PasswordHash::new(phc).ok()?;
    let algorithm = Algorithm::try_from(h.algorithm.as_str()).ok()?;
    let version = h.version.map_or(Ok(Version::default()), Version::try_from).ok()?;
    let params = Params::try_from(&h).ok()?;
    Some((algorithm, version, params, h.salt?, h.hash?))
}

/// Whether a stored hash should be replaced by a fresh argon2id hash after a successful sign-in: true for imported
/// (bcrypt) hashes.
pub fn needs_rehash(stored: &str) -> bool {
    !stored.starts_with("$argon2id$")
}

fn is_bcrypt(stored: &str) -> bool {
    ["$2a$", "$2b$", "$2y$"].iter().any(|p| stored.starts_with(p))
}

/// A real argon2id hash (of a random password) with the default parameters, so verifying against it costs the same
/// as verifying a real one.
static DUMMY_HASH: LazyLock<String> =
    LazyLock::new(|| hash_blocking(&super::tokens::random_token()).expect("hashing a random password works"));

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_and_verify() {
        let h = hash_blocking("correct horse").unwrap();
        assert!(h.starts_with("$argon2id$v=19$m=19456,t=2,p=1$"), "{h}");
        assert!(verify_blocking("correct horse", Some(&h)).unwrap());
        assert!(!verify_blocking("wrong horse", Some(&h)).unwrap());
        assert!(!verify_blocking("anything", None).unwrap());
        assert!(!verify_blocking("anything", Some("garbage")).unwrap());
        assert_ne!(h, hash_blocking("correct horse").unwrap(), "salted");
        assert!(check_password_policy("short").is_err());
        assert!(!needs_rehash(&h));
    }

    /// The same hashes as the argon2 crate's own functions, both ways: databases hold what those wrote.
    #[test]
    fn hashes_are_the_argon2_crates() {
        use argon2::password_hash::{PasswordHasher, PasswordVerifier};
        let theirs = Argon2::default().hash_password(b"correct horse").unwrap().to_string();
        assert!(verify_blocking("correct horse", Some(&theirs)).unwrap());
        assert!(!verify_blocking("wrong horse", Some(&theirs)).unwrap());
        let ours = PasswordHash::new(&hash_blocking("correct horse").unwrap()).unwrap();
        assert!(Argon2::default().verify_password(b"correct horse", &ours).is_ok());
        // Imported hashes with their own algorithm and parameters.
        let params = Params::new(1024, 3, 2, Some(24)).unwrap();
        let other = Argon2::new(Algorithm::Argon2i, Version::V0x10, params);
        let imported = other.hash_password(b"correct horse").unwrap().to_string();
        assert!(imported.starts_with("$argon2i$v=16$"), "{imported}");
        assert!(verify_blocking("correct horse", Some(&imported)).unwrap());
        assert!(!verify_blocking("wrong horse", Some(&imported)).unwrap());
        assert_eq!(cost_kib(Some(&imported)), 1024);
        assert_eq!(cost_kib(Some(&theirs)), OWN_COST_KIB);
    }

    #[test]
    fn imported_bcrypt_hashes() {
        for prefix in ["$2a$", "$2b$", "$2y$"] {
            let h = bcrypt::hash("correct horse", 4).unwrap().replacen("$2b$", prefix, 1);
            assert!(verify_blocking("correct horse", Some(&h)).unwrap(), "{prefix}");
            assert!(!verify_blocking("wrong horse", Some(&h)).unwrap(), "{prefix}");
            assert!(needs_rehash(&h));
            assert_eq!(cost_kib(Some(&h)), OWN_COST_KIB);
        }
        assert!(!verify_blocking("anything", Some("$2b$garbage")).unwrap());
        assert!(check_password_policy("long enough").is_ok());
    }
}
