//! The audit log of administrator actions (`_audit_log`) and `_system/audit:list`.
//!
//! Every write an administrator makes through the dashboard's system functions is recorded **in the same
//! transaction** as the write itself, so there is never a write without its entry nor an entry for a write that
//! rolled back: generic document writes (`insert`, `patch`, `replace`, `delete`), `revoke_session`, `delete_user`,
//! settings updates (`settings_update`), impersonation (`impersonate`: a session minted for a user) and the function
//! runner (`run_function`; for a mutation, inside the mutation's own transaction).
//!
//! An entry has the admin's id and email (as they were), the action, the target table and document id, a
//! before/after diff of the fields an update changed, with secrets masked by the same rule as the data browser
//! (`dashboard::secrets`), free-form `details`, and a timestamp.
//!
//! **Size.** Entries don't copy documents: an insert or a delete records the table and the id only (an inserted
//! document is in its table; a deleted one is gone, as it was meant to be), so an image stored in a document isn't
//! stored again, in a table kept for 90 days, each time an admin writes it. Each of `before`, `after` and `details`
//! keeps at most [`MAX_VALUE_BYTES`] of JSON: past that, its largest fields (or the whole value, when it isn't an
//! object or that isn't enough) are replaced by `{"$omitted": {"type": "string", "bytes": n, "sha256": "…"}}`. The digest still shows
//! whether a value changed and which one it was: for a string, the length and SHA-256 of its UTF-8 text; for anything
//! else, of its JSON. `revoke_session` and `delete_user` keep the session or user they removed (system documents of
//! a fixed shape, to show whose it was).
//!
//! **Tamper resistance.** `_audit_log` is a system table: the dashboard's generic writes refuse it, and no system
//! function edits or deletes entries; the only deletion is retention (entries older than
//! `AuthConfig::audit_retention`, 90 days by default, swept hourly). Someone with write access to `data.db` itself
//! can still alter it; ship entries elsewhere (e.g. by polling `audit:list`) when that matters. Function runs are
//! also recorded independently in the execution log (`aux.db`), which an administrator can clear (`logs_clear` here).

use std::time::Duration;

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::auth::tables::Admin;
use crate::db::query::MutationDb;
use crate::prelude::*;
use crate::runtime::App;

/// One administrator action (`_audit_log`).
#[table(name = "_audit_log")]
#[index(by_at = [at])]
#[index(by_admin = [admin, at])]
#[index(by_action = [action, at])]
#[index(by_table = [target_table, at])]
#[index(by_target = [target_id, at])]
pub struct AuditEntry {
    // `Id<Admin>` of who did it (null for actions without an admin, e.g. from the CLI).
    pub admin: Option<String>,
    pub admin_email: Option<String>,
    // insert | patch | replace | delete | revoke_session | delete_user | settings_update | impersonate | run_function |
    // logs_clear | … (docs/CONTRACT.md §4.1.5 has them all)
    pub action: String,
    pub target_table: Option<String>,
    pub target_id: Option<String>,
    // The changed fields before and after (none for insert/delete), secrets masked; values too large to keep are
    // `{ $omitted: { type, bytes, sha256 } }`.
    #[ts(type = "any")]
    pub before: Option<Value>,
    #[ts(type = "any")]
    pub after: Option<Value>,
    #[ts(type = "any")]
    pub details: Option<Value>,
    // ms since the epoch (the transaction's time).
    pub at: f64,
}

/// What to record; see [`record`].
#[derive(Debug, Default, Clone)]
pub(crate) struct Record {
    pub action: &'static str,
    pub target_table: Option<String>,
    pub target_id: Option<String>,
    pub before: Option<Value>,
    pub after: Option<Value>,
    pub details: Option<Value>,
}

impl Record {
    pub fn new(action: &'static str) -> Self {
        Record { action, ..Default::default() }
    }

    pub fn target(mut self, table: impl Into<String>, id: Option<String>) -> Self {
        self.target_table = Some(table.into());
        self.target_id = id;
        self
    }

    /// Whole system documents (`revoke_session`, `delete_user`), secrets masked; not used for app documents.
    pub fn documents(mut self, table: &str, before: Option<Value>, after: Option<Value>) -> Self {
        self.before = before.map(|d| crate::dashboard::secrets::mask(table, d));
        self.after = after.map(|d| crate::dashboard::secrets::mask(table, d));
        self
    }

    /// Only the top-level fields that differ between `before` and `after` (secrets masked).
    pub fn diff(mut self, table: &str, before: &Value, after: &Value) -> Self {
        let (b, a) = diff(before, after);
        self.before = Some(crate::dashboard::secrets::mask(table, b));
        self.after = Some(crate::dashboard::secrets::mask(table, a));
        self
    }

    pub fn details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }
}

/// The fields of two JSON objects that differ: `(before, after)` objects with the same keys.
pub(crate) fn diff(before: &Value, after: &Value) -> (Value, Value) {
    let empty = Map::new();
    let b = before.as_object().unwrap_or(&empty);
    let a = after.as_object().unwrap_or(&empty);
    let (mut out_b, mut out_a) = (Map::new(), Map::new());
    for key in b.keys().chain(a.keys()) {
        if out_b.contains_key(key) {
            continue;
        }
        let (vb, va) = (b.get(key).cloned().unwrap_or(Value::Null), a.get(key).cloned().unwrap_or(Value::Null));
        if vb != va {
            out_b.insert(key.clone(), vb);
            out_a.insert(key.clone(), va);
        }
    }
    (Value::Object(out_b), Value::Object(out_a))
}

/// The most JSON kept for each of an entry's `before`, `after` and `details` (see the module docs): an entry stays
/// well under the size at which a document is reported as large (`db::WARN_DOC_BYTES`, 64 KiB).
pub const MAX_VALUE_BYTES: usize = 16 << 10;

/// `value` with at most [`MAX_VALUE_BYTES`] of JSON: an object's largest fields are replaced by [`omitted`] markers
/// until it fits, and a value that isn't an object, or an object that can't be made to fit that way, is replaced as a
/// whole.
pub(crate) fn bound(value: Value) -> Value {
    let len = json_len(&value);
    if len <= MAX_VALUE_BYTES {
        return value;
    }
    let Value::Object(mut fields) = value else { return omitted(&value) };
    // A marker is about 110 bytes, so only larger fields are worth replacing.
    const MARKER_BYTES: usize = 128;
    let mut sizes: Vec<(String, usize)> = fields.iter().map(|(k, v)| (k.clone(), json_len(v))).collect();
    sizes.sort_by_key(|&(_, n)| std::cmp::Reverse(n));
    let (mut total, mut replace) = (len, 0);
    for &(_, n) in &sizes {
        if total <= MAX_VALUE_BYTES || n <= MARKER_BYTES {
            break;
        }
        total = total - n + MARKER_BYTES;
        replace += 1;
    }
    if total > MAX_VALUE_BYTES {
        return omitted(&Value::Object(fields));
    }
    for (key, _) in &sizes[..replace] {
        let v = fields.get_mut(key).expect("a key of the map");
        *v = omitted(v);
    }
    Value::Object(fields)
}

/// What a value too large to keep is replaced by: its JSON type, size and SHA-256 (of the text for a string, of the
/// JSON for anything else; the type tells a string from the object or array whose JSON it holds).
fn omitted(value: &Value) -> Value {
    let (kind, bytes, digest) = match value {
        Value::String(s) => ("string", s.len(), Sha256::digest(s.as_bytes())),
        v => {
            let kind = match v {
                Value::Object(_) => "object",
                Value::Array(_) => "array",
                _ => "other",
            };
            let json = serde_json::to_vec(v).expect("a JSON value serializes");
            (kind, json.len(), Sha256::digest(&json))
        }
    };
    let sha256 = data_encoding::HEXLOWER.encode(&digest);
    json!({ "$omitted": { "type": kind, "bytes": bytes, "sha256": sha256 } })
}

/// The length of `value` as compact JSON.
fn json_len(value: &Value) -> usize {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, value).expect("a JSON value serializes");
    count.0
}

/// Append an entry in `db`'s transaction (so it commits or rolls back with the write it describes).
pub(crate) async fn record(db: &MutationDb, admin: Option<Id<Admin>>, rec: Record) -> Result<()> {
    let admin_email = match admin {
        // A stale or foreign admin id (e.g. a hand-built identity) just has no email.
        Some(a) => db.get(a).await.ok().flatten().map(|a| a.value.email),
        None => None,
    };
    db.insert(AuditEntry {
        admin: admin.map(|a| a.to_string()),
        admin_email,
        action: rec.action.to_string(),
        target_table: rec.target_table,
        target_id: rec.target_id,
        before: rec.before.map(bound),
        after: rec.after.map(bound),
        details: rec.details.map(bound),
        at: db.txn().now(),
    })
    .await?;
    Ok(())
}

/// Audit entries, newest first, live. Filters: `admin` (an admin id), `action`, `table` (target table), `target` (a
/// document id), and a time range `since` / `until` (ms, inclusive). The most selective filter picks the index; the
/// others are applied while scanning.
#[query]
#[allow(clippy::too_many_arguments)]
pub async fn list(
    ctx: &QueryCtx,
    admin: Option<String>,
    action: Option<String>,
    table: Option<String>,
    target: Option<String>,
    since: Option<f64>,
    until: Option<f64>,
    pagination_opts: PaginationOpts,
) -> Result<PaginationResult<Doc<AuditEntry>>> {
    ctx.auth.require_admin()?;
    let (since, until) = (since.unwrap_or(f64::MIN), until.unwrap_or(f64::MAX));
    let q = ctx.db.query::<AuditEntry>();
    let q = if let Some(t) = target.clone() {
        q.with_index(AuditEntry::by_target, |r| {
            r.eq(AuditEntry::target_id, Some(t)).gte(AuditEntry::at, since).lte(AuditEntry::at, until)
        })
    } else if let Some(a) = admin.clone() {
        q.with_index(AuditEntry::by_admin, |r| {
            r.eq(AuditEntry::admin, Some(a)).gte(AuditEntry::at, since).lte(AuditEntry::at, until)
        })
    } else if let Some(a) = action.clone() {
        q.with_index(AuditEntry::by_action, |r| {
            r.eq(AuditEntry::action, a).gte(AuditEntry::at, since).lte(AuditEntry::at, until)
        })
    } else if let Some(t) = table.clone() {
        q.with_index(AuditEntry::by_table, |r| {
            r.eq(AuditEntry::target_table, Some(t)).gte(AuditEntry::at, since).lte(AuditEntry::at, until)
        })
    } else {
        q.with_index(AuditEntry::by_at, |r| r.gte(AuditEntry::at, since).lte(AuditEntry::at, until))
    };
    q.filter(move |e| {
        admin.as_ref().is_none_or(|a| e.admin.as_ref() == Some(a))
            && action.as_ref().is_none_or(|a| &e.action == a)
            && table.as_ref().is_none_or(|t| e.target_table.as_ref() == Some(t))
    })
    .order(Order::Desc)
    .paginate(pagination_opts)
    .await
}

/// Delete entries older than the retention (`AuthConfig::audit_retention`), in batches. Returns how many.
pub async fn sweep(app: &App) -> Result<usize> {
    let retention = app.auth().config().audit_retention;
    let cutoff = app.db().clock().now_ms() - retention.as_secs_f64() * 1000.0;
    let mut total = 0;
    loop {
        let n = app
            .write(|db| async move {
                let old = db
                    .query::<AuditEntry>()
                    .with_index(AuditEntry::by_at, |r| r.lt(AuditEntry::at, cutoff))
                    .take(500)
                    .await?;
                for e in &old {
                    db.delete(e.id).await?;
                }
                Ok(old.len())
            })
            .await?;
        total += n;
        if n < 500 {
            return Ok(total);
        }
    }
}

/// Run [`sweep`] now and then every hour, while the app is alive.
pub(crate) fn spawn_retention(app: &App) {
    let weak = app.downgrade();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(3600));
        loop {
            tick.tick().await;
            let Some(app) = weak.upgrade() else { return };
            match sweep(&app).await {
                Ok(0) => {}
                Ok(n) => tracing::info!("audit: deleted {n} entries past retention"),
                Err(e) => tracing::warn!("audit: retention sweep failed: {e:#}"),
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn diff_keeps_changed_fields_only() {
        let (b, a) = diff(&json!({ "a": 1, "b": 2, "c": 3 }), &json!({ "a": 1, "b": 5, "d": 4 }));
        assert_eq!(b, json!({ "b": 2, "c": 3, "d": null }));
        assert_eq!(a, json!({ "b": 5, "c": null, "d": 4 }));
    }

    #[test]
    fn large_values_are_replaced_by_their_size_and_digest() {
        let fits = |v: &Value| json_len(v) <= MAX_VALUE_BYTES;
        // Small values are kept as they are.
        let small = json!({ "title": "a", "tags": ["x", "y"], "n": 1 });
        assert_eq!(bound(small.clone()), small);

        // A large field: only it is replaced, by its length and the SHA-256 of its text.
        let picture = "A".repeat(1_250_000);
        let out = bound(json!({ "title": "a", "picture": picture }));
        assert!(fits(&out), "{}", json_len(&out));
        assert_eq!(out["title"], "a");
        let digest = data_encoding::HEXLOWER.encode(&Sha256::digest(picture.as_bytes()));
        assert_eq!(out["picture"], json!({ "$omitted": { "type": "string", "bytes": 1_250_000, "sha256": digest } }));
        // An object and a string holding its JSON have the same digest, but not the same type.
        let object = json!({ "data": "F".repeat(20_000) });
        let (a, b) = (bound(json!({ "v": object })), bound(json!({ "v": object.to_string() })));
        assert_eq!(a["v"]["$omitted"]["sha256"], b["v"]["$omitted"]["sha256"]);
        assert_eq!((&a["v"]["$omitted"]["type"], &b["v"]["$omitted"]["type"]), (&json!("object"), &json!("string")));
        // A different picture of the same size has a different digest.
        let other = bound(json!({ "title": "a", "picture": "B".repeat(1_250_000) }));
        assert_ne!(other["picture"], out["picture"]);

        // Nested: the top-level field that holds it is replaced.
        let out = bound(json!({ "title": "a", "profile": { "name": "b", "avatar": ["C".repeat(100_000)] } }));
        assert!(fits(&out) && out["title"] == "a" && out["profile"]["$omitted"]["bytes"].as_u64() > Some(100_000));

        // Several fields of medium size: the largest go first, until the rest fits.
        let doc: Map<String, Value> = (0..10).map(|i| (format!("f{i}"), json!("D".repeat(1000 + i * 1000)))).collect();
        let out = bound(Value::Object(doc));
        assert!(fits(&out), "{}", json_len(&out));
        assert_eq!(out["f0"], json!("D".repeat(1000)));
        assert!(out["f9"]["$omitted"].is_object());

        // Many small fields, none worth replacing: the whole value is.
        let doc: Map<String, Value> = (0..500).map(|i| (format!("f{i}"), json!("E".repeat(60)))).collect();
        let out = bound(Value::Object(doc));
        assert!(fits(&out) && out["$omitted"]["bytes"].as_u64() > Some(30_000), "{out}");

        // Not an object: replaced whole.
        let out = bound(json!(vec![0.5; 5000]));
        assert!(out["$omitted"]["sha256"].is_string());
    }
}
