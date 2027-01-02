//! Who is calling a function: [`Identity`] (set by the transport from a validated access token) and [`Auth`], its
//! view inside functions (`ctx.auth`).

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use crate::UserError;
use crate::auth::tables::{Admin, Session, User};
use crate::db::query::QueryDb;
use crate::id::Id;
use crate::schema::Doc;

/// The signed-in user, as a function parameter: `#[mutation]` and the other function macros fill it from
/// `ctx.auth` instead of from the client's arguments, like `ctx.auth.require_user()?` at the top of the function.
///
/// ```ignore
/// #[mutation]
/// pub async fn leave(ctx: &MutationCtx, SignedIn(user): SignedIn, channel: Id<Channel>) -> Result<()> {
///     // `user: Id<User>`; a signed-out caller got `unauthenticated` before this line ran.
/// }
/// ```
///
/// It is not an argument: the generated TypeScript, the args struct and its tuples leave it out, so clients,
/// `ctx.run_mutation::<leave>(channel)` and `TestApp` calls pass only `channel`. The check runs before the arguments
/// are decoded. A call with no signed-in caller fails with a `UserError` with code `"unauthenticated"`: an anonymous
/// client, an admin session, and a scheduled job, cron or workflow step (they run with no identity; pass the user as
/// an argument there). Like `require_user`, a query that takes it is cached per user, unless it leaves the user unused
/// (`_: SignedIn`, `_user: SignedIn`): then all signed-in users share it. Lint attributes (`#[allow(..)]`) are kept on
/// it; others are an error.
///
/// The macros recognize the parameter by how its type is written: `SignedIn`, or `rxferrix::auth::SignedIn`. An app
/// type of the same name stays an ordinary argument when written with another path (`models::SignedIn`). A workflow
/// can't take one (it has no caller):
///
/// ```compile_fail
/// use rxferrix::prelude::*;
/// #[workflow]
/// pub async fn onboard(step: &WorkflowCtx, user: SignedIn) -> Result<()> { Ok(()) }   // error: not in this context
/// # fn main() {}
/// ```
///
/// and it takes no attributes but lints, since it isn't an argument:
///
/// ```compile_fail
/// use rxferrix::prelude::*;
/// #[mutation]
/// pub async fn leave(ctx: &MutationCtx, #[serde(rename = "u")] user: SignedIn) -> Result<()> { Ok(()) }
/// # fn main() {}
/// ```
///
/// ```
/// use rxferrix::prelude::*;
/// #[mutation]
/// pub async fn leave(ctx: &MutationCtx, SignedIn(user): SignedIn) -> Result<()> { Ok(()) }
/// # fn main() {}
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SignedIn(pub Id<User>);

impl std::ops::Deref for SignedIn {
    type Target = Id<User>;
    fn deref(&self) -> &Id<User> {
        &self.0
    }
}

/// The caller's identity, derived from a validated access token (or anonymous). Part of every function call: the
/// sync worker keeps one per socket and passes it to queries, mutations and actions, and actions pass theirs on to
/// `ctx.run_*`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Identity {
    /// String form of the signed-in user's `Id<User>`.
    pub user_id: Option<String>,
    /// String form of the `Id<Admin>` for admin sessions (dashboard).
    pub admin_id: Option<String>,
    /// String form of the `Id<Session>` the access token belongs to.
    pub session_id: Option<String>,
}

impl Identity {
    /// No one is signed in.
    pub fn anonymous() -> Self {
        Identity::default()
    }

    /// A signed-in user.
    pub fn user(user: Id<User>, session: Option<Id<Session>>) -> Self {
        Identity { user_id: Some(user.to_string()), admin_id: None, session_id: session.map(|s| s.to_string()) }
    }

    /// A signed-in administrator.
    pub fn admin(admin: Id<Admin>, session: Option<Id<Session>>) -> Self {
        Identity { user_id: None, admin_id: Some(admin.to_string()), session_id: session.map(|s| s.to_string()) }
    }

    pub fn is_anonymous(&self) -> bool {
        self.user_id.is_none() && self.admin_id.is_none()
    }

    /// The user id, if there is one and it is valid. Everything functions are told about the user goes through here,
    /// and so does the scope of a query that only checks for one ([`Identity::role`]): the two must agree.
    fn parsed_user(&self) -> Option<Id<User>> {
        self.user_id.as_deref().and_then(|s| s.parse().ok())
    }

    /// [`Identity::parsed_user`], for the admin id.
    fn parsed_admin(&self) -> Option<Id<Admin>> {
        self.admin_id.as_deref().and_then(|s| s.parse().ok())
    }

    /// Whether a user is signed in, and whether an admin is: all that a run with [`AuthDeps::Role`] can have seen.
    pub(crate) fn role(&self) -> (bool, bool) {
        (self.parsed_user().is_some(), self.parsed_admin().is_some())
    }

    /// Who this is, for logs: `user:<id>`, `admin:<id>`, or `None` when anonymous. Identities never hold tokens;
    /// this also leaves out the session id.
    pub fn log_summary(&self) -> Option<String> {
        match (&self.user_id, &self.admin_id) {
            (Some(u), _) => Some(format!("user:{u}")),
            (None, Some(a)) => Some(format!("admin:{a}")),
            (None, None) => None,
        }
    }

    /// A key that separates callers for per-identity state such as mutation dedup: `"user:<id>"`,
    /// `"admin:<id>"` or `"anonymous"`.
    pub fn principal_key(&self) -> String {
        self.log_summary().unwrap_or_else(|| "anonymous".to_string())
    }
}

/// Authentication info available to functions as `ctx.auth`.
///
/// ```ignore
/// #[mutation]
/// pub async fn add(ctx: &MutationCtx, text: String) -> Result<Id<Todo>> {
///     let owner = ctx.auth.require_user()?;
///     ctx.db.insert(Todo { owner, text, done: false }).await
/// }
/// ```
#[derive(Clone, Default)]
pub struct Auth {
    identity: Identity,
    /// What the function has read of `identity` so far (shared with the runtime, which uses it to decide which
    /// subscribers can share a query's result).
    access: Arc<AuthAccess>,
}

/// Shows the identity, so formatting it in a query reads the identity like [`Auth::identity`].
impl std::fmt::Debug for Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Auth").field("identity", self.identity()).field("access", &self.access).finish()
    }
}

/// How much of the caller's identity a query run depended on. Ordered from least to most specific.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum AuthDeps {
    /// Never looked at `ctx.auth`: the result is the same for every caller.
    #[default]
    None,
    /// Checked whether a user, or an admin, is signed in, but not which ([`Identity::role`]): `is_admin`, and in a
    /// query, a `SignedIn` parameter it doesn't use or a `ctx.auth.require_user()?;` that it starts with and whose
    /// result it drops (the macros see to those: [`Auth::check_user`]).
    Role,
    /// Read the user or admin id (`user_id`, `require_user`, `user`, `admin_id`, `require_admin`).
    Principal,
    /// Read the session id or the raw identity.
    Session,
}

impl AuthDeps {
    /// Every level, least specific first.
    pub(crate) const ALL: [AuthDeps; 4] = [AuthDeps::None, AuthDeps::Role, AuthDeps::Principal, AuthDeps::Session];
}

/// The [`AuthDeps`] of one run, recorded as the function reads `ctx.auth`.
#[derive(Debug, Default)]
pub(crate) struct AuthAccess(AtomicU8);

impl AuthAccess {
    fn mark(&self, deps: AuthDeps) {
        self.0.fetch_max(deps as u8, Ordering::Relaxed);
    }

    pub(crate) fn deps(&self) -> AuthDeps {
        match self.0.load(Ordering::Relaxed) {
            0 => AuthDeps::None,
            1 => AuthDeps::Role,
            2 => AuthDeps::Principal,
            _ => AuthDeps::Session,
        }
    }
}

/// `UserError` code for calls that need a signed-in user (or admin) but have none.
pub const UNAUTHENTICATED: &str = "unauthenticated";
/// `UserError` code for calls that need an admin but come from a regular user.
pub const FORBIDDEN: &str = "forbidden";

fn unauthenticated() -> crate::Error {
    UserError::new(UNAUTHENTICATED, "You must be signed in").into()
}

impl Auth {
    pub(crate) fn new(identity: Identity) -> Self {
        Auth { identity, access: Arc::default() }
    }

    /// An `Auth` that records what the function reads of it into the returned [`AuthAccess`].
    pub(crate) fn tracked(identity: Identity) -> (Self, Arc<AuthAccess>) {
        let auth = Auth::new(identity);
        let access = auth.access.clone();
        (auth, access)
    }

    /// The raw identity.
    pub fn identity(&self) -> &Identity {
        self.access.mark(AuthDeps::Session);
        &self.identity
    }

    /// The signed-in user's id, if any. `None` for anonymous callers and for admin sessions.
    pub fn user_id(&self) -> Option<Id<User>> {
        self.access.mark(AuthDeps::Principal);
        self.identity.parsed_user()
    }

    /// The signed-in user's id, or a `UserError` with code `"unauthenticated"`.
    pub fn require_user(&self) -> crate::Result<Id<User>> {
        self.access.mark(AuthDeps::Principal);
        self.identity.parsed_user().ok_or_else(unauthenticated)
    }

    /// [`Auth::require_user`] for a caller that only wants the check: all signed-in users can share the result of a
    /// query that does no more, so it doesn't say who it is.
    pub(crate) fn check_user(&self) -> crate::Result<()> {
        self.access.mark(AuthDeps::Role);
        self.identity.parsed_user().map(|_| ()).ok_or_else(unauthenticated)
    }

    /// Load the signed-in user's document through `db` (`ctx.db` of a query or mutation). The read is tracked like
    /// any other, so a query using it reruns when the profile changes. `None` when nobody is signed in (or the user
    /// was deleted).
    pub async fn user(&self, db: &QueryDb) -> crate::Result<Option<Doc<User>>> {
        match self.user_id() {
            Some(id) => db.get(id).await,
            None => Ok(None),
        }
    }

    /// The session id of the access token, if signed in.
    pub fn session_id(&self) -> Option<Id<Session>> {
        self.access.mark(AuthDeps::Session);
        self.identity.session_id.as_deref().and_then(|s| s.parse().ok())
    }

    /// True for admin sessions (signed in through `/api/auth/admin/signin`).
    pub fn is_admin(&self) -> bool {
        self.access.mark(AuthDeps::Role);
        self.identity.parsed_admin().is_some()
    }

    /// The admin's id for admin sessions.
    pub fn admin_id(&self) -> Option<Id<Admin>> {
        self.access.mark(AuthDeps::Principal);
        self.identity.parsed_admin()
    }

    /// The admin's id, or a `UserError`: `"unauthenticated"` when nobody is signed in, `"forbidden"` otherwise.
    pub fn require_admin(&self) -> crate::Result<Id<Admin>> {
        self.access.mark(AuthDeps::Principal);
        match self.admin_id() {
            Some(id) => Ok(id),
            None if self.identity.is_anonymous() => {
                Err(UserError::new(UNAUTHENTICATED, "You must be signed in as an administrator").into())
            }
            None => Err(UserError::new(FORBIDDEN, "Only administrators may do this").into()),
        }
    }
}
