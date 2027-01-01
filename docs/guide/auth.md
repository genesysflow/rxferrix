# Authentication and authorization

Authentication identifies the caller. Authorization decides which data that caller may use. Configure sign-in methods in the app's `configure` function (`src/app.rs`), then enforce access in your public queries, mutations, and actions.

## Enable sign-in

```rust
// src/app.rs
use rxferrix::RxFerrix;
use rxferrix::auth::AuthConfig;

#[rxferrix::app]
pub fn configure() -> RxFerrix {
    RxFerrix::new()
        .auth(AuthConfig::password()
            .magic_link()
            .redirect_url("http://localhost:5173"))
}
```

`main` runs it with `app::configure().run()`, and [tests](/guide/testing) get the same configuration.

`password()` enables email/password accounts. `magic_link()` adds email-code/link sign-in. For email codes and links only, start from `AuthConfig::passwordless()` instead: the password endpoints then answer 404 `not_enabled`. The redirect URL is the frontend users return to after following a link or completing OAuth.

In development without SMTP, auth email codes and links appear in the backend log. For delivery, configure `--smtp-url` and `--smtp-from`, a custom mailer, or the dashboard's SMTP settings. `smtps://` connects over TLS; `smtp://` upgrades with STARTTLS and refuses a server that doesn't offer it, except to a loopback host such as a local Mailpit. Add `?tls=none` to send in clear on purpose, or `?tls=opportunistic` to use STARTTLS only when offered. Email-code sign-in and password resets need one in production: without a mailer outside `--dev`, `requestMagicLink` and `requestPasswordReset` fail with `email_not_configured`.

Set the backend's `--public-url` in production so email links and OAuth callbacks use its public address. Keep allowed frontend return URLs in `redirect_url(...)`, `--auth-redirect-url`, or dashboard settings.

## Sign in from a client

The core auth manager stores browser tokens in `localStorage`, refreshes them, and authenticates the client's WebSocket:

```ts
import { getAuth } from "@rxferrix/client";

const auth = getAuth(client);
const result = await auth.signIn({ email, password });
if (result.mfaRequired) {
  await auth.verifyMfa(result.mfaToken, codeFromAuthenticator);
}
```

`client` is the app's existing `RxFerrixClient`. In React and Svelte, attach the built-in auth when the app starts so a stored session is sent before the first query: `<RxFerrixProvider client={client} auth>` or `setupRxFerrix(url, { auth: true })` (see [Clients](/guide/clients)). Call `auth.handleRedirectCallback()` on the page receiving OAuth or email redirects, and handle a possible MFA challenge there too.

`handleRedirectCallback()` acts only on what belongs to this browser, because anyone can make a link with tokens in it (to sign you into their account and collect what you save there):

- OAuth tokens must come back with the random `client_state` that this browser's `signInWithOAuth()` or `oauthUrl()` sent. A link to `/api/auth/oauth/<provider>` built by hand has none, and its tokens are refused with `{ type: "error" }` and code `state_mismatch`. Use `oauthUrl()` for links and buttons.
- A magic link may be opened on another device, so it carries no such value; it signs in only when this browser isn't signed in already. Otherwise the result is `{ type: "confirmMagicLink", token }`: ask whether to switch accounts and call `verifyMagicLink(token)` if so.
- A verification link needs this browser's session of the account or the account's password, as described below.
- An administrator's "open the app as this user" link is recognized by marks only the server can give it, and signs in.

| Task | Client method |
| --- | --- |
| Create a password account | `signUp({ email, password, name? })` |
| Sign in | `signIn({ email, password })` |
| Send and verify an email code | `requestMagicLink({ email, redirectTo? })`, then `verifyCode({ email, code })` |
| Start OAuth | `signInWithOAuth("github")` |
| Sign out | `signOut()` |
| Change a password while signed in | `changePassword(currentPassword, newPassword)` |
| Recover a password | `requestPasswordReset({ email, redirectTo? })`, then `resetPassword({ email, code }, newPassword)` |

`redirectTo` is the page an emailed link returns to; it must be an allowed redirect URL. A wrong or expired code rejects with `invalid_code`. A reset link carries a token instead: `handleRedirectCallback()` returns it, and `resetPassword({ token }, newPassword)` uses it.

### Verify an email address

A password sign-up sends a verification email (when email is configured). Confirming it takes the code or link and proof that the confirmation comes from the account's holder: the browser's own session of that account, or the account's password. `handleRedirectCallback()` confirms a verification link right away when this browser is signed in to the account; otherwise it returns `{ type: "emailVerificationPasswordRequired", token }`, and the page asks for the password and calls `verifyEmail({ token }, { password })`. With `require_email_verification(true)` (or a sign-up allowlist) a new account has no session until it is verified, so the password is always asked for there. The link stays usable until it is confirmed.

This is because a password sign-up doesn't prove the address. Someone could sign up with another person's address, keep the password and the session, and have the verification email resent to its owner. If clicking the link were enough, that person would verify an account its creator can still sign in to, and that the owner's later OAuth sign-ins would link into. The owner, who doesn't know that password, uses **Forgot password** instead: a password reset (like a magic link or an OAuth sign-in) takes an unverified account over and ends its earlier holder's password, sessions, linked providers and second factor.

React exposes state through `useRxFerrixAuth()`, which returns `{ isLoading, isAuthenticated, userId, isAdmin }`; actions through `useAuthActions()`, an object with the methods above plus `verifyMfa` and the two-factor methods; and the user's document through `useCurrentUser()`, which is `undefined` while loading and `null` when signed out. Svelte combines state and actions in `useAuth()` and also provides `useCurrentUser()`; see [Clients](/guide/clients#auth-connection-state-and-retries).

An email-code sign-in in React:

```tsx
import { useState, type FormEvent } from "react";
import { useAuthActions, useRxFerrixAuth } from "@rxferrix/react";

export function SignIn() {
  const { isLoading, isAuthenticated } = useRxFerrixAuth();
  const { requestMagicLink, verifyCode, signOut } = useAuthActions();
  const [email, setEmail] = useState("");
  const [code, setCode] = useState("");
  const [sent, setSent] = useState(false);

  async function submit(event: FormEvent) {
    event.preventDefault();
    if (sent) await verifyCode({ email, code });
    else await requestMagicLink({ email }).then(() => setSent(true));
  }

  if (isLoading) return <p>Loading…</p>;
  if (isAuthenticated) return <button onClick={() => signOut()}>Sign out</button>;
  return (
    <form onSubmit={submit}>
      {sent
        ? <input autoComplete="one-time-code" value={code} onChange={(e) => setCode(e.target.value)} />
        : <input type="email" value={email} onChange={(e) => setEmail(e.target.value)} />}
      <button>{sent ? "Sign in" : "Email me a code"}</button>
    </form>
  );
}
```

Catch the rejections in `submit` to show errors such as `invalid_code`. With two-factor authentication on the account, `verifyCode` resolves `{ mfaRequired: true, mfaToken }` instead of signing in; ask for the authenticator code and call `verifyMfa(mfaToken, code)`.

## Check access to each document

This example stores notes owned by an app user:

```rust
use rxferrix::auth::User;
use rxferrix::prelude::*;

#[table(name = "notes")]
#[index(by_owner = [owner])]
pub struct Note {
    pub owner: Id<User>,
    pub text: String,
}

#[query]
pub async fn list(ctx: &QueryCtx, SignedIn(owner): SignedIn) -> Result<Vec<Doc<Note>>> {
    ctx.db.query::<Note>().by(Note::by_owner, owner).take(100).await
}

#[mutation]
pub async fn add(ctx: &MutationCtx, SignedIn(owner): SignedIn, text: String) -> Result<Id<Note>> {
    ctx.db.insert(Note { owner, text }).await
}

#[mutation]
pub async fn remove(ctx: &MutationCtx, SignedIn(owner): SignedIn, id: Id<Note>) -> Result<()> {
    let note = ctx.db.get(id).await?.or_user("not_found", "Note not found")?;
    ensure_user!(note.owner == owner, "forbidden", "You cannot delete this note");
    ctx.db.delete(id).await
}
```

A `SignedIn` parameter is the signed-in user's `Id<User>`. It is not an argument: clients, `ctx.run_mutation::<add>(text)` and `TestApp` calls pass only `text`, and the generated TypeScript leaves it out. A signed-out caller gets `unauthenticated` before the function runs, before its arguments are even read. It is the same check as `let owner = ctx.auth.require_user()?;` at the top of the function, which still works. Where signing in is optional, read `ctx.auth.user_id()`, an `Option`, instead. Write the type `SignedIn` or `rxferrix::auth::SignedIn`: the macros recognize it by those spellings. The list selects that user's rows; deletion checks ownership explicitly. Knowing an ID never grants access by itself.

Scheduled jobs and crons run with no identity, so a function taking `SignedIn` fails there; pass the user as an argument instead (see [scheduler](/guide/scheduler)). A `#[workflow]` can't take one.

A query that shows everyone the same, as long as they are signed in, can take `_: SignedIn` or start with `ctx.auth.require_user()?;`. It then runs once for all signed-in users who watch it, rather than once per user.

Authorization reads are tracked along with a subscribed query's other reads, so changing access data can invalidate the result. Use internal functions for operations that only trusted server code should call.

## Apply an app-wide guard

A guard can enforce a common requirement before every client call to your public functions:

```rust
rxferrix::RxFerrix::new()
    .guard(|ctx, _function| async move {
        ctx.auth.require_user()?;
        Ok(())
    })
    .run()
```

The callback can also read access data through `ctx.db` or exempt selected functions with `function.is::<module::function>()`. Its reads use the call's snapshot/transaction and participate in query invalidation.

Guards apply to client calls to app public functions. Internal functions, built-in `_system/*` functions, scheduled jobs, action-to-function calls, trusted `App` calls, and the admin function runner bypass them. Keep document-specific checks in the functions that need them. In a `#[rxferrix::test]`, the guard from the app's `#[rxferrix::app]` function applies ([Testing](/guide/testing)); a hand-built `TestApp` sets `AppOptions::guard` with `Guard::new(...)`. `TestApp::as_user` exercises client access checks.

## Add OAuth

Add a provider to the auth configuration, for example `.oauth(rxferrix::auth::GitHub::from_env())`.

Presets are `GitHub`, `Google`, `Discord`, and `Apple`; `Oidc` supports other OpenID Connect issuers. `from_env()` reads `RXFERRIX_AUTH_<PROVIDER>_CLIENT_ID` and related variables. `Oidc::from_env(id)` also reads `RXFERRIX_AUTH_<ID>_ISSUER`. Providers can also be configured through the dashboard.

Register the provider callback as `https://your-backend/api/auth/oauth/<provider>/callback`. Accounts are linked by email only when the provider verifies that address.

For Apple, configure the Services ID, team ID, key ID, and `.p8` private key (`RXFERRIX_AUTH_APPLE_PRIVATE_KEY` or `_PRIVATE_KEY_FILE`). RxFerrix creates and rotates the client secret. Apple requires an HTTPS public callback and uses `form_post`; the name supplied on the first sign-in is retained. Store the private key outside source control or in encrypted dashboard settings.

## Use an external identity provider

To accept JWTs from Clerk, Auth0, Supabase, or another issuer:

```rust
use rxferrix::auth::{AuthConfig, JwtProvider};

let auth = AuthConfig::default().jwt(
    JwtProvider::new("https://tenant.auth0.com/")
        .audience("https://api.example.com")
);
```

Pass this configuration to `.auth(auth)`. RxFerrix discovers the issuer's JWKS and validates signatures and claims. Supported algorithms are RS256, ES256, and EdDSA. Each new subject gets a `_users` row, so app code continues using `Id<User>`.

Give the core client a token getter from your provider:

```ts
client.setAuth(async ({ forceRefresh }) =>
  (await clerk.session?.getToken({ skipCache: forceRefresh })) ?? null
);
```

Return `null` once the user is signed out there, as this does: that signs them out here too. A getter that throws says only that there is no token *yet*.

The client refreshes before token expiry and after rejection. A getter that throws is retried with backoff, and right away when the connection comes back. If your issuer does not use an audience claim, configure `.any_audience()` explicitly.

## Call the app from another server

There are no API keys. A service or script that calls the app can:

- Use tokens from an external issuer it can obtain them from, accepted with `AuthConfig::jwt` as above.
- Sign in to a password account made for it and stay signed in with stored tokens (see [Sign in from a script](/guide/clients#sign-in-from-a-script)). Refresh tokens rotate on every refresh, so it must save the new one each time, and the session ends after a period without a refresh (30 days by default, `session_ttl`).
- Call an app route instead of the function API. Add it with `.app_routes(...)`, check a shared secret read from the server's environment in the handler, and call internal functions with `app.mutation::<f>(args)`. See [HTTP routes](/operations/deploying#add-http-routes-or-startup-services).

## Add two-factor authentication

Users and administrators can enroll a TOTP authenticator without extra server infrastructure. Accounts with an email address must verify it first. `.totp_issuer("My App")` changes the name shown by authenticator apps.

```ts
const { qrSvg, secret } = await auth.setupTotp({ password });
// Show the QR code or secret, then ask for the first code.
const { recoveryCodes } = await auth.confirmTotp(firstCode);
// Show the recovery codes once and ask the user to save them.
```

Every enabled sign-in method then returns an MFA challenge until a TOTP code or recovery code is verified. `getMfaStatus()`, `disableMfa(code)`, and `regenerateRecoveryCodes(code)` manage enrollment. Five wrong codes in a row lock the factor for five minutes, and 30 wrong codes in a week lock it until that week is over, so waiting out the short lock does not renew the guesses. A lock refuses authenticator codes only: a recovery code still signs the owner in. A code cannot be reused.

Administrators can reset a user's lost factor on **Users**. For an administrator who lost both the authenticator and recovery codes, stop the server and use the app's `admin disable-2fa EMAIL` command. Administrators manage their own enrollment on **Account**.

## Control account creation and sign-in hooks

`signups(false)` disables sign-ups. `allowed_domains(["example.com"])` and `allowed_emails(["guest@example.net"])` restrict accepted addresses. With an allowlist, password accounts must verify their email before sign-in and OAuth must supply a verified address.

For invitations or another custom policy, use `before_sign_up(|app, attempt| async move { ... })`. The attempt contains the email, verification state, method, name, and optional frontend return URL. Return `UserError` to reject creation with a code the client can handle. The hook is a check; perform app-side invitation acceptance after sign-in because account creation can still fail after the check passes.

`on_sign_in(|app, sign_in| async move { ... })` runs after a successful session-creating sign-in. It receives the user, session, method, and client information. Keep it short: the response waits for it. It can't refuse the sign-in and returns nothing, so it handles its own errors. To change app data, such as recording login history or accepting a pending invitation, call an internal mutation with `app.mutation::<f>(args)`:

```rust
AuthConfig::passwordless().on_sign_in(|app, sign_in| async move {
    if let Err(e) = app.mutation::<invites::accept_pending>(sign_in.user).await {
        eprintln!("accepting invites failed: {e:#}");
    }
})
```

`app.mutation` runs with no signed-in user, so pass `sign_in.user` as an argument rather than taking `SignedIn`. The hook runs on every sign-in, so the mutation must be safe to repeat. `sign_in` has no email address; read the user's document in the mutation if you need it.

## Send email and customize templates

Actions can use the same configured mailer as auth:

```rust
use rxferrix::auth::Email;
use rxferrix::prelude::*;

#[internal_action]
pub async fn send_confirmation(ctx: &ActionCtx, to: String, text: String) -> Result<()> {
    ctx.send_email(Email::new(to, "Your booking", text)).await
}
```

Use `.html(html)` for an HTML body. Without a mailer this returns `email_not_configured`. Schedule email actions from mutations so a rolled-back mutation does not send mail; use retries only with an appropriate duplicate-delivery strategy.

In **Settings → Email templates**, customize the subject and HTML for verification, password reset, and sign-in. Placeholders are `{link}`, `{code}`, `{expires}`, `{app_name}`, and `{email}`. A template must include `{code}` or `{link}`; values are HTML-escaped and a plain-text alternative is generated.

## Sessions, settings, and user removal

Built-in access tokens last 15 minutes by default; refresh tokens rotate. Sign-out, session revocation, user deletion, or detected refresh-token reuse revokes affected sockets promptly. A rotated refresh token presented again revokes its session, except for 10 seconds after the rotation (`refresh_reuse_grace`): within that window the same refresh gets the same new refresh token again (with a new access token), so an answer lost on the network or two tabs refreshing at once do not end the session. The client asks again while a refresh is unanswered; an answer that stays lost for longer than the window still ends the session, and the user signs in again. External tokens have no local session row; deleting their provisioned user also revokes their sockets.

The sign-in endpoints are rate limited per client IP: 10 credential checks (sign-in, sign-up, code verification) at once, then 10 a minute; 5 emails (codes, links, resets) at once, then 2 a minute, also per address; 30 token refreshes at once, then 60 a minute. Password guesses are also limited per account, with three times the credential burst and twice its rate; administrator accounts have a budget of their own. One address runs out before the account does, but a few addresses together can empty an account's budget. So that this doesn't lock the owner out, every sign-in returns a device token, which the client keeps (also after signing out) and sends with its next password sign-in: a browser that signed in to the account before is counted on a budget of its own instead of the account's. A new password (changed or reset) retires the device tokens given before it. A browser or device that never signed in to the account still waits for the account's budget to refill. Confirming the current password while signed in (changing it, starting a two-factor setup) has a per-account budget of the same size, apart from sign-in's, so a stolen access token used from many addresses guesses no faster. IPv6 clients are counted by their /64. Over a limit the endpoint answers 429 `rate_limited` with `Retry-After` and `{ "retryAfterSecs": n }` as the error's data. `serve --dev` turns these limits off so a script can sign in many test users; change them, also for development, with `AuthConfig::rate_limits(Some(RateLimits { .. }))`, or turn them off with `rate_limits(None)`. They are separate from the per-function [rate limits](/guide/dashboard) set in the dashboard.

Checking a password takes about 19 MiB of memory and a core for tens of milliseconds, so the server bounds how much of it goes on at once: together, password hashes take at most a quarter of the memory of the machine or container, and there is at most one per core. Change the memory with `--password-hash-memory 128MB` or `AuthConfig::password_hash_memory(bytes)`; more of it never runs more than one per core. An imported argon2 hash made with more memory than all of that still runs, by itself, so its user can sign in: leave room for it. Further sign-ins wait their turn for up to 5 seconds, then get 503 `busy` with `Retry-After`: the password was not checked, so tell the user to try again. One client IP gets a quarter of the waiting line, and 429 `rate_limited` past it.

The data directory's `auth_secret.key` signs built-in sessions and encrypts secrets. Preserve it when moving or restoring the app. If someone else gets it, [replace it](/operations/server-key): nobody is signed out.

Dashboard administrators can update providers, SMTP, redirects, sign-up settings, token lifetimes, and CORS without restarting. Values explicitly fixed in code, flags, or environment take precedence. Admin changes and impersonation sessions are audited.

Mutations can call `ctx.users.delete(user)`, `revoke_sessions(user)`, or `revoke_session(session)` in their transaction. These helpers do not check app permissions: protect the calling mutation. Revoking sessions does not ban a user who can sign in again; store and enforce a ban in your access policy.

For imported users, `_credentials.passwordHash` accepts bcrypt hashes (`$2a$`, `$2b$`, `$2y$`) as well as argon2id. A successful bcrypt sign-in upgrades the hash to argon2id. Use the offline import command for system-table imports.

See the [auth API contract](/CONTRACT#_1-5-auth-configuration-and-services) and [auth endpoints](/PROTOCOL#auth) for full signatures and wire formats.
