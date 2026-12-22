# Security policy

## Supported versions

Security fixes go into the latest minor version, released as a patch of it (0.11.0 → 0.11.1), so taking the fix doesn't mean taking the breaking changes of a new minor version (see [Upgrading](docs/operations/upgrading.md#version-policy)). RxFerrix is pre-1.0: older minor versions get no fixes.

## Reporting a vulnerability

Please do not open a public issue for a security problem.

Report it privately through GitHub: on the repository's **Security** tab, choose **Report a vulnerability**. The report is visible only to the maintainers.

If that button is not there, open an issue that asks for a private contact and says nothing about the problem itself.

Include what you can of:

- the version (or commit) and how the server is run (flags, storage backend, behind a proxy or not);
- what an attacker can do, and what they need to start with (no account, a user account, an administrator's token);
- steps or a small program that shows it.

You will get an answer once the report has been read, and credit in the release notes unless you prefer otherwise.

## What administrators can do

A dashboard administrator is trusted with the app's data and configuration. Some of that reach is by design, and reports about it alone are not vulnerabilities:

- **Backups.** An archive holds `data.db` as it is, password hashes included, and restoring a hand-made archive replaces any table, administrators included. Archives that hold `auth_secret.key` are never made or served over HTTP.
- **Outgoing connections.** The SMTP server, OAuth and OIDC providers, and S3 backup endpoints set in the dashboard are reached from the server's network, and their error messages are shown to the administrator. The server's own S3 credentials are only sent to the endpoint it was configured with.
- **Sign-in providers.** An OIDC provider added in the dashboard is trusted for the email addresses it vouches for: it can sign in as any user whose verified email it asserts (two-factor authentication still applies).
- **Impersonation**: opening the app as a user (`POST /api/admin/impersonate`) and running a function as a user from the dashboard both issue short-lived sessions as that user, marked as such and audited. `AuthConfig::impersonation(false)` turns both off. Administrators can still read and edit every table, and run any function as themselves.

## What counts

The server, the CLI, the client packages, the dashboard, and the files under `deploy/`. Findings that need an administrator's token are still worth reporting; say so in the report.

Known advisories in the dependencies are checked by the `audit` workflow (`cargo audit`), on every change to the lockfile and weekly.
