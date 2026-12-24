//! The auth configuration in effect: [`AuthConfig`] (code, command line, environment) merged with the runtime
//! settings administrators keep in `_settings` (`crate::settings`). Rebuilt and swapped atomically whenever the
//! settings change, so changes apply without a restart; requests in flight keep the snapshot they started with.
//!
//! Precedence, field by field: what [`AuthConfig`] sets explicitly wins (see its module docs), then `_settings`, then
//! the defaults.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::http::HeaderName;

use super::config::{AuthConfig, OAuthProvider, RedirectAllowlist, SmtpConfig};
use super::email::{DevLogMailer, Mailer, SmtpMailer};
use crate::settings::model::{EmailTemplates, OAuthKind, StoredSettings};
use crate::settings::rate_limits::RateLimitRules;

/// Bounds for token lifetimes set at runtime.
pub(crate) const ACCESS_TTL_RANGE: (u64, u64) = (30, 24 * 3600);
pub(crate) const SESSION_TTL_RANGE: (u64, u64) = (60, 400 * 24 * 3600);

/// One consistent view of the auth configuration.
pub(crate) struct Effective {
    /// The commit ts of the `_settings` it was built from (a newer build never gets replaced by an older one).
    pub ts: u64,
    pub signups: bool,
    pub access_token_ttl: Duration,
    pub session_ttl: Duration,
    pub redirects: RedirectAllowlist,
    pub mailer: Option<Arc<dyn Mailer>>,
    /// OAuth providers by id: configured in code, plus the enabled ones from `_settings` with other ids.
    pub oauth: BTreeMap<String, OAuthProvider>,
    /// Allowed CORS origins; `None` allows any origin (the default: auth uses bearer tokens, not cookies).
    pub cors_origins: Option<Vec<String>>,
    /// Where the client IP comes from behind a reverse proxy.
    pub proxy: ProxyHeaders,
    /// Request rate limits (`rateLimits` setting); none when off.
    pub rate_limits: RateLimitRules,
    /// The auth emails' templates (`emailTemplates` setting); a template not set: the built-in email.
    pub email_templates: EmailTemplates,
    /// `{app_name}` in the templates: the setting, else the display name of the SMTP sender in use, else empty.
    pub app_name: String,
}

/// The request headers trusted to carry the client IP (`super::http::client_ip`): `AuthConfig::trusted_proxy_headers`, or
/// `AuthConfig::trust_proxy` (the last `X-Forwarded-For` entry), else the `trustedProxy` setting. Empty: the peer address.
#[derive(Debug, Clone, Default)]
pub(crate) struct ProxyHeaders {
    /// In order of preference: the first one present wins.
    pub headers: Vec<HeaderName>,
    /// Take the leftmost entry of a list rather than the rightmost.
    pub leftmost: bool,
    /// The proxy's addresses: the headers count only on requests from one of them. Empty: from any address (only
    /// built by hand: [`Effective::build`] fills in [`DEFAULT_PROXY_RANGES`] when headers are trusted and no address
    /// is given).
    pub from: Vec<ipnet::IpNet>,
    /// `from` is [`DEFAULT_PROXY_RANGES`], not addresses the configuration or the setting gave.
    pub default_from: bool,
}

/// The proxy addresses assumed when proxy headers are trusted but no addresses are given (`--trust-proxy` without
/// `--trust-proxy-from`, the `trustedProxy` setting without `proxies`): loopback, the private ranges (RFC 1918, IPv6
/// unique local) and the shared address space (RFC 6598: Tailscale, carrier and platform networks). A reverse proxy on
/// the same host, in a container network, a Kubernetes cluster or a cloud VPC connects from one of those; a client on
/// the internet doesn't, so it can't pick the address it is rate limited by. A proxy that connects from a public
/// address (a CDN reaching the server directly) has to be listed; `0.0.0.0/0` and `::/0` trust any peer.
pub(crate) const DEFAULT_PROXY_RANGES: &[&str] =
    &["127.0.0.0/8", "::1/128", "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10", "fc00::/7"];

impl ProxyHeaders {
    /// Whether a request from `peer` may carry the client IP in the headers. A request without a peer address (a
    /// router served without connection info, by the app itself) is trusted under the default ranges, as before
    /// they existed: there is no address to check, nor one to fall back on.
    pub(crate) fn trusts(&self, peer: Option<std::net::IpAddr>) -> bool {
        match peer {
            Some(p) => self.from.is_empty() || self.from.iter().any(|net| net.contains(&p.to_canonical())),
            None => self.from.is_empty() || self.default_from,
        }
    }

    /// Whether the headers are trusted from any peer (`0.0.0.0/0`, `::/0`, or a hand-built empty list): then
    /// whoever reaches the server directly picks the address every per-IP limit counts.
    pub(crate) fn trusts_any_peer(&self) -> bool {
        !self.headers.is_empty() && (self.from.is_empty() || self.from.iter().any(|net| net.prefix_len() == 0))
    }

    /// The warning to log when proxy headers are trusted from any peer.
    pub(crate) fn warn_if_open(&self) {
        if self.trusts_any_peer() {
            tracing::warn!(
                "auth: proxy headers ({}) are trusted from any address: anyone who reaches this server directly sets \
                 the client IP that sign-in, email and request rate limits count. Make sure only the proxy can reach \
                 it, or list the proxy's addresses (--trust-proxy-from, AuthConfig::trusted_proxies, or the \
                 trustedProxy setting's proxies)",
                self.headers.iter().map(HeaderName::as_str).collect::<Vec<_>>().join(", ")
            );
        }
    }
}

/// A trusted proxy address: an IP (`10.0.0.2`, `2001:db8::1`) or a CIDR range (`10.0.0.0/8`, `2001:db8::/32`).
pub(crate) fn parse_proxy_address(s: &str) -> Option<ipnet::IpNet> {
    let s = s.trim();
    s.parse().ok().or_else(|| s.parse::<std::net::IpAddr>().ok().map(ipnet::IpNet::from)).map(|net| net.trunc())
}

impl Effective {
    /// Merge `config` with `stored`. Fails when a stored value can't be used (e.g. an SMTP URL lettre rejects); the
    /// settings functions validate before writing, so that only happens for hand-edited databases.
    pub fn build(
        config: &AuthConfig,
        dev: bool,
        config_mailer: Option<Arc<dyn Mailer>>,
        stored: &StoredSettings,
        ts: u64,
    ) -> crate::Result<Effective> {
        let explicit = config.explicit;
        let signups = if explicit.signups { config.signups } else { stored.signups.unwrap_or(config.signups) };
        let ttl = |explicit: bool, configured: Duration, stored: Option<u64>| match (explicit, stored) {
            (false, Some(secs)) => Duration::from_secs(secs),
            _ => configured,
        };
        let access_token_ttl = ttl(explicit.access_token_ttl, config.access_token_ttl, stored.access_token_ttl_secs);
        let session_ttl = ttl(explicit.session_ttl, config.session_ttl, stored.session_ttl_secs);
        let redirect_urls = match (&stored.redirect_urls, config.redirect_urls.is_empty()) {
            (Some(urls), true) => urls.clone(),
            _ => config.redirect_urls.clone(),
        };
        let redirects = RedirectAllowlist::new(&redirect_urls, dev)?;
        let mailer: Option<Arc<dyn Mailer>> = match (config_mailer, &stored.smtp) {
            (Some(m), _) => Some(m),
            (None, Some(smtp)) => Some(Arc::new(SmtpMailer::new(&smtp.config()?)?)),
            (None, None) if dev => Some(config.dev_mailer.clone().unwrap_or_else(|| Arc::new(DevLogMailer))),
            (None, None) => None,
        };
        let mut oauth: BTreeMap<String, OAuthProvider> =
            config.oauth.iter().filter(|p| p.is_configured()).map(|p| (p.id.clone(), p.clone())).collect();
        for p in &stored.oauth {
            if !p.enabled || oauth.contains_key(&p.id) {
                continue;
            }
            let Some(secret) = p.client_secret.clone().filter(|s| !s.is_empty()) else { continue };
            let mut provider = match p.kind {
                OAuthKind::Github => super::GitHub::new(p.client_id.clone(), secret),
                OAuthKind::Google => super::Google::new(p.client_id.clone(), secret),
                OAuthKind::Discord => super::Discord::new(p.client_id.clone(), secret),
                OAuthKind::Apple => {
                    let (Some(team), Some(key)) = (p.team_id.clone(), p.key_id.clone()) else { continue };
                    super::Apple::new(p.client_id.clone(), team, key, secret)
                }
                OAuthKind::Oidc => {
                    let Some(issuer) = p.issuer.clone() else { continue };
                    super::Oidc::new(p.id.clone(), issuer, p.client_id.clone(), secret)
                }
            }
            .id(p.id.clone());
            if let Some(scopes) = p.scopes.clone().filter(|s| !s.is_empty()) {
                provider = provider.scopes(scopes);
            }
            oauth.insert(p.id.clone(), provider);
        }
        let cors_origins = stored.cors_origins.clone().filter(|o| !o.is_empty() && !o.iter().any(|x| x == "*"));
        let mut config_from = Vec::new();
        for address in &config.trusted_proxies {
            let Some(net) = parse_proxy_address(address) else {
                anyhow::bail!("trusted proxy address `{address}` is not an IP address or CIDR range");
            };
            config_from.push(net);
        }
        let stored_from = |p: &crate::settings::model::TrustedProxy| -> Vec<ipnet::IpNet> {
            p.proxies.iter().flatten().filter_map(|a| parse_proxy_address(a)).collect()
        };
        let mut config_headers = Vec::new();
        for name in &config.trusted_proxy_headers {
            let Ok(header) = HeaderName::from_bytes(name.trim().as_bytes()) else {
                anyhow::bail!("trusted proxy header `{name}` is not a header name");
            };
            config_headers.push(header);
        }
        if config_headers.is_empty() && config.trust_proxy {
            config_headers.push(HeaderName::from_static("x-forwarded-for"));
        }
        let mut proxy = match &stored.trusted_proxy {
            _ if !config_headers.is_empty() => {
                ProxyHeaders { headers: config_headers, leftmost: false, from: Vec::new(), default_from: false }
            }
            Some(p) => ProxyHeaders {
                headers: p.headers.iter().filter_map(|h| HeaderName::from_bytes(h.as_bytes()).ok()).collect(),
                leftmost: p.use_leftmost_ip,
                from: stored_from(p),
                default_from: false,
            },
            None => ProxyHeaders::default(),
        };
        // Addresses the configuration gives apply to whichever headers are in effect.
        if !config_from.is_empty() {
            proxy.from = config_from;
        }
        // Headers without addresses are trusted from the local and private ranges only (`DEFAULT_PROXY_RANGES`).
        if !proxy.headers.is_empty() && proxy.from.is_empty() {
            proxy.from = DEFAULT_PROXY_RANGES.iter().filter_map(|a| parse_proxy_address(a)).collect();
            proxy.default_from = true;
        }
        let rate_limits = RateLimitRules::build(stored.rate_limits.as_ref());
        let email_templates = stored.email_templates.clone().unwrap_or_default();
        // The sender of the SMTP mailer in use (a custom mailer has none we know of).
        let from = match (&config.mailer, &config.smtp, &stored.smtp) {
            (Some(_), _, _) => None,
            (None, Some(smtp), _) => Some(smtp.from.as_str()),
            (None, None, Some(smtp)) => Some(smtp.from.as_str()),
            (None, None, None) => None,
        };
        let sender = from.and_then(|f| f.parse::<lettre::message::Mailbox>().ok()).and_then(|m| m.name);
        let app_name = email_templates.app_name.clone().or(sender).unwrap_or_default();
        Ok(Effective {
            ts,
            signups,
            access_token_ttl,
            session_ttl,
            redirects,
            mailer,
            oauth,
            cors_origins,
            proxy,
            rate_limits,
            email_templates,
            app_name,
        })
    }
}

/// The settings fields that `config` fixes (its values win over `_settings`), as reported by `_system/settings:get`:
/// `signups`, `accessTokenTtlSecs`, `sessionTtlSecs`, `redirectUrls`, `smtp`, `trustedProxy`, and `oauth.<id>` per
/// provider.
pub(crate) fn locked_fields(config: &AuthConfig) -> Vec<String> {
    let mut out = Vec::new();
    let e = config.explicit;
    for (set, name) in
        [(e.signups, "signups"), (e.access_token_ttl, "accessTokenTtlSecs"), (e.session_ttl, "sessionTtlSecs")]
    {
        if set {
            out.push(name.to_string());
        }
    }
    if !config.redirect_urls.is_empty() {
        out.push("redirectUrls".into());
    }
    if config.mailer.is_some() || config.smtp.is_some() {
        out.push("smtp".into());
    }
    if config.trust_proxy || !config.trusted_proxy_headers.is_empty() {
        out.push("trustedProxy".into());
    }
    if !config.trusted_proxies.is_empty() {
        out.push("trustedProxy.proxies".into());
    }
    out.extend(config.oauth.iter().filter(|p| p.is_configured()).map(|p| format!("oauth.{}", p.id)));
    out
}

/// The mailer the code configured explicitly (a custom mailer, or SMTP from the builder / `--smtp-url`).
pub(crate) fn config_mailer(config: &AuthConfig) -> crate::Result<Option<Arc<dyn Mailer>>> {
    Ok(match (&config.mailer, &config.smtp) {
        (Some(m), _) => Some(m.clone()),
        (None, Some(smtp)) => Some(Arc::new(SmtpMailer::new(smtp)?)),
        (None, None) => None,
    })
}

/// Build an SMTP mailer for a test email from an SMTP config.
pub(crate) fn smtp_mailer(smtp: &SmtpConfig) -> crate::Result<Arc<dyn Mailer>> {
    Ok(Arc::new(SmtpMailer::new(smtp)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::model::TrustedProxy;

    fn proxy_of(config: &AuthConfig, stored: &StoredSettings) -> ProxyHeaders {
        Effective::build(config, false, None, stored, 0).unwrap().proxy
    }

    fn ip(s: &str) -> Option<std::net::IpAddr> {
        Some(s.parse().unwrap())
    }

    /// Trusting proxy headers without saying from where means from the local and private ranges, not from anyone:
    /// a client on the internet can't pick the address its rate limits count.
    #[test]
    fn proxy_headers_without_addresses_are_trusted_from_private_ranges_only() {
        let open = AuthConfig::password().trust_proxy(true);
        let p = proxy_of(&open, &StoredSettings::default());
        for peer in
            ["127.0.0.1", "::1", "10.1.2.3", "172.20.0.5", "192.168.1.1", "100.100.1.1", "fd12::1", "::ffff:10.0.0.1"]
        {
            assert!(p.trusts(ip(peer)), "{peer}");
        }
        for peer in ["203.0.113.9", "8.8.8.8", "2001:db8::1", "172.32.0.1"] {
            assert!(!p.trusts(ip(peer)), "{peer}");
        }
        assert!(p.trusts(None), "no peer address: as before");
        assert!(!p.trusts_any_peer());
        // The same for the dashboard's setting without `proxies`.
        let stored = StoredSettings {
            trusted_proxy: Some(TrustedProxy {
                headers: vec!["cf-connecting-ip".into()],
                use_leftmost_ip: false,
                proxies: None,
            }),
            ..Default::default()
        };
        let p = proxy_of(&AuthConfig::password(), &stored);
        assert!(p.trusts(ip("10.0.0.2")) && !p.trusts(ip("203.0.113.9")));
        // Addresses given replace the default; `0.0.0.0/0` and `::/0` trust anyone (and are warned about).
        let p = proxy_of(&open.clone().trusted_proxies(["203.0.113.0/24"]), &StoredSettings::default());
        assert!(p.trusts(ip("203.0.113.9")) && !p.trusts(ip("10.0.0.2")) && !p.trusts(None));
        let p = proxy_of(&open.trusted_proxies(["0.0.0.0/0", "::/0"]), &StoredSettings::default());
        assert!(p.trusts(ip("203.0.113.9")) && p.trusts(ip("2001:db8::1")));
        assert!(p.trusts_any_peer());
        // Without trusted headers there is nothing to trust.
        assert!(!proxy_of(&AuthConfig::password(), &StoredSettings::default()).trusts_any_peer());
    }

    #[test]
    fn proxy_headers_named_in_the_configuration() {
        let named = AuthConfig::password().trusted_proxy_headers(["X-Real-IP", " cf-connecting-ip "]);
        let stored = StoredSettings {
            trusted_proxy: Some(TrustedProxy {
                headers: vec!["x-client-ip".into()],
                use_leftmost_ip: true,
                proxies: None,
            }),
            ..Default::default()
        };
        // Instead of X-Forwarded-For and of the setting, and from the same addresses by default.
        for config in [named.clone(), named.clone().trust_proxy(true)] {
            let p = proxy_of(&config, &stored);
            assert_eq!(p.headers, ["x-real-ip", "cf-connecting-ip"]);
            assert!(!p.leftmost);
            assert!(p.trusts(ip("10.0.0.2")) && !p.trusts(ip("203.0.113.9")));
            assert!(locked_fields(&config).contains(&"trustedProxy".to_string()));
        }
        let bad = AuthConfig::password().trusted_proxy_headers(["X Real IP"]);
        let err = Effective::build(&bad, false, None, &stored, 0).err().expect("refused");
        assert!(err.to_string().contains("X Real IP"), "{err}");
    }
}
