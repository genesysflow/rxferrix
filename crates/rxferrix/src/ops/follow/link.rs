//! The connection between a follower and its primary: who may connect, frames, and noticing that the other side is
//! gone.
//!
//! **Who may connect.** TLS 1.3 with raw public keys (RFC 7250) both ways. Both servers derive the same Ed25519 key from
//! `auth_secret.key`, which a follower needs in any case (it checks the tokens the primary signs), and each accepts a
//! peer that proves it has that key, and no other. So there are no certificates to make or renew, an eavesdropper
//! learns nothing (nor later, with the key: the session keys are ephemeral), and nothing is read from a peer, or told
//! to it, before it has proven itself. Whoever has the file could sign itself in as any user already.
//!
//! **Frames.** `u32` length, then that many bytes. An empty one is a heartbeat: each side sends one every
//! [`Timing::heartbeat`], and gives the connection up when it can't read or write a byte
//! for [`Timing::silence`]. A machine that vanished sends no FIN: without this, the other side would wait for hours.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls13_signature_with_raw_key};
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer, ServerName, SubjectPublicKeyInfoDer, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{CertificateError, DigitallySignedStruct, DistinguishedName, SignatureScheme};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_rustls::TlsStream;

use crate::Error;

/// The protocol of the frames, agreed on in the handshake (ALPN): peers that speak another version don't connect.
const PROTOCOL: &[u8] = b"rxferrix-follow/1";

/// When a connection is given up. Both sides must use about the same.
#[derive(Debug, Clone, Copy)]
pub struct Timing {
    /// A heartbeat goes out this often.
    pub heartbeat: Duration,
    /// The longest without reading, or being able to write, a byte.
    pub silence: Duration,
    /// The longest a connection (address lookup, TCP, TLS) may take to be made.
    pub connect: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Timing { heartbeat: Duration::from_secs(5), silence: Duration::from_secs(15), connect: Duration::from_secs(5) }
    }
}

/// The two servers' `auth_secret.key` files differ.
#[derive(Debug)]
pub struct WrongKey;

impl std::fmt::Display for WrongKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the primary has another {}: copy the primary's file into this server's data directory",
            crate::auth::tokens::SECRET_FILE
        )
    }
}

impl std::error::Error for WrongKey {}

/// Accepts the peer that has the shared key.
#[derive(Debug)]
struct SameKey {
    /// The key's public half (SubjectPublicKeyInfo).
    public: Vec<u8>,
    provider: Arc<CryptoProvider>,
}

impl SameKey {
    fn check(&self, presented: &CertificateDer<'_>) -> Result<(), rustls::Error> {
        if presented.as_ref() == self.public {
            return Ok(());
        }
        Err(rustls::Error::InvalidCertificate(CertificateError::ApplicationVerificationFailure))
    }

    /// The peer signed the handshake with the key it presented.
    fn check_signature(
        &self,
        message: &[u8],
        presented: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let key = SubjectPublicKeyInfoDer::from(presented.as_ref());
        verify_tls13_signature_with_raw_key(message, &key, signature, &self.provider.signature_verification_algorithms)
    }

    fn no_tls12() -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::General("TLS 1.3 only".into()))
    }
}

impl ServerCertVerifier for SameKey {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        self.check(end_entity).map(|()| ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        SameKey::no_tls12()
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.check_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![SignatureScheme::ED25519]
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

impl ClientCertVerifier for SameKey {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        self.check(end_entity).map(|()| ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        SameKey::no_tls12()
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.check_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![SignatureScheme::ED25519]
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

/// Both ends' TLS configuration, from the shared secret.
#[derive(Clone)]
pub(super) struct Tls {
    #[cfg(test)]
    public: Vec<u8>,
    server: Arc<rustls::ServerConfig>,
    client: Arc<rustls::ClientConfig>,
}

impl Tls {
    /// `seed`: [`crate::auth::tokens::Keys::follow_key`].
    pub(super) fn new(seed: &[u8; 32]) -> crate::Result<Tls> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let pair = aws_lc_rs::signature::Ed25519KeyPair::from_seed_unchecked(seed)
            .map_err(|e| anyhow::anyhow!("deriving the followers' key: {e}"))?;
        let pkcs8 = pair.to_pkcs8v1().map_err(|_| anyhow::anyhow!("encoding the followers' key"))?;
        let signing = rustls::crypto::aws_lc_rs::sign::any_eddsa_type(&PrivatePkcs8KeyDer::from(pkcs8.as_ref()))?;
        let public = signing.public_key().context("an Ed25519 key has a public half")?.as_ref().to_vec();
        // With raw public keys, the "certificate" is the key.
        let ours = Arc::new(rustls::sign::CertifiedKey::new(vec![CertificateDer::from(public.clone())], signing));
        let same_key = Arc::new(SameKey { public: public.clone(), provider: provider.clone() });

        let mut server = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_client_cert_verifier(same_key.clone())
            .with_cert_resolver(Arc::new(rustls::server::AlwaysResolvesServerRawPublicKeys::new(ours.clone())));
        server.alpn_protocols = vec![PROTOCOL.to_vec()];
        // Every connection proves the key itself, rather than that an earlier one did.
        server.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
        server.send_tls13_tickets = 0;
        let mut client = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .dangerous()
            .with_custom_certificate_verifier(same_key)
            .with_client_cert_resolver(Arc::new(rustls::client::AlwaysResolvesClientRawPublicKeys::new(ours)));
        client.alpn_protocols = vec![PROTOCOL.to_vec()];
        client.enable_sni = false;
        client.resumption = rustls::client::Resumption::disabled();
        Ok(Tls {
            #[cfg(test)]
            public,
            server: Arc::new(server),
            client: Arc::new(client),
        })
    }

    /// Finish the handshake of a connection made to this server; fails unless the peer has the key.
    pub(super) async fn accept(&self, stream: TcpStream, timing: Timing) -> crate::Result<TlsStream<TcpStream>> {
        stream.set_nodelay(true)?;
        let stream = timeout(timing.connect, tokio_rustls::TlsAcceptor::from(self.server.clone()).accept(stream))
            .await
            .context("the TLS handshake took too long")??;
        // (A client that offers no protocol at all isn't refused by the handshake.)
        anyhow::ensure!(stream.get_ref().1.alpn_protocol() == Some(PROTOCOL), "not a follower");
        Ok(stream.into())
    }

    /// Connect to the primary at `address` (`host:port`). Fails with [`WrongKey`] if it has another key.
    pub(super) async fn connect(&self, address: &str, timing: Timing) -> crate::Result<TlsStream<TcpStream>> {
        let connecting = async {
            let stream = TcpStream::connect(address).await.with_context(|| format!("connecting to {address}"))?;
            stream.set_nodelay(true)?;
            // Any name: it is neither sent nor checked, the key is.
            let name = ServerName::try_from("primary").expect("a valid name");
            tokio_rustls::TlsConnector::from(self.client.clone()).connect(name, stream).await.map_err(|e| {
                let refused = e.get_ref().and_then(|e| e.downcast_ref::<rustls::Error>());
                match refused {
                    Some(rustls::Error::InvalidCertificate(CertificateError::ApplicationVerificationFailure)) => {
                        Error::new(WrongKey)
                    }
                    _ => Error::new(e).context(format!("the TLS handshake with {address}")),
                }
            })
        };
        let stream =
            timeout(timing.connect, connecting).await.with_context(|| format!("no answer from {address}"))??;
        Ok(stream.into())
    }
}

/// When this follower last had everything the primary had: heard from it, with nothing left from before it connected.
#[derive(Debug, Default)]
pub(crate) struct Heard(std::sync::Mutex<(Option<std::time::Instant>, bool)>);

impl Heard {
    fn state(&self) -> std::sync::MutexGuard<'_, (Option<std::time::Instant>, bool)> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether there is anything to catch up with. While there is, hearing the primary doesn't count.
    pub(super) fn behind(&self, behind: bool) {
        let mut state = self.state();
        state.1 = behind;
        if !behind {
            state.0 = Some(std::time::Instant::now());
        }
    }

    fn mark(&self) {
        let mut state = self.state();
        if !state.1 {
            state.0 = Some(std::time::Instant::now());
        }
    }

    /// `None`: never.
    pub(super) fn elapsed(&self) -> Option<Duration> {
        self.state().0.map(|at| at.elapsed())
    }
}

/// The frames that come in.
pub(super) struct Frames<R = ReadHalf<TlsStream<TcpStream>>> {
    read: tokio::io::BufReader<R>,
    timing: Timing,
    heard: Option<Arc<Heard>>,
}

impl<R: AsyncRead + Unpin> Frames<R> {
    /// Note in `heard` whenever something arrives.
    pub(super) fn noting(mut self, heard: Arc<Heard>) -> Self {
        self.heard = Some(heard);
        self
    }

    /// The next frame that isn't a heartbeat. Not cancel safe.
    pub(super) async fn next(&mut self) -> crate::Result<Vec<u8>> {
        loop {
            let mut len = [0; 4];
            self.fill(&mut len).await?;
            let mut frame = vec![0; u32::from_be_bytes(len) as usize];
            if !frame.is_empty() {
                self.fill(&mut frame).await?;
                return Ok(frame);
            }
        }
    }

    pub(super) async fn next_json<T: serde::de::DeserializeOwned>(&mut self) -> crate::Result<T> {
        Ok(serde_json::from_slice(&self.next().await?)?)
    }

    async fn fill(&mut self, buf: &mut [u8]) -> crate::Result<()> {
        let mut filled = 0;
        while filled < buf.len() {
            let n = timeout(self.timing.silence, self.read.read(&mut buf[filled..]))
                .await
                .with_context(|| format!("nothing heard for {:?}", self.timing.silence))??;
            anyhow::ensure!(n > 0, "the other side closed the connection");
            filled += n;
            if let Some(heard) = &self.heard {
                heard.mark();
            }
        }
        Ok(())
    }
}

/// Add a frame to `out`: what `write` appends.
pub(super) fn frame(out: &mut Vec<u8>, write: impl FnOnce(&mut Vec<u8>) -> crate::Result<()>) -> crate::Result<()> {
    let start = out.len();
    out.extend([0; 4]);
    if let Err(e) = write(out) {
        out.truncate(start);
        return Err(e);
    }
    let len = u32::try_from(out.len() - start - 4).context("a frame over 4 GiB")?;
    out[start..start + 4].copy_from_slice(&len.to_be_bytes());
    Ok(())
}

pub(super) fn json_frame(message: &impl serde::Serialize) -> crate::Result<Vec<u8>> {
    let mut out = Vec::new();
    frame(&mut out, |out| Ok(serde_json::to_writer(out, message)?))?;
    Ok(out)
}

pub(super) fn split(stream: TlsStream<TcpStream>, timing: Timing) -> (Frames, WriteHalf<TlsStream<TcpStream>>) {
    let (read, write) = tokio::io::split(stream);
    (Frames { read: tokio::io::BufReader::with_capacity(256 << 10, read), timing, heard: None }, write)
}

/// Write the frames (one or more per item, as [`frame`] makes them) that come from `frames`, and heartbeats in between,
/// until the channel closes.
pub(super) async fn write_frames(
    mut write: impl AsyncWrite + Unpin,
    mut frames: mpsc::Receiver<Vec<u8>>,
    timing: Timing,
) -> crate::Result<()> {
    let stuck = || format!("nothing could be sent for {:?}", timing.silence);
    let mut heartbeat = tokio::time::interval(timing.heartbeat);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let out = tokio::select! {
            frames = frames.recv() => match frames {
                Some(out) => out,
                None => {
                    let _ = timeout(timing.connect, write.shutdown()).await;
                    return Ok(());
                }
            },
            _ = heartbeat.tick() => vec![0; 4],
        };
        let mut left = &out[..];
        while !left.is_empty() {
            let n = timeout(timing.silence, write.write(left)).await.with_context(stuck)??;
            anyhow::ensure!(n > 0, "the connection takes no more");
            left = &left[n..];
        }
        timeout(timing.silence, write.flush()).await.with_context(stuck)??;
    }
}

/// Waits between attempts: longer after each failure, and not the same for every follower of a primary that restarts.
#[derive(Debug, Default)]
pub(super) struct Backoff(u32);

impl Backoff {
    const FIRST: Duration = Duration::from_millis(100);
    pub(super) const MOST: Duration = Duration::from_secs(5);

    pub(super) fn reset(&mut self) {
        self.0 = 0;
    }

    pub(super) fn next(&mut self) -> Duration {
        let most = Self::FIRST.saturating_mul(1 << self.0.min(10)).min(Self::MOST);
        self.0 += 1;
        most.mul_f64(rand::RngExt::random_range(&mut rand::rng(), 0.5..1.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A peer that has no key, or its own, gets nothing: no frame is read from it and none is sent. (It can check the
    /// server's key, or not care.)
    #[tokio::test]
    async fn only_the_same_key_connects() {
        let (tls, other) = (Tls::new(&[1; 32]).unwrap(), Tls::new(&[2; 32]).unwrap());
        let timing = Timing::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let attempt = async |client: rustls::ClientConfig| {
            let connecting = async {
                let stream = TcpStream::connect(addr).await.unwrap();
                let name = ServerName::try_from("primary").unwrap();
                let mut stream = tokio_rustls::TlsConnector::from(Arc::new(client)).connect(name, stream).await?;
                // (In TLS 1.3, a client is done before the server has checked its key.)
                stream.write_all(b"hello").await?;
                let mut heard = [0; 5];
                stream.read_exact(&mut heard).await?;
                Ok::<_, std::io::Error>(heard)
            };
            let accepting = async {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = tls.accept(stream, timing).await?;
                let mut heard = [0; 5];
                stream.read_exact(&mut heard).await?;
                stream.write_all(&heard).await?;
                stream.flush().await?;
                Ok::<_, Error>(heard)
            };
            tokio::join!(connecting, accepting)
        };
        let ok = attempt((*tls.client).clone()).await;
        assert_eq!((ok.0.unwrap(), ok.1.unwrap()), (*b"hello", *b"hello"));

        // Its own key, accepting the primary's.
        let mut stranger = (*other.client).clone();
        let same_key = |tls: &Tls| {
            let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let public = tls.public.clone();
            Arc::new(SameKey { public, provider })
        };
        stranger.dangerous().set_certificate_verifier(same_key(&tls));
        let refused = attempt(stranger).await;
        assert!(refused.0.is_err() && refused.1.is_err(), "{refused:?}");
        // No key at all.
        let mut anonymous = rustls::ClientConfig::builder_with_provider(tls.client.crypto_provider().clone())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .dangerous()
            .with_custom_certificate_verifier(same_key(&tls))
            .with_no_client_auth();
        anonymous.alpn_protocols = vec![PROTOCOL.to_vec()];
        let refused = attempt(anonymous).await;
        assert!(refused.0.is_err() && refused.1.is_err(), "{refused:?}");
        // The key, but not this protocol.
        let mut another = (*tls.client).clone();
        another.alpn_protocols = vec![];
        assert!(attempt(another).await.1.is_err());
        // A follower tells a primary with another key.
        let address = addr.to_string();
        let (e, _) = tokio::join!(other.connect(&address, timing), async {
            let (stream, _) = listener.accept().await.unwrap();
            assert!(tls.accept(stream, timing).await.is_err());
        });
        assert!(e.unwrap_err().is::<WrongKey>());
    }
}
