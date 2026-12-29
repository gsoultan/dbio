//! The KMS providers that wrap data keys: `local` (a 96-byte master key
//! held by the client), `aws` (AWS KMS, requests signed with Signature
//! Version 4), `azure` (Azure Key Vault, `wrapkey` and `unwrapkey`) and
//! `gcp` (Google Cloud KMS, `encrypt` and `decrypt`) and `kmip` (a key
//! manager spoken to in KMIP, see [`crate::kmip`]).
//!
//! A cloud provider is asked once per data key: to wrap a new key, and to
//! unwrap one the first time it is used. Unwrapped keys stay in
//! [`ClientEncryption`](crate::csfle::ClientEncryption), so encrypting and
//! decrypting values makes no request. Each call is one HTTPS request on
//! a connection of its own, bounded by [`KmsProviders::timeout`], its
//! response read up to 1 MiB. Access tokens (Azure, GCP) are kept until a
//! minute before they expire.

use crate::bson::{Doc, Writer};
use crate::error::{Error, Result};
use dbio_core::base64;
use dbio_core::connect::Connect;
use dbio_core::transport;
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};
use std::fmt::Write as _;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

type HmacSha256 = Hmac<Sha256>;

/// The largest response taken from a KMS or token endpoint.
const MAX_RESPONSE: usize = 1 << 20;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

/// The KMS providers a [`ClientEncryption`](crate::csfle::ClientEncryption)
/// may use, with their credentials.
///
/// ```
/// # use dbio_mongo::kms::KmsProviders;
/// let kms = KmsProviders::new()
///     .local([0x5a; 96])
///     .aws("AKIA...", "secret")
///     .azure("tenant-id", "client-id", "client-secret")
///     .gcp_token("ya29....")
///     .kmip("kmip.example.com:5696")
///     .kmip_client_cert("client.pem", "client.pem");
/// ```
#[derive(Clone, Default)]
pub struct KmsProviders {
    pub(crate) local: Option<[u8; 96]>,
    aws: Option<Aws>,
    azure: Option<Azure>,
    gcp: Option<Gcp>,
    kmip: Option<Kmip>,
    timeout: Option<Duration>,
    #[cfg_attr(not(feature = "tls"), allow(dead_code))]
    tls_ca: Option<std::path::PathBuf>,
}

impl std::fmt::Debug for KmsProviders {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KmsProviders")
            .field("local", &self.local.is_some())
            .field("aws", &self.aws.is_some())
            .field("azure", &self.azure.is_some())
            .field("gcp", &self.gcp.is_some())
            .field("kmip", &self.kmip.as_ref().map(|k| &k.endpoint))
            .finish()
    }
}

#[derive(Clone)]
struct Aws {
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
}

#[derive(Clone)]
struct Azure {
    tenant_id: String,
    client_id: String,
    client_secret: String,
    identity_endpoint: String,
    token: Option<Token>,
}

#[derive(Clone)]
struct Gcp {
    #[cfg_attr(not(feature = "csfle-gcp"), allow(dead_code))]
    email: String,
    #[cfg(feature = "csfle-gcp")]
    key: Option<rsa::PrivateKey>,
    endpoint: String,
    token: Option<Token>,
}

#[derive(Clone, Default)]
struct Kmip {
    endpoint: Option<String>,
    #[cfg_attr(not(feature = "tls"), allow(dead_code))]
    cert: Option<(std::path::PathBuf, std::path::PathBuf)>,
}

/// An access token and when it stops being used.
#[derive(Clone)]
struct Token {
    value: String,
    /// `None`: given by the caller, used until refused.
    until: Option<Instant>,
}

impl Token {
    fn fresh(&self) -> Option<&str> {
        match self.until {
            Some(t) if Instant::now() >= t => None,
            _ => Some(&self.value),
        }
    }
}

impl KmsProviders {
    /// No provider yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// The `local` provider: data keys wrapped by this 96-byte master
    /// key. Keep it out of the database: whoever has it reads every value.
    pub fn local(mut self, master_key: [u8; 96]) -> Self {
        self.local = Some(master_key);
        self
    }

    /// The `aws` provider, with an IAM user's access key.
    pub fn aws(mut self, access_key_id: &str, secret_access_key: &str) -> Self {
        self.aws = Some(Aws {
            access_key_id: access_key_id.to_owned(),
            secret_access_key: secret_access_key.to_owned(),
            session_token: None,
        });
        self
    }

    /// The `aws` provider, with temporary credentials (a role's, from STS).
    pub fn aws_session(mut self, access_key_id: &str, secret_access_key: &str, session_token: &str) -> Self {
        self = self.aws(access_key_id, secret_access_key);
        if let Some(a) = &mut self.aws {
            a.session_token = Some(session_token.to_owned());
        }
        self
    }

    /// The `azure` provider, with an application's client secret: access
    /// tokens are asked of Microsoft Entra ID (`login.microsoftonline.com`).
    pub fn azure(mut self, tenant_id: &str, client_id: &str, client_secret: &str) -> Self {
        self.azure = Some(Azure {
            tenant_id: tenant_id.to_owned(),
            client_id: client_id.to_owned(),
            client_secret: client_secret.to_owned(),
            identity_endpoint: "login.microsoftonline.com".to_owned(),
            token: None,
        });
        self
    }

    /// The `azure` provider, with an access token for `vault.azure.net`
    /// got elsewhere (a managed identity).
    pub fn azure_token(mut self, access_token: &str) -> Self {
        self = self.azure("", "", "");
        if let Some(a) = &mut self.azure {
            a.token = Some(Token { value: access_token.to_owned(), until: None });
        }
        self
    }

    /// Where Azure access tokens are asked for, in place of
    /// `login.microsoftonline.com` (a sovereign cloud).
    pub fn azure_identity_endpoint(mut self, host: &str) -> Self {
        if let Some(a) = &mut self.azure {
            a.identity_endpoint = host.to_owned();
        }
        self
    }

    /// The `gcp` provider, with a service account: its email and private
    /// key (PKCS#8, as PEM, as DER, or as the base64 of DER that a key
    /// file's `private_key` holds without its PEM lines). Access tokens
    /// are asked of `oauth2.googleapis.com` with a signed JWT. Needs the
    /// `csfle-gcp` feature.
    #[cfg(feature = "csfle-gcp")]
    pub fn gcp(mut self, email: &str, private_key: &[u8]) -> Result<Self> {
        use rsa::pkcs8::DecodePrivateKey;
        let key = match std::str::from_utf8(private_key) {
            Ok(s) if s.contains("-----BEGIN") => rsa::PrivateKey::from_pkcs8_pem(s).ok(),
            Ok(s) => base64::decode(s.trim().as_bytes()).and_then(|d| rsa::PrivateKey::from_pkcs8_der(&d).ok()),
            Err(_) => None,
        }
        .or_else(|| rsa::PrivateKey::from_pkcs8_der(private_key).ok())
        .ok_or(Error::Config("a GCP private key that is not PKCS#8 RSA"))?;
        self.gcp = Some(Gcp {
            email: email.to_owned(),
            key: Some(key),
            endpoint: "oauth2.googleapis.com".to_owned(),
            token: None,
        });
        Ok(self)
    }

    /// The `gcp` provider, with an access token for Cloud KMS got
    /// elsewhere (the metadata server, `gcloud auth print-access-token`).
    pub fn gcp_token(mut self, access_token: &str) -> Self {
        self.gcp = Some(Gcp {
            email: String::new(),
            #[cfg(feature = "csfle-gcp")]
            key: None,
            endpoint: "oauth2.googleapis.com".to_owned(),
            token: Some(Token { value: access_token.to_owned(), until: None }),
        });
        self
    }

    /// Where GCP access tokens are asked for, in place of
    /// `oauth2.googleapis.com`.
    pub fn gcp_auth_endpoint(mut self, host: &str) -> Self {
        if let Some(g) = &mut self.gcp {
            g.endpoint = host.to_owned();
        }
        self
    }

    /// The `kmip` provider: the KMIP server at `endpoint`, `host[:port]`
    /// (port 5696 unless given), for master keys that name none. KMIP is
    /// spoken over TLS only, with the client certificate of
    /// [`kmip_client_cert`](Self::kmip_client_cert) as most servers ask.
    pub fn kmip(mut self, endpoint: &str) -> Self {
        self.kmip.get_or_insert_with(Kmip::default).endpoint = Some(endpoint.to_owned());
        self
    }

    /// The client certificate (its chain, PEM) and private key (PEM,
    /// PKCS#8, PKCS#1 or SEC1) shown to KMIP servers; one file holding
    /// both may be given twice, as MongoDB's `tlsCertificateKeyFile`.
    pub fn kmip_client_cert(mut self, cert: impl Into<std::path::PathBuf>, key: impl Into<std::path::PathBuf>) -> Self {
        self.kmip.get_or_insert_with(Kmip::default).cert = Some((cert.into(), key.into()));
        self
    }

    /// How long one KMS request may take, connecting included; 10 seconds
    /// unless set.
    pub fn timeout(mut self, d: Duration) -> Self {
        self.timeout = Some(d);
        self
    }

    /// A PEM file of roots to check KMS servers' certificates against, in
    /// place of the Mozilla ones.
    pub fn tls_ca(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tls_ca = Some(path.into());
        self
    }
}

/// The master key that wraps a data key, and the provider that holds it.
///
/// An endpoint is a host, `host:port`, or `https://host[:port]`;
/// `http://host:port` talks plain HTTP, for a local emulator only.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MasterKey {
    /// The `local` provider's key.
    Local,
    /// An AWS KMS key.
    Aws {
        /// Its region, such as `us-east-1`.
        region: String,
        /// Its ARN or alias.
        key: String,
        /// In place of `kms.<region>.amazonaws.com`.
        endpoint: Option<String>,
    },
    /// An Azure Key Vault key.
    Azure {
        /// The vault, such as `my-vault.vault.azure.net`.
        key_vault_endpoint: String,
        /// The key's name.
        key_name: String,
        /// A version of it; the latest unless set.
        key_version: Option<String>,
    },
    /// A Google Cloud KMS key.
    Gcp {
        /// The project.
        project_id: String,
        /// The location, such as `global`.
        location: String,
        /// The key ring.
        key_ring: String,
        /// The key's name.
        key_name: String,
        /// A version of it; the primary unless set.
        key_version: Option<String>,
        /// In place of `cloudkms.googleapis.com`.
        endpoint: Option<String>,
    },
    /// A key held by a KMIP server.
    Kmip {
        /// The KMIP unique identifier of the server's object: unset, a
        /// new data key registers (or, delegated, creates) one.
        key_id: Option<String>,
        /// In place of the provider's endpoint.
        endpoint: Option<String>,
        /// The server wraps and unwraps data keys with an AES key it keeps,
        /// in place of handing the client a secret to wrap them with.
        delegated: bool,
    },
}

impl MasterKey {
    /// An AWS KMS key: its region and its ARN or alias.
    pub fn aws(region: &str, key: &str) -> Self {
        MasterKey::Aws { region: region.to_owned(), key: key.to_owned(), endpoint: None }
    }

    /// An Azure Key Vault key: the vault's host and the key's name.
    pub fn azure(key_vault_endpoint: &str, key_name: &str) -> Self {
        MasterKey::Azure {
            key_vault_endpoint: key_vault_endpoint.to_owned(),
            key_name: key_name.to_owned(),
            key_version: None,
        }
    }

    /// A Google Cloud KMS key: project, location, key ring and name.
    pub fn gcp(project_id: &str, location: &str, key_ring: &str, key_name: &str) -> Self {
        MasterKey::Gcp {
            project_id: project_id.to_owned(),
            location: location.to_owned(),
            key_ring: key_ring.to_owned(),
            key_name: key_name.to_owned(),
            key_version: None,
            endpoint: None,
        }
    }

    /// A KMIP key: unset, a new data key makes one on the server (see
    /// [`key_id`](Self::key_id) and [`delegated`](Self::delegated)).
    pub fn kmip() -> Self {
        MasterKey::Kmip { key_id: None, endpoint: None, delegated: false }
    }

    /// The KMIP object that wraps data keys, by its unique identifier.
    pub fn key_id(mut self, id: &str) -> Self {
        if let MasterKey::Kmip { key_id, .. } = &mut self {
            *key_id = Some(id.to_owned());
        }
        self
    }

    /// The KMIP server wraps and unwraps data keys itself, with an AES-256
    /// key it keeps (`Encrypt` and `Decrypt`).
    pub fn delegated(mut self) -> Self {
        if let MasterKey::Kmip { delegated, .. } = &mut self {
            *delegated = true;
        }
        self
    }

    /// The same key at another endpoint (AWS, GCP, KMIP), such as a VPC
    /// endpoint or an emulator.
    pub fn endpoint(mut self, host: &str) -> Self {
        match &mut self {
            MasterKey::Aws { endpoint, .. } | MasterKey::Gcp { endpoint, .. } | MasterKey::Kmip { endpoint, .. } => {
                *endpoint = Some(host.to_owned())
            }
            MasterKey::Azure { key_vault_endpoint, .. } => *key_vault_endpoint = host.to_owned(),
            MasterKey::Local => {}
        }
        self
    }

    /// A given version of the key (Azure, GCP).
    pub fn version(mut self, v: &str) -> Self {
        if let MasterKey::Azure { key_version, .. } | MasterKey::Gcp { key_version, .. } = &mut self {
            *key_version = Some(v.to_owned());
        }
        self
    }

    /// The provider's name, as the key vault stores it.
    pub fn provider(&self) -> &'static str {
        match self {
            MasterKey::Local => "local",
            MasterKey::Aws { .. } => "aws",
            MasterKey::Azure { .. } => "azure",
            MasterKey::Gcp { .. } => "gcp",
            MasterKey::Kmip { .. } => "kmip",
        }
    }

    /// Writes the `masterKey` document of a key vault entry.
    pub(crate) fn write(&self, w: &mut Writer<'_>) {
        w.string("provider", self.provider());
        let opt = |w: &mut Writer<'_>, k: &str, v: &Option<String>| {
            if let Some(v) = v {
                w.string(k, v);
            }
        };
        match self {
            MasterKey::Local => {}
            MasterKey::Aws { region, key, endpoint } => {
                w.string("region", region);
                w.string("key", key);
                opt(w, "endpoint", endpoint);
            }
            MasterKey::Azure { key_vault_endpoint, key_name, key_version } => {
                w.string("keyVaultEndpoint", key_vault_endpoint);
                w.string("keyName", key_name);
                opt(w, "keyVersion", key_version);
            }
            MasterKey::Gcp { project_id, location, key_ring, key_name, key_version, endpoint } => {
                w.string("projectId", project_id);
                w.string("location", location);
                w.string("keyRing", key_ring);
                w.string("keyName", key_name);
                opt(w, "keyVersion", key_version);
                opt(w, "endpoint", endpoint);
            }
            MasterKey::Kmip { key_id, endpoint, delegated } => {
                opt(w, "keyId", key_id);
                if *delegated {
                    w.boolean("delegated", true);
                }
                opt(w, "endpoint", endpoint);
            }
        }
    }

    /// Reads the `masterKey` document of a key vault entry.
    pub(crate) fn read(d: Doc<'_>) -> Result<Self> {
        let s = |k: &str| -> Result<String> { d.get::<&str>(k).map(str::to_owned) };
        let o = |k: &str| -> Result<Option<String>> { d.get::<Option<&str>>(k).map(|v| v.map(str::to_owned)) };
        Ok(match d.get::<&str>("provider")? {
            "local" => MasterKey::Local,
            "aws" => MasterKey::Aws { region: s("region")?, key: s("key")?, endpoint: o("endpoint")? },
            "azure" => MasterKey::Azure {
                key_vault_endpoint: s("keyVaultEndpoint")?,
                key_name: s("keyName")?,
                key_version: o("keyVersion")?,
            },
            "gcp" => MasterKey::Gcp {
                project_id: s("projectId")?,
                location: s("location")?,
                key_ring: s("keyRing")?,
                key_name: s("keyName")?,
                key_version: o("keyVersion")?,
                endpoint: o("endpoint")?,
            },
            "kmip" => MasterKey::Kmip {
                key_id: o("keyId")?,
                endpoint: o("endpoint")?,
                delegated: d.get::<Option<bool>>("delegated")?.unwrap_or(false),
            },
            _ => {
                return Err(Error::Unsupported(
                    "a data key wrapped by a KMS provider other than local, aws, azure, gcp and kmip",
                ));
            }
        })
    }
}

/// Wraps or unwraps.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    Wrap,
    Unwrap,
}

impl KmsProviders {
    pub(crate) fn kmip_endpoint(&self) -> Option<&str> {
        self.kmip.as_ref().and_then(|k| k.endpoint.as_deref())
    }

    /// The TLS handshake with a KMIP server, showing the client certificate.
    #[cfg(feature = "tls")]
    pub(crate) async fn kmip_tls<S: Connect>(&self, sock: S, host: &str) -> Result<S> {
        let cert = self.kmip.as_ref().and_then(|k| k.cert.as_ref());
        tls_with::<S>(sock, host, self.ca(), cert.map(|c| (c.0.clone(), c.1.clone()))).await
    }

    #[cfg(not(feature = "tls"))]
    pub(crate) async fn kmip_tls<S: Connect>(&self, _: S, _: &str) -> Result<S> {
        Err(Error::Config("the kmip provider needs this crate's tls feature"))
    }

    pub(crate) fn timeout_or_default(&self) -> Duration {
        self.timeout.unwrap_or(DEFAULT_TIMEOUT)
    }

    /// Asks the provider of `key` to wrap or unwrap `data`, appending the
    /// result to `out`.
    pub(crate) async fn call<S: Connect>(
        &mut self,
        key: &MasterKey,
        op: Op,
        data: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<()> {
        match key {
            MasterKey::Local | MasterKey::Kmip { .. } => {
                Err(Error::Usage("the local and kmip providers are not called this way"))
            }
            MasterKey::Aws { region, key, endpoint } => {
                self.aws_call::<S>(region, key, endpoint.as_deref(), op, data, out).await
            }
            MasterKey::Azure { key_vault_endpoint, key_name, key_version } => {
                self.azure_call::<S>(key_vault_endpoint, key_name, key_version.as_deref(), op, data, out).await
            }
            MasterKey::Gcp { project_id, location, key_ring, key_name, key_version, endpoint } => {
                let mut path = format!(
                    "/v1/projects/{}/locations/{}/keyRings/{}/cryptoKeys/{}",
                    PathPart(project_id),
                    PathPart(location),
                    PathPart(key_ring),
                    PathPart(key_name)
                );
                if let (Op::Wrap, Some(v)) = (op, key_version) {
                    let _ = write!(path, "/cryptoKeyVersions/{}", PathPart(v));
                }
                path.push_str(if op == Op::Wrap { ":encrypt" } else { ":decrypt" });
                self.gcp_call::<S>(endpoint.as_deref().unwrap_or("cloudkms.googleapis.com"), &path, op, data, out).await
            }
        }
    }

    async fn aws_call<S: Connect>(
        &mut self,
        region: &str,
        key: &str,
        endpoint: Option<&str>,
        op: Op,
        data: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<()> {
        let aws = self.aws.as_ref().ok_or(Error::Config("a data key of the aws provider, which is not set"))?;
        let default_host;
        let ep = match endpoint {
            Some(e) => Endpoint::parse(e)?,
            None => {
                default_host = format!("kms.{region}.amazonaws.com");
                Endpoint::parse(&default_host)?
            }
        };
        let mut body = String::with_capacity(64 + data.len() * 2);
        let mut b64 = String::new();
        base64::encode(data, &mut b64);
        let (target, field) = match op {
            Op::Wrap => {
                body.push_str("{\"KeyId\":");
                json_str(key, &mut body);
                body.push_str(",\"Plaintext\":");
                ("TrentService.Encrypt", "CiphertextBlob")
            }
            Op::Unwrap => {
                body.push_str("{\"KeyId\":");
                json_str(key, &mut body);
                body.push_str(",\"CiphertextBlob\":");
                ("TrentService.Decrypt", "Plaintext")
            }
        };
        json_str(&b64, &mut body);
        body.push('}');
        b64.clear();

        let (amz_date, date) = amz_dates(SystemTime::now());
        let host = ep.host_header();
        let mut headers: Vec<(&str, &str)> = vec![
            ("content-type", "application/x-amz-json-1.1"),
            ("host", &host),
            ("x-amz-date", &amz_date),
            ("x-amz-target", target),
        ];
        if let Some(t) = &aws.session_token {
            headers.push(("x-amz-security-token", t));
        }
        // Signed in order of name.
        headers.sort_unstable_by_key(|h| h.0);
        let auth = sigv4(
            &Credentials { id: &aws.access_key_id, secret: &aws.secret_access_key },
            Scope { date: &date, region, service: "kms" },
            &amz_date,
            ("POST", "/", ""),
            &headers,
            body.as_bytes(),
        )?;
        let mut req = String::with_capacity(256 + body.len());
        let _ = write!(req, "POST / HTTP/1.1\r\n");
        for (k, v) in &headers {
            let _ = write!(req, "{k}: {v}\r\n");
        }
        let _ = write!(req, "authorization: {auth}\r\n");
        let (status, resp) = request::<S>(&ep, &mut req, body.as_bytes(), self.timeout_or_default(), self.ca()).await?;
        if status != 200 {
            return Err(kms_error("aws", status, &resp));
        }
        b64_field(&resp, field, false, out)
    }

    async fn azure_call<S: Connect>(
        &mut self,
        vault: &str,
        name: &str,
        version: Option<&str>,
        op: Op,
        data: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<()> {
        let timeout = self.timeout_or_default();
        let ca = self.tls_ca.clone();
        let az = self.azure.as_mut().ok_or(Error::Config("a data key of the azure provider, which is not set"))?;
        let token = match az.token.as_ref().and_then(Token::fresh) {
            Some(t) => t.to_owned(),
            None => {
                let ep = Endpoint::parse(&az.identity_endpoint)?;
                let mut form = String::new();
                form.push_str("client_id=");
                form_escape(&az.client_id, &mut form);
                form.push_str("&client_secret=");
                form_escape(&az.client_secret, &mut form);
                form.push_str("&scope=https%3A%2F%2Fvault.azure.net%2F.default&grant_type=client_credentials");
                let mut req = format!(
                    "POST /{}/oauth2/v2.0/token HTTP/1.1\r\nhost: {}\r\ncontent-type: application/x-www-form-urlencoded\r\n",
                    PathPart(&az.tenant_id),
                    ep.host_header()
                );
                let (status, resp) = request::<S>(&ep, &mut req, form.as_bytes(), timeout, ca.as_deref()).await?;
                if status != 200 {
                    return Err(kms_error("azure", status, &resp));
                }
                let t = take_token(&resp)?;
                let v = t.value.clone();
                az.token = Some(t);
                v
            }
        };
        let ep = Endpoint::parse(vault)?;
        let mut body = String::from("{\"alg\":\"RSA-OAEP-256\",\"value\":\"");
        b64url(data, &mut body);
        body.push_str("\"}");
        let mut req = format!("POST /keys/{}/", PathPart(name));
        if let Some(v) = version {
            let _ = write!(req, "{}", PathPart(v));
        }
        let _ = write!(
            req,
            "/{}?api-version=7.4 HTTP/1.1\r\nhost: {}\r\ncontent-type: application/json\r\nauthorization: Bearer {token}\r\n",
            if op == Op::Wrap { "wrapkey" } else { "unwrapkey" },
            ep.host_header()
        );
        let (status, resp) = request::<S>(&ep, &mut req, body.as_bytes(), timeout, ca.as_deref()).await?;
        if status == 401 {
            az.token = None;
        }
        if status != 200 {
            return Err(kms_error("azure", status, &resp));
        }
        b64_field(&resp, "value", true, out)
    }

    async fn gcp_call<S: Connect>(
        &mut self,
        host: &str,
        path: &str,
        op: Op,
        data: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<()> {
        let timeout = self.timeout_or_default();
        let ca = self.tls_ca.clone();
        let g = self.gcp.as_mut().ok_or(Error::Config("a data key of the gcp provider, which is not set"))?;
        let token = match g.token.as_ref().and_then(Token::fresh) {
            Some(t) => t.to_owned(),
            None => {
                let t = gcp_token::<S>(g, timeout, ca.as_deref()).await?;
                let v = t.value.clone();
                g.token = Some(t);
                v
            }
        };
        let ep = Endpoint::parse(host)?;
        let mut body = String::from(if op == Op::Wrap { "{\"plaintext\":\"" } else { "{\"ciphertext\":\"" });
        base64::encode(data, &mut body);
        body.push_str("\"}");
        let mut req = format!(
            "POST {path} HTTP/1.1\r\nhost: {}\r\ncontent-type: application/json\r\nauthorization: Bearer {token}\r\n",
            ep.host_header()
        );
        let (status, resp) = request::<S>(&ep, &mut req, body.as_bytes(), timeout, ca.as_deref()).await?;
        if status == 401 {
            g.token = None;
        }
        if status != 200 {
            return Err(kms_error("gcp", status, &resp));
        }
        b64_field(&resp, if op == Op::Wrap { "ciphertext" } else { "plaintext" }, false, out)
    }

    fn ca(&self) -> Option<&std::path::Path> {
        self.tls_ca.as_deref()
    }
}

/// The operating system's random numbers, to blind RSA signing.
#[cfg(feature = "csfle-gcp")]
struct OsRng;

#[cfg(feature = "csfle-gcp")]
impl rsa::rand_core::TryRng for OsRng {
    type Error = std::io::Error;
    fn try_next_u32(&mut self) -> std::io::Result<u32> {
        let mut b = [0; 4];
        self.try_fill_bytes(&mut b)?;
        Ok(u32::from_le_bytes(b))
    }
    fn try_next_u64(&mut self) -> std::io::Result<u64> {
        let mut b = [0; 8];
        self.try_fill_bytes(&mut b)?;
        Ok(u64::from_le_bytes(b))
    }
    fn try_fill_bytes(&mut self, dest: &mut [u8]) -> std::io::Result<()> {
        dbio_core::random::fill_random(dest)
    }
}

#[cfg(feature = "csfle-gcp")]
impl rsa::rand_core::TryCryptoRng for OsRng {}

/// A GCP access token for a service account: a JWT signed with its key,
/// exchanged at the token endpoint.
#[cfg(feature = "csfle-gcp")]
async fn gcp_token<S: Connect>(g: &Gcp, timeout: Duration, ca: Option<&std::path::Path>) -> Result<Token> {
    use rsa::signature::{RandomizedSigner, SignatureEncoding};
    let key =
        g.key.as_ref().ok_or(Error::Auth("the GCP access token was refused, and there is no key to get another"))?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    let ep = Endpoint::parse(&g.endpoint)?;
    let mut claims = String::from("{\"iss\":");
    json_str(&g.email, &mut claims);
    claims.push_str(",\"aud\":");
    json_str(&format!("https://{}/token", ep.host_header()), &mut claims);
    let _ = write!(
        claims,
        ",\"scope\":\"https://www.googleapis.com/auth/cloudkms\",\"iat\":{now},\"exp\":{}}}",
        now + 3600
    );
    let mut jwt = String::new();
    b64url(b"{\"alg\":\"RS256\",\"typ\":\"JWT\"}", &mut jwt);
    jwt.push('.');
    b64url(claims.as_bytes(), &mut jwt);
    let signer = rsa::pkcs1v15::SigningKey::<rsa::sha2::Sha256>::new(key.clone());
    // Blinded, so the time it takes says nothing of the key.
    let sig = signer
        .try_sign_with_rng(&mut OsRng, jwt.as_bytes())
        .map_err(|_| Error::Auth("RSA refused to sign the GCP token request"))?;
    jwt.push('.');
    b64url(&sig.to_bytes(), &mut jwt);
    let form = format!("grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&assertion={jwt}");
    let mut req = format!(
        "POST /token HTTP/1.1\r\nhost: {}\r\ncontent-type: application/x-www-form-urlencoded\r\n",
        ep.host_header()
    );
    let (status, resp) = request::<S>(&ep, &mut req, form.as_bytes(), timeout, ca).await?;
    if status != 200 {
        return Err(kms_error("gcp", status, &resp));
    }
    take_token(&resp)
}

#[cfg(not(feature = "csfle-gcp"))]
#[allow(clippy::extra_unused_type_parameters)]
async fn gcp_token<S: Connect>(_: &Gcp, _: Duration, _: Option<&std::path::Path>) -> Result<Token> {
    Err(Error::Auth("no GCP access token: give one, or a service account key with the csfle-gcp feature"))
}

/// The token in a token endpoint's response, kept until a minute before
/// it expires.
fn take_token(resp: &[u8]) -> Result<Token> {
    let value = json_field(resp, "access_token")?.ok_or(Error::Auth("a token response without access_token"))?;
    let secs = match json_field(resp, "expires_in")? {
        Some(s) => s.parse::<u64>().unwrap_or(3600),
        None => 3600,
    };
    Ok(Token { value, until: Some(Instant::now() + Duration::from_secs(secs.saturating_sub(60))) })
}

/// The error a provider answered with: its status and message.
fn kms_error(provider: &str, status: u16, body: &[u8]) -> Error {
    let msg = json_field(body, "message")
        .ok()
        .flatten()
        .or_else(|| json_field(body, "Message").ok().flatten())
        .or_else(|| json_field(body, "error_description").ok().flatten())
        .or_else(|| json_object_field(body, "error", "message"))
        .unwrap_or_default();
    let mut m = format!("{provider} answered HTTP {status}");
    if !msg.is_empty() {
        m.push_str(": ");
        m.extend(msg.chars().take(300));
    }
    Error::Kms(m.into())
}

/// Decodes a base64 string field of a JSON object into `out`.
fn b64_field(resp: &[u8], field: &str, url: bool, out: &mut Vec<u8>) -> Result<()> {
    let v = json_field(resp, field)?.ok_or(Error::Protocol("a KMS response without its value"))?;
    let bytes = if url { b64url_decode(&v) } else { base64::decode(v.as_bytes()) };
    out.extend_from_slice(&bytes.ok_or(Error::Protocol("a KMS response whose value is not base64"))?);
    Ok(())
}

// ---- HTTP -------------------------------------------------------------------------

/// Where a request goes.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Endpoint {
    tls: bool,
    host: String,
    port: u16,
}

impl Endpoint {
    pub(crate) fn parse(s: &str) -> Result<Self> {
        let bad = Error::Config("a KMS endpoint that is not host[:port], https://host[:port] or http://host:port");
        let (tls, rest) = if let Some(r) = s.strip_prefix("https://") {
            (true, r)
        } else if let Some(r) = s.strip_prefix("http://") {
            (false, r)
        } else {
            (true, s)
        };
        let rest = rest.strip_suffix('/').unwrap_or(rest);
        if rest.is_empty() || rest.contains(['/', '?', '#', '@', ' ', '\r', '\n']) {
            return Err(bad);
        }
        let (host, port) = match rest.rsplit_once(':') {
            Some((h, p)) if !h.contains(':') || h.starts_with('[') => (h, p.parse::<u16>().map_err(|_| bad)?),
            _ => (rest, if tls { 443 } else { 80 }),
        };
        if host.is_empty() {
            return Err(Error::Config("a KMS endpoint without a host"));
        }
        Ok(Endpoint { tls, host: host.to_owned(), port })
    }

    pub(crate) fn host(&self) -> &str {
        &self.host
    }

    pub(crate) fn port(&self) -> u16 {
        self.port
    }

    pub(crate) fn with_port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// The `Host` header: the port only when it is not the scheme's.
    pub(crate) fn host_header(&self) -> String {
        if self.port == if self.tls { 443 } else { 80 } {
            self.host.clone()
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

/// Sends one request (`head` holds its request line and headers; the
/// length, `connection: close` and the body are added) and reads the whole
/// response: its status and body.
async fn request<S: Connect>(
    ep: &Endpoint,
    head: &mut String,
    body: &[u8],
    timeout: Duration,
    ca: Option<&std::path::Path>,
) -> Result<(u16, Vec<u8>)> {
    let deadline = Instant::now() + timeout;
    let _ = write!(head, "content-length: {}\r\nconnection: close\r\n\r\n", body.len());
    let mut msg = Vec::with_capacity(head.len() + body.len());
    msg.extend_from_slice(head.as_bytes());
    msg.extend_from_slice(body);
    // The request holds credentials: wiped once sent.
    head.clear();
    let host = ep.host.trim_start_matches('[').trim_end_matches(']');
    let mut sock = S::connect_tcp(host, ep.port, Some(timeout)).await.map_err(Error::Io)?;
    let left = || deadline.saturating_duration_since(Instant::now()).max(Duration::from_millis(1));
    // The handshake is bounded too: a server that takes the connection and
    // says nothing does not hold the call.
    sock.set_timeout(Some(left())).map_err(Error::Io)?;
    if ep.tls {
        sock = tls::<S>(sock, host, ca).await?;
    }
    sock.set_timeout(Some(left())).map_err(Error::Io)?;
    let r = transport::write_all(&mut sock, &msg).await;
    msg.fill(0);
    r.map_err(Error::Io)?;
    let mut resp = Vec::with_capacity(4096);
    let mut chunk = [0u8; 8192];
    loop {
        if Instant::now() >= deadline {
            sock.shutdown();
            return Err(Error::Io(std::io::ErrorKind::TimedOut.into()));
        }
        sock.set_timeout(Some(left())).map_err(Error::Io)?;
        let n = transport::read(&mut sock, &mut chunk).await.map_err(Error::Io)?;
        if n == 0 {
            break;
        }
        resp.extend_from_slice(chunk.get(..n).unwrap_or_default());
        if resp.len() > MAX_RESPONSE {
            sock.shutdown();
            return Err(Error::Protocol("a KMS response over 1 MiB"));
        }
        if let Some(done) = parse_response(&resp)? {
            sock.shutdown();
            return Ok(done);
        }
    }
    sock.shutdown();
    match parse_response(&resp)? {
        Some(r) => Ok(r),
        None => parse_to_eof(&resp),
    }
}

#[cfg(feature = "tls")]
async fn tls<S: Connect>(sock: S, host: &str, ca: Option<&std::path::Path>) -> Result<S> {
    tls_with::<S>(sock, host, ca, None).await
}

#[cfg(feature = "tls")]
async fn tls_with<S: Connect>(
    sock: S,
    host: &str,
    ca: Option<&std::path::Path>,
    cert: Option<(std::path::PathBuf, std::path::PathBuf)>,
) -> Result<S> {
    use dbio_core::tls::{TlsError, TlsMode, TlsOptions};
    let (client_cert, client_key) = cert.map_or((None, None), |(c, k)| (Some(c), Some(k)));
    let options =
        TlsOptions { mode: TlsMode::VerifyFull, root_cert: ca.map(|p| p.to_path_buf()), client_cert, client_key };
    sock.start_tls(&options, host).await.map_err(|e| match e {
        TlsError::Config(m) => Error::Config(m),
        TlsError::Handshake(_) => Error::Tls("the TLS handshake with the KMS failed"),
        TlsError::Io(e) => Error::Io(e),
    })
}

#[cfg(not(feature = "tls"))]
async fn tls<S: Connect>(_: S, _: &str, _: Option<&std::path::Path>) -> Result<S> {
    Err(Error::Config("a KMS over HTTPS needs this crate's tls feature"))
}

/// The status line and headers: status, where the body starts, its
/// length if given, and whether it is chunked.
/// A response's status line and headers.
struct Head {
    status: u16,
    /// Where the body starts.
    at: usize,
    length: Option<usize>,
    chunked: bool,
}

fn parse_head(resp: &[u8]) -> Result<Option<Head>> {
    let Some(end) = resp.windows(4).position(|w| w == b"\r\n\r\n") else {
        return Ok(None);
    };
    let head = std::str::from_utf8(resp.get(..end).unwrap_or_default())
        .map_err(|_| Error::Protocol("a KMS response head that is not text"))?;
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or_default();
    let mut parts = status_line.splitn(3, ' ');
    let version = parts.next().unwrap_or_default();
    if !version.starts_with("HTTP/1.") {
        return Err(Error::Protocol("a KMS response that is not HTTP/1"));
    }
    let status =
        parts.next().and_then(|s| s.parse::<u16>().ok()).ok_or(Error::Protocol("a KMS response without a status"))?;
    let mut length = None;
    let mut chunked = false;
    for l in lines {
        let Some((k, v)) = l.split_once(':') else { continue };
        let v = v.trim();
        if k.eq_ignore_ascii_case("content-length") {
            length = Some(v.parse::<usize>().map_err(|_| Error::Protocol("a KMS response with a bad content-length"))?);
        } else if k.eq_ignore_ascii_case("transfer-encoding") && v.to_ascii_lowercase().contains("chunked") {
            chunked = true;
        }
    }
    Ok(Some(Head { status, at: end + 4, length, chunked }))
}

/// The whole response, if all of it is here.
fn parse_response(resp: &[u8]) -> Result<Option<(u16, Vec<u8>)>> {
    let Some(Head { status, at, length, chunked }) = parse_head(resp)? else {
        return Ok(None);
    };
    // 1xx answers come before the real one.
    if (100..200).contains(&status) {
        return match resp.get(at..) {
            Some(rest) => parse_response(rest),
            None => Ok(None),
        };
    }
    let body = resp.get(at..).unwrap_or_default();
    if chunked {
        return Ok(dechunk(body)?.map(|b| (status, b)));
    }
    match length {
        Some(n) if body.len() >= n => Ok(Some((status, body.get(..n).unwrap_or_default().to_vec()))),
        _ => Ok(None),
    }
}

/// A response whose body ran to the end of the connection.
fn parse_to_eof(resp: &[u8]) -> Result<(u16, Vec<u8>)> {
    match parse_head(resp)? {
        Some(Head { status, at, length: None, chunked: false }) => {
            Ok((status, resp.get(at..).unwrap_or_default().to_vec()))
        }
        _ => Err(Error::Protocol("a KMS response cut short")),
    }
}

/// A chunked body, if all of it is here.
fn dechunk(mut b: &[u8]) -> Result<Option<Vec<u8>>> {
    let mut out = Vec::new();
    loop {
        let Some(eol) = b.windows(2).position(|w| w == b"\r\n") else {
            return Ok(None);
        };
        let line = std::str::from_utf8(b.get(..eol).unwrap_or_default()).map_err(|_| Error::Protocol("a bad chunk"))?;
        let size = line.split(';').next().unwrap_or_default().trim();
        let n = usize::from_str_radix(size, 16).map_err(|_| Error::Protocol("a bad chunk size"))?;
        if n > MAX_RESPONSE {
            return Err(Error::Protocol("a KMS response over 1 MiB"));
        }
        let rest = b.get(eol + 2..).unwrap_or_default();
        if n == 0 {
            return Ok(Some(out));
        }
        let Some(data) = rest.get(..n) else {
            return Ok(None);
        };
        out.extend_from_slice(data);
        let Some(after) = rest.get(n..) else { return Ok(None) };
        if after.len() < 2 {
            return Ok(None);
        }
        if after.get(..2) != Some(b"\r\n") {
            return Err(Error::Protocol("a chunk without its line end"));
        }
        b = after.get(2..).unwrap_or_default();
    }
}

// ---- AWS Signature Version 4 ------------------------------------------------------

pub(crate) struct Credentials<'a> {
    pub(crate) id: &'a str,
    pub(crate) secret: &'a str,
}

pub(crate) struct Scope<'a> {
    pub(crate) date: &'a str,
    pub(crate) region: &'a str,
    pub(crate) service: &'a str,
}

/// `YYYYMMDDTHHMMSSZ` and `YYYYMMDD` for `t`, in UTC.
pub(crate) fn amz_dates(t: SystemTime) -> (String, String) {
    let secs = t.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    // Civil from days (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    let date = format!("{y:04}{m:02}{d:02}");
    let full = format!("{date}T{:02}{:02}{:02}Z", rem / 3600, rem / 60 % 60, rem % 60);
    (full, date)
}

fn hex(bytes: &[u8], out: &mut String) {
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
}

fn hmac256(key: &[u8], data: &[u8]) -> Result<[u8; 32]> {
    let mut m = <HmacSha256 as KeyInit>::new_from_slice(key).map_err(|_| Error::Auth("HMAC refused the key"))?;
    m.update(data);
    Ok(m.finalize().into_bytes().into())
}

/// The key a request of `scope` is signed with.
pub(crate) fn signing_key(secret: &str, scope: &Scope<'_>) -> Result<[u8; 32]> {
    let k = hmac256(format!("AWS4{secret}").as_bytes(), scope.date.as_bytes())?;
    let k = hmac256(&k, scope.region.as_bytes())?;
    let k = hmac256(&k, scope.service.as_bytes())?;
    hmac256(&k, b"aws4_request")
}

/// The `Authorization` header of a request: `headers` are lower case,
/// sorted by name, and are those signed; `req` is method, path and
/// canonical query string.
pub(crate) fn sigv4(
    cred: &Credentials<'_>,
    scope: Scope<'_>,
    amz_date: &str,
    req: (&str, &str, &str),
    headers: &[(&str, &str)],
    body: &[u8],
) -> Result<String> {
    let mut canonical = format!("{}\n{}\n{}\n", req.0, req.1, req.2);
    let mut signed = String::new();
    for (k, v) in headers {
        let _ = writeln!(canonical, "{k}:{}", v.trim());
        if !signed.is_empty() {
            signed.push(';');
        }
        signed.push_str(k);
    }
    let _ = write!(canonical, "\n{signed}\n");
    hex(&Sha256::digest(body), &mut canonical);
    let cred_scope = format!("{}/{}/{}/aws4_request", scope.date, scope.region, scope.service);
    let mut to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{cred_scope}\n");
    hex(&Sha256::digest(canonical.as_bytes()), &mut to_sign);
    let key = signing_key(cred.secret, &scope)?;
    let sig = hmac256(&key, to_sign.as_bytes())?;
    let mut auth = format!("AWS4-HMAC-SHA256 Credential={}/{cred_scope}, SignedHeaders={signed}, Signature=", cred.id);
    hex(&sig, &mut auth);
    Ok(auth)
}

// ---- JSON, form and path text -----------------------------------------------------

/// Escapes a path segment.
struct PathPart<'a>(&'a str);

impl std::fmt::Display for PathPart<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for b in self.0.bytes() {
            if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
                f.write_char(b as char)?;
            } else {
                write!(f, "%{b:02X}")?;
            }
        }
        Ok(())
    }
}

fn form_escape(s: &str, out: &mut String) {
    let _ = write!(out, "{}", PathPart(s));
}

/// Appends `s` as a JSON string.
fn json_str(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn b64url(data: &[u8], out: &mut String) {
    let at = out.len();
    base64::encode(data, out);
    let tail: String = out
        .get(at..)
        .unwrap_or_default()
        .chars()
        .filter(|&c| c != '=')
        .map(|c| match c {
            '+' => '-',
            '/' => '_',
            c => c,
        })
        .collect();
    out.truncate(at);
    out.push_str(&tail);
}

fn b64url_decode(s: &str) -> Option<Vec<u8>> {
    let mut t: String = s
        .chars()
        .map(|c| match c {
            '-' => '+',
            '_' => '/',
            c => c,
        })
        .collect();
    while !t.len().is_multiple_of(4) {
        t.push('=');
    }
    base64::decode(t.as_bytes())
}

/// A small JSON reader: enough to find a top-level field of an object,
/// with every value skipped by its syntax, nested to 64 levels.
struct Json<'a> {
    b: &'a [u8],
    i: usize,
}

const BAD_JSON: Error = Error::Protocol("a KMS response that is not JSON");

impl<'a> Json<'a> {
    fn ws(&mut self) {
        while matches!(self.b.get(self.i), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            self.i += 1;
        }
    }

    fn eat(&mut self, c: u8) -> Result<()> {
        self.ws();
        if self.b.get(self.i) == Some(&c) {
            self.i += 1;
            Ok(())
        } else {
            Err(BAD_JSON)
        }
    }

    fn peek(&mut self) -> Option<u8> {
        self.ws();
        self.b.get(self.i).copied()
    }

    fn string(&mut self) -> Result<String> {
        self.eat(b'"')?;
        let mut out = Vec::new();
        loop {
            let c = *self.b.get(self.i).ok_or(BAD_JSON)?;
            self.i += 1;
            match c {
                b'"' => break,
                b'\\' => {
                    let e = *self.b.get(self.i).ok_or(BAD_JSON)?;
                    self.i += 1;
                    match e {
                        b'"' | b'\\' | b'/' => out.push(e),
                        b'b' => out.push(8),
                        b'f' => out.push(12),
                        b'n' => out.push(b'\n'),
                        b'r' => out.push(b'\r'),
                        b't' => out.push(b'\t'),
                        b'u' => {
                            let mut cp = self.hex4()?;
                            if (0xD800..0xDC00).contains(&cp) && self.b.get(self.i..self.i + 2) == Some(b"\\u") {
                                self.i += 2;
                                let lo = self.hex4()?;
                                if (0xDC00..0xE000).contains(&lo) {
                                    cp = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
                                }
                            }
                            let ch = char::from_u32(cp).unwrap_or('\u{fffd}');
                            let mut buf = [0u8; 4];
                            out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                        }
                        _ => return Err(BAD_JSON),
                    }
                }
                c => out.push(c),
            }
        }
        String::from_utf8(out).map_err(|_| BAD_JSON)
    }

    fn hex4(&mut self) -> Result<u32> {
        let h = self.b.get(self.i..self.i + 4).ok_or(BAD_JSON)?;
        self.i += 4;
        let s = std::str::from_utf8(h).map_err(|_| BAD_JSON)?;
        u32::from_str_radix(s, 16).map_err(|_| BAD_JSON)
    }

    /// Skips a value, returning a scalar's text (a string unescaped).
    fn value(&mut self, depth: u8) -> Result<Option<String>> {
        if depth > 64 {
            return Err(BAD_JSON);
        }
        match self.peek().ok_or(BAD_JSON)? {
            b'"' => self.string().map(Some),
            b'{' => {
                self.i += 1;
                if self.peek() == Some(b'}') {
                    self.i += 1;
                    return Ok(None);
                }
                loop {
                    self.string()?;
                    self.eat(b':')?;
                    self.value(depth + 1)?;
                    match self.peek() {
                        Some(b',') => self.i += 1,
                        Some(b'}') => {
                            self.i += 1;
                            return Ok(None);
                        }
                        _ => return Err(BAD_JSON),
                    }
                }
            }
            b'[' => {
                self.i += 1;
                if self.peek() == Some(b']') {
                    self.i += 1;
                    return Ok(None);
                }
                loop {
                    self.value(depth + 1)?;
                    match self.peek() {
                        Some(b',') => self.i += 1,
                        Some(b']') => {
                            self.i += 1;
                            return Ok(None);
                        }
                        _ => return Err(BAD_JSON),
                    }
                }
            }
            _ => {
                let at = self.i;
                while matches!(self.b.get(self.i), Some(b'-' | b'+' | b'.' | b'0'..=b'9' | b'a'..=b'z' | b'A'..=b'Z')) {
                    self.i += 1;
                }
                if self.i == at {
                    return Err(BAD_JSON);
                }
                let s = std::str::from_utf8(self.b.get(at..self.i).unwrap_or_default()).map_err(|_| BAD_JSON)?;
                Ok(Some(s.to_owned()))
            }
        }
    }

    /// The text of the field `key` of the object here, if it is a scalar.
    fn field(&mut self, key: &str) -> Result<Option<String>> {
        self.eat(b'{')?;
        if self.peek() == Some(b'}') {
            return Ok(None);
        }
        let mut found = None;
        loop {
            let k = self.string()?;
            self.eat(b':')?;
            let v = self.value(1)?;
            if k == key && found.is_none() {
                found = v;
            }
            match self.peek() {
                Some(b',') => self.i += 1,
                Some(b'}') => return Ok(found),
                _ => return Err(BAD_JSON),
            }
        }
    }

    /// Positions at the value of `key` in the object here.
    fn seek(&mut self, key: &str) -> Result<bool> {
        self.eat(b'{')?;
        if self.peek() == Some(b'}') {
            return Ok(false);
        }
        loop {
            let k = self.string()?;
            self.eat(b':')?;
            if k == key {
                return Ok(true);
            }
            self.value(1)?;
            match self.peek() {
                Some(b',') => self.i += 1,
                _ => return Ok(false),
            }
        }
    }
}

/// The scalar text of the top-level field `key` of the JSON object `b`.
pub(crate) fn json_field(b: &[u8], key: &str) -> Result<Option<String>> {
    Json { b, i: 0 }.field(key)
}

/// `outer.inner`, for errors such as `{"error":{"message":...}}`.
fn json_object_field(b: &[u8], outer: &str, inner: &str) -> Option<String> {
    let mut j = Json { b, i: 0 };
    if j.seek(outer).ok()? && j.peek() == Some(b'{') { j.field(inner).ok().flatten() } else { None }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The AWS Signature Version 4 test suite's get-vanilla and post-vanilla.
    #[test]
    fn signs_as_aws_does() {
        let cred = Credentials { id: "AKIDEXAMPLE", secret: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY" };
        let scope = || Scope { date: "20150830", region: "us-east-1", service: "service" };
        let h = [("host", "example.amazonaws.com"), ("x-amz-date", "20150830T123600Z")];
        let get = sigv4(&cred, scope(), "20150830T123600Z", ("GET", "/", ""), &h, b"").unwrap();
        assert_eq!(
            get,
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, \
             SignedHeaders=host;x-amz-date, \
             Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
        );
        let post = sigv4(&cred, scope(), "20150830T123600Z", ("POST", "/", ""), &h, b"").unwrap();
        assert!(post.ends_with("Signature=5da7c1a2acd57cee7505fc6676e4e544621c30862966e37dddb68e92efbe5d6b"), "{post}");
        // The signing key of the documentation's example (IAM).
        let k = signing_key(cred.secret, &Scope { date: "20150830", region: "us-east-1", service: "iam" }).unwrap();
        let mut s = String::new();
        hex(&k, &mut s);
        assert_eq!(s, "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9");
    }

    #[test]
    fn dates_in_utc() {
        let t = UNIX_EPOCH + Duration::from_secs(1_440_938_160); // 2015-08-30 12:36:00
        assert_eq!(amz_dates(t), ("20150830T123600Z".to_owned(), "20150830".to_owned()));
        assert_eq!(amz_dates(UNIX_EPOCH).1, "19700101");
        let leap = UNIX_EPOCH + Duration::from_secs(951_782_400); // 2000-02-29
        assert_eq!(amz_dates(leap).1, "20000229");
    }

    #[test]
    fn endpoints() {
        assert_eq!(Endpoint::parse("kms.us-east-1.amazonaws.com").unwrap().port, 443);
        let e = Endpoint::parse("http://127.0.0.1:8080").unwrap();
        assert!(!e.tls);
        assert_eq!(e.host_header(), "127.0.0.1:8080");
        assert_eq!(Endpoint::parse("https://h:9443/").unwrap().port, 9443);
        assert!(Endpoint::parse("h/path").is_err());
        assert!(Endpoint::parse("h:99999").is_err());
        assert!(Endpoint::parse("").is_err());
    }

    #[test]
    fn json_fields() {
        let b = br#"{"a":[1,{"x":"y"}],"KeyId":"k","CiphertextBlob":"AAE=","n":12,"s":"q\"\u00e9\ud83d\ude00"}"#;
        assert_eq!(json_field(b, "CiphertextBlob").unwrap().as_deref(), Some("AAE="));
        assert_eq!(json_field(b, "n").unwrap().as_deref(), Some("12"));
        assert_eq!(json_field(b, "s").unwrap().as_deref(), Some("q\"é😀"));
        assert_eq!(json_field(b, "nope").unwrap(), None);
        assert_eq!(
            json_object_field(br#"{"error":{"code":"x","message":"no"}}"#, "error", "message").as_deref(),
            Some("no")
        );
        for bad in [&b""[..], b"{", b"{\"a\"}", b"{\"a\":}", b"[", b"{\"a\":\"\\u12\"}", &[b'['; 200]] {
            assert!(json_field(bad, "a").is_err());
        }
        let mut s = String::new();
        json_str("a\"b\\\n", &mut s);
        assert_eq!(s, r#""a\"b\\\u000a""#);
    }

    #[test]
    fn base64url() {
        let mut s = String::new();
        b64url(&[0xfb, 0xff, 0xfe], &mut s);
        assert_eq!(s, "-__-");
        assert_eq!(b64url_decode(&s).unwrap(), [0xfb, 0xff, 0xfe]);
        s.clear();
        b64url(&[1], &mut s);
        assert_eq!(s, "AQ");
        assert_eq!(b64url_decode("AQ").unwrap(), [1]);
    }

    #[test]
    fn responses() {
        let r = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello";
        assert_eq!(parse_response(r).unwrap(), Some((200, b"hello".to_vec())));
        assert_eq!(parse_response(&r[..30]).unwrap(), None);
        let c = b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 400 Bad\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n2;x\r\nde\r\n0\r\n\r\n";
        assert_eq!(parse_response(c).unwrap(), Some((400, b"abcde".to_vec())));
        assert_eq!(parse_to_eof(b"HTTP/1.0 200 OK\r\n\r\nall").unwrap(), (200, b"all".to_vec()));
        assert!(parse_response(b"SSH-2.0\r\n\r\n").is_err());
        assert!(parse_response(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\nzz\r\n").is_err());
        assert!(parse_to_eof(b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nab").is_err());
        // Broken input of every kind returns, never panics.
        let mut seed = 0x2545f4914f6cdd1du64;
        for _ in 0..2000 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let mut b = c.to_vec();
            let i = (seed as usize) % b.len();
            b[i] = (seed >> 32) as u8;
            b.truncate((seed >> 40) as usize % (b.len() + 1));
            let _ = parse_response(&b);
            let _ = parse_to_eof(&b);
            let _ = json_field(&b, "a");
        }
    }
}
