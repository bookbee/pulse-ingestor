//! Where batches go: the GCS staging bucket, or a fake.
//!
//! # Why a hand-rolled client and not a GCS SDK
//!
//! The emulator and real GCS differ in exactly two places: the endpoint and
//! the `Authorization` header. Keeping both as explicit seams ([`TokenSource`],
//! [`GcsSink::endpoint`]) keeps the auth work in this one file instead of a
//! fight with an SDK's credential discovery. `object_store` is used only to
//! obtain tokens (Application Default Credentials); every request is ours.
//!
//! # Overwrite, but never with less
//!
//! Each upload of a range overwrites the object (see [`crate::pipeline`],
//! rule 2), and every upload is a superset of the one before. One case breaks
//! that: during a rebalance, an instance that has just lost a partition can
//! finish an upload *after* the new owner wrote a larger version of the same
//! range, and shrink it. Nothing would notice; the records would simply be gone
//! from staging, their offsets already committed by the new owner.
//!
//! So every object carries the highest offset it holds (`pulse-last-offset`),
//! and [`GcsSink`] writes as a compare-and-swap: read the object's generation
//! and last offset, back off if it already holds more than this upload
//! ([`PutOutcome::Superseded`]), and otherwise write with
//! `ifGenerationMatch=<that generation>` (or `0` when there is no object yet).
//! If someone wrote in between, GCS answers 412 and the loop reads again.
//! Equal offsets overwrite: that is a retry of the same records.
//!
//! # Integrity
//!
//! Every upload declares the MD5 of its body. GCS refuses to finalise an object
//! whose bytes do not match (HTTP 400), so a corrupted body is never stored.
//! The response's size and hash are checked as well.
//!
//! # Error classification
//!
//! **401/403 never retry.** A token that is wrong now is wrong in 200 ms, and
//! retrying turns one misconfiguration into a rate-limit incident. 408, 429,
//! 5xx, transport errors and an MD5 mismatch retry with backoff; other 4xx are
//! permanent. The emulator never returns 401, so that branch is tested
//! directly, below.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use md5::{Digest as _, Md5};
use object_store::gcp::{GcpCredential, GoogleCloudStorageBuilder};
use serde::Deserialize;

use crate::batching::ObjectName;

/// Real GCS. Used when no emulator host is configured.
pub const REAL_GCS_ENDPOINT: &str = "https://storage.googleapis.com";

/// Bodies above this size use a resumable upload in chunks of this size, so a
/// failure resends one chunk's worth rather than the whole object. A multiple
/// of 256 KiB, as GCS requires.
pub const RESUMABLE_CHUNK_BYTES: usize = 8 * 1024 * 1024;

/// Object metadata: the highest Kafka offset the object holds.
pub const META_LAST_OFFSET: &str = "pulse-last-offset";
/// Object metadata: how many records the object holds.
pub const META_RECORDS: &str = "pulse-record-count";

/// Read-then-write races lost in a row before giving up on this attempt.
const MAX_RACE_ATTEMPTS: u32 = 5;

/// What went wrong with an upload, classified by what a caller should *do*.
#[derive(Debug, thiserror::Error)]
pub enum UploadError {
    /// Transport-level failure, 408, 429, 5xx, an MD5 mismatch, or a token
    /// that could not be fetched. Safe to retry: the object name is
    /// deterministic, so a duplicate attempt overwrites rather than doubles.
    #[error("retryable upload failure: {0}")]
    Retryable(String),

    /// 401 or 403. Never retried — see the module docs.
    #[error("authentication/authorisation failure (not retried): {0}")]
    Auth(String),

    /// Anything else: a bad request, a missing bucket, a name we cannot encode.
    #[error("permanent upload failure: {0}")]
    Permanent(String),
}

impl UploadError {
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        matches!(self, Self::Retryable(_))
    }
}

/// Classify an HTTP status into the action a caller should take.
///
/// Split out from the request path so it is testable without a server — which
/// is the only way to test the 401 branch at all, locally.
#[must_use]
pub fn classify_status(status: u16, body: &str) -> Option<UploadError> {
    let detail = format!("HTTP {status}: {}", first_line(body, 200));
    match status {
        200..=299 => None,
        401 | 403 => Some(UploadError::Auth(detail)),
        408 | 429 => Some(UploadError::Retryable(detail)),
        // The declared MD5 did not match what arrived: corrupted in transit.
        // Sending the same bytes again is the fix.
        400 if body.to_ascii_lowercase().contains("md5") => Some(UploadError::Retryable(detail)),
        500..=599 => Some(UploadError::Retryable(detail)),
        _ => Some(UploadError::Permanent(detail)),
    }
}

/// One upload of a range: the Parquet bytes and what they hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Upload {
    pub bytes: Vec<u8>,
    /// The highest Kafka offset among the records. Decides which of two
    /// competing uploads of the same range wins.
    pub last_offset: u64,
    pub records: usize,
}

/// What a successful [`Sink::put`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutOutcome {
    /// The object now holds this upload.
    Written,
    /// The object already holds records up to a higher offset, so it was left
    /// alone. This upload came from an instance that has fallen behind,
    /// normally one that just lost the partition in a rebalance.
    Superseded { existing_last_offset: u64 },
}

/// Somewhere a Parquet batch can be written.
#[async_trait]
pub trait Sink: Send + Sync {
    /// Write `upload` at `name`, overwriting what is there unless that holds a
    /// higher offset.
    ///
    /// Overwriting is required, not incidental: a retried batch reproduces the
    /// same name on purpose. An implementation that refused to overwrite would
    /// break the idempotency the whole design rests on.
    async fn put(&self, name: &ObjectName, upload: &Upload) -> Result<PutOutcome, UploadError>;

    /// Human-readable destination, for logs.
    fn describe(&self) -> String;
}

/// Supplies the bearer token for real GCS.
///
/// Locally there is none: fake-gcs is unauthenticated.
#[async_trait]
pub trait TokenSource: Send + Sync {
    async fn token(&self) -> Result<Option<String>, UploadError>;
}

/// No credentials at all — the emulator.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoAuth;

#[async_trait]
impl TokenSource for NoAuth {
    async fn token(&self) -> Result<Option<String>, UploadError> {
        Ok(None)
    }
}

/// Application Default Credentials, through `object_store`'s GCP provider: a
/// service-account file named by `GOOGLE_APPLICATION_CREDENTIALS` (or
/// `GOOGLE_SERVICE_ACCOUNT`), else the metadata server, which is what GKE
/// Workload Identity uses. Tokens are cached and refreshed by the provider.
///
/// Unverified locally: the emulator has no IAM. Its first real exercise is the
/// dev deployment (`pulse-infra/docs/divergences.md`).
pub struct ApplicationDefaultCredentials {
    provider: Arc<dyn object_store::CredentialProvider<Credential = GcpCredential>>,
}

impl ApplicationDefaultCredentials {
    /// # Errors
    ///
    /// Fails if a configured credentials file cannot be read or parsed.
    pub fn from_env(bucket: &str) -> anyhow::Result<Self> {
        let store = GoogleCloudStorageBuilder::from_env()
            .with_bucket_name(bucket)
            .build()?;
        Ok(Self {
            provider: Arc::clone(store.credentials()),
        })
    }
}

#[async_trait]
impl TokenSource for ApplicationDefaultCredentials {
    async fn token(&self) -> Result<Option<String>, UploadError> {
        // Retryable: the usual cause is a slow or restarting metadata server.
        // A credential that is present but wrong surfaces as a 401/403 from
        // GCS instead, which is not retried.
        let credential = self
            .provider
            .get_credential()
            .await
            .map_err(|e| UploadError::Retryable(format!("fetching a GCS token: {e}")))?;
        Ok(Some(credential.bearer.clone()))
    }
}

/// The parts of a GCS object resource this service reads.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ObjectResource {
    generation: String,
    #[serde(default)]
    size: Option<String>,
    #[serde(default)]
    md5_hash: Option<String>,
    #[serde(default)]
    metadata: std::collections::HashMap<String, String>,
}

impl ObjectResource {
    fn last_offset(&self) -> Option<u64> {
        self.metadata
            .get(META_LAST_OFFSET)
            .and_then(|v| v.parse().ok())
    }
}

/// Result of one conditional write.
enum Write {
    Done(ObjectResource),
    /// HTTP 412: the object changed since it was read.
    Raced,
}

/// Uploads to GCS (or an emulator) over the JSON API.
pub struct GcsSink {
    client: reqwest::Client,
    endpoint: String,
    bucket: String,
    tokens: Box<dyn TokenSource>,
}

impl GcsSink {
    /// Build a sink.
    ///
    /// `emulator_host` is `host:port` when running against the local stack;
    /// `None` means real GCS, which also means real credentials.
    ///
    /// # Errors
    ///
    /// Fails if the HTTP client cannot be constructed, or if real-GCS
    /// credentials are configured but unreadable.
    pub fn new(bucket: impl Into<String>, emulator_host: Option<&str>) -> anyhow::Result<Self> {
        let bucket = bucket.into();
        let (endpoint, tokens): (String, Box<dyn TokenSource>) = match emulator_host {
            // The emulator serves plain HTTP. Scheme is added here rather than
            // asked of the operator so STORAGE_EMULATOR_HOST keeps the
            // host:port shape the rest of the platform uses.
            Some(host) => (normalise_emulator(host), Box::new(NoAuth)),
            None => (
                REAL_GCS_ENDPOINT.to_owned(),
                Box::new(ApplicationDefaultCredentials::from_env(&bucket)?),
            ),
        };

        let client = reqwest::Client::builder()
            // Per request, so per chunk for a resumable upload.
            .timeout(Duration::from_secs(120))
            .connect_timeout(Duration::from_secs(10))
            .build()?;

        Ok(Self {
            client,
            endpoint,
            bucket,
            tokens,
        })
    }

    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    fn object_url(&self, name: &ObjectName) -> String {
        format!(
            "{}/storage/v1/b/{}/o/{}",
            self.endpoint,
            percent_encode(&self.bucket),
            percent_encode(name.as_str()),
        )
    }

    fn upload_url(&self, kind: &str, if_generation_match: &str) -> String {
        format!(
            "{}/upload/storage/v1/b/{}/o?uploadType={kind}&ifGenerationMatch={if_generation_match}",
            self.endpoint,
            percent_encode(&self.bucket),
        )
    }

    async fn send(&self, req: reqwest::RequestBuilder) -> Result<reqwest::Response, UploadError> {
        let req = match self.tokens.token().await? {
            Some(token) => req.bearer_auth(token),
            None => req,
        };
        req.send()
            .await
            // A transport error (connection refused, timeout) is retryable:
            // nothing was necessarily written, and if it was, the name makes
            // the retry an overwrite.
            .map_err(|e| UploadError::Retryable(e.to_string()))
    }

    async fn fail(resp: reqwest::Response) -> UploadError {
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        classify_status(status, &body)
            .unwrap_or_else(|| UploadError::Permanent(format!("unexpected HTTP {status}")))
    }

    async fn parse(resp: reqwest::Response) -> Result<ObjectResource, UploadError> {
        resp.json()
            .await
            .map_err(|e| UploadError::Retryable(format!("unreadable object resource: {e}")))
    }

    /// The object's current resource, or `None` when there is no object.
    async fn head(&self, name: &ObjectName) -> Result<Option<ObjectResource>, UploadError> {
        let resp = self.send(self.client.get(self.object_url(name))).await?;
        match resp.status().as_u16() {
            404 => Ok(None),
            200..=299 => Ok(Some(Self::parse(resp).await?)),
            _ => Err(Self::fail(resp).await),
        }
    }

    /// Upload `upload` as `name` if the object's generation is still
    /// `if_generation_match` (`"0"`: if there is no object).
    async fn write(
        &self,
        name: &ObjectName,
        upload: &Upload,
        md5: &str,
        if_generation_match: &str,
    ) -> Result<Write, UploadError> {
        let resource = serde_json::json!({
            "name": name.as_str(),
            "md5Hash": md5,
            "metadata": {
                META_LAST_OFFSET: upload.last_offset.to_string(),
                META_RECORDS: upload.records.to_string(),
            },
        });
        let resp = if upload.bytes.len() <= RESUMABLE_CHUNK_BYTES {
            self.write_multipart(&resource, &upload.bytes, if_generation_match)
                .await?
        } else {
            match self
                .write_resumable(&resource, &upload.bytes, if_generation_match)
                .await?
            {
                Some(resp) => resp,
                None => return Ok(Write::Raced),
            }
        };
        match resp.status().as_u16() {
            412 => Ok(Write::Raced),
            200..=299 => Ok(Write::Done(Self::parse(resp).await?)),
            _ => Err(Self::fail(resp).await),
        }
    }

    /// One request: the resource JSON and the body as `multipart/related`.
    async fn write_multipart(
        &self,
        resource: &serde_json::Value,
        body: &[u8],
        if_generation_match: &str,
    ) -> Result<reqwest::Response, UploadError> {
        // Parquet is binary, so a fixed boundary could in principle occur in
        // it; one derived from the body's length and the time makes that
        // vanishingly unlikely without another dependency.
        let boundary = format!(
            "pulse-ingestor-{}-{}",
            body.len(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos())
        );
        let mut payload = Vec::with_capacity(body.len() + 512);
        payload.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n{resource}\r\n\
                 --{boundary}\r\nContent-Type: application/octet-stream\r\n\r\n"
            )
            .as_bytes(),
        );
        payload.extend_from_slice(body);
        payload.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

        self.send(
            self.client
                .post(self.upload_url("multipart", if_generation_match))
                .header(
                    "content-type",
                    format!("multipart/related; boundary={boundary}"),
                )
                .body(payload),
        )
        .await
    }

    /// A resumable session, sent in [`RESUMABLE_CHUNK_BYTES`] chunks. Returns
    /// the final response, or `None` when the precondition failed at the start.
    async fn write_resumable(
        &self,
        resource: &serde_json::Value,
        body: &[u8],
        if_generation_match: &str,
    ) -> Result<Option<reqwest::Response>, UploadError> {
        let init = self
            .send(
                self.client
                    .post(self.upload_url("resumable", if_generation_match))
                    .json(resource),
            )
            .await?;
        match init.status().as_u16() {
            412 => return Ok(None),
            200..=299 => {}
            _ => return Err(Self::fail(init).await),
        }
        let session = init
            .headers()
            .get("location")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
            .ok_or_else(|| UploadError::Retryable("resumable upload: no session URL".into()))?;

        let total = body.len();
        let mut sent = 0;
        for chunk in body.chunks(RESUMABLE_CHUNK_BYTES) {
            let end = sent + chunk.len();
            let resp = self
                .send(
                    self.client
                        .put(&session)
                        .header("content-range", format!("bytes {sent}-{}/{total}", end - 1))
                        .body(chunk.to_vec()),
                )
                .await?;
            if end == total {
                // The final chunk's response is the object, or the error
                // (including 412 or an MD5 mismatch) for the whole upload.
                return Ok(Some(resp));
            }
            if resp.status().as_u16() != 308 {
                return Err(Self::fail(resp).await);
            }
            sent = end;
        }
        Err(UploadError::Permanent(
            "resumable upload of an empty body".into(),
        ))
    }
}

#[async_trait]
impl Sink for GcsSink {
    async fn put(&self, name: &ObjectName, upload: &Upload) -> Result<PutOutcome, UploadError> {
        let md5 = base64::engine::general_purpose::STANDARD.encode(Md5::digest(&upload.bytes));

        for _ in 0..MAX_RACE_ATTEMPTS {
            let precondition = match self.head(name).await? {
                None => "0".to_owned(),
                Some(existing) => {
                    if let Some(existing_last_offset) = existing.last_offset()
                        && existing_last_offset > upload.last_offset
                    {
                        return Ok(PutOutcome::Superseded {
                            existing_last_offset,
                        });
                    }
                    existing.generation
                }
            };

            match self.write(name, upload, &md5, &precondition).await? {
                Write::Raced => continue,
                Write::Done(stored) => {
                    let size_ok = stored.size.as_deref() == Some(&upload.bytes.len().to_string());
                    let md5_ok = stored.md5_hash.as_deref() == Some(md5.as_str());
                    if !(size_ok && md5_ok) {
                        return Err(UploadError::Retryable(format!(
                            "stored object does not match the upload: size {:?}, md5 {:?}",
                            stored.size, stored.md5_hash
                        )));
                    }
                    return Ok(PutOutcome::Written);
                }
            }
        }
        Err(UploadError::Retryable(format!(
            "the object changed between read and write {MAX_RACE_ATTEMPTS} times in a row"
        )))
    }

    fn describe(&self) -> String {
        format!("{}/{}", self.endpoint, self.bucket)
    }
}

fn normalise_emulator(host: &str) -> String {
    let h = host.trim().trim_end_matches('/');
    if h.starts_with("http://") || h.starts_with("https://") {
        h.to_owned()
    } else {
        format!("http://{h}")
    }
}

/// Percent-encode a bucket or object name for a URL path segment or query.
///
/// Object names contain `/` and `=` (`dt=2026-09-14`), both of which must be
/// escaped or the API reads them as URL syntax.
fn percent_encode(s: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(s.len() + 16);
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => {
                let _ = write!(out, "%{b:02X}");
            }
        }
    }
    out
}

fn first_line(s: &str, max: usize) -> String {
    let line = s.lines().next().unwrap_or("").trim();
    if line.len() <= max {
        return line.to_owned();
    }
    let mut cut = max;
    while cut > 0 && !line.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{}…", &line[..cut])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name() -> ObjectName {
        use std::num::NonZeroU64;
        let r = crate::batching::BatchRange::containing(0, NonZeroU64::new(10_000).unwrap());
        // 2026-09-14T10:00:00Z.
        let folder = crate::batching::Folder::for_first_record(
            crate::batching::Granularity::DAY,
            Some(1_789_380_000_000),
        );
        ObjectName::for_range("ingestion-events", 0, &folder, r)
    }

    #[test]
    fn auth_failures_are_never_retryable() {
        // The single most important line in this file: divergences.md warns
        // that retrying a 401 is the bug this stack cannot catch for us.
        for status in [401, 403] {
            let e = classify_status(status, "denied").expect("should be an error");
            assert!(!e.is_retryable(), "HTTP {status} must not retry");
            assert!(matches!(e, UploadError::Auth(_)));
        }
    }

    #[test]
    fn throttling_and_server_errors_retry() {
        for status in [408, 429, 500, 502, 503, 504] {
            let e = classify_status(status, "slow down").expect("should be an error");
            assert!(e.is_retryable(), "HTTP {status} should retry");
        }
    }

    #[test]
    fn an_md5_mismatch_retries_but_other_bad_requests_do_not() {
        let mismatch = r#"{"error":{"message":"provided MD5 hash \"AA==\" doesn't match calculated MD5 hash \"XU==\""}}"#;
        assert!(classify_status(400, mismatch).unwrap().is_retryable());
        assert!(!classify_status(400, "invalid name").unwrap().is_retryable());
    }

    #[test]
    fn client_errors_are_permanent() {
        for status in [400, 404, 409] {
            let e = classify_status(status, "nope").expect("should be an error");
            assert!(!e.is_retryable());
            assert!(matches!(e, UploadError::Permanent(_)));
        }
    }

    #[test]
    fn success_is_not_an_error() {
        assert!(classify_status(200, "").is_none());
        assert!(classify_status(204, "").is_none());
    }

    #[test]
    fn object_names_are_percent_encoded_into_the_path() {
        let sink = GcsSink::new("pulse-staging-local", Some("localhost:4443")).unwrap();
        // Slashes and the `dt=` separator must not leak into URL syntax.
        assert_eq!(
            sink.object_url(&name()),
            "http://localhost:4443/storage/v1/b/pulse-staging-local/o/\
             ingestion-events%2Fdt%3D2026-09-14%2F0-0-9999.parquet"
        );
    }

    #[test]
    fn every_upload_carries_its_generation_precondition() {
        let sink = GcsSink::new("pulse-staging-local", Some("localhost:4443")).unwrap();
        assert_eq!(
            sink.upload_url("multipart", "0"),
            "http://localhost:4443/upload/storage/v1/b/pulse-staging-local/o\
             ?uploadType=multipart&ifGenerationMatch=0"
        );
    }

    #[test]
    fn emulator_host_gets_a_scheme_but_a_url_is_left_alone() {
        assert_eq!(normalise_emulator("fake-gcs:4443"), "http://fake-gcs:4443");
        assert_eq!(
            normalise_emulator("http://localhost:4443/"),
            "http://localhost:4443"
        );
    }

    #[test]
    fn no_emulator_means_real_gcs_and_real_credentials() {
        let sink = GcsSink::new("b", None).unwrap();
        assert_eq!(sink.endpoint(), REAL_GCS_ENDPOINT);
    }

    #[test]
    fn the_last_offset_is_read_from_metadata_and_missing_means_none() {
        let with: ObjectResource =
            serde_json::from_str(r#"{"generation":"7","metadata":{"pulse-last-offset":"41"}}"#)
                .unwrap();
        assert_eq!(with.last_offset(), Some(41));
        // Objects written before this metadata existed: any upload may replace
        // them, as before.
        let without: ObjectResource = serde_json::from_str(r#"{"generation":"7"}"#).unwrap();
        assert_eq!(without.last_offset(), None);
    }

    #[tokio::test]
    async fn emulator_needs_no_token() {
        assert!(NoAuth.token().await.unwrap().is_none());
    }
}
