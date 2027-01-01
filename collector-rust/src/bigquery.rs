//! Minimal BigQuery Free Batch Load uploader (`NEWLINE_DELIMITED_JSON`, gzip).
//!
//! Authentication order:
//! 1. `GOOGLE_APPLICATION_CREDENTIALS` service account JSON key (RS256 JWT exchange).
//! 2. GCE Metadata Server (when running on a GCP VM with an attached service account).

use anyhow::{anyhow, bail, Context, Result};
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::env;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;
use tokio::time;
use tracing::info;

const DEFAULT_TOKEN_URI: &str = "https://oauth2.googleapis.com/token";
const GCE_METADATA_TOKEN_URL: &str =
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token";
const BQ_SCOPE: &str = "https://www.googleapis.com/auth/bigquery";
const MULTIPART_BOUNDARY: &str = "crypto_dwh_bq_load_boundary_9f3c7a";

#[derive(Debug, Clone, Deserialize)]
struct ServiceAccountKey {
    client_email: String,
    private_key: String,
    #[serde(default)]
    token_uri: Option<String>,
}

#[derive(Debug, Clone)]
enum AuthSource {
    ServiceAccount(ServiceAccountKey),
    GceMetadata,
}

#[derive(Debug, Clone)]
struct CachedToken {
    access_token: String,
    expires_at: Instant,
}

#[derive(Debug, Serialize)]
struct JwtClaims<'a> {
    iss: &'a str,
    scope: &'a str,
    aud: &'a str,
    exp: u64,
    iat: u64,
}

#[derive(Debug, Deserialize)]
struct OAuthTokenResponse {
    access_token: String,
    #[serde(default = "default_expires_in")]
    expires_in: u64,
}

fn default_expires_in() -> u64 {
    3600
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BigQueryJobResponse {
    job_reference: Option<JobReference>,
    status: Option<JobStatus>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct JobReference {
    job_id: Option<String>,
    location: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct JobStatus {
    state: Option<String>,
    error_result: Option<JobError>,
}

#[derive(Debug, Deserialize)]
struct JobError {
    reason: Option<String>,
    message: Option<String>,
}

pub struct BigQueryUploader {
    http: Client,
    project_id: String,
    dataset_id: String,
    auth: AuthSource,
    token_cache: Mutex<Option<CachedToken>>,
}

impl BigQueryUploader {
    pub fn new(project_id: String, dataset_id: String) -> Result<Self> {
        let auth = match env::var("GOOGLE_APPLICATION_CREDENTIALS")
            .ok()
            .filter(|s| !s.is_empty())
        {
            Some(path) => {
                let raw = fs::read_to_string(&path)
                    .with_context(|| format!("reading GOOGLE_APPLICATION_CREDENTIALS at {path}"))?;
                let sa: ServiceAccountKey = serde_json::from_str(&raw)
                    .with_context(|| format!("parsing service account JSON at {path}"))?;
                info!(
                    client_email = %sa.client_email,
                    "Initialized BigQuery uploader with service account JSON key"
                );
                AuthSource::ServiceAccount(sa)
            }
            None => {
                info!(
                    "GOOGLE_APPLICATION_CREDENTIALS unset — will use GCE Metadata Server for BigQuery auth"
                );
                AuthSource::GceMetadata
            }
        };

        let http = Client::builder()
            .timeout(Duration::from_secs(60))
            .build()
            .context("building HTTP client for BigQuery")?;

        Ok(Self {
            http,
            project_id,
            dataset_id,
            auth,
            token_cache: Mutex::new(None),
        })
    }

    /// Uploads a `.jsonl.gz` file to BigQuery via Free Batch Load (`multipart/related`)
    /// and waits for job completion.
    pub async fn load_jsonl_gz(&self, table_id: &str, path: &Path) -> Result<String> {
        let payload = fs::read(path)
            .with_context(|| format!("reading batch file {}", path.display()))?;
        let token = self.get_access_token().await?;

        let metadata = serde_json::json!({
            "configuration": {
                "load": {
                    "destinationTable": {
                        "projectId": self.project_id,
                        "datasetId": self.dataset_id,
                        "tableId": table_id
                    },
                    "sourceFormat": "NEWLINE_DELIMITED_JSON",
                    "writeDisposition": "WRITE_APPEND",
                    "createDisposition": "CREATE_NEVER"
                }
            }
        });

        let body = build_multipart_related_body(&metadata, &payload)?;
        let url = format!(
            "https://bigquery.googleapis.com/upload/bigquery/v2/projects/{}/jobs?uploadType=multipart",
            self.project_id
        );

        let resp = self
            .http
            .post(&url)
            .bearer_auth(&token)
            .header(
                reqwest::header::CONTENT_TYPE,
                format!("multipart/related; boundary={MULTIPART_BOUNDARY}"),
            )
            .body(body)
            .send()
            .await
            .context("sending BigQuery multipart batch load request")?;

        let status = resp.status();
        let resp_text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            bail!("BigQuery load job submission failed ({status}): {resp_text}");
        }

        let job: BigQueryJobResponse = serde_json::from_str(&resp_text)
            .with_context(|| format!("parsing BigQuery job response: {resp_text}"))?;
        check_job_error(&job)?;

        let job_id = job
            .job_reference
            .as_ref()
            .and_then(|r| r.job_id.clone())
            .ok_or_else(|| anyhow!("BigQuery response missing jobReference.jobId"))?;
        let location = job.job_reference.as_ref().and_then(|r| r.location.clone());

        if job
            .status
            .as_ref()
            .and_then(|s| s.state.as_deref())
            .is_some_and(|s| s == "DONE")
        {
            return Ok(job_id);
        }

        self.wait_for_job(&token, &job_id, location.as_deref()).await?;
        Ok(job_id)
    }

    async fn wait_for_job(&self, token: &str, job_id: &str, location: Option<&str>) -> Result<()> {
        let mut url = format!(
            "https://bigquery.googleapis.com/bigquery/v2/projects/{}/jobs/{}",
            self.project_id, job_id
        );
        if let Some(loc) = location {
            url.push_str("?location=");
            url.push_str(loc);
        }

        for _ in 0..30 {
            time::sleep(Duration::from_secs(1)).await;
            let resp = self
                .http
                .get(&url)
                .bearer_auth(token)
                .send()
                .await
                .context("polling BigQuery load job status")?;
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            if !status.is_success() {
                bail!("polling BigQuery job {job_id} failed ({status}): {text}");
            }
            let job: BigQueryJobResponse = serde_json::from_str(&text)
                .with_context(|| format!("parsing BigQuery poll response: {text}"))?;
            check_job_error(&job)?;

            if job
                .status
                .as_ref()
                .and_then(|s| s.state.as_deref())
                .is_some_and(|s| s == "DONE")
            {
                return Ok(());
            }
        }

        bail!("timed out waiting for BigQuery load job {job_id} to complete")
    }

    async fn get_access_token(&self) -> Result<String> {
        let mut cache = self.token_cache.lock().await;
        if let Some(cached) = cache.as_ref() {
            if Instant::now() + Duration::from_secs(60) < cached.expires_at {
                return Ok(cached.access_token.clone());
            }
        }

        let token_resp = match &self.auth {
            AuthSource::ServiceAccount(sa) => self.mint_sa_token(sa).await?,
            AuthSource::GceMetadata => self.fetch_metadata_token().await?,
        };

        let expires_at = Instant::now() + Duration::from_secs(token_resp.expires_in);
        let access_token = token_resp.access_token;
        *cache = Some(CachedToken {
            access_token: access_token.clone(),
            expires_at,
        });
        Ok(access_token)
    }

    async fn mint_sa_token(&self, sa: &ServiceAccountKey) -> Result<OAuthTokenResponse> {
        let token_uri = sa.token_uri.as_deref().unwrap_or(DEFAULT_TOKEN_URI);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .context("system clock before UNIX_EPOCH")?
            .as_secs();

        let claims = JwtClaims {
            iss: &sa.client_email,
            scope: BQ_SCOPE,
            aud: token_uri,
            iat: now,
            exp: now + 3600,
        };

        let key = EncodingKey::from_rsa_pem(sa.private_key.as_bytes())
            .context("parsing service account RSA private key")?;
        let assertion = encode(&Header::new(Algorithm::RS256), &claims, &key)
            .context("signing service account JWT")?;

        let resp = self
            .http
            .post(token_uri)
            .form(&[
                ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
                ("assertion", assertion.as_str()),
            ])
            .send()
            .await
            .context("requesting OAuth2 access token from Google")?;

        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            bail!("OAuth2 token exchange failed ({status}): {text}");
        }

        serde_json::from_str(&text)
            .with_context(|| format!("parsing OAuth2 token response: {text}"))
    }

    async fn fetch_metadata_token(&self) -> Result<OAuthTokenResponse> {
        let resp = self
            .http
            .get(GCE_METADATA_TOKEN_URL)
            .header("Metadata-Flavor", "Google")
            .send()
            .await
            .context(
                "fetching token from GCE Metadata Server (set GOOGLE_APPLICATION_CREDENTIALS when running outside GCP)",
            )?;

        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            bail!("GCE Metadata Server token request failed ({status}): {text}");
        }

        serde_json::from_str(&text)
            .with_context(|| format!("parsing GCE Metadata token response: {text}"))
    }
}

fn check_job_error(job: &BigQueryJobResponse) -> Result<()> {
    if let Some(err) = job.status.as_ref().and_then(|s| s.error_result.as_ref()) {
        bail!(
            "BigQuery load job error ({}): {}",
            err.reason.as_deref().unwrap_or("unknown"),
            err.message.as_deref().unwrap_or("no details")
        );
    }
    Ok(())
}

fn build_multipart_related_body(metadata: &serde_json::Value, payload: &[u8]) -> Result<Vec<u8>> {
    let meta_json = serde_json::to_vec(metadata).context("serializing BigQuery job metadata")?;
    let mut body = Vec::with_capacity(meta_json.len() + payload.len() + 256);

    body.extend_from_slice(format!("--{MULTIPART_BOUNDARY}\r\n").as_bytes());
    body.extend_from_slice(b"Content-Type: application/json; charset=UTF-8\r\n\r\n");
    body.extend_from_slice(&meta_json);
    body.extend_from_slice(format!("\r\n--{MULTIPART_BOUNDARY}\r\n").as_bytes());
    body.extend_from_slice(b"Content-Type: application/octet-stream\r\n\r\n");
    body.extend_from_slice(payload);
    body.extend_from_slice(format!("\r\n--{MULTIPART_BOUNDARY}--\r\n").as_bytes());

    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multipart_related_body_frames_metadata_and_payload() {
        let meta = serde_json::json!({"configuration": {"load": {"sourceFormat": "NEWLINE_DELIMITED_JSON"}}});
        let gz_bytes = b"\x1f\x8btestpayload";
        let body = build_multipart_related_body(&meta, gz_bytes).expect("body builds");

        let start = format!("--{MULTIPART_BOUNDARY}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n");
        assert!(body.starts_with(start.as_bytes()));
        assert!(body.ends_with(format!("\r\n--{MULTIPART_BOUNDARY}--\r\n").as_bytes()));
        assert!(body.windows(gz_bytes.len()).any(|w| w == gz_bytes));
    }
}
