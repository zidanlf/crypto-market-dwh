//! Lean Crypto Public WebSocket Collector (`~15 MB RAM` target for GCP `e2-micro`).
//!
//! Subscribes to `trades`, `books5`, and `tickers`, aggregates events into
//! 1-second buckets matching `bronze.raw_market_ticks_1s`, compresses micro-batches
//! as `.jsonl.gz`, and invokes the BigQuery Free Batch Load uploader hook.

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use flate2::write::GzEncoder;
use flate2::Compression;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::env;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use tokio::time::{self, Duration};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{error, info, warn};

const DEFAULT_EXCHANGE_WS_URL: &str = "wss://ws.okx.com:8443/ws/v5/public";

#[derive(Debug, Clone)]
struct CollectorConfig {
    ws_url: String,
    inst_id: String,
    flush_interval_secs: u64,
    output_dir: PathBuf,
    gcp_project_id: Option<String>,
    bq_dataset_bronze: String,
}

impl CollectorConfig {
    fn from_env() -> Self {
        Self {
            ws_url: env::var("EXCHANGE_WS_URL")
                .unwrap_or_else(|_| DEFAULT_EXCHANGE_WS_URL.to_string()),
            inst_id: env::var("INST_ID").unwrap_or_else(|_| "BTC-USDT".to_string()),
            flush_interval_secs: env::var("FLUSH_INTERVAL_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(900),
            output_dir: PathBuf::from(
                env::var("OUTPUT_DIR").unwrap_or_else(|_| "data/batches".to_string()),
            ),
            gcp_project_id: env::var("GCP_PROJECT_ID").ok().filter(|s| !s.is_empty()),
            bq_dataset_bronze: env::var("BQ_DATASET_BRONZE")
                .unwrap_or_else(|_| "crypto_dwh_bronze".to_string()),
        }
    }
}

/// Output row matching BigQuery `bronze.raw_market_ticks_1s` schema.
#[derive(Debug, Clone, Serialize)]
struct TickRow1s {
    ts: DateTime<Utc>,
    inst_id: String,
    last_price: Option<f64>,
    buy_vol_1s: f64,
    sell_vol_1s: f64,
    sell_usdt_1s: f64,
    trade_count_1s: i64,
    bid_top5_qty: Option<f64>,
    ask_top5_qty: Option<f64>,
    ingested_at: DateTime<Utc>,
}

/// In-memory accumulator for the active 1-second bucket.
#[derive(Debug, Default)]
struct SecondAccumulator {
    last_price: Option<f64>,
    buy_vol: f64,
    sell_vol: f64,
    sell_usdt: f64,
    trade_count: i64,
    bid_top5_qty: Option<f64>,
    ask_top5_qty: Option<f64>,
}

impl SecondAccumulator {
    fn drain_to_row(&mut self, inst_id: &str, now: DateTime<Utc>) -> Option<TickRow1s> {
        if self.last_price.is_none() && self.trade_count == 0 && self.bid_top5_qty.is_none() {
            return None;
        }
        let row = TickRow1s {
            ts: now,
            inst_id: inst_id.to_string(),
            last_price: self.last_price,
            buy_vol_1s: self.buy_vol,
            sell_vol_1s: self.sell_vol,
            sell_usdt_1s: self.sell_usdt,
            trade_count_1s: self.trade_count,
            bid_top5_qty: self.bid_top5_qty,
            ask_top5_qty: self.ask_top5_qty,
            ingested_at: now,
        };
        // Reset per-second trade deltas while keeping latest price & book depth snapshot
        self.buy_vol = 0.0;
        self.sell_vol = 0.0;
        self.sell_usdt = 0.0;
        self.trade_count = 0;
        Some(row)
    }
}

#[derive(Debug, Serialize)]
struct WsSubscribe<'a> {
    op: &'a str,
    args: Vec<WsArg<'a>>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WsArg<'a> {
    channel: &'a str,
    inst_id: &'a str,
}

#[derive(Debug, Deserialize)]
struct WsEnvelope {
    arg: Option<WsEnvelopeArg>,
    data: Option<Vec<serde_json::Value>>,
}

#[derive(Debug, Deserialize)]
struct WsEnvelopeArg {
    channel: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cfg = CollectorConfig::from_env();
    fs::create_dir_all(&cfg.output_dir)
        .with_context(|| format!("creating batch output dir {:?}", cfg.output_dir))?;

    info!(
        inst_id = %cfg.inst_id,
        flush_interval_secs = cfg.flush_interval_secs,
        dataset = %cfg.bq_dataset_bronze,
        "Starting lean crypto market collector"
    );

    let mut attempt: u32 = 0;
    loop {
        attempt = attempt.saturating_add(1);
        match run_stream(&cfg).await {
            Ok(()) => {
                attempt = 0;
                warn!("Exchange WebSocket closed cleanly — reconnecting");
            }
            Err(err) => {
                error!(error = %err, attempt, "Exchange WebSocket stream error");
            }
        }
        let backoff = u64::min(1_u64 << u32::min(attempt, 5), 30);
        time::sleep(Duration::from_secs(backoff)).await;
    }
}

async fn run_stream(cfg: &CollectorConfig) -> Result<()> {
    let (ws_stream, _) = connect_async(&cfg.ws_url)
        .await
        .context("connecting to exchange public WebSocket")?;
    let (mut sink, mut stream) = ws_stream.split();

    let sub = WsSubscribe {
        op: "subscribe",
        args: vec![
            WsArg {
                channel: "tickers",
                inst_id: &cfg.inst_id,
            },
            WsArg {
                channel: "trades",
                inst_id: &cfg.inst_id,
            },
            WsArg {
                channel: "books5",
                inst_id: &cfg.inst_id,
            },
        ],
    };
    sink.send(Message::Text(serde_json::to_string(&sub)?.into()))
        .await
        .context("sending exchange WS subscription")?;
    info!(inst_id = %cfg.inst_id, "Subscribed to tickers, trades, books5");

    let mut acc = SecondAccumulator::default();
    let mut batch: Vec<TickRow1s> = Vec::with_capacity(cfg.flush_interval_secs as usize + 16);

    let mut sec_tick = time::interval(Duration::from_secs(1));
    let mut ping_tick = time::interval(Duration::from_secs(20));
    let mut flush_tick = time::interval(Duration::from_secs(cfg.flush_interval_secs.max(10)));
    flush_tick.tick().await; // skip immediate first tick

    loop {
        tokio::select! {
            _ = ping_tick.tick() => {
                sink.send(Message::Text("ping".into())).await.context("sending WS ping")?;
            }
            _ = sec_tick.tick() => {
                if let Some(row) = acc.drain_to_row(&cfg.inst_id, Utc::now()) {
                    batch.push(row);
                }
            }
            _ = flush_tick.tick() => {
                if !batch.is_empty() {
                    flush_batch(cfg, &mut batch).await?;
                }
            }
            msg_opt = stream.next() => {
                match msg_opt {
                    Some(Ok(Message::Text(text))) => {
                        if text.as_str() == "pong" {
                            continue;
                        }
                        if let Ok(env) = serde_json::from_str::<WsEnvelope>(&text) {
                            handle_ws_envelope(env, &mut acc);
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => {
                        if !batch.is_empty() {
                            let _ = flush_batch(cfg, &mut batch).await;
                        }
                        return Ok(());
                    }
                    Some(Ok(_)) => {}
                    Some(Err(e)) => {
                        if !batch.is_empty() {
                            let _ = flush_batch(cfg, &mut batch).await;
                        }
                        return Err(e.into());
                    }
                }
            }
        }
    }
}

fn handle_ws_envelope(env: WsEnvelope, acc: &mut SecondAccumulator) {
    let (Some(arg), Some(items)) = (env.arg, env.data) else {
        return;
    };

    match arg.channel.as_str() {
        "tickers" => {
            if let Some(px) = items
                .last()
                .and_then(|v| v.get("last"))
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<f64>().ok())
            {
                acc.last_price = Some(px);
            }
        }
        "trades" => {
            for item in &items {
                let side = item.get("side").and_then(|v| v.as_str()).unwrap_or("");
                let px = item
                    .get("px")
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse::<f64>().ok())
                    .unwrap_or(0.0);
                let sz = item
                    .get("sz")
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse::<f64>().ok())
                    .unwrap_or(0.0);
                if px > 0.0 {
                    acc.last_price = Some(px);
                }
                if sz > 0.0 {
                    acc.trade_count += 1;
                    if side == "buy" {
                        acc.buy_vol += sz;
                    } else if side == "sell" {
                        acc.sell_vol += sz;
                        acc.sell_usdt += px * sz;
                    }
                }
            }
        }
        "books5" => {
            if let Some(book) = items.last() {
                let sum_side = |key: &str| -> Option<f64> {
                    let levels = book.get(key)?.as_array()?;
                    let total: f64 = levels
                        .iter()
                        .take(5)
                        .filter_map(|lvl| lvl.get(1)?.as_str()?.parse::<f64>().ok())
                        .sum();
                    Some(total)
                };
                acc.bid_top5_qty = sum_side("bids");
                acc.ask_top5_qty = sum_side("asks");
            }
        }
        _ => {}
    }
}

/// Write buffered 1s rows to a compressed `.jsonl.gz` micro-batch file and invoke
/// the BigQuery Free Batch Load uploader stub.
async fn flush_batch(cfg: &CollectorConfig, batch: &mut Vec<TickRow1s>) -> Result<()> {
    let rows = std::mem::take(batch);
    let count = rows.len();
    let filename = format!(
        "market_ticks_1s_{}_{}.jsonl.gz",
        cfg.inst_id.replace('-', "_"),
        Utc::now().format("%Y%m%dT%H%M%SZ")
    );
    let path = cfg.output_dir.join(filename);

    let file = File::create(&path).with_context(|| format!("creating {:?}", path))?;
    let mut gz = GzEncoder::new(file, Compression::default());
    for row in &rows {
        serde_json::to_writer(&mut gz, row)?;
        gz.write_all(b"\n")?;
    }
    gz.finish()?;

    upload_jsonl_gz_to_bigquery_stub(cfg, &path, count).await?;
    Ok(())
}

/// Stub for BigQuery Free Batch Load (`NEWLINE_DELIMITED_JSON`, gzipped).
///
/// Production implementation notes:
/// 1. Mint an OAuth2 access token from `GOOGLE_APPLICATION_CREDENTIALS` (`sa-collector`).
/// 2. `POST https://bigquery.googleapis.com/upload/bigquery/v2/projects/{project_id}/jobs?uploadType=multipart`
///    with `writeDisposition: "WRITE_APPEND"` and `sourceFormat: "NEWLINE_DELIMITED_JSON"`.
/// 3. Delete the local `.jsonl.gz` file once the load job succeeds to keep `e2-micro` disk clean.
async fn upload_jsonl_gz_to_bigquery_stub(
    cfg: &CollectorConfig,
    path: &Path,
    row_count: usize,
) -> Result<()> {
    match &cfg.gcp_project_id {
        Some(project_id) => {
            info!(
                project_id = %project_id,
                table = %format!("{}.raw_market_ticks_1s", cfg.bq_dataset_bronze),
                file = %path.display(),
                row_count,
                "BigQuery batch upload stub ready — implement multipart load job here"
            );
        }
        None => {
            info!(
                file = %path.display(),
                row_count,
                "GCP_PROJECT_ID unset — saved local compressed micro-batch (.jsonl.gz)"
            );
        }
    }
    Ok(())
}
