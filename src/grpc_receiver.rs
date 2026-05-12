use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use anyhow::Result;
use futures::SinkExt;
use futures_util::StreamExt;
use tokio_util::sync::CancellationToken;
use tonic::transport::ClientTlsConfig;

use crate::config::GrpcSourceConfig;
use crate::proto::geyser::{
    CommitmentLevel, SubscribeRequest, SubscribeRequestFilterTransactions,
    SubscribeRequestPing, subscribe_update::UpdateOneof,
};
use crate::stats::StatsRegistry;
use crate::yellowstone_client::GeyserGrpcClient;

pub async fn run_grpc_receiver(
    source_id: usize,
    cfg: GrpcSourceConfig,
    stats: Arc<Mutex<StatsRegistry>>,
    cancel: CancellationToken,
) -> Result<()> {
    let commitment = match cfg.commitment.to_lowercase().as_str() {
        "processed" => CommitmentLevel::Processed,
        "confirmed" => CommitmentLevel::Confirmed,
        "finalized" => CommitmentLevel::Finalized,
        _ => CommitmentLevel::Processed,
    };

    let builder = GeyserGrpcClient::build_from_shared(cfg.url.clone())?;
    let builder = if let Some(t) = cfg.x_token.clone() {
        builder.x_token(Some(t))?
    } else {
        builder
    };
    let builder = builder.tls_config(ClientTlsConfig::new().with_native_roots())?;
    let mut client = builder.connect().await?;

    let (mut sub_tx, mut stream) = client.subscribe().await?;
    let mut transactions = HashMap::new();
    transactions.insert(
        "all".to_string(),
        SubscribeRequestFilterTransactions {
            account_include: vec![],
            account_exclude: vec![],
            account_required: vec![],
            vote: Some(false),
            failed: None,
            signature: None,
        },
    );
    sub_tx
        .send(SubscribeRequest {
            transactions,
            commitment: Some(commitment as i32),
            ..Default::default()
        })
        .await?;

    loop {
        if cancel.is_cancelled() {
            break;
        }
        tokio::select! {
            _ = cancel.cancelled() => break,
            msg = stream.next() => {
                let msg = match msg {
                    Some(Ok(m)) => m,
                    Some(Err(_)) | None => break,
                };
                match msg.update_oneof {
                    Some(UpdateOneof::Transaction(tx_msg)) => {
                        let now = Instant::now();
                        let server_ms = msg.created_at.as_ref().map(|t| {
                            (t.seconds as u64) * 1000 + (t.nanos as u64) / 1_000_000
                        });
                        if let Some(tx_info) = tx_msg.transaction.as_ref() {
                            if let Some(tx) = tx_info.transaction.as_ref() {
                                if let Some(sig) = tx.signatures.first() {
                                    if sig.len() == 64 {
                                        let mut arr = [0u8; 64];
                                        arr.copy_from_slice(sig);
                                        let mut s = stats.lock().unwrap();
                                        s.record_signature(source_id, arr, now);
                                        if let Some(ms) = server_ms {
                                            s.record_grpc_server_lag(source_id, ms, now);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Some(UpdateOneof::Ping(_)) => {
                        let _ = sub_tx.send(SubscribeRequest {
                            ping: Some(SubscribeRequestPing { id: 1 }),
                            ..Default::default()
                        }).await;
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(())
}
