use anyhow::{Context, Result};
use futures::StreamExt;
use std::collections::HashMap;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use yellowstone_grpc_client::GeyserGrpcClient;
use yellowstone_grpc_proto::geyser::{
    subscribe_update::UpdateOneof, CommitmentLevel, SubscribeRequest,
    SubscribeRequestFilterAccounts,
};

/// Balance update for a single SPL token account.
#[derive(Debug, Clone)]
pub struct AccountBalanceUpdate {
    pub account: String,
    pub lamports: u64,
    pub slot: u64,
}

/// Stream token account balance changes from Yellowstone gRPC.
///
/// Channel is bounded and uses `try_send`, so producer never blocks event loop.
pub async fn start_account_balance_stream(
    grpc_endpoint: &str,
    grpc_x_token: &str,
    token_account: &str,
    balance_tx: mpsc::Sender<AccountBalanceUpdate>,
) -> Result<()> {
    tracing::info!(
        "📡 Account stream connect: {}...",
        &token_account[..12.min(token_account.len())],
    );

    let mut client = GeyserGrpcClient::build_from_shared(grpc_endpoint.to_string())
        .context("account stream: build failed")?
        .x_token(Some(grpc_x_token.to_string()))
        .context("account stream: x-token failed")?
        .tls_config(tonic::transport::ClientTlsConfig::new().with_native_roots())
        .context("account stream: TLS failed")?
        .connect()
        .await
        .context("account stream: connect failed")?;

    let mut accounts_filter = HashMap::new();
    accounts_filter.insert(
        "tracked".to_string(),
        SubscribeRequestFilterAccounts {
            account: vec![token_account.to_string()],
            owner: vec![],
            filters: vec![],
            nonempty_txn_signature: None,
        },
    );

    let subscribe_request = SubscribeRequest {
        accounts: accounts_filter,
        commitment: Some(CommitmentLevel::Processed as i32),
        transactions: HashMap::new(),
        slots: HashMap::new(),
        blocks: HashMap::new(),
        blocks_meta: HashMap::new(),
        entry: HashMap::new(),
        transactions_status: HashMap::new(),
        accounts_data_slice: vec![],
        ping: None,
        from_slot: None,
    };

    let (_sink, mut stream) = client
        .subscribe_with_request(Some(subscribe_request))
        .await
        .context("account stream: subscribe failed")?;

    loop {
        let maybe_msg =
            tokio::time::timeout(std::time::Duration::from_secs(40), stream.next()).await;
        match maybe_msg {
            Err(_) => {
                tracing::warn!(
                    "📡 Account stream timeout 40s: {}...",
                    &token_account[..12.min(token_account.len())]
                );
                continue;
            }
            Ok(None) => {
                tracing::warn!(
                    "📡 Account stream ended: {}...",
                    &token_account[..12.min(token_account.len())]
                );
                return Ok(());
            }
            Ok(Some(Err(error))) => return Err(error.into()),
            Ok(Some(Ok(update))) => {
                let Some(UpdateOneof::Account(account_update)) = update.update_oneof else {
                    continue;
                };
                let Some(account_info) = account_update.account else {
                    continue;
                };
                let Some(lamports) = parse_token_account_lamports(&account_info.data) else {
                    continue;
                };

                let update = AccountBalanceUpdate {
                    account: token_account.to_string(),
                    lamports,
                    slot: account_update.slot,
                };

                match balance_tx.try_send(update) {
                    Ok(()) => {}
                    Err(TrySendError::Full(_)) => {
                        tracing::trace!(
                            "📡 Account stream backpressure: dropping stale update {}...",
                            &token_account[..12.min(token_account.len())]
                        );
                    }
                    Err(TrySendError::Closed(_)) => return Ok(()),
                }
            }
        }
    }
}

/// Stream many token account balances from one Yellowstone subscription.
///
/// This is used for position monitoring (quote + base reserves) to avoid opening
/// multiple concurrent streams and hitting provider limits.
pub async fn start_account_balance_stream_multi(
    grpc_endpoint: &str,
    grpc_x_token: &str,
    token_accounts: Vec<String>,
    balance_tx: mpsc::Sender<AccountBalanceUpdate>,
) -> Result<()> {
    if token_accounts.is_empty() {
        anyhow::bail!("account stream multi: empty token_accounts");
    }

    let preview = token_accounts
        .iter()
        .take(2)
        .map(|a| &a[..12.min(a.len())])
        .collect::<Vec<_>>()
        .join(", ");
    tracing::info!(
        "📡 Account stream connect (multi): {} account(s) [{}]",
        token_accounts.len(),
        preview
    );

    let mut client = GeyserGrpcClient::build_from_shared(grpc_endpoint.to_string())
        .context("account stream multi: build failed")?
        .x_token(Some(grpc_x_token.to_string()))
        .context("account stream multi: x-token failed")?
        .tls_config(tonic::transport::ClientTlsConfig::new().with_native_roots())
        .context("account stream multi: TLS failed")?
        .connect()
        .await
        .context("account stream multi: connect failed")?;

    let mut accounts_filter = HashMap::new();
    accounts_filter.insert(
        "tracked".to_string(),
        SubscribeRequestFilterAccounts {
            account: token_accounts.clone(),
            owner: vec![],
            filters: vec![],
            nonempty_txn_signature: None,
        },
    );

    let subscribe_request = SubscribeRequest {
        accounts: accounts_filter,
        commitment: Some(CommitmentLevel::Processed as i32),
        transactions: HashMap::new(),
        slots: HashMap::new(),
        blocks: HashMap::new(),
        blocks_meta: HashMap::new(),
        entry: HashMap::new(),
        transactions_status: HashMap::new(),
        accounts_data_slice: vec![],
        ping: None,
        from_slot: None,
    };

    let (_sink, mut stream) = client
        .subscribe_with_request(Some(subscribe_request))
        .await
        .context("account stream multi: subscribe failed")?;

    loop {
        let maybe_msg =
            tokio::time::timeout(std::time::Duration::from_secs(40), stream.next()).await;
        match maybe_msg {
            Err(_) => {
                tracing::warn!(
                    "📡 Account stream multi timeout 40s ({} account(s))",
                    token_accounts.len()
                );
                continue;
            }
            Ok(None) => {
                tracing::warn!(
                    "📡 Account stream multi ended ({} account(s))",
                    token_accounts.len()
                );
                return Ok(());
            }
            Ok(Some(Err(error))) => return Err(error.into()),
            Ok(Some(Ok(update))) => {
                let Some(UpdateOneof::Account(account_update)) = update.update_oneof else {
                    continue;
                };
                let Some(account_info) = account_update.account else {
                    continue;
                };
                let Some(lamports) = parse_token_account_lamports(&account_info.data) else {
                    continue;
                };
                if account_info.pubkey.is_empty() {
                    continue;
                }

                let account_key = bs58::encode(&account_info.pubkey).into_string();
                let update = AccountBalanceUpdate {
                    account: account_key,
                    lamports,
                    slot: account_update.slot,
                };

                match balance_tx.try_send(update) {
                    Ok(()) => {}
                    Err(TrySendError::Full(_)) => {
                        tracing::trace!(
                            "📡 Account stream multi backpressure: dropping stale update"
                        );
                    }
                    Err(TrySendError::Closed(_)) => return Ok(()),
                }
            }
        }
    }
}

fn parse_token_account_lamports(data: &[u8]) -> Option<u64> {
    // SPL Token account layout: [mint:32][owner:32][amount:8][...]
    if data.len() < 72 {
        return None;
    }
    let amount_bytes: [u8; 8] = data[64..72].try_into().ok()?;
    Some(u64::from_le_bytes(amount_bytes))
}
