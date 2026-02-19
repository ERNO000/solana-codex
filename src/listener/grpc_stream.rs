use anyhow::{Context, Result};
use futures::StreamExt;
use std::collections::HashMap;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use yellowstone_grpc_client::GeyserGrpcClient;
use yellowstone_grpc_proto::geyser::{
    subscribe_update::UpdateOneof, CommitmentLevel, SubscribeRequest,
    SubscribeRequestFilterTransactions,
};

use crate::config::Config;
use crate::listener::decoder::{Discriminators, MigrationEvent, PumpSwapInstruction};

/// Uruchamia listener gRPC z auto-reconnect.
/// Wysyła wykryte migracje przez kanał mpsc.
pub async fn start_listener(config: &Config, tx: mpsc::Sender<MigrationEvent>) -> Result<()> {
    // Pre-compute Anchor discriminatory (raz na starcie)
    let discriminators = Discriminators::compute();
    tracing::info!(
        "Discriminatory PumpSwap: create={} buy={} sell={}",
        hex_encode(&discriminators.create),
        hex_encode(&discriminators.buy),
        hex_encode(&discriminators.sell),
    );

    // ── Auto-reconnect loop ──
    let mut reconnect_delay = std::time::Duration::from_millis(800);

    loop {
        tracing::info!("🔌 Łączenie z Yellowstone gRPC: {}", config.grpc_endpoint);

        match run_stream(config, &discriminators, &tx).await {
            Ok(()) => {
                tracing::warn!("Stream zakończony — reconnect");
                reconnect_delay = std::time::Duration::from_millis(800);
            }
            Err(e) => {
                tracing::error!("❌ Błąd streamu gRPC: {e:#} — reconnect z backoff");
                let next_ms = (reconnect_delay.as_millis() as u64 * 2).min(8_000);
                reconnect_delay = std::time::Duration::from_millis(next_ms);
            }
        }

        let jitter_ms = (std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos() as u64)
            .unwrap_or(0))
            % 250;
        tokio::time::sleep(reconnect_delay + std::time::Duration::from_millis(jitter_ms)).await;
    }
}

/// Pojedyncza sesja streamu gRPC
async fn run_stream(
    config: &Config,
    discriminators: &Discriminators,
    tx: &mpsc::Sender<MigrationEvent>,
) -> Result<()> {
    // ── Połączenie z Yellowstone gRPC ──
    let mut client = GeyserGrpcClient::build_from_shared(config.grpc_endpoint.clone())
        .context("Nie udało się zbudować klienta gRPC")?
        .x_token(Some(config.grpc_x_token.clone()))
        .context("Błąd ustawiania x-token")?
        .tls_config(tonic::transport::ClientTlsConfig::new().with_native_roots())
        .context("Błąd konfiguracji TLS")?
        .connect()
        .await
        .context("Nie udało się połączyć z gRPC — sprawdź endpoint i token")?;

    tracing::info!("✅ Połączono z Yellowstone gRPC");

    // ── Konfiguracja filtrów subskrypcji ──
    let mut transactions_filter = HashMap::new();
    transactions_filter.insert(
        "pumpswap_migrations".to_string(),
        SubscribeRequestFilterTransactions {
            vote: Some(false),   // pomijamy vote tx
            failed: Some(false), // tylko udane tx
            account_include: vec![config.pumpswap_program_id.clone()],
            account_exclude: vec![],
            account_required: vec![],
            signature: None,
        },
    );

    let subscribe_request = SubscribeRequest {
        transactions: transactions_filter,
        commitment: Some(CommitmentLevel::Processed as i32),
        accounts: HashMap::new(),
        slots: HashMap::new(),
        blocks: HashMap::new(),
        blocks_meta: HashMap::new(),
        entry: HashMap::new(),
        transactions_status: HashMap::new(),
        accounts_data_slice: vec![],
        ping: None,
        from_slot: None,
    };

    // ── Otwieramy bidirectional stream ──
    let (_subscribe_sink, mut stream) = client
        .subscribe_with_request(Some(subscribe_request))
        .await
        .context("Nie udało się rozpocząć subskrypcji gRPC")?;

    tracing::info!(
        "📡 Subskrypcja aktywna — monitoruję PumpSwap: {}",
        config.pumpswap_program_id
    );

    // ── Statystyki ──
    let mut total_tx: u64 = 0;
    let mut create_count: u64 = 0;
    let start = std::time::Instant::now();
    let mut last_stats_log = std::time::Instant::now();

    // ── Główna pętla odbioru ──
    loop {
        let maybe_msg =
            tokio::time::timeout(std::time::Duration::from_secs(30), stream.next()).await;

        match maybe_msg {
            Err(_) => {
                tracing::warn!("⏰ Timeout 30s bez wiadomości — reconnecting");
                return Ok(());
            }
            Ok(None) => {
                tracing::warn!("Stream zakończony (None) — reconnecting");
                return Ok(());
            }
            Ok(Some(Err(e))) => {
                tracing::error!("Błąd streamu: {e}");
                return Err(e.into());
            }
            Ok(Some(Ok(msg))) => match msg.update_oneof {
                Some(UpdateOneof::Transaction(tx_update)) => {
                    total_tx += 1;

                    if let Err(e) = process_transaction(
                        &tx_update,
                        discriminators,
                        &config.pumpswap_program_id,
                        tx,
                        &mut create_count,
                    ) {
                        tracing::trace!("Pomijam tx: {e}");
                    }

                    // Log throughput at most once per second to avoid I/O overhead on hot path.
                    if last_stats_log.elapsed() >= std::time::Duration::from_secs(1) {
                        let secs = start.elapsed().as_secs().max(1);
                        tracing::info!(
                            "📊 {} tx | {} migracji | {:.1} tx/s | uptime {}s",
                            total_tx,
                            create_count,
                            total_tx as f64 / secs as f64,
                            secs,
                        );
                        last_stats_log = std::time::Instant::now();
                    }
                }

                Some(UpdateOneof::Ping(_)) => {
                    tracing::trace!("Ping od serwera");
                }

                _ => {}
            },
        }
    }
}

/// Przetwarza pojedynczą transakcję — szuka instrukcji `create` PumpSwap
fn process_transaction(
    tx_update: &yellowstone_grpc_proto::geyser::SubscribeUpdateTransaction,
    discriminators: &Discriminators,
    pumpswap_id: &str,
    event_tx: &mpsc::Sender<MigrationEvent>,
    create_count: &mut u64,
) -> Result<()> {
    let slot = tx_update.slot;

    let tx_info = tx_update
        .transaction
        .as_ref()
        .context("Brak TransactionInfo")?;

    let signature = bs58::encode(&tx_info.signature).into_string();

    let transaction = tx_info.transaction.as_ref().context("Brak Transaction")?;
    let message = transaction.message.as_ref().context("Brak Message")?;

    // ── Zbieramy WSZYSTKIE account keys ──
    let mut account_keys: Vec<String> = message
        .account_keys
        .iter()
        .map(|k| bs58::encode(k).into_string())
        .collect();

    // Klucze z Address Lookup Tables (transakcje v0)
    if let Some(meta) = &tx_info.meta {
        for addr in &meta.loaded_writable_addresses {
            account_keys.push(bs58::encode(addr).into_string());
        }
        for addr in &meta.loaded_readonly_addresses {
            account_keys.push(bs58::encode(addr).into_string());
        }
    }

    // ── Referencja do meta (potrzebna do ekstrakcji liquidity z post_token_balances) ──
    let meta_ref = tx_info.meta.as_ref();

    // ── Sprawdzamy top-level instructions ──
    for instruction in &message.instructions {
        check_instruction(
            instruction.program_id_index as usize,
            &instruction.accounts,
            &instruction.data,
            &account_keys,
            pumpswap_id,
            discriminators,
            &signature,
            slot,
            event_tx,
            create_count,
            false,
            meta_ref,
        )?;
    }

    // ── Inner instructions (CPI) ──
    // Migracja pump.fun → PumpSwap jest CPI, więc `create` = inner ix
    if let Some(meta) = &tx_info.meta {
        for inner_group in &meta.inner_instructions {
            for inner_ix in &inner_group.instructions {
                check_instruction(
                    inner_ix.program_id_index as usize,
                    &inner_ix.accounts,
                    &inner_ix.data,
                    &account_keys,
                    pumpswap_id,
                    discriminators,
                    &signature,
                    slot,
                    event_tx,
                    create_count,
                    true,
                    meta_ref,
                )?;
            }
        }
    }

    Ok(())
}

/// Sprawdza pojedynczą instrukcję
#[allow(clippy::too_many_arguments)]
fn check_instruction(
    program_id_index: usize,
    accounts: &[u8],
    data: &[u8],
    account_keys: &[String],
    pumpswap_id: &str,
    discriminators: &Discriminators,
    signature: &str,
    slot: u64,
    event_tx: &mpsc::Sender<MigrationEvent>,
    create_count: &mut u64,
    is_inner: bool,
    meta: Option<&yellowstone_grpc_proto::prelude::TransactionStatusMeta>,
) -> Result<()> {
    let program_id = account_keys
        .get(program_id_index)
        .context("program_id_index poza zakresem")?;

    if program_id != pumpswap_id {
        return Ok(());
    }

    let ix_type = discriminators.identify(data);
    let source = if is_inner { "CPI" } else { "top-level" };

    match ix_type {
        PumpSwapInstruction::Create => {
            *create_count += 1;

            tracing::info!(
                "🔥 NOWY POOL [{source}]! sig={}... slot={}",
                &signature[..16.min(signature.len())],
                slot
            );

            match super::decoder::extract_create_accounts(account_keys, accounts) {
                Ok(mut event) => {
                    event.signature = signature.to_string();
                    event.slot = slot;
                    event.is_cpi = is_inner;

                    // ── Extract initial liquidity from post_token_balances ──
                    // This is data from the SAME transaction — zero latency, 100% accurate.
                    // We look for the pool_quote_token_account (index 10 in instruction accounts)
                    // in the transaction's post_token_balances.
                    if let Some(meta) = meta {
                        let quote_account_index = accounts
                            .get(super::decoder::CreateAccountIndices::POOL_QUOTE_TOKEN_ACCOUNT)
                            .copied()
                            .unwrap_or(255)
                            as u32;

                        const WSOL_MINT: &str = "So11111111111111111111111111111111111111112";
                        for tb in &meta.post_token_balances {
                            if tb.account_index == quote_account_index {
                                // amount is string in base units (lamports for wSOL)
                                if let Some(ref ui_amount) = tb.ui_token_amount {
                                    if let Ok(raw_amount) = ui_amount.amount.parse::<u64>() {
                                        if event.quote_mint == WSOL_MINT {
                                            event.initial_quote_lamports = Some(raw_amount);
                                            let sol = raw_amount as f64 / 1_000_000_000.0;
                                            tracing::info!(
                                                "   💰 Initial liquidity (from tx): {:.2} SOL ({} lamports)",
                                                sol,
                                                raw_amount,
                                            );
                                        } else {
                                            let decimals = ui_amount.decimals as i32;
                                            let quote_amount =
                                                raw_amount as f64 / 10f64.powi(decimals.max(0));
                                            tracing::debug!(
                                                "   💰 Initial quote amount (non-wSOL): {:.6} | mint={} | raw={}",
                                                quote_amount,
                                                event.quote_mint,
                                                raw_amount,
                                            );
                                        }
                                    }
                                }
                                break;
                            }
                        }

                        if event.initial_quote_lamports.is_none() {
                            tracing::debug!(
                                "   ⚠️ Could not extract liquidity from post_token_balances"
                            );
                        }
                    }

                    tracing::info!("🚀 {event}");
                    tracing::info!("   base_mint:  {}", event.base_mint);
                    tracing::info!("   quote_mint: {}", event.quote_mint);
                    tracing::info!("   pool:       {}", event.pool_address);
                    tracing::info!("   creator:    {}", event.creator);

                    match event_tx.try_send(event) {
                        Ok(()) => {}
                        Err(TrySendError::Full(_)) => {
                            tracing::warn!("⚠️ Kanał eventów pełny — drop event (backpressure)");
                        }
                        Err(TrySendError::Closed(_)) => {
                            tracing::error!("Kanał eventów zamknięty!");
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!("Błąd dekodowania create [{source}]: {e}");
                }
            }
        }

        PumpSwapInstruction::Buy => {
            tracing::trace!("Buy [{source}]");
        }

        PumpSwapInstruction::Sell => {
            tracing::trace!("Sell [{source}]");
        }

        _ => {}
    }

    Ok(())
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
