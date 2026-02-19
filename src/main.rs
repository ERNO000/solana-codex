// ═══════════════════════════════════════════════════════════════
// SOLANA SNIPER BOT — Phase 1: Listener
// ═══════════════════════════════════════════════════════════════
//
// Ten bot monitoruje migracje tokenów z pump.fun do PumpSwap
// w real-time używając Yellowstone gRPC (Chainstack).
//
// Phase 1: Wykrywanie migracji (ten plik)
// Phase 2: Analiza / filtrowanie tokenów
// Phase 3: Wykonanie transakcji (buy/sell)
// Phase 4: Monitorowanie pozycji
// Phase 5: Risk management
//
// Uruchomienie:
//   cargo run              (debug mode, verbose logs)
//   cargo run --release    (production mode)
//
// ═══════════════════════════════════════════════════════════════

mod analyzer;
mod config;
mod executor;
mod listener;
mod monitor;
mod risk;

use crate::listener::decoder::MigrationEvent;
use anyhow::{Context, Result};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::sync::Semaphore;
use tokio::sync::TryAcquireError;

const SPL_TOKEN_PROGRAM_ID: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const SPL_TOKEN_2022_PROGRAM_ID: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
const WSOL_MINT: &str = "So11111111111111111111111111111111111111112";

#[derive(Debug, Clone)]
struct WalletTokenBalance {
    mint: String,
    amount: u64,
    decimals: u32,
    ui_amount: f64,
}

#[tokio::main]
async fn main() -> Result<()> {
    // ── Inicjalizacja loggera ──
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("solana_sniper_bot=info")),
        )
        .with_target(false)
        .init();

    // ── Banner ──
    tracing::info!("═══════════════════════════════════════");
    tracing::info!("  SOLANA SNIPER BOT v1.0.0 — LIVE     ");
    tracing::info!("  Filters + Momentum + Executor        ");
    tracing::info!("═══════════════════════════════════════");

    let liquidate_all_mode = std::env::args().any(|arg| arg == "--liquidate-all");

    // ── Ładujemy konfigurację z .env ──
    let config = config::Config::load()?;
    config.print_summary();
    risk::print_risk_summary(&config);

    // ── Inicjalizacja Executora (wallet + Jupiter) ──
    let exec = Arc::new(executor::Executor::new(config.clone())?);

    if liquidate_all_mode {
        tracing::warn!("🧹 LIQUIDATION MODE ENABLED (--liquidate-all)");
        liquidate_all_tokens_to_sol(&exec, &config).await?;
        tracing::info!("🧹 Liquidation mode finished.");
        return Ok(());
    }

    // ── Sprawdź saldo portfela ──
    let min_balance = config.buy_amount_sol * 1.5; // potrzebujemy trochę na fees
    if !risk::check_wallet_balance(
        &exec.http,
        &config.chainstack_rpc_url,
        exec.wallet.pubkey(),
        min_balance,
    )
    .await
    {
        tracing::error!(
            "⛔ Za mało SOL w portfelu! Wymagane minimum: {:.4} SOL",
            min_balance
        );
        tracing::error!("   Doładuj portfel: {}", exec.wallet.pubkey());
        return Ok(());
    }

    // ── Kanał komunikacji: listener → (przyszły) analyzer ──
    let (event_tx, mut event_rx) = mpsc::channel::<MigrationEvent>(config.event_channel_capacity);

    // ── Task 1: gRPC Listener (Chainstack Yellowstone) ──
    let listener_config = config.clone();
    let listener_handle = tokio::spawn(async move {
        if let Err(e) = listener::grpc_stream::start_listener(&listener_config, event_tx).await {
            tracing::error!("Listener crashed: {e:#}");
        }
    });

    // ── Task 2: Analyzer + Executor ──
    let analyzer_config = config.clone();
    let exec_ref = Arc::clone(&exec);
    let event_handle = tokio::spawn(async move {
        let momentum_config = analyzer_config.clone();
        let analyzer = analyzer::Analyzer::new(analyzer_config);

        // ── BUY Log File — one stable file for full overnight analysis ──
        let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
        let docs_dir = format!("{}/Documents", home);
        let _ = std::fs::create_dir_all(&docs_dir);
        let log_filename = std::env::var("BUY_LOG_FILE_PATH")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| format!("{}/buy_log_live.txt", docs_dir));
        tracing::info!("📝 BUY log file: {}", log_filename);

        // Zapisz header
        if let Ok(mut f) = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .append(true)
            .open(&log_filename)
        {
            use std::io::Write;
            let _ = writeln!(f, "=== SOLANA SNIPER BOT — BUY LOG ===");
            let _ = writeln!(
                f,
                "Session started: {}",
                chrono::Local::now().format("%Y-%m-%d %H:%M:%S%.3f")
            );
            let _ = writeln!(f, "");
        }

        // ── RPC Health Check ──
        if !analyzer.health_check().await {
            tracing::error!("⛔ RPC health check failed — filtry nie będą działać poprawnie!");
            tracing::error!("   Bot będzie działał ale WSZYSTKIE tokeny będą skipowane.");
        }
        let mut migration_count: u64 = 0;
        let buy_count = Arc::new(AtomicU64::new(0));
        let mut candidate_count: u64 = 0;
        let mut skip_count: u64 = 0;
        let candidate_task_limit = Arc::new(Semaphore::new(
            (momentum_config.max_concurrent_positions * 8).max(8),
        ));
        let trade_session_limit = if momentum_config.strict_single_trade_mode {
            1usize
        } else {
            momentum_config.max_concurrent_positions.max(1)
        };
        let trade_session_gate = Arc::new(Semaphore::new(trade_session_limit));
        let mut seen_pool_cache: HashMap<String, std::time::Instant> = HashMap::new();
        let dedupe_window = std::time::Duration::from_secs(20 * 60);
        let mut last_dedupe_prune = std::time::Instant::now();

        tracing::info!("📥 Czekam na eventy migracji...");
        tracing::info!("🔬 Phase 2: Analyzer aktywny — filtry anty-rug włączone");
        tracing::info!(
            "⏱️  Momentum check: {}s delay | EARLY: {} from {}s (≥{:+.1}% x{}), DEADLINE: ≥{:+.1}%",
            momentum_config.momentum_delay_secs,
            momentum_config.momentum_enable_early_entry,
            momentum_config.momentum_early_min_age_secs,
            momentum_config.momentum_early_min_sol_change_pct,
            momentum_config.momentum_early_min_consecutive,
            momentum_config.momentum_deadline_min_sol_change_pct,
        );
        tracing::info!(
            "🔒 Trade session gate: {} active lifecycle(s) at once",
            trade_session_limit
        );

        while let Some(event) = event_rx.recv().await {
            migration_count += 1;

            if last_dedupe_prune.elapsed() >= std::time::Duration::from_secs(60) {
                let now = std::time::Instant::now();
                seen_pool_cache.retain(|_, seen_at| now.duration_since(*seen_at) <= dedupe_window);
                last_dedupe_prune = now;
            }

            if let Some(seen_at) = seen_pool_cache.get(&event.pool_address) {
                if seen_at.elapsed() <= dedupe_window {
                    skip_count += 1;
                    tracing::info!(
                        "⏭️  SKIP #{} | {} | duplicate migration event for pool {}",
                        skip_count,
                        &event.base_mint[..16],
                        &event.pool_address[..12.min(event.pool_address.len())]
                    );
                    append_buy_log_line(
                        Some(log_filename.as_str()),
                        &format!(
                            "⏭️ SKIP #{} | {} | duplicate migration for pool {}",
                            skip_count,
                            &event.base_mint[..16.min(event.base_mint.len())],
                            &event.pool_address[..12.min(event.pool_address.len())]
                        ),
                    );
                    tracing::info!(
                        "📈 Stats: {} migracji | {} candidates | {} confirmed buy | {} skip",
                        migration_count,
                        candidate_count,
                        buy_count.load(Ordering::SeqCst),
                        skip_count,
                    );
                    tracing::info!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
                    continue;
                }
            }
            seen_pool_cache.insert(event.pool_address.clone(), std::time::Instant::now());

            tracing::info!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
            tracing::info!(
                "🚀 MIGRACJA #{} [{}]",
                migration_count,
                if event.is_cpi {
                    "CPI/pump.fun"
                } else {
                    "top-level/manual"
                },
            );
            tracing::info!("   Token:   {}", event.base_mint);
            tracing::info!("   Pool:    {}", event.pool_address);
            tracing::info!("   Slot:    {}", event.slot);
            if let Some(lamports) = event.initial_quote_lamports {
                tracing::info!("   Liq:     {:.2} SOL", lamports as f64 / 1_000_000_000.0);
            }
            tracing::info!("   Solscan: https://solscan.io/token/{}", event.base_mint);

            // ═══ PHASE 2: ANALIZA FILTRÓW ═══
            match analyzer.analyze(&event).await {
                Ok(analysis) => {
                    match analysis.decision {
                        analyzer::FilterResult::Buy => {
                            candidate_count += 1;
                            tracing::info!(
                                "🔍 CANDIDATE #{candidate_count} | {} | {} — momentum window {}s (EARLY: {} from {}s, DEADLINE: ≥{:+.1}%)",
                                &event.base_mint[..16],
                                analysis.reason,
                                momentum_config.momentum_delay_secs,
                                momentum_config.momentum_enable_early_entry,
                                momentum_config.momentum_early_min_age_secs,
                                momentum_config.momentum_deadline_min_sol_change_pct,
                            );
                            append_buy_log_line(
                                Some(log_filename.as_str()),
                                &format!(
                                    "🔍 CANDIDATE #{} | {} | {} — momentum window {}s (EARLY: {} from {}s, DEADLINE: ≥{:+.1}%)",
                                    candidate_count,
                                    &event.base_mint[..16.min(event.base_mint.len())],
                                    analysis.reason,
                                    momentum_config.momentum_delay_secs,
                                    momentum_config.momentum_enable_early_entry,
                                    momentum_config.momentum_early_min_age_secs,
                                    momentum_config.momentum_deadline_min_sol_change_pct
                                ),
                            );

                            // ── Spawn momentum check + executor (nie blokuje event loop) ──
                            let http = analyzer.http_client().clone();
                            let rpc_url = momentum_config.chainstack_rpc_url.clone();
                            let mint = event.base_mint.clone();
                            let pool = event.pool_address.clone();
                            let creator = event.creator.clone();
                            let slot = event.slot;
                            let sig = event.signature.clone();
                            let initial_lamports = event.initial_quote_lamports.unwrap_or(0);
                            let initial_sol = initial_lamports as f64 / 1_000_000_000.0;
                            let quote_account = event.pool_quote_token_account.clone();
                            let top1 = analysis.top1_holder_pct;
                            let top5 = analysis.top5_holders_pct;
                            let has_mint = analysis.has_mint_authority;
                            let has_freeze = analysis.has_freeze_authority;
                            let analysis_ms = analysis.analysis_time_ms;
                            let filter_reason = analysis.reason.clone();
                            let log_file = log_filename.clone();
                            let buy_cnt = Arc::clone(&buy_count);
                            let m_cfg = momentum_config.clone();
                            let cand_num = candidate_count;
                            let event_clone = event.clone();
                            let exec_clone = Arc::clone(&exec_ref);
                            let task_limit = Arc::clone(&candidate_task_limit);
                            let trade_gate = Arc::clone(&trade_session_gate);

                            tokio::spawn(async move {
                                let permit = match task_limit.acquire_owned().await {
                                    Ok(permit) => permit,
                                    Err(_) => {
                                        tracing::warn!("Candidate task limiter closed");
                                        return;
                                    }
                                };
                                let _permit = permit;

                                let (momentum_tx, mut momentum_rx) =
                                    mpsc::channel(m_cfg.momentum_stream_channel_capacity.max(8));
                                let mut momentum_stream_handle: Option<
                                    tokio::task::JoinHandle<()>,
                                > = None;
                                let mut stream_open = m_cfg.ws_account_streams_enabled
                                    && !m_cfg.helius_wss_url.trim().is_empty();
                                if stream_open {
                                    let momentum_wss_url = m_cfg.helius_wss_url.clone();
                                    let momentum_quote_account = quote_account.clone();
                                    momentum_stream_handle = Some(tokio::spawn(async move {
                                        if let Err(error) =
                                            crate::executor::signature_ws::start_account_stream(
                                                &momentum_wss_url,
                                                &momentum_quote_account,
                                                momentum_tx,
                                            )
                                            .await
                                        {
                                            tracing::debug!("Momentum stream error: {error:#}");
                                        }
                                    }));
                                }

                                let momentum_started_at = tokio::time::Instant::now();
                                let deadline = momentum_started_at
                                    + tokio::time::Duration::from_secs(m_cfg.momentum_delay_secs);
                                let mut current_lamports = initial_lamports;
                                let mut last_slot = 0u64;
                                let mut stream_closed_early = false;
                                let mut got_stream_update = false;
                                let mut momentum_ok = false;
                                let mut momentum_triggered_early = false;
                                let early_enabled = m_cfg.momentum_enable_early_entry;
                                let early_min_age_secs =
                                    m_cfg.momentum_early_min_age_secs.min(m_cfg.momentum_delay_secs);
                                let early_threshold = m_cfg.momentum_early_min_sol_change_pct;
                                let early_min_consecutive = m_cfg.momentum_early_min_consecutive.max(1);
                                let deadline_threshold = m_cfg.momentum_deadline_min_sol_change_pct;
                                let mut early_consecutive_hits: u32 = 0;
                                let check_interval_ms = m_cfg.momentum_check_interval_ms.max(200);
                                let stale_refresh_ms = m_cfg
                                    .momentum_rpc_refresh_stale_ms
                                    .max(check_interval_ms.saturating_mul(2));
                                let mut checkpoint = tokio::time::interval(
                                    tokio::time::Duration::from_millis(check_interval_ms),
                                );
                                checkpoint.set_missed_tick_behavior(
                                    tokio::time::MissedTickBehavior::Skip,
                                );
                                checkpoint.tick().await;
                                let mut last_observed_update = tokio::time::Instant::now();

                                let calc_change_pct = |lamports: u64| -> f64 {
                                    let current_sol = lamports as f64 / 1_000_000_000.0;
                                    if initial_sol > 0.0 {
                                        ((current_sol / initial_sol) - 1.0) * 100.0
                                    } else {
                                        0.0
                                    }
                                };

                                let mut maybe_trigger_early = |change_pct: f64| -> bool {
                                    if !early_enabled {
                                        return false;
                                    }
                                    if momentum_started_at.elapsed().as_secs() < early_min_age_secs {
                                        return false;
                                    }
                                    if change_pct >= early_threshold {
                                        early_consecutive_hits =
                                            early_consecutive_hits.saturating_add(1);
                                    } else {
                                        early_consecutive_hits = 0;
                                    }
                                    early_consecutive_hits >= early_min_consecutive
                                };

                                loop {
                                    tokio::select! {
                                        _ = tokio::time::sleep_until(deadline) => {
                                            break;
                                        }
                                        maybe_update = momentum_rx.recv(), if stream_open => {
                                            match maybe_update {
                                                Some(update) => {
                                                    if update.slot >= last_slot && update.lamports > 0 {
                                                        got_stream_update = true;
                                                        last_slot = update.slot;
                                                        current_lamports = update.lamports;
                                                        last_observed_update = tokio::time::Instant::now();

                                                        let change_pct = calc_change_pct(current_lamports);
                                                        if maybe_trigger_early(change_pct) {
                                                            momentum_ok = true;
                                                            momentum_triggered_early = true;
                                                            break;
                                                        }
                                                    }
                                                }
                                                None => {
                                                    stream_open = false;
                                                    stream_closed_early = true;
                                                    tracing::warn!(
                                                        "⚠️ Momentum stream closed before {}s window for {}... — continuing 1s checks and final decision at deadline",
                                                        m_cfg.momentum_delay_secs,
                                                        &mint[..12.min(mint.len())]
                                                    );
                                                }
                                            }
                                        }
                                        _ = checkpoint.tick() => {
                                            let stream_stale = last_observed_update.elapsed()
                                                >= tokio::time::Duration::from_millis(stale_refresh_ms);
                                            let mut refreshed_from_rpc = false;

                                            if !stream_open || stream_stale {
                                                if let Some(rpc_lamports) = fetch_quote_balance_retry(
                                                    &http,
                                                    &rpc_url,
                                                    &quote_account,
                                                    1,
                                                    80,
                                                )
                                                .await
                                                {
                                                    current_lamports = rpc_lamports;
                                                    last_observed_update = tokio::time::Instant::now();
                                                    refreshed_from_rpc = true;
                                                }
                                            }

                                            if current_lamports > 0 && refreshed_from_rpc {
                                                let change_pct = calc_change_pct(current_lamports);
                                                if maybe_trigger_early(change_pct) {
                                                    momentum_ok = true;
                                                    momentum_triggered_early = true;
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                }

                                if let Some(handle) = momentum_stream_handle {
                                    handle.abort();
                                    let _ = handle.await;
                                }

                                if !momentum_ok {
                                    // Final decision at deadline; never skip early on temporary drawdown.
                                    if current_lamports == 0
                                        || stream_closed_early
                                        || !got_stream_update
                                    {
                                        if let Some(rpc_lamports) = fetch_quote_balance_retry(
                                            &http,
                                            &rpc_url,
                                            &quote_account,
                                            3,
                                            120,
                                        )
                                        .await
                                        {
                                            current_lamports = rpc_lamports;
                                        }
                                    }

                                    if current_lamports == 0 {
                                        tracing::info!(
                                            "⏭️  SKIP (RPC no data) #{cand_num} | {}",
                                            &mint[..16],
                                        );
                                        append_buy_log_line(
                                            Some(log_file.as_str()),
                                            &format!(
                                                "⏭️ SKIP (RPC no data) #{} | {}",
                                                cand_num,
                                                &mint[..16.min(mint.len())]
                                            ),
                                        );
                                        return;
                                    }

                                    let final_change_pct = calc_change_pct(current_lamports);
                                    momentum_ok = final_change_pct >= deadline_threshold;
                                    if !momentum_ok {
                                        let current_sol = current_lamports as f64 / 1_000_000_000.0;
                                        tracing::info!(
                                            "⏭️  SKIP (NO MOMENTUM after {}s) #{cand_num} | {} | pool SOL: {:.2} → {:.2} ({:+.1}%) need ≥{:+.1}%",
                                            m_cfg.momentum_delay_secs,
                                            &mint[..16],
                                            initial_sol,
                                            current_sol,
                                            final_change_pct,
                                            deadline_threshold,
                                        );
                                        append_buy_log_line(
                                            Some(log_file.as_str()),
                                            &format!(
                                                "⏭️ SKIP (NO MOMENTUM after {}s) #{} | {} | pool SOL: {:.2} → {:.2} ({:+.1}%) need ≥{:+.1}%",
                                                m_cfg.momentum_delay_secs,
                                                cand_num,
                                                &mint[..16.min(mint.len())],
                                                initial_sol,
                                                current_sol,
                                                final_change_pct,
                                                deadline_threshold,
                                            ),
                                        );
                                        return;
                                    }
                                }

                                let current_sol = current_lamports as f64 / 1_000_000_000.0;
                                let sol_change_pct = calc_change_pct(current_lamports);
                                let waited_secs = momentum_started_at
                                    .elapsed()
                                    .as_secs()
                                    .min(m_cfg.momentum_delay_secs);
                                let trigger_mode = if momentum_triggered_early {
                                    "EARLY"
                                } else {
                                    "DEADLINE"
                                };

                                let _trade_session_permit = match trade_gate.try_acquire_owned() {
                                    Ok(permit) => permit,
                                    Err(TryAcquireError::NoPermits) => {
                                        tracing::info!(
                                            "⏭️  SKIP (ACTIVE TRADE) #{cand_num} | {} | another trade lifecycle is running",
                                            &mint[..16]
                                        );
                                        append_buy_log_line(
                                            Some(log_file.as_str()),
                                            &format!(
                                                "⏭️ SKIP (ACTIVE TRADE) #{} | {} | another lifecycle running",
                                                cand_num,
                                                &mint[..16.min(mint.len())]
                                            ),
                                        );
                                        return;
                                    }
                                    Err(TryAcquireError::Closed) => {
                                        tracing::warn!(
                                            "Trade session gate closed — skipping candidate #{cand_num}"
                                        );
                                        append_buy_log_line(
                                            Some(log_file.as_str()),
                                            &format!(
                                                "⚠️ SKIP | trade session gate closed for candidate #{} ({})",
                                                cand_num,
                                                &mint[..16.min(mint.len())]
                                            ),
                                        );
                                        return;
                                    }
                                };

                                // ═══ MOMENTUM CONFIRMED — EXECUTING TRADE! ═══
                                let num = buy_cnt.fetch_add(1, Ordering::SeqCst) + 1;

                                tracing::info!(
                                    "💰 BUY #{num} (from CANDIDATE #{cand_num}, MOMENTUM {} ✅) | {} | pool SOL: {:.2} → {:.2} ({:+.1}%) after {}s",
                                    trigger_mode,
                                    &mint[..16],
                                    initial_sol,
                                    current_sol,
                                    sol_change_pct,
                                    waited_secs,
                                );
                                append_buy_log_line(
                                    Some(log_file.as_str()),
                                    &format!(
                                        "💰 BUY #{} (from CANDIDATE #{}, MOMENTUM {} ✅) | {} | pool SOL: {:.2} → {:.2} ({:+.1}%) after {}s",
                                        num,
                                        cand_num,
                                        trigger_mode,
                                        &mint[..16.min(mint.len())],
                                        initial_sol,
                                        current_sol,
                                        sol_change_pct,
                                        waited_secs
                                    ),
                                );
                                tracing::info!(
                                    "🔒 TRADE SESSION START | BUY #{num} | CANDIDATE #{cand_num} | {}",
                                    &mint[..16]
                                );

                                // ── Zapis do BUY log file ──
                                if let Ok(mut f) = std::fs::OpenOptions::new()
                                    .create(true)
                                    .append(true)
                                    .open(&log_file)
                                {
                                    use std::io::Write;
                                    let _ = writeln!(
                                        f,
                                        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
                                    );
                                    let _ = writeln!(f, "💰 BUY #{}", num);
                                    let _ = writeln!(f, "Candidate:#{}", cand_num);
                                    let _ = writeln!(
                                        f,
                                        "Time:     {}",
                                        chrono::Local::now().format("%Y-%m-%d %H:%M:%S%.3f")
                                    );
                                    let _ = writeln!(f, "Token:    {}", mint);
                                    let _ = writeln!(f, "Pool:     {}", pool);
                                    let _ = writeln!(f, "Slot:     {}", slot);
                                    let _ = writeln!(f, "Creator:  {}", creator);
                                    let _ = writeln!(f, "Liq:      {:.2} SOL", initial_sol);
                                    let _ = writeln!(f, "Top1:     {:.1}%", top1);
                                    let _ = writeln!(f, "Top5:     {:.1}%", top5);
                                    let _ = writeln!(
                                        f,
                                        "Auth:     mint={} freeze={}",
                                        if has_mint {
                                            "ACTIVE⚠️"
                                        } else {
                                            "revoked✅"
                                        },
                                        if has_freeze {
                                            "ACTIVE⚠️"
                                        } else {
                                            "revoked✅"
                                        },
                                    );
                                    let _ = writeln!(f, "Analysis: {}ms", analysis_ms);
                                    let _ = writeln!(f, "Filter:   {}", filter_reason);
                                    let _ = writeln!(
                                        f,
                                        "── Momentum (trigger: {}, after {}s) ──",
                                        trigger_mode, waited_secs
                                    );
                                    let _ = writeln!(
                                        f,
                                        "Pool SOL: {:.2} → {:.2} ({:+.1}%)",
                                        initial_sol, current_sol, sol_change_pct
                                    );
                                    let _ =
                                        writeln!(f, "Solscan:  https://solscan.io/token/{}", mint);
                                    let _ = writeln!(
                                        f,
                                        "DexScr:   https://dexscreener.com/solana/{}",
                                        pool.to_lowercase()
                                    );
                                    let _ = writeln!(f, "Sig:      {}", sig);
                                    let _ = writeln!(f, "");
                                }

                                // ═══ PHASE 3: EXECUTE TRADE ═══
                                // Open position (buy via Jupiter)
                                let position = match exec_clone.open_position(&event_clone).await {
                                    Ok(pos) => pos,
                                    Err(e) => {
                                        tracing::error!(
                                            "❌ BUY FAILED #{num} | {}: {e:#}",
                                            &mint[..12]
                                        );
                                        // Log failure
                                        if let Ok(mut f) =
                                            std::fs::OpenOptions::new().append(true).open(&log_file)
                                        {
                                            use std::io::Write;
                                            let _ = writeln!(f, "❌ BUY FAILED: {e}");
                                            let _ = writeln!(f, "");
                                        }
                                        tracing::info!(
                                            "🔓 TRADE SESSION END | BUY #{num} | {} | BUY FAILED",
                                            &mint[..16]
                                        );
                                        return;
                                    }
                                };

                                if let Ok(mut f) =
                                    std::fs::OpenOptions::new().append(true).open(&log_file)
                                {
                                    use std::io::Write;
                                    let _ = writeln!(f, "TradeID:  T{}", position.trade_id);
                                    let _ = writeln!(f, "Buy TX:   {}", position.buy_signature);
                                    let _ = writeln!(f, "");
                                }

                                // Monitor position (trailing stop / stop-loss)
                                // This blocks until position is closed
                                let pnl = match exec_clone
                                    .monitor_position(position, Some(log_file.clone()))
                                    .await
                                {
                                    Ok(pnl) => pnl,
                                    Err(e) => {
                                        tracing::error!(
                                            "❌ MONITOR/SELL ERROR #{num} | {}: {e:#}",
                                            &mint[..12]
                                        );
                                        tracing::info!(
                                            "🔓 TRADE SESSION END | BUY #{num} | {} | MONITOR ERROR",
                                            &mint[..16]
                                        );
                                        0.0
                                    }
                                };

                                // Log trade result
                                if let Ok(mut f) =
                                    std::fs::OpenOptions::new().append(true).open(&log_file)
                                {
                                    use std::io::Write;
                                    let emoji = if pnl >= 0.0 { "💚" } else { "🔴" };
                                    let _ = writeln!(f, "{} CLOSED: P&L {:+.4} SOL", emoji, pnl);
                                    let _ = writeln!(f, "");
                                }
                                tracing::info!(
                                    "🔓 TRADE SESSION END | BUY #{num} | {} | final P&L {:+.4} SOL",
                                    &mint[..16],
                                    pnl
                                );
                            });
                        }
                        analyzer::FilterResult::Skip => {
                            skip_count += 1;
                            tracing::info!(
                                "⏭️  SKIP #{skip_count} | {} | {}",
                                &event.base_mint[..16],
                                analysis.reason,
                            );
                        }
                    }

                    tracing::info!(
                        "📈 Stats: {} migracji | {} candidates | {} confirmed buy | {} skip",
                        migration_count,
                        candidate_count,
                        buy_count.load(Ordering::SeqCst),
                        skip_count,
                    );
                }
                Err(e) => {
                    tracing::error!("❌ Błąd analizy {}...: {e}", &event.base_mint[..12]);
                }
            }

            tracing::info!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        }
    });

    // ── Czekamy na zakończenie tasków ──
    tokio::select! {
        result = listener_handle => {
            tracing::error!("Listener zakończył działanie: {result:?}");
        }
        result = event_handle => {
            tracing::error!("Event handler zakończył działanie: {result:?}");
        }
        _ = tokio::signal::ctrl_c() => {
            tracing::info!("⛔ Ctrl+C — zamykam bota...");
        }
    }

    tracing::info!("Bot zatrzymany.");
    Ok(())
}

async fn fetch_quote_balance_retry(
    http: &reqwest::Client,
    rpc_url: &str,
    quote_account: &str,
    attempts: u32,
    base_delay_ms: u64,
) -> Option<u64> {
    let attempts = attempts.max(1);
    let mut delay_ms = base_delay_ms.max(40);

    for attempt in 1..=attempts {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTokenAccountBalance",
            "params": [quote_account]
        });

        let response = tokio::time::timeout(
            std::time::Duration::from_millis(900),
            http.post(rpc_url).json(&body).send(),
        )
        .await;

        if let Ok(Ok(resp)) = response {
            if let Ok(value) = resp.json::<serde_json::Value>().await {
                let lamports = value["result"]["value"]["amount"]
                    .as_str()
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or(0);
                if lamports > 0 {
                    return Some(lamports);
                }
            }
        }

        if attempt < attempts {
            let jitter_ms = retry_jitter_ms(attempt);
            tokio::time::sleep(std::time::Duration::from_millis(delay_ms + jitter_ms)).await;
            delay_ms = (delay_ms * 2).min(800);
        }
    }

    None
}

fn retry_jitter_ms(attempt: u32) -> u64 {
    let now_nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    (now_nanos.wrapping_add((attempt as u64) * 23)) % 90
}

fn append_buy_log_line(log_path: Option<&str>, line: &str) {
    let Some(path) = log_path else {
        return;
    };

    let now = chrono::Local::now().format("%Y-%m-%d %H:%M:%S%.3f");
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        use std::io::Write;
        let _ = writeln!(file, "{} | {}", now, line);
    }
}

async fn liquidate_all_tokens_to_sol(
    exec: &Arc<executor::Executor>,
    config: &config::Config,
) -> Result<()> {
    let mut sold_count: usize = 0;
    let mut failed_count: usize = 0;
    let mut total_out_lamports: u64 = 0;

    for pass in 1..=2 {
        let mut tokens = fetch_nonzero_wallet_tokens(
            &exec.http,
            &config.helius_staked_url,
            exec.wallet.pubkey(),
        )
        .await?;
        tokens.retain(|t| t.mint != WSOL_MINT && t.amount > 0);

        if tokens.is_empty() {
            if pass == 1 {
                tracing::info!("✅ Wallet already has no non-zero SPL token balances.");
            }
            break;
        }

        tokens.sort_by(|a, b| b.amount.cmp(&a.amount));
        tracing::info!(
            "🧹 Pass {pass}/2: {} token mints to liquidate",
            tokens.len()
        );

        for token in tokens {
            tracing::info!(
                "🧹 Selling mint {} | amount={} (~{})",
                token.mint,
                token.amount,
                format_token_amount(token.ui_amount, token.decimals),
            );

            match executor::swap::sell(
                &exec.http,
                &exec.wallet,
                &config.helius_staked_url,
                &config.helius_wss_url,
                &token.mint,
                token.amount,
                config.sell_slippage_bps,
                config.jito_tip_lamports,
                &config.jupiter_api_key,
                config.tx_status_grpc_timeout_ms,
                config.tx_status_poll_interval_ms,
                config.tx_status_timeout_secs,
            )
            .await
            {
                Ok(result) => {
                    sold_count += 1;
                    total_out_lamports = total_out_lamports.saturating_add(result.output_amount);
                    tracing::info!(
                        "✅ Sold {} | out={:.6} SOL | sig={}",
                        token.mint,
                        result.output_amount as f64 / 1e9,
                        result.tx_signature
                    );
                }
                Err(error) => {
                    failed_count += 1;
                    tracing::warn!("⚠️ Sell failed for {}: {error:#}", token.mint);
                }
            }
        }
    }

    let mut remaining =
        fetch_nonzero_wallet_tokens(&exec.http, &config.helius_staked_url, exec.wallet.pubkey())
            .await?;
    remaining.retain(|t| t.mint != WSOL_MINT && t.amount > 0);

    tracing::info!(
        "🧾 Liquidation summary: sold={} failed={} received~{:.6} SOL remaining_tokens={}",
        sold_count,
        failed_count,
        total_out_lamports as f64 / 1e9,
        remaining.len()
    );

    if !remaining.is_empty() {
        for token in remaining {
            tracing::warn!(
                "⚠️ Remaining token: mint={} amount={} (~{})",
                token.mint,
                token.amount,
                format_token_amount(token.ui_amount, token.decimals)
            );
        }
    }

    Ok(())
}

async fn fetch_nonzero_wallet_tokens(
    http: &reqwest::Client,
    rpc_url: &str,
    wallet_pubkey: &str,
) -> Result<Vec<WalletTokenBalance>> {
    let (token_res, token_2022_res) = tokio::join!(
        fetch_tokens_by_program(http, rpc_url, wallet_pubkey, SPL_TOKEN_PROGRAM_ID),
        fetch_tokens_by_program(http, rpc_url, wallet_pubkey, SPL_TOKEN_2022_PROGRAM_ID),
    );

    let mut all = token_res?;
    all.extend(token_2022_res?);
    all.retain(|t| t.amount > 0);
    Ok(all)
}

async fn fetch_tokens_by_program(
    http: &reqwest::Client,
    rpc_url: &str,
    wallet_pubkey: &str,
    token_program: &str,
) -> Result<Vec<WalletTokenBalance>> {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getTokenAccountsByOwner",
        "params": [
            wallet_pubkey,
            {"programId": token_program},
            {"encoding": "jsonParsed", "commitment": "confirmed"}
        ]
    });

    let response = tokio::time::timeout(
        std::time::Duration::from_secs(8),
        http.post(rpc_url).json(&body).send(),
    )
    .await
    .context("getTokenAccountsByOwner timeout")?
    .context("getTokenAccountsByOwner request failed")?;

    let value: serde_json::Value = response
        .json()
        .await
        .context("invalid JSON from getTokenAccountsByOwner")?;

    if let Some(err) = value.get("error") {
        return Err(anyhow::anyhow!(
            "getTokenAccountsByOwner error for {token_program}: {err}"
        ));
    }

    let mut grouped: HashMap<String, WalletTokenBalance> = HashMap::new();
    let accounts = value["result"]["value"]
        .as_array()
        .cloned()
        .unwrap_or_default();

    for account in accounts {
        let info = &account["account"]["data"]["parsed"]["info"];
        let mint = info["mint"].as_str().unwrap_or("").to_string();
        if mint.is_empty() {
            continue;
        }

        let token_amount = &info["tokenAmount"];
        let amount = token_amount["amount"]
            .as_str()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        if amount == 0 {
            continue;
        }

        let decimals = token_amount["decimals"].as_u64().unwrap_or(0) as u32;
        let ui_amount = token_amount["uiAmount"].as_f64().unwrap_or_else(|| {
            if decimals == 0 {
                amount as f64
            } else {
                amount as f64 / 10f64.powi(decimals as i32)
            }
        });

        grouped
            .entry(mint.clone())
            .and_modify(|row| {
                row.amount = row.amount.saturating_add(amount);
                row.ui_amount += ui_amount;
                row.decimals = row.decimals.max(decimals);
            })
            .or_insert(WalletTokenBalance {
                mint,
                amount,
                decimals,
                ui_amount,
            });
    }

    Ok(grouped.into_values().collect())
}

fn format_token_amount(ui_amount: f64, decimals: u32) -> String {
    if decimals == 0 {
        format!("{:.0}", ui_amount)
    } else if ui_amount >= 1000.0 {
        format!("{:.2}", ui_amount)
    } else {
        format!("{:.6}", ui_amount)
    }
}
