pub mod signature_ws;
pub mod swap;
pub mod wallet;

use crate::config::Config;
use crate::listener::decoder::MigrationEvent;
use anyhow::{bail, Result};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;

const STREAM_CHANNEL_CAPACITY: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PositionState {
    Opening = 0,
    Open = 1,
    Exiting = 2,
    Closed = 3,
}

impl PositionState {
    fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Opening,
            1 => Self::Open,
            2 => Self::Exiting,
            3 => Self::Closed,
            _ => Self::Closed,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct LiveExitQuote {
    change_pct: f64,
    token_amount: u64,
    out_lamports: u64,
    fetched_at: std::time::Instant,
}

/// Open position being monitored
#[derive(Debug, Clone)]
pub struct Position {
    pub trade_id: u64,
    pub token_mint: String,
    pub pool_address: String,
    pub pool_quote_account: String,
    pub pool_base_account: String,
    pub entry_sol: f64,
    pub token_amount: u64,
    pub entry_quote_reserve: u64,
    pub entry_base_reserve: u64,
    pub buy_signature: String,
    pub opened_at: std::time::Instant,
    state: Arc<AtomicU8>,
}

impl Position {
    fn current_state(&self) -> PositionState {
        PositionState::from_u8(self.state.load(Ordering::SeqCst))
    }

    fn transition(&self, from: PositionState, to: PositionState) -> bool {
        self.state
            .compare_exchange(from as u8, to as u8, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }

    fn force_set_state(&self, state: PositionState) {
        self.state.store(state as u8, Ordering::SeqCst);
    }
}

/// Executor handles the full trade lifecycle
pub struct Executor {
    pub wallet: wallet::Wallet,
    pub http: reqwest::Client,
    pub config: Config,
    pub open_positions: AtomicU64,
    pub next_trade_id: AtomicU64,
    pub daily_loss_lamports: AtomicU64,
    pub is_paused: AtomicBool,
}

impl Executor {
    pub fn new(config: Config) -> Result<Self> {
        let wallet = wallet::Wallet::load(&config.wallet_keypair_path)?;

        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()?;

        Ok(Executor {
            wallet,
            http,
            config,
            open_positions: AtomicU64::new(0),
            next_trade_id: AtomicU64::new(1),
            daily_loss_lamports: AtomicU64::new(0),
            is_paused: AtomicBool::new(false),
        })
    }

    /// Check if we can open a new position
    pub fn can_trade(&self) -> Result<(), String> {
        if self.is_paused.load(Ordering::SeqCst) {
            return Err("Bot is paused".into());
        }

        let open = self.open_positions.load(Ordering::SeqCst);
        if open >= self.config.max_concurrent_positions as u64 {
            return Err(format!(
                "Max positions reached: {open}/{}",
                self.config.max_concurrent_positions
            ));
        }

        let daily_loss = self.daily_loss_lamports.load(Ordering::SeqCst) as f64 / 1e9;
        if daily_loss >= self.config.daily_loss_limit_sol {
            return Err(format!(
                "Daily loss limit reached: {daily_loss:.3}/{:.3} SOL",
                self.config.daily_loss_limit_sol
            ));
        }

        Ok(())
    }

    /// Execute full BUY → get position
    pub async fn open_position(&self, event: &MigrationEvent) -> Result<Position> {
        if let Err(reason) = self.reserve_position_slot() {
            bail!("Cannot trade: {reason}");
        }

        let buy_result = swap::buy(
            &self.http,
            &self.wallet,
            &self.config.helius_staked_url,
            &self.config.helius_wss_url,
            &event.base_mint,
            self.config.buy_amount_sol,
            self.config.buy_slippage_bps,
            self.config.jito_tip_lamports,
            &self.config.jupiter_api_key,
            self.config.tx_status_grpc_timeout_ms,
            self.config.tx_status_poll_interval_ms,
            self.config.tx_status_timeout_secs,
        )
        .await;

        let buy_result = match buy_result {
            Ok(result) => result,
            Err(error) => {
                self.release_position_slot();
                return Err(error);
            }
        };

        let mut token_balance_source = "wallet".to_string();
        let token_balance = if let Some(balance_from_tx) = self
            .wait_for_buy_token_balance_from_tx(&buy_result.tx_signature, &event.base_mint)
            .await
        {
            token_balance_source = "tx-meta".to_string();
            balance_from_tx
        } else {
            let wallet_balance = self
                .wait_for_token_balance_with_budget(
                    self.wallet.pubkey(),
                    &event.base_mint,
                    0,
                    self.config.post_buy_balance_wait_ms.max(6_000),
                )
                .await;
            if wallet_balance > 0 {
                wallet_balance
            } else {
                token_balance_source = "quote-fallback".to_string();
                tracing::warn!(
                    "⚠️ BUY balance unresolved from tx+wallet for {}... — fallback to quoted outAmount {}",
                    &event.base_mint[..12.min(event.base_mint.len())],
                    buy_result.output_amount
                );
                buy_result.output_amount
            }
        };

        let (entry_quote, entry_base) = self
            .wait_for_pool_reserves(
                &event.pool_quote_token_account,
                &event.pool_base_token_account,
            )
            .await
            .unwrap_or((0, 0));

        let entry_quote = if entry_quote > 0 {
            entry_quote
        } else {
            event.initial_quote_lamports.unwrap_or(0)
        };

        let trade_id = self.next_trade_id.fetch_add(1, Ordering::SeqCst);
        let position = Position {
            trade_id,
            token_mint: event.base_mint.clone(),
            pool_address: event.pool_address.clone(),
            pool_quote_account: event.pool_quote_token_account.clone(),
            pool_base_account: event.pool_base_token_account.clone(),
            entry_sol: buy_result.input_amount as f64 / 1e9,
            token_amount: token_balance,
            entry_quote_reserve: entry_quote,
            entry_base_reserve: entry_base,
            buy_signature: buy_result.tx_signature,
            opened_at: std::time::Instant::now(),
            state: Arc::new(AtomicU8::new(PositionState::Opening as u8)),
        };
        position.force_set_state(PositionState::Open);

        tracing::info!(
            "📊 [T{}] Position opened: {} | {:.4} SOL → {} tokens ({}) | reserves Q={} B={}",
            position.trade_id,
            &position.token_mint[..12.min(position.token_mint.len())],
            position.entry_sol,
            position.token_amount,
            token_balance_source,
            entry_quote,
            entry_base,
        );

        Ok(position)
    }

    /// Close position — sell all tokens
    pub async fn close_position(&self, position: &Position, reason: &str) -> Result<f64> {
        let transitioned = position.transition(PositionState::Open, PositionState::Exiting)
            || position.transition(PositionState::Opening, PositionState::Exiting);
        if !transitioned {
            bail!(
                "Position is in {:?}, skip close request",
                position.current_state()
            );
        }

        let current_balance = self
            .wait_for_token_balance(
                self.wallet.pubkey(),
                &position.token_mint,
                position.token_amount,
            )
            .await;

        if position.token_amount > 0 && current_balance > 0 {
            let ratio = current_balance as f64 / position.token_amount as f64;
            if ratio < 0.90 {
                tracing::warn!(
                    "⚠️ [T{}] Token balance drift before sell: recorded={} live={} ({:.1}% of recorded)",
                    position.trade_id,
                    position.token_amount,
                    current_balance,
                    ratio * 100.0,
                );
            }
        }

        if current_balance == 0 {
            position.force_set_state(PositionState::Open);
            bail!(
                "No tokens to sell for {}",
                &position.token_mint[..12.min(position.token_mint.len())]
            );
        }

        tracing::info!(
            "🏷️ [T{}] CLOSING {} | reason={} | selling {} tokens",
            position.trade_id,
            &position.token_mint[..12.min(position.token_mint.len())],
            reason,
            current_balance,
        );

        let sell_result = swap::sell(
            &self.http,
            &self.wallet,
            &self.config.helius_staked_url,
            &self.config.helius_wss_url,
            &position.token_mint,
            current_balance,
            self.config.sell_slippage_bps,
            self.config.jito_tip_lamports,
            &self.config.jupiter_api_key,
            self.config.tx_status_grpc_timeout_ms,
            self.config.tx_status_poll_interval_ms,
            self.config.tx_status_timeout_secs,
        )
        .await;

        let sell_result = match sell_result {
            Ok(result) => result,
            Err(error) => {
                position.force_set_state(PositionState::Open);
                return Err(error);
            }
        };

        position.force_set_state(PositionState::Closed);
        self.release_position_slot();

        let received_sol = sell_result.output_amount as f64 / 1e9;
        let quoted_exit_sol = sell_result.quoted_output_amount as f64 / 1e9;
        let pnl = received_sol - position.entry_sol;
        let pnl_pct = (pnl / position.entry_sol) * 100.0;

        if pnl < 0.0 {
            let loss_lamports = (-pnl * 1e9) as u64;
            self.daily_loss_lamports
                .fetch_add(loss_lamports, Ordering::SeqCst);
        }

        let emoji = if pnl >= 0.0 { "💚" } else { "🔴" };
        tracing::info!(
            "{} [T{}] CLOSED {} | {reason} | {:.4} SOL → {:.4} SOL | P&L: {:+.4} SOL ({:+.1}%) | quote_exit={:.4} SOL | source={}",
            emoji,
            position.trade_id,
            &position.token_mint[..12.min(position.token_mint.len())],
            position.entry_sol,
            received_sol,
            pnl,
            pnl_pct,
            quoted_exit_sol,
            if sell_result.output_from_chain {
                "on-chain wallet delta"
            } else {
                "quote fallback"
            },
        );

        Ok(pnl)
    }

    /// Monitor position with event-driven streams on both AMM reserves.
    /// Exit logic is based on realizable sell output.
    pub async fn monitor_position(
        &self,
        position: Position,
        buy_log_file: Option<String>,
    ) -> Result<f64> {
        let mut peak_change: f64 = 0.0;
        let mut trailing_active = false;
        let max_hold = std::time::Duration::from_secs(self.config.max_hold_seconds);
        let mut last_log = std::time::Instant::now();
        let mut update_count: u64 = 0;
        let mut last_quote_slot = 0u64;
        let mut last_base_slot = 0u64;
        let mut monitored_token_amount = position.token_amount;
        let mut last_live_quote: Option<LiveExitQuote> = None;
        let mut last_wallet_refresh_at = std::time::Instant::now()
            .checked_sub(std::time::Duration::from_secs(3))
            .unwrap_or_else(std::time::Instant::now);
        let live_quote_interval =
            std::time::Duration::from_millis(self.config.monitor_live_quote_interval_ms.max(120));
        let live_quote_max_stale = std::time::Duration::from_millis(
            self.config
                .monitor_live_quote_max_stale_ms
                .max(self.config.monitor_live_quote_interval_ms.max(120)),
        );

        let mut quote_reserve = position.entry_quote_reserve;
        let mut base_reserve = position.entry_base_reserve;

        if quote_reserve == 0 || base_reserve == 0 {
            if let Ok((q, b)) = self
                .wait_for_pool_reserves(&position.pool_quote_account, &position.pool_base_account)
                .await
            {
                if q > 0 {
                    quote_reserve = q;
                }
                if b > 0 {
                    base_reserve = b;
                }
            }
        }

        if let Ok(Ok(balance)) = tokio::time::timeout(
            std::time::Duration::from_millis(self.config.monitor_rpc_timeout_ms.max(500)),
            swap::get_token_balance(
                &self.http,
                &self.config.helius_staked_url,
                self.wallet.pubkey(),
                &position.token_mint,
            ),
        )
        .await
        {
            if balance > 0 {
                if monitored_token_amount > 0 && balance != monitored_token_amount {
                    tracing::warn!(
                        "⚠️ [T{}] Token amount sync at monitor start: recorded={} live={}",
                        position.trade_id,
                        monitored_token_amount,
                        balance
                    );
                }
                monitored_token_amount = balance;
            }
        }

        tracing::info!(
            "👁️ [T{}] Monitoring {} | SL={:.0}% TP={:.0}% trail=tiered max_hold={}s",
            position.trade_id,
            &position.token_mint[..12.min(position.token_mint.len())],
            self.config.stop_loss_pct,
            self.config.take_profit_pct,
            self.config.max_hold_seconds,
        );

        let (reserve_tx, mut reserve_rx) = tokio::sync::mpsc::channel(STREAM_CHANNEL_CAPACITY);
        let mut reserve_stream_handle: Option<tokio::task::JoinHandle<()>> = None;
        let mut stream_mode =
            self.config.ws_account_streams_enabled && !self.config.helius_wss_url.trim().is_empty();
        if stream_mode {
            let monitor_wss_url = self.config.helius_wss_url.clone();
            let tracked_accounts = vec![
                position.pool_quote_account.clone(),
                position.pool_base_account.clone(),
            ];
            reserve_stream_handle = Some(tokio::spawn(async move {
                if let Err(error) = crate::executor::signature_ws::start_account_stream_multi(
                    &monitor_wss_url,
                    tracked_accounts,
                    reserve_tx,
                )
                .await
                {
                    tracing::warn!("📡 Reserve stream error: {error:#}");
                }
            }));
        } else {
            tracing::info!(
                "📡 [T{}] WS account streams disabled — monitor uses RPC mode",
                position.trade_id
            );
        }
        let mut stream_mode_warned = false;

        loop {
            if position.opened_at.elapsed() > max_hold {
                if let Some(handle) = reserve_stream_handle.take() {
                    abort_and_join(handle).await;
                }
                return self
                    .close_position_with_retries(&position, "MAX_HOLD_TIMEOUT")
                    .await;
            }

            let mut need_rpc_refresh = !stream_mode;

            // If stream task ended/failed, immediately degrade to RPC-only monitoring.
            if stream_mode && reserve_rx.is_closed() {
                stream_mode = false;
                need_rpc_refresh = true;
                if !stream_mode_warned {
                    tracing::warn!(
                        "📡 Reserve stream closed for {}... — switching monitor to RPC-only mode",
                        &position.token_mint[..12.min(position.token_mint.len())]
                    );
                    stream_mode_warned = true;
                }
                if let Some(handle) = reserve_stream_handle.take() {
                    abort_and_join(handle).await;
                }
            }

            if stream_mode {
                let maybe_update = tokio::time::timeout(
                    std::time::Duration::from_millis(self.config.monitor_no_update_timeout_ms),
                    reserve_rx.recv(),
                )
                .await;

                match maybe_update {
                    Ok(Some(update)) => {
                        if update.account == position.pool_quote_account {
                            if update.slot >= last_quote_slot && update.lamports > 0 {
                                last_quote_slot = update.slot;
                                quote_reserve = update.lamports;
                                update_count += 1;
                            }
                        } else if update.account == position.pool_base_account {
                            if update.slot >= last_base_slot && update.lamports > 0 {
                                last_base_slot = update.slot;
                                base_reserve = update.lamports;
                                update_count += 1;
                            }
                        }
                    }
                    Ok(None) => {
                        stream_mode = false;
                        need_rpc_refresh = true;
                        if !stream_mode_warned {
                            tracing::warn!(
                                "📡 Reserve stream ended for {}... — switching monitor to RPC-only mode",
                                &position.token_mint[..12.min(position.token_mint.len())]
                            );
                            stream_mode_warned = true;
                        }
                        if let Some(handle) = reserve_stream_handle.take() {
                            abort_and_join(handle).await;
                        }
                    }
                    Err(_) => {
                        need_rpc_refresh = true;
                    }
                }
            }

            if need_rpc_refresh {
                let fallback = tokio::time::timeout(
                    std::time::Duration::from_millis(self.config.monitor_rpc_timeout_ms),
                    swap::get_pool_reserves(
                        &self.http,
                        &self.config.chainstack_rpc_url,
                        &position.pool_quote_account,
                        &position.pool_base_account,
                    ),
                )
                .await;

                if let Ok(Ok((q, b))) = fallback {
                    if q > 0 {
                        quote_reserve = q;
                    }
                    if b > 0 {
                        base_reserve = b;
                    }
                    update_count += 1;
                } else {
                    continue;
                }
            }

            if last_wallet_refresh_at.elapsed() >= std::time::Duration::from_millis(1_200) {
                last_wallet_refresh_at = std::time::Instant::now();
                if let Ok(Ok(balance)) = tokio::time::timeout(
                    std::time::Duration::from_millis(self.config.monitor_rpc_timeout_ms.max(500)),
                    swap::get_token_balance(
                        &self.http,
                        &self.config.helius_staked_url,
                        self.wallet.pubkey(),
                        &position.token_mint,
                    ),
                )
                .await
                {
                    if balance > 0 && balance != monitored_token_amount {
                        tracing::info!(
                            "🔄 [T{}] Token amount update during monitor: {} → {}",
                            position.trade_id,
                            monitored_token_amount,
                            balance
                        );
                        monitored_token_amount = balance;
                    }
                }
            }

            let Some(exit_lamports) = self.estimate_realisable_exit_lamports(
                base_reserve,
                quote_reserve,
                monitored_token_amount,
            ) else {
                continue;
            };

            let exit_sol_estimate = exit_lamports as f64 / 1e9;
            if position.entry_sol <= 0.0 {
                continue;
            }
            let model_change_pct = ((exit_sol_estimate / position.entry_sol) - 1.0) * 100.0;
            let now = std::time::Instant::now();
            let live_age = last_live_quote.map(|q| now.duration_since(q.fetched_at));
            let live_is_fresh = live_age
                .map(|age| age <= live_quote_max_stale)
                .unwrap_or(false);
            let refresh_due = live_age
                .map(|age| age >= live_quote_interval)
                .unwrap_or(true);

            let should_refresh_live_quote = refresh_due
                && (last_live_quote.is_none()
                    || trailing_active
                    || !live_is_fresh
                    || model_change_pct >= (self.config.take_profit_pct * 0.85)
                    || model_change_pct <= -(self.config.stop_loss_pct * 0.6));

            if should_refresh_live_quote {
                if let Some(live) = self
                    .fetch_live_exit_quote(&position, monitored_token_amount)
                    .await
                {
                    monitored_token_amount = live.token_amount;
                    last_live_quote = Some(live);
                }
            }

            let now = std::time::Instant::now();
            let live_fresh_quote = last_live_quote
                .filter(|q| now.duration_since(q.fetched_at) <= live_quote_max_stale);
            let live_change_pct = live_fresh_quote.map(|q| q.change_pct);
            let live_out_sol = live_fresh_quote.map(|q| q.out_lamports as f64 / 1e9);
            let live_age_ms =
                live_fresh_quote.map(|q| now.duration_since(q.fetched_at).as_millis());
            let effective_change_pct = live_change_pct.unwrap_or(model_change_pct);

            if effective_change_pct > peak_change {
                peak_change = effective_change_pct;
            }

            if peak_change >= self.config.take_profit_pct {
                trailing_active = true;
            }

            if last_log.elapsed().as_secs() >= 8 {
                let trail_str = if trailing_active {
                    let exit_level = crate::monitor::trailing_stop_level(peak_change);
                    format!("TRAIL {:.0}%→exit@{:.0}%", peak_change, exit_level)
                } else {
                    "waiting".to_string()
                };
                let pct_source = if live_change_pct.is_some() {
                    "live"
                } else {
                    "model-fallback"
                };
                let live_pct_for_log = live_change_pct
                    .map(|v| format!("{:+.1}%", v))
                    .unwrap_or_else(|| "n/a".to_string());
                let live_exit_for_log = live_out_sol
                    .map(|v| format!("{:.4}", v))
                    .unwrap_or_else(|| "n/a".to_string());
                let live_age_for_log = live_age_ms
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "-".to_string());

                let monitor_line = format!(
                    "📈 [T{}] {} | model_exit={:.4} SOL ({:+.1}%) | live_exit={} SOL ({}) age={}ms | use={} {:+.1}% (peak {:+.1}%) | {}s | {} | reserves(Q={},B={}) | #{}",
                    position.trade_id,
                    &position.token_mint[..12.min(position.token_mint.len())],
                    exit_sol_estimate,
                    model_change_pct,
                    live_exit_for_log,
                    live_pct_for_log,
                    live_age_for_log,
                    pct_source,
                    effective_change_pct,
                    peak_change,
                    position.opened_at.elapsed().as_secs(),
                    trail_str,
                    quote_reserve,
                    base_reserve,
                    update_count,
                );
                tracing::info!("{monitor_line}");
                append_monitor_log_line(buy_log_file.as_deref(), &monitor_line);
                last_log = std::time::Instant::now();
            }

            if effective_change_pct <= -self.config.stop_loss_pct {
                let mut exit_change_for_reason = effective_change_pct;
                let mut reason_source = if live_change_pct.is_some() {
                    "live"
                } else {
                    "model-fallback"
                };
                if let Some(live) = self
                    .fetch_live_exit_quote(&position, monitored_token_amount)
                    .await
                {
                    monitored_token_amount = live.token_amount;
                    last_live_quote = Some(live);

                    let live_change_pct = live.change_pct;
                    if live_change_pct > -self.config.stop_loss_pct {
                        tracing::info!(
                            "🛡️ [T{}] STOP_LOSS cancelled by live quote: model={:+.1}% quote={:+.1}%",
                            position.trade_id,
                            model_change_pct,
                            live_change_pct
                        );
                        continue;
                    }
                    exit_change_for_reason = live_change_pct;
                    reason_source = "live";
                } else if let Some(live) = live_fresh_quote {
                    if live.change_pct > -self.config.stop_loss_pct {
                        tracing::info!(
                            "🛡️ [T{}] STOP_LOSS cancelled by cached live quote: model={:+.1}% quote={:+.1}%",
                            position.trade_id,
                            model_change_pct,
                            live.change_pct
                        );
                        continue;
                    }
                    exit_change_for_reason = live.change_pct;
                    reason_source = "live-cached";
                }

                if let Some(handle) = reserve_stream_handle.take() {
                    abort_and_join(handle).await;
                }
                return self
                    .close_position_with_retries(
                        &position,
                        &format!(
                            "STOP_LOSS ({:+.1}% source={})",
                            exit_change_for_reason, reason_source
                        ),
                    )
                    .await;
            }

            if trailing_active {
                let trail_exit_pct = crate::monitor::trailing_stop_level(peak_change);
                if effective_change_pct <= trail_exit_pct {
                    let mut trigger_now_pct = effective_change_pct;
                    let mut trigger_source = if live_change_pct.is_some() {
                        "live"
                    } else {
                        "model-fallback"
                    };
                    if let Some(live) = self
                        .fetch_live_exit_quote(&position, monitored_token_amount)
                        .await
                    {
                        monitored_token_amount = live.token_amount;
                        last_live_quote = Some(live);

                        let live_change_pct = live.change_pct;
                        if live_change_pct > trail_exit_pct {
                            tracing::info!(
                                "🛡️ [T{}] TRAILING_STOP cancelled by live quote: model={:+.1}% quote={:+.1}% exit@{:+.1}%",
                                position.trade_id,
                                model_change_pct,
                                live_change_pct,
                                trail_exit_pct
                            );
                            continue;
                        }
                        trigger_now_pct = live_change_pct;
                        trigger_source = "live";
                    } else if let Some(live) = live_fresh_quote {
                        if live.change_pct > trail_exit_pct {
                            tracing::info!(
                                "🛡️ [T{}] TRAILING_STOP cancelled by cached live quote: model={:+.1}% quote={:+.1}% exit@{:+.1}%",
                                position.trade_id,
                                model_change_pct,
                                live.change_pct,
                                trail_exit_pct
                            );
                            continue;
                        }
                        trigger_now_pct = live.change_pct;
                        trigger_source = "live-cached";
                    }

                    if let Some(handle) = reserve_stream_handle.take() {
                        abort_and_join(handle).await;
                    }
                    return self
                        .close_position_with_retries(
                            &position,
                            &format!(
                                "TRAILING_STOP (peak={:+.1}% trail_exit={:+.1}% now={:+.1}% source={})",
                                peak_change, trail_exit_pct, trigger_now_pct, trigger_source
                            ),
                        )
                        .await;
                }
            }
        }
    }

    fn estimate_realisable_exit_lamports(
        &self,
        base_reserve: u64,
        quote_reserve: u64,
        token_amount: u64,
    ) -> Option<u64> {
        if base_reserve == 0 || quote_reserve == 0 || token_amount == 0 {
            return None;
        }

        let base_reserve = base_reserve as u128;
        let quote_reserve = quote_reserve as u128;
        let token_in = token_amount as u128;

        let fee_bps = self.config.pool_fee_bps.min(9_900) as u128;

        let effective_in = token_in.saturating_mul(10_000 - fee_bps) / 10_000;
        if effective_in == 0 {
            return None;
        }

        // Constant-product output: y_out = (Y * dx) / (X + dx)
        let out_quote = quote_reserve.saturating_mul(effective_in) / (base_reserve + effective_in);
        Some(out_quote.min(u64::MAX as u128) as u64)
    }

    async fn fetch_live_exit_quote(
        &self,
        position: &Position,
        token_amount_hint: u64,
    ) -> Option<LiveExitQuote> {
        if position.entry_sol <= 0.0 {
            return None;
        }

        let token_amount = token_amount_hint;
        if token_amount == 0 {
            return None;
        }

        let quote = tokio::time::timeout(
            std::time::Duration::from_millis(self.config.monitor_rpc_timeout_ms.max(500)),
            swap::get_quote(
                &self.http,
                &position.token_mint,
                "So11111111111111111111111111111111111111112",
                token_amount,
                self.config.sell_slippage_bps,
                &self.config.jupiter_api_key,
            ),
        )
        .await
        .ok()?
        .ok()?;

        let out_lamports = quote
            .get("outAmount")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<u64>().ok())?;

        let out_sol = out_lamports as f64 / 1e9;
        Some(LiveExitQuote {
            change_pct: ((out_sol / position.entry_sol) - 1.0) * 100.0,
            token_amount,
            out_lamports,
            fetched_at: std::time::Instant::now(),
        })
    }

    async fn close_position_with_retries(&self, position: &Position, reason: &str) -> Result<f64> {
        let attempts = self.config.close_retry_attempts.max(1);
        let mut delay_ms = self.config.close_retry_base_delay_ms.max(40);
        let mut last_error: Option<anyhow::Error> = None;

        for attempt in 1..=attempts {
            match self.close_position(position, reason).await {
                Ok(pnl) => return Ok(pnl),
                Err(error) => {
                    if attempt == attempts {
                        self.is_paused.store(true, Ordering::SeqCst);
                        tracing::error!(
                            "⛔ [T{}] close_position exhausted retries — bot paused for safety. Token {}...",
                            position.trade_id,
                            &position.token_mint[..12.min(position.token_mint.len())]
                        );
                        return Err(error);
                    }
                    tracing::warn!(
                        "⚠️ [T{}] close_position failed (attempt {attempt}/{attempts}) {}...: {error:#}",
                        position.trade_id,
                        &position.token_mint[..12.min(position.token_mint.len())]
                    );
                    last_error = Some(error);
                    let jitter_ms = retry_jitter_ms(attempt);
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms + jitter_ms))
                        .await;
                    delay_ms = (delay_ms * 2).min(1_000);
                }
            }
        }

        self.is_paused.store(true, Ordering::SeqCst);
        Err(last_error.unwrap_or_else(|| anyhow::anyhow!("close_position failed unexpectedly")))
    }

    async fn wait_for_buy_token_balance_from_tx(
        &self,
        buy_signature: &str,
        token_mint: &str,
    ) -> Option<u64> {
        let deadline = std::time::Instant::now()
            + std::time::Duration::from_millis(self.config.post_buy_balance_wait_ms.max(6_000));
        let mut attempt = 0u32;

        loop {
            attempt += 1;
            for (label, rpc_url) in [
                ("helius", self.config.helius_staked_url.as_str()),
                ("chainstack", self.config.chainstack_rpc_url.as_str()),
            ] {
                match tokio::time::timeout(
                    std::time::Duration::from_millis(self.config.monitor_rpc_timeout_ms.max(700)),
                    swap::get_wallet_post_balance_from_tx(
                        &self.http,
                        rpc_url,
                        buy_signature,
                        self.wallet.pubkey(),
                        token_mint,
                    ),
                )
                .await
                {
                    Ok(Ok(Some(amount))) if amount > 0 => return Some(amount),
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => {
                        tracing::debug!(
                            "wait_for_buy_token_balance_from_tx {label} {}... attempt {attempt}: {error:#}",
                            &token_mint[..12.min(token_mint.len())]
                        );
                    }
                    Err(_) => {}
                }
            }

            if std::time::Instant::now() >= deadline {
                break;
            }

            let jitter_ms = retry_jitter_ms(attempt);
            tokio::time::sleep(std::time::Duration::from_millis(
                self.config.post_buy_balance_poll_ms + jitter_ms,
            ))
            .await;
        }

        None
    }

    async fn wait_for_token_balance(
        &self,
        wallet_pubkey: &str,
        token_mint: &str,
        fallback: u64,
    ) -> u64 {
        self.wait_for_token_balance_with_budget(
            wallet_pubkey,
            token_mint,
            fallback,
            self.config.post_buy_balance_wait_ms,
        )
        .await
    }

    async fn wait_for_token_balance_with_budget(
        &self,
        wallet_pubkey: &str,
        token_mint: &str,
        fallback: u64,
        wait_ms: u64,
    ) -> u64 {
        let deadline =
            std::time::Instant::now() + std::time::Duration::from_millis(wait_ms.max(800));
        let mut attempt = 0u32;

        loop {
            attempt += 1;
            if let Ok(balance) = swap::get_token_balance(
                &self.http,
                &self.config.helius_staked_url,
                wallet_pubkey,
                token_mint,
            )
            .await
            {
                if balance > 0 {
                    return balance;
                }
            }

            if std::time::Instant::now() >= deadline {
                break;
            }

            let jitter_ms = retry_jitter_ms(attempt);
            tokio::time::sleep(std::time::Duration::from_millis(
                self.config.post_buy_balance_poll_ms + jitter_ms,
            ))
            .await;
        }

        fallback
    }

    async fn wait_for_pool_reserves(
        &self,
        pool_quote_account: &str,
        pool_base_account: &str,
    ) -> Result<(u64, u64)> {
        let attempts = self.config.pool_reserve_retry_attempts.max(1);
        let mut delay_ms = self.config.pool_reserve_retry_base_delay_ms.max(40);
        let mut last_error: Option<anyhow::Error> = None;

        for attempt in 1..=attempts {
            match swap::get_pool_reserves(
                &self.http,
                &self.config.chainstack_rpc_url,
                pool_quote_account,
                pool_base_account,
            )
            .await
            {
                Ok((quote, base)) if quote > 0 && base > 0 => return Ok((quote, base)),
                Ok((quote, base)) => {
                    tracing::debug!(
                        "Pool reserves not ready yet (attempt {attempt}/{attempts}): Q={} B={}",
                        quote,
                        base
                    );
                }
                Err(error) => {
                    last_error = Some(error);
                }
            }

            if attempt < attempts {
                let jitter_ms = retry_jitter_ms(attempt);
                tokio::time::sleep(std::time::Duration::from_millis(delay_ms + jitter_ms)).await;
                delay_ms = (delay_ms * 2).min(700);
            }
        }

        Err(last_error.unwrap_or_else(|| anyhow::anyhow!("Pool reserves unavailable")))
    }

    fn reserve_position_slot(&self) -> Result<(), String> {
        if self.is_paused.load(Ordering::SeqCst) {
            return Err("Bot is paused".into());
        }

        let daily_loss = self.daily_loss_lamports.load(Ordering::SeqCst) as f64 / 1e9;
        if daily_loss >= self.config.daily_loss_limit_sol {
            return Err(format!(
                "Daily loss limit reached: {daily_loss:.3}/{:.3} SOL",
                self.config.daily_loss_limit_sol
            ));
        }

        loop {
            let open = self.open_positions.load(Ordering::SeqCst);
            if open >= self.config.max_concurrent_positions as u64 {
                return Err(format!(
                    "Max positions reached: {open}/{}",
                    self.config.max_concurrent_positions
                ));
            }

            if self
                .open_positions
                .compare_exchange(open, open + 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return Ok(());
            }
        }
    }

    fn release_position_slot(&self) {
        loop {
            let open = self.open_positions.load(Ordering::SeqCst);
            if open == 0 {
                tracing::warn!("open_positions already 0 while releasing position slot");
                return;
            }

            if self
                .open_positions
                .compare_exchange(open, open - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return;
            }
        }
    }
}

async fn abort_and_join(handle: tokio::task::JoinHandle<()>) {
    handle.abort();
    let _ = handle.await;
}

fn retry_jitter_ms(attempt: u32) -> u64 {
    let now_nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    (now_nanos.wrapping_add((attempt as u64) * 17)) % 80
}

fn append_monitor_log_line(log_path: Option<&str>, line: &str) {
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
