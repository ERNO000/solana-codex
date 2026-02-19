use anyhow::{Context, Result};
use std::env;

/// Cała konfiguracja bota ładowana z .env
#[derive(Debug, Clone)]
pub struct Config {
    // ── Chainstack gRPC (Yellowstone) ──
    pub grpc_endpoint: String,
    pub grpc_x_token: String,

    // ── Helius RPC ──
    pub helius_rpc_url: String,
    pub helius_wss_url: String,
    pub helius_staked_url: String,

    // ── Chainstack RPC (backup) ──
    pub chainstack_rpc_url: String,

    // ── Program IDs ──
    pub pumpswap_program_id: String,
    pub pumpfun_program_id: String,

    // ── Wallet ──
    pub wallet_keypair_path: String,

    // ── Trading parameters ──
    pub buy_amount_sol: f64,
    pub take_profit_pct: f64,
    pub stop_loss_pct: f64,
    pub max_hold_seconds: u64,
    pub max_concurrent_positions: usize,
    /// If true, only one trade lifecycle (BUY→MONITOR→SELL) can run at a time.
    pub strict_single_trade_mode: bool,
    pub daily_loss_limit_sol: f64,
    pub min_pool_liquidity_sol: f64,
    /// Max SOL liquidity (above this = not a pump.fun graduation, manual pool)
    pub max_pool_liquidity_sol: f64,

    // ── Phase 2: Filter parameters ──
    /// Max % of total supply for single non-pool holder (default: 15%)
    pub max_top1_holder_pct: f64,
    /// Max % of total supply for top 5 non-pool holders combined (default: 25%)
    pub max_top5_holders_pct: f64,
    /// Max analysis time before warning (ms) (default: 500)
    pub max_analysis_ms: u64,

    // ── Jito ──
    pub jito_tip_lamports: u64,

    // ── Jupiter ──
    pub jupiter_api_key: String,
    /// Buy slippage in basis points (1 bps = 0.01%). Default: 2500 = 25%
    pub buy_slippage_bps: u64,
    /// Sell slippage in basis points. Default: 3000 = 30%
    pub sell_slippage_bps: u64,

    // ── Phase 2.5: Momentum check ──
    /// Seconds to wait after migration before checking momentum (default: 30)
    pub momentum_delay_secs: u64,
    /// Minimum buy transactions in first period (default: 10)
    pub momentum_min_buys: u64,
    /// Minimum buy/sell ratio (default: 1.2)
    pub momentum_min_buy_sell_ratio: f64,
    /// Minimum SOL increase in pool to confirm buying pressure (default: 3.0%)
    pub momentum_min_sol_change_pct: f64,
    /// Enable early momentum entry before deadline.
    pub momentum_enable_early_entry: bool,
    /// Earliest second (from candidate start) where early entry can trigger.
    pub momentum_early_min_age_secs: u64,
    /// Early-entry threshold (% pool SOL change).
    pub momentum_early_min_sol_change_pct: f64,
    /// Required consecutive checks above early threshold.
    pub momentum_early_min_consecutive: u32,
    /// Final deadline threshold (% pool SOL change at end of window).
    pub momentum_deadline_min_sol_change_pct: f64,
    /// Momentum re-check cadence (default: 1000ms)
    pub momentum_check_interval_ms: u64,
    /// If stream is stale this long, refresh from RPC during momentum window (default: 2500ms)
    pub momentum_rpc_refresh_stale_ms: u64,
    /// Enable Helius WS hub account streams for momentum/monitoring.
    pub ws_account_streams_enabled: bool,
    /// Enable additional Yellowstone account streams for momentum/monitoring.
    /// If provider plan has low concurrent stream limits, keep this disabled.
    pub grpc_account_streams_enabled: bool,

    // ── Reliability / timing controls ──
    pub event_channel_capacity: usize,
    pub momentum_stream_channel_capacity: usize,
    pub analysis_retry_attempts: u32,
    pub analysis_retry_base_delay_ms: u64,
    pub post_buy_balance_wait_ms: u64,
    pub post_buy_balance_poll_ms: u64,
    pub pool_reserve_retry_attempts: u32,
    pub pool_reserve_retry_base_delay_ms: u64,
    pub close_retry_attempts: u32,
    pub close_retry_base_delay_ms: u64,
    pub monitor_no_update_timeout_ms: u64,
    pub monitor_rpc_timeout_ms: u64,
    /// Minimum interval between live Jupiter exit quote refreshes during monitor loop.
    pub monitor_live_quote_interval_ms: u64,
    /// Maximum age of cached live quote before monitor falls back to model-only decisions.
    pub monitor_live_quote_max_stale_ms: u64,
    pub tx_status_grpc_timeout_ms: u64,
    pub tx_status_poll_interval_ms: u64,
    pub tx_status_timeout_secs: u64,
    /// Estimated AMM fee for realizable exit model (bps). Set explicitly for best accuracy.
    pub pool_fee_bps: u64,
}

impl Config {
    /// Ładuje konfigurację z pliku .env
    pub fn load() -> Result<Self> {
        dotenvy::dotenv().ok(); // nie panikuj jeśli .env nie istnieje

        let momentum_min_sol_change_pct = env_var_parse("MOMENTUM_MIN_SOL_CHANGE_PCT", 3.0)?;
        let momentum_early_min_sol_change_pct = env_var_parse(
            "MOMENTUM_EARLY_MIN_SOL_CHANGE_PCT",
            momentum_min_sol_change_pct,
        )?;
        let momentum_deadline_min_sol_change_pct = env_var_parse(
            "MOMENTUM_DEADLINE_MIN_SOL_CHANGE_PCT",
            momentum_min_sol_change_pct,
        )?;

        Ok(Config {
            grpc_endpoint: env_var("GRPC_ENDPOINT")?,
            grpc_x_token: env_var("GRPC_X_TOKEN")?,

            helius_rpc_url: env_var("HELIUS_RPC_URL")?,
            helius_wss_url: env_var("HELIUS_WSS_URL")?,
            helius_staked_url: env_var("HELIUS_STAKED_URL")?,

            chainstack_rpc_url: env_var("CHAINSTACK_RPC_URL")?,

            pumpswap_program_id: env_var_or(
                "PUMPSWAP_PROGRAM_ID",
                "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA",
            ),
            pumpfun_program_id: env_var_or(
                "PUMPFUN_PROGRAM_ID",
                "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P",
            ),

            wallet_keypair_path: env_var_or(
                "WALLET_KEYPAIR_PATH",
                "/Users/erno/.config/solana/arbitraz2026-main.json",
            ),

            buy_amount_sol: env_var_parse("BUY_AMOUNT_SOL", 0.05)?,
            take_profit_pct: env_var_parse("TAKE_PROFIT_PCT", 30.0)?,
            stop_loss_pct: env_var_parse("STOP_LOSS_PCT", 15.0)?,
            max_hold_seconds: env_var_parse("MAX_HOLD_SECONDS", 120)?,
            max_concurrent_positions: env_var_parse("MAX_CONCURRENT_POSITIONS", 3)?,
            strict_single_trade_mode: env_var_parse("STRICT_SINGLE_TRADE_MODE", true)?,
            daily_loss_limit_sol: env_var_parse("DAILY_LOSS_LIMIT_SOL", 0.5)?,
            min_pool_liquidity_sol: env_var_parse("MIN_POOL_LIQUIDITY_SOL", 4.0)?,
            max_pool_liquidity_sol: env_var_parse("MAX_POOL_LIQUIDITY_SOL", 500.0)?,

            max_top1_holder_pct: env_var_parse("MAX_TOP1_HOLDER_PCT", 15.0)?,
            max_top5_holders_pct: env_var_parse("MAX_TOP5_HOLDERS_PCT", 30.0)?,
            max_analysis_ms: env_var_parse("MAX_ANALYSIS_MS", 500)?,

            jito_tip_lamports: env_var_parse("JITO_TIP_LAMPORTS", 10_000)?,

            jupiter_api_key: env_var_or("JUPITER_API_KEY", ""),
            buy_slippage_bps: env_var_parse("BUY_SLIPPAGE_BPS", 2500)?,
            sell_slippage_bps: env_var_parse("SELL_SLIPPAGE_BPS", 3000)?,

            momentum_delay_secs: env_var_parse("MOMENTUM_DELAY_SECS", 30)?,
            momentum_min_buys: env_var_parse("MOMENTUM_MIN_BUYS", 10)?,
            momentum_min_buy_sell_ratio: env_var_parse("MOMENTUM_MIN_BUY_SELL_RATIO", 1.2)?,
            momentum_min_sol_change_pct,
            momentum_enable_early_entry: env_var_parse("MOMENTUM_ENABLE_EARLY_ENTRY", true)?,
            momentum_early_min_age_secs: env_var_parse("MOMENTUM_EARLY_MIN_AGE_SECS", 0)?,
            momentum_early_min_sol_change_pct,
            momentum_early_min_consecutive: env_var_parse("MOMENTUM_EARLY_MIN_CONSECUTIVE", 1)?,
            momentum_deadline_min_sol_change_pct,
            momentum_check_interval_ms: env_var_parse("MOMENTUM_CHECK_INTERVAL_MS", 1000)?,
            momentum_rpc_refresh_stale_ms: env_var_parse("MOMENTUM_RPC_REFRESH_STALE_MS", 2500)?,
            ws_account_streams_enabled: env_var_parse("WS_ACCOUNT_STREAMS_ENABLED", true)?,
            grpc_account_streams_enabled: env_var_parse("GRPC_ACCOUNT_STREAMS_ENABLED", false)?,

            event_channel_capacity: env_var_parse("EVENT_CHANNEL_CAPACITY", 1024)?,
            momentum_stream_channel_capacity: env_var_parse(
                "MOMENTUM_STREAM_CHANNEL_CAPACITY",
                64,
            )?,
            analysis_retry_attempts: env_var_parse("ANALYSIS_RETRY_ATTEMPTS", 3)?,
            analysis_retry_base_delay_ms: env_var_parse("ANALYSIS_RETRY_BASE_DELAY_MS", 120)?,
            post_buy_balance_wait_ms: env_var_parse("POST_BUY_BALANCE_WAIT_MS", 1800)?,
            post_buy_balance_poll_ms: env_var_parse("POST_BUY_BALANCE_POLL_MS", 120)?,
            pool_reserve_retry_attempts: env_var_parse("POOL_RESERVE_RETRY_ATTEMPTS", 5)?,
            pool_reserve_retry_base_delay_ms: env_var_parse(
                "POOL_RESERVE_RETRY_BASE_DELAY_MS",
                120,
            )?,
            close_retry_attempts: env_var_parse("CLOSE_RETRY_ATTEMPTS", 3)?,
            close_retry_base_delay_ms: env_var_parse("CLOSE_RETRY_BASE_DELAY_MS", 120)?,
            monitor_no_update_timeout_ms: env_var_parse("MONITOR_NO_UPDATE_TIMEOUT_MS", 1200)?,
            monitor_rpc_timeout_ms: env_var_parse("MONITOR_RPC_TIMEOUT_MS", 800)?,
            monitor_live_quote_interval_ms: env_var_parse("MONITOR_LIVE_QUOTE_INTERVAL_MS", 250)?,
            monitor_live_quote_max_stale_ms: env_var_parse(
                "MONITOR_LIVE_QUOTE_MAX_STALE_MS",
                1200,
            )?,
            tx_status_grpc_timeout_ms: env_var_parse("TX_STATUS_GRPC_TIMEOUT_MS", 3000)?,
            tx_status_poll_interval_ms: env_var_parse("TX_STATUS_POLL_INTERVAL_MS", 200)?,
            tx_status_timeout_secs: env_var_parse("TX_STATUS_TIMEOUT_SECS", 25)?,
            pool_fee_bps: env_var_parse("POOL_FEE_BPS", 30)?,
        })
    }

    /// Wyświetla konfigurację (bez wrażliwych danych)
    pub fn print_summary(&self) {
        tracing::info!("═══ KONFIGURACJA BOTA ═══");
        tracing::info!("gRPC endpoint:    {}", self.grpc_endpoint);
        tracing::info!(
            "Helius RPC:       {}...****",
            &self.helius_rpc_url[..50.min(self.helius_rpc_url.len())]
        );
        tracing::info!("PumpSwap program: {}", self.pumpswap_program_id);
        tracing::info!("── Trading ──");
        tracing::info!("Buy amount:       {} SOL", self.buy_amount_sol);
        tracing::info!("Take profit:      {}%", self.take_profit_pct);
        tracing::info!("Stop loss:        {}%", self.stop_loss_pct);
        tracing::info!("Max hold:         {}s", self.max_hold_seconds);
        tracing::info!("Max positions:    {}", self.max_concurrent_positions);
        tracing::info!("Strict 1-trade:   {}", self.strict_single_trade_mode);
        tracing::info!("Daily loss limit: {} SOL", self.daily_loss_limit_sol);
        tracing::info!("── Filtry (Phase 2) ──");
        tracing::info!("Top1 holder max:  {}%", self.max_top1_holder_pct);
        tracing::info!("Top5 holders max: {}%", self.max_top5_holders_pct);
        tracing::info!("Min liquidity:    {} SOL", self.min_pool_liquidity_sol);
        tracing::info!("Max liquidity:    {} SOL", self.max_pool_liquidity_sol);
        tracing::info!("Max analysis:     {}ms", self.max_analysis_ms);
        tracing::info!("Jito tip:         {} lamports", self.jito_tip_lamports);
        tracing::info!(
            "Jupiter API:      {}",
            if self.jupiter_api_key.is_empty() {
                "none (public)"
            } else {
                "✅ paid"
            }
        );
        tracing::info!(
            "Buy slippage:     {}bps ({}%)",
            self.buy_slippage_bps,
            self.buy_slippage_bps as f64 / 100.0
        );
        tracing::info!(
            "Sell slippage:    {}bps ({}%)",
            self.sell_slippage_bps,
            self.sell_slippage_bps as f64 / 100.0
        );
        tracing::info!("── Momentum Check ──");
        tracing::info!("Delay:            {}s", self.momentum_delay_secs);
        tracing::info!("Min SOL change:   {}%", self.momentum_min_sol_change_pct);
        tracing::info!(
            "Early entry:      {} (from {}s, >= {:+.1}% for {} checks)",
            self.momentum_enable_early_entry,
            self.momentum_early_min_age_secs,
            self.momentum_early_min_sol_change_pct,
            self.momentum_early_min_consecutive
        );
        tracing::info!(
            "Deadline thresh.: {:+.1}%",
            self.momentum_deadline_min_sol_change_pct
        );
        tracing::info!("Check interval:   {}ms", self.momentum_check_interval_ms);
        tracing::info!("RPC stale refresh:{}ms", self.momentum_rpc_refresh_stale_ms);
        tracing::info!("WS acct streams:  {}", self.ws_account_streams_enabled);
        tracing::info!("gRPC acct streams:{}", self.grpc_account_streams_enabled);
        tracing::info!("── Realtime/Retry ──");
        tracing::info!("Event channel:    {}", self.event_channel_capacity);
        tracing::info!(
            "Momentum channel: {}",
            self.momentum_stream_channel_capacity
        );
        tracing::info!(
            "Analysis retry:   {}x @ {}ms",
            self.analysis_retry_attempts,
            self.analysis_retry_base_delay_ms
        );
        tracing::info!(
            "Tx confirm:       grpc={}ms poll={}ms timeout={}s",
            self.tx_status_grpc_timeout_ms,
            self.tx_status_poll_interval_ms,
            self.tx_status_timeout_secs
        );
        tracing::info!(
            "Live quote:       every {}ms (max stale {}ms)",
            self.monitor_live_quote_interval_ms,
            self.monitor_live_quote_max_stale_ms
        );
        tracing::info!("Exit model fee:   {} bps", self.pool_fee_bps);
        tracing::info!("═════════════════════════");
    }
}

// ── Helper functions ──

fn env_var(key: &str) -> Result<String> {
    env::var(key).with_context(|| format!("Brak zmiennej środowiskowej: {key}"))
}

fn env_var_or(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}

fn env_var_parse<T: std::str::FromStr>(key: &str, default: T) -> Result<T>
where
    T::Err: std::fmt::Display,
{
    match env::var(key) {
        Ok(val) => val
            .parse::<T>()
            .map_err(|e| anyhow::anyhow!("Nie mogę sparsować {key}={val}: {e}")),
        Err(_) => Ok(default),
    }
}
