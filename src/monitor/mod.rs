pub mod price_stream;

// Moduł monitor — Phase 4
// Real-time position monitoring via gRPC account subscriptions

/// Trade result for logging
#[derive(Debug, Clone)]
pub struct TradeResult {
    pub token_mint: String,
    pub entry_sol: f64,
    pub exit_sol: f64,
    pub pnl_sol: f64,
    pub pnl_pct: f64,
    pub hold_secs: u64,
    pub exit_reason: String,
    pub buy_sig: String,
    pub sell_sig: String,
}

impl std::fmt::Display for TradeResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let emoji = if self.pnl_sol >= 0.0 { "💚" } else { "🔴" };
        write!(
            f,
            "{} {} | {:.4}→{:.4} SOL | {:+.4} SOL ({:+.1}%) | {}s | {}",
            emoji,
            &self.token_mint[..12],
            self.entry_sol,
            self.exit_sol,
            self.pnl_sol,
            self.pnl_pct,
            self.hold_secs,
            self.exit_reason,
        )
    }
}

/// Calculate trailing stop exit level based on peak (tiered)
///
/// Tight trail at low gains (lock profits), loose at high gains (let it run):
///   peak < 50%:  trail 15% from peak
///   peak 50-150%: trail 20% from peak  
///   peak > 150%: trail 25% from peak
pub fn trailing_stop_level(peak_pct: f64) -> f64 {
    let trail_pct = if peak_pct < 50.0 {
        0.15
    } else if peak_pct < 150.0 {
        0.20
    } else {
        0.25
    };

    let peak_factor = 1.0 + (peak_pct / 100.0);
    let exit_factor = peak_factor * (1.0 - trail_pct);
    (exit_factor - 1.0) * 100.0
}
