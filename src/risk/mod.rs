// Moduł risk — Phase 5
// Risk management is integrated into executor (daily_loss_lamports, open_positions)
// This module provides additional safety checks

use crate::config::Config;

/// Check if SOL balance is sufficient for trading
pub async fn check_wallet_balance(
    http: &reqwest::Client,
    rpc_url: &str,
    wallet_pubkey: &str,
    min_sol: f64,
) -> bool {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getBalance",
        "params": [wallet_pubkey]
    });

    match http.post(rpc_url).json(&body).send().await {
        Ok(resp) => {
            if let Ok(result) = resp.json::<serde_json::Value>().await {
                let lamports = result["result"]["value"].as_u64().unwrap_or(0);
                let sol = lamports as f64 / 1e9;
                tracing::info!("💰 Wallet balance: {:.4} SOL", sol);
                if sol < min_sol {
                    tracing::error!(
                        "⛔ Insufficient balance: {:.4} SOL < {:.4} SOL minimum",
                        sol,
                        min_sol,
                    );
                    return false;
                }
                true
            } else {
                tracing::error!("❌ Cannot parse balance response");
                false
            }
        }
        Err(e) => {
            tracing::error!("❌ Cannot check balance: {e}");
            false
        }
    }
}

/// Print risk parameters summary
pub fn print_risk_summary(config: &Config) {
    tracing::info!("── Risk Management ──");
    tracing::info!("Buy amount:       {:.4} SOL", config.buy_amount_sol);
    tracing::info!("Stop-loss:        {:.0}%", config.stop_loss_pct);
    tracing::info!(
        "Take-profit:      {:.0}% (activates trailing)",
        config.take_profit_pct
    );
    tracing::info!("Trailing stop:    25% from peak");
    tracing::info!("Max hold:         {}s", config.max_hold_seconds);
    tracing::info!("Max positions:    {}", config.max_concurrent_positions);
    tracing::info!("Daily loss limit: {:.2} SOL", config.daily_loss_limit_sol);
}
