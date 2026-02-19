use super::wallet::Wallet;
use anyhow::{bail, Context, Result};

const WSOL_MINT: &str = "So11111111111111111111111111111111111111112";
const JUPITER_QUOTE_URL: &str = "https://api.jup.ag/swap/v1/quote";
const JUPITER_SWAP_URL: &str = "https://api.jup.ag/swap/v1/swap";

/// Result of a successful swap
#[derive(Debug, Clone)]
pub struct SwapResult {
    pub tx_signature: String,
    pub input_amount: u64,
    /// Effective output amount used by caller (on-chain settled when available, else quote).
    pub output_amount: u64,
    /// Raw Jupiter quote outAmount used to build and send transaction.
    pub quoted_output_amount: u64,
    /// True when output_amount was derived from on-chain wallet SOL delta.
    pub output_from_chain: bool,
}

/// Get Jupiter quote for a swap
pub async fn get_quote(
    http: &reqwest::Client,
    input_mint: &str,
    output_mint: &str,
    amount: u64,
    slippage_bps: u64,
    api_key: &str,
) -> Result<serde_json::Value> {
    let url = format!(
        "{}?inputMint={}&outputMint={}&amount={}&slippageBps={}&restrictIntermediateTokens=true",
        JUPITER_QUOTE_URL, input_mint, output_mint, amount, slippage_bps,
    );

    let mut req = http.get(&url);
    if !api_key.is_empty() {
        req = req.header("x-api-key", api_key);
    }

    let resp = req.send().await.context("Jupiter quote request failed")?;

    let status = resp.status();
    let text = resp
        .text()
        .await
        .context("Reading Jupiter quote response")?;

    if !status.is_success() {
        bail!("Jupiter quote error {status}: {text}");
    }

    let quote: serde_json::Value =
        serde_json::from_str(&text).context("Parsing Jupiter quote JSON")?;

    if quote.get("error").is_some() {
        bail!("Jupiter quote error: {}", quote["error"]);
    }

    Ok(quote)
}

/// Get signed swap transaction from Jupiter
pub async fn get_swap_transaction(
    http: &reqwest::Client,
    wallet: &Wallet,
    quote: &serde_json::Value,
    priority_fee_lamports: u64,
    api_key: &str,
) -> Result<String> {
    let body = serde_json::json!({
        "quoteResponse": quote,
        "userPublicKey": wallet.pubkey(),
        "wrapAndUnwrapSol": true,
        "dynamicComputeUnitLimit": true,
        "prioritizationFeeLamports": priority_fee_lamports,
    });

    let mut req = http.post(JUPITER_SWAP_URL).json(&body);
    if !api_key.is_empty() {
        req = req.header("x-api-key", api_key);
    }

    let resp = req.send().await.context("Jupiter swap request failed")?;

    let status = resp.status();
    let text = resp.text().await.context("Reading Jupiter swap response")?;

    if !status.is_success() {
        bail!("Jupiter swap error {status}: {text}");
    }

    let swap_resp: serde_json::Value =
        serde_json::from_str(&text).context("Parsing Jupiter swap JSON")?;

    let tx_base64 = swap_resp["swapTransaction"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("No swapTransaction in response: {text}"))?;

    Ok(tx_base64.to_string())
}

/// Send signed transaction via RPC and wait for confirmation
pub async fn send_and_confirm(
    http: &reqwest::Client,
    rpc_url: &str,
    helius_wss_url: &str,
    signed_tx_base64: &str,
    max_retries: u32,
    ws_wait_timeout_ms: u64,
    poll_interval_ms: u64,
    timeout_secs: u64,
) -> Result<String> {
    let send_body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "sendTransaction",
        "params": [
            signed_tx_base64,
            {
                "encoding": "base64",
                "skipPreflight": true,
                "maxRetries": max_retries,
                "preflightCommitment": "confirmed"
            }
        ]
    });

    let mut last_error = String::new();

    for attempt in 0..max_retries {
        let resp = tokio::time::timeout(
            std::time::Duration::from_secs(4),
            http.post(rpc_url).json(&send_body).send(),
        )
        .await
        .context("sendTransaction timeout")?
        .context("sendTransaction RPC failed")?;

        let result: serde_json::Value = resp
            .json()
            .await
            .context("Parsing sendTransaction response")?;

        if let Some(err) = result.get("error") {
            last_error = format!("RPC error: {err}");
            tracing::warn!("❌ sendTransaction attempt {}: {last_error}", attempt + 1);
            let jitter_ms = retry_jitter_ms(attempt + 1);
            tokio::time::sleep(tokio::time::Duration::from_millis(170 + jitter_ms)).await;
            continue;
        }

        let signature = result["result"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("No signature in sendTransaction result"))?
            .to_string();

        tracing::info!("📤 TX sent: {}...", &signature[..16]);

        // Fast path: event-driven signature visibility via one persistent Helius WS hub.
        // If this step fails/timeouts, we immediately fall back to RPC status polling.
        if let Err(error) = super::signature_ws::wait_for_signature(
            helius_wss_url,
            &signature,
            ws_wait_timeout_ms.min(700),
        )
        .await
        {
            tracing::debug!(
                "Signature WS fast-path not available for {}...: {error:#}",
                &signature[..16]
            );
        }

        match wait_for_confirmation(http, rpc_url, &signature, timeout_secs, poll_interval_ms).await
        {
            Ok(()) => return Ok(signature),
            Err(e) => {
                let err_str = format!("{e}");
                // On-chain failure (slippage, etc) — DON'T retry, it will fail again
                if err_str.contains("InstructionError") || err_str.contains("Custom") {
                    tracing::error!("❌ TX failed on-chain (not retrying): {err_str}");
                    bail!("{err_str}");
                }
                // Timeout/network — retry
                last_error = format!("Confirmation failed: {e}");
                tracing::warn!("⏳ TX not confirmed, attempt {}: {last_error}", attempt + 1);
                let jitter_ms = retry_jitter_ms(attempt as u32 + 1);
                tokio::time::sleep(std::time::Duration::from_millis(150 + jitter_ms)).await;
            }
        }
    }

    bail!("Transaction failed after {max_retries} attempts: {last_error}")
}

/// Poll for transaction confirmation
async fn wait_for_confirmation(
    http: &reqwest::Client,
    rpc_url: &str,
    signature: &str,
    timeout_secs: u64,
    poll_interval_ms: u64,
) -> Result<()> {
    let start = std::time::Instant::now();
    let timeout = std::time::Duration::from_secs(timeout_secs);

    loop {
        if start.elapsed() > timeout {
            bail!("Confirmation timeout after {timeout_secs}s");
        }

        tokio::time::sleep(tokio::time::Duration::from_millis(poll_interval_ms.max(80))).await;

        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignatureStatuses",
            "params": [[signature], {"searchTransactionHistory": false}]
        });

        let resp = http.post(rpc_url).json(&body).send().await;

        let Ok(resp) = resp else {
            continue;
        };
        let Ok(result): Result<serde_json::Value, _> = resp.json().await else {
            continue;
        };

        let status = &result["result"]["value"][0];
        if status.is_null() {
            continue; // Not yet processed
        }

        if let Some(err) = status.get("err") {
            if !err.is_null() {
                bail!("Transaction failed on-chain: {err}");
            }
        }

        let confirmation = status["confirmationStatus"].as_str().unwrap_or("");
        if confirmation == "confirmed" || confirmation == "finalized" {
            return Ok(());
        }
    }
}

/// Execute a BUY: SOL → Token (with automatic retry on slippage failure)
pub async fn buy(
    http: &reqwest::Client,
    wallet: &Wallet,
    rpc_url: &str,
    helius_wss_url: &str,
    token_mint: &str,
    amount_sol: f64,
    slippage_bps: u64,
    priority_fee_lamports: u64,
    api_key: &str,
    ws_wait_timeout_ms: u64,
    poll_interval_ms: u64,
    timeout_secs: u64,
) -> Result<SwapResult> {
    let amount_lamports = (amount_sol * 1_000_000_000.0) as u64;
    let max_attempts: u32 = 3;

    for attempt in 1..=max_attempts {
        // Increase slippage on retries: 25% → 35% → 50%
        let current_slippage = match attempt {
            1 => slippage_bps,
            2 => slippage_bps + 1000,
            _ => slippage_bps + 2500,
        };

        tracing::info!(
            "🛒 BUY attempt {attempt}/{max_attempts}: {:.4} SOL → {} | slippage={}bps",
            amount_sol,
            &token_mint[..12],
            current_slippage,
        );

        // 1. FRESH quote every attempt
        let quote = match get_quote(
            http,
            WSOL_MINT,
            token_mint,
            amount_lamports,
            current_slippage,
            api_key,
        )
        .await
        {
            Ok(q) => q,
            Err(e) => {
                tracing::warn!("❌ Quote failed attempt {attempt}: {e}");
                if attempt < max_attempts {
                    tokio::time::sleep(tokio::time::Duration::from_millis(
                        180 + retry_jitter_ms(attempt),
                    ))
                    .await;
                    continue;
                }
                return Err(e);
            }
        };

        let out_amount = quote["outAmount"]
            .as_str()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);

        tracing::info!(
            "   Quote: {} lamports → {} tokens",
            amount_lamports,
            out_amount
        );

        // 2. FRESH swap transaction
        let tx_base64 = match get_swap_transaction(
            http,
            wallet,
            &quote,
            priority_fee_lamports,
            api_key,
        )
        .await
        {
            Ok(t) => t,
            Err(e) => {
                tracing::warn!("❌ Swap TX build failed attempt {attempt}: {e}");
                if attempt < max_attempts {
                    tokio::time::sleep(tokio::time::Duration::from_millis(
                        180 + retry_jitter_ms(attempt),
                    ))
                    .await;
                    continue;
                }
                return Err(e);
            }
        };

        // 3. Sign
        let signed_tx = wallet
            .sign_transaction_base64(&tx_base64)
            .context("Failed to sign buy transaction")?;

        // 4. Send and confirm (single attempt, no internal retry)
        match send_and_confirm(
            http,
            rpc_url,
            helius_wss_url,
            &signed_tx,
            1,
            ws_wait_timeout_ms,
            poll_interval_ms,
            timeout_secs,
        )
        .await
        {
            Ok(signature) => {
                tracing::info!("✅ BUY confirmed: {}", signature);
                return Ok(SwapResult {
                    tx_signature: signature,
                    input_amount: amount_lamports,
                    output_amount: out_amount,
                    quoted_output_amount: out_amount,
                    output_from_chain: false,
                });
            }
            Err(e) => {
                let err_str = format!("{e}");
                if err_str.contains("6001") || err_str.contains("Slippage") {
                    tracing::warn!(
                        "⚠️ Slippage exceeded attempt {attempt}, retrying with higher slippage..."
                    );
                    tokio::time::sleep(tokio::time::Duration::from_millis(
                        130 + retry_jitter_ms(attempt),
                    ))
                    .await;
                    continue;
                }
                // Other error — don't retry
                tracing::error!("❌ BUY TX failed: {err_str}");
                return Err(e);
            }
        }
    }

    bail!(
        "BUY failed after {max_attempts} attempts for {}",
        &token_mint[..12]
    )
}

/// Execute a SELL: Token → SOL (with automatic retry on slippage failure)
pub async fn sell(
    http: &reqwest::Client,
    wallet: &Wallet,
    rpc_url: &str,
    helius_wss_url: &str,
    token_mint: &str,
    token_amount: u64,
    slippage_bps: u64,
    priority_fee_lamports: u64,
    api_key: &str,
    ws_wait_timeout_ms: u64,
    poll_interval_ms: u64,
    timeout_secs: u64,
) -> Result<SwapResult> {
    let max_attempts: u32 = 3;

    for attempt in 1..=max_attempts {
        // Increase slippage on retries: 25% → 35% → 50%
        let current_slippage = match attempt {
            1 => slippage_bps,
            2 => slippage_bps + 1000,
            _ => slippage_bps + 2500,
        };

        tracing::info!(
            "🏷️ SELL attempt {attempt}/{max_attempts}: {} tokens of {} → SOL | slippage={}bps",
            token_amount,
            &token_mint[..12],
            current_slippage,
        );

        // 1. FRESH quote
        let quote = match get_quote(
            http,
            token_mint,
            WSOL_MINT,
            token_amount,
            current_slippage,
            api_key,
        )
        .await
        {
            Ok(q) => q,
            Err(e) => {
                tracing::warn!("❌ Sell quote failed attempt {attempt}: {e}");
                if attempt < max_attempts {
                    tokio::time::sleep(tokio::time::Duration::from_millis(
                        180 + retry_jitter_ms(attempt),
                    ))
                    .await;
                    continue;
                }
                return Err(e);
            }
        };

        let out_amount = quote["outAmount"]
            .as_str()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);

        tracing::info!(
            "   Quote: {} tokens → {} lamports ({:.4} SOL)",
            token_amount,
            out_amount,
            out_amount as f64 / 1e9,
        );

        // 2. FRESH swap transaction
        let tx_base64 = match get_swap_transaction(
            http,
            wallet,
            &quote,
            priority_fee_lamports,
            api_key,
        )
        .await
        {
            Ok(t) => t,
            Err(e) => {
                tracing::warn!("❌ Sell TX build failed attempt {attempt}: {e}");
                if attempt < max_attempts {
                    tokio::time::sleep(tokio::time::Duration::from_millis(
                        180 + retry_jitter_ms(attempt),
                    ))
                    .await;
                    continue;
                }
                return Err(e);
            }
        };

        // 3. Sign
        let signed_tx = wallet
            .sign_transaction_base64(&tx_base64)
            .context("Failed to sign sell transaction")?;

        // 4. Send and confirm (single attempt)
        match send_and_confirm(
            http,
            rpc_url,
            helius_wss_url,
            &signed_tx,
            1,
            ws_wait_timeout_ms,
            poll_interval_ms,
            timeout_secs,
        )
        .await
        {
            Ok(signature) => {
                let settled_lamports = wait_for_wallet_net_sol_delta_from_tx(
                    http,
                    rpc_url,
                    &signature,
                    wallet.pubkey(),
                )
                .await
                .and_then(|delta| (delta > 0).then_some(delta as u64));

                let (effective_output, output_from_chain) = match settled_lamports {
                    Some(onchain) => (onchain, true),
                    None => (out_amount, false),
                };

                if output_from_chain {
                    tracing::info!(
                        "✅ SELL confirmed: {} | quote {:.4} SOL | settled {:.4} SOL (wallet net)",
                        signature,
                        out_amount as f64 / 1e9,
                        effective_output as f64 / 1e9,
                    );
                } else {
                    tracing::warn!(
                        "✅ SELL confirmed: {} | settled amount unavailable, fallback to quote {:.4} SOL",
                        signature,
                        out_amount as f64 / 1e9,
                    );
                }
                return Ok(SwapResult {
                    tx_signature: signature,
                    input_amount: token_amount,
                    output_amount: effective_output,
                    quoted_output_amount: out_amount,
                    output_from_chain,
                });
            }
            Err(e) => {
                let err_str = format!("{e}");
                if err_str.contains("6001") || err_str.contains("Slippage") {
                    tracing::warn!("⚠️ Sell slippage exceeded attempt {attempt}, retrying...");
                    tokio::time::sleep(tokio::time::Duration::from_millis(
                        130 + retry_jitter_ms(attempt),
                    ))
                    .await;
                    continue;
                }
                tracing::error!("❌ SELL TX failed: {err_str}");
                return Err(e);
            }
        }
    }

    bail!(
        "SELL failed after {max_attempts} attempts for {}",
        &token_mint[..12]
    )
}

fn retry_jitter_ms(attempt: u32) -> u64 {
    let now_nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    (now_nanos.wrapping_add((attempt as u64) * 29)) % 75
}

/// Get token balance for our wallet (returns amount in smallest units)
pub async fn get_token_balance(
    http: &reqwest::Client,
    rpc_url: &str,
    wallet_pubkey: &str,
    token_mint: &str,
) -> Result<u64> {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getTokenAccountsByOwner",
        "params": [
            wallet_pubkey,
            {"mint": token_mint},
            {"encoding": "jsonParsed"}
        ]
    });

    let resp = http
        .post(rpc_url)
        .json(&body)
        .send()
        .await
        .context("getTokenAccountsByOwner failed")?;

    let result: serde_json::Value = resp.json().await?;

    let accounts = result["result"]["value"]
        .as_array()
        .cloned()
        .unwrap_or_default();

    if accounts.is_empty() {
        return Ok(0);
    }

    // RPC może zwrócić wiele kont dla tego samego minta. Bierzemy największe, aby
    // uniknąć niestabilności kolejności i zaniżania/losowego wyboru konta [0].
    let max_amount = accounts
        .iter()
        .filter_map(|acc| {
            acc["account"]["data"]["parsed"]["info"]["tokenAmount"]["amount"]
                .as_str()
                .and_then(|s| s.parse::<u64>().ok())
        })
        .max()
        .unwrap_or(0);

    Ok(max_amount)
}

/// Read wallet token balance for given mint from confirmed transaction meta (postTokenBalances).
///
/// Returns:
/// - Ok(Some(amount)) when tx is visible and post-balance for wallet+mint was found
/// - Ok(None) when tx not visible yet or balance entry not present
pub async fn get_wallet_post_balance_from_tx(
    http: &reqwest::Client,
    rpc_url: &str,
    signature: &str,
    wallet_pubkey: &str,
    token_mint: &str,
) -> Result<Option<u64>> {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getTransaction",
        "params": [
            signature,
            {
                "encoding": "jsonParsed",
                "maxSupportedTransactionVersion": 0
            }
        ]
    });

    let resp = http
        .post(rpc_url)
        .json(&body)
        .send()
        .await
        .context("getTransaction failed")?;

    let result: serde_json::Value = resp
        .json()
        .await
        .context("Parsing getTransaction response")?;

    if let Some(err) = result.get("error") {
        bail!("getTransaction RPC error: {err}");
    }

    let tx = &result["result"];
    if tx.is_null() {
        return Ok(None);
    }

    let Some(post_balances) = tx["meta"]["postTokenBalances"].as_array() else {
        return Ok(None);
    };

    let mut post_total: u64 = 0;
    for entry in post_balances {
        let mint_ok = entry["mint"].as_str() == Some(token_mint);
        let owner_ok = entry["owner"].as_str() == Some(wallet_pubkey);
        if !mint_ok || !owner_ok {
            continue;
        }

        let amount = entry["uiTokenAmount"]["amount"]
            .as_str()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        post_total = post_total.saturating_add(amount);
    }

    if post_total == 0 {
        return Ok(None);
    }

    Ok(Some(post_total))
}

/// Read fee-payer wallet net SOL delta from confirmed transaction meta.
///
/// Returns:
/// - Ok(Some(delta_lamports)) when tx + wallet index are visible
/// - Ok(None) when tx not visible yet
pub async fn get_wallet_net_sol_delta_from_tx(
    http: &reqwest::Client,
    rpc_url: &str,
    signature: &str,
    wallet_pubkey: &str,
) -> Result<Option<i64>> {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getTransaction",
        "params": [
            signature,
            {
                "encoding": "jsonParsed",
                "maxSupportedTransactionVersion": 0
            }
        ]
    });

    let resp = http
        .post(rpc_url)
        .json(&body)
        .send()
        .await
        .context("getTransaction failed")?;

    let result: serde_json::Value = resp
        .json()
        .await
        .context("Parsing getTransaction response")?;

    if let Some(err) = result.get("error") {
        bail!("getTransaction RPC error: {err}");
    }

    let tx = &result["result"];
    if tx.is_null() {
        return Ok(None);
    }

    let Some(account_keys) = tx["transaction"]["message"]["accountKeys"].as_array() else {
        return Ok(None);
    };

    let wallet_index = account_keys.iter().position(|entry| {
        entry.as_str() == Some(wallet_pubkey) || entry["pubkey"].as_str() == Some(wallet_pubkey)
    });
    let Some(wallet_index) = wallet_index else {
        return Ok(None);
    };

    let Some(pre_balances) = tx["meta"]["preBalances"].as_array() else {
        return Ok(None);
    };
    let Some(post_balances) = tx["meta"]["postBalances"].as_array() else {
        return Ok(None);
    };

    let Some(pre) = pre_balances.get(wallet_index).and_then(|v| v.as_u64()) else {
        return Ok(None);
    };
    let Some(post) = post_balances.get(wallet_index).and_then(|v| v.as_u64()) else {
        return Ok(None);
    };

    let delta = post as i128 - pre as i128;
    Ok(Some(delta.clamp(i64::MIN as i128, i64::MAX as i128) as i64))
}

/// Wait briefly for transaction meta visibility and return net wallet SOL delta.
async fn wait_for_wallet_net_sol_delta_from_tx(
    http: &reqwest::Client,
    rpc_url: &str,
    signature: &str,
    wallet_pubkey: &str,
) -> Option<i64> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(2_200);
    let mut attempt: u32 = 0;

    while std::time::Instant::now() < deadline {
        attempt += 1;
        match tokio::time::timeout(
            std::time::Duration::from_millis(900),
            get_wallet_net_sol_delta_from_tx(http, rpc_url, signature, wallet_pubkey),
        )
        .await
        {
            Ok(Ok(Some(delta))) => return Some(delta),
            Ok(Ok(None)) => {}
            Ok(Err(error)) => {
                tracing::debug!(
                    "wait_for_wallet_net_sol_delta_from_tx {}... attempt {attempt}: {error:#}",
                    &signature[..16.min(signature.len())]
                );
            }
            Err(_) => {}
        }

        let jitter_ms = retry_jitter_ms(attempt);
        tokio::time::sleep(std::time::Duration::from_millis(90 + jitter_ms)).await;
    }

    None
}

/// Get pool reserves (quote SOL + base token) for price monitoring
pub async fn get_pool_reserves(
    http: &reqwest::Client,
    rpc_url: &str,
    pool_quote_account: &str,
    pool_base_account: &str,
) -> Result<(u64, u64)> {
    // Batch RPC call for both accounts
    let body = serde_json::json!([
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTokenAccountBalance",
            "params": [pool_quote_account]
        },
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "getTokenAccountBalance",
            "params": [pool_base_account]
        }
    ]);

    let resp = http
        .post(rpc_url)
        .json(&body)
        .send()
        .await
        .context("Pool reserves RPC failed")?;

    let results: Vec<serde_json::Value> = resp
        .json()
        .await
        .context("Parsing pool reserves response")?;

    let quote_amount = results
        .get(0)
        .and_then(|r| r["result"]["value"]["amount"].as_str())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);

    let base_amount = results
        .get(1)
        .and_then(|r| r["result"]["value"]["amount"].as_str())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);

    Ok((quote_amount, base_amount))
}
