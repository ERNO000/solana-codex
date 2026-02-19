// ═══════════════════════════════════════════════════════════════
// PHASE 2: FILTERS — Funkcje analizy tokenów via Helius RPC
// ═══════════════════════════════════════════════════════════════
//
// Strategia filtrów dla szybkiego scalpa (≤120s hold, 0.05 SOL):
//
//  HARD REJECT (bez wyjątków):
//    - Mint authority aktywne → dev może mintować nieskończone tokeny
//    - Freeze authority aktywne → dev może zamrozić twoje tokeny
//
//  SOFT REJECT (konfigurowalne progi):
//    - Top 1 holder > 15% total supply (excl pool) → whale dump risk
//    - Top 5 holders > 30% total supply (excl pool) → insider cluster
//    - Pool liquidity < 4 SOL → nie da się wejść/wyjść
//
//  KEY FACTS DLA KALIBRACJI:
//    - LP tokeny są PALONE przy PumpSwap migration → rug pull via LP removal niemożliwy
//    - Standard migration liquidity: ~70-80 SOL (~$12k) → 4 SOL min to safety net
//    - Przy migracji pump.fun ~80% supply jest w LP poolu
//    - Z remaining ~20% circulating, top1 at 15% total = ~75% circulating
//    - Graduation rate: only ~0.7% tokenów → migration = już naturalna selekcja
//    - Przy szybkim scalp (<120s) i małej pozycji (0.05 SOL)
//      whale dump risk akceptowalny z 15% stop-loss
//
//  POST-BUY (non-blocking):
//    - RugCheck API → emergency sell jeśli DANGER/RUGGED
//
//  CZAS: Wszystkie RPC calls lecą równolegle via tokio::join!
//        Sumaryczny czas blokujący: ~150-300ms
// ═══════════════════════════════════════════════════════════════

use anyhow::{Context, Result};
use serde_json::{json, Value};

// ── Typy wyników ──

/// Decyzja filtra
#[derive(Debug, Clone, PartialEq)]
pub enum FilterResult {
    /// Token przeszedł filtry — kupujemy
    Buy,
    /// Token odrzucony — skipujemy
    Skip,
}

/// Pełny wynik analizy tokena
#[derive(Debug, Clone)]
pub struct TokenAnalysis {
    pub mint: String,
    pub decision: FilterResult,
    pub reason: String,
    /// Top 1 non-pool holder as % of total supply
    pub top1_holder_pct: f64,
    /// Top 5 non-pool holders combined as % of total supply
    pub top5_holders_pct: f64,
    /// Mint authority jest aktywne
    pub has_mint_authority: bool,
    /// Freeze authority jest aktywne
    pub has_freeze_authority: bool,
    /// SOL liquidity w poolu
    pub pool_liquidity_sol: f64,
    /// Czas analizy w ms
    pub analysis_time_ms: u64,
}

impl TokenAnalysis {
    /// Szybki skip bez RPC calls
    pub fn skip(mint: &str, reason: String, start: std::time::Instant) -> Self {
        Self {
            mint: mint.to_string(),
            decision: FilterResult::Skip,
            reason,
            top1_holder_pct: 0.0,
            top5_holders_pct: 0.0,
            has_mint_authority: false,
            has_freeze_authority: false,
            pool_liquidity_sol: 0.0,
            analysis_time_ms: start.elapsed().as_millis() as u64,
        }
    }
}

// ══════════════════════════════════════════════════
// FILTR: MINT / FREEZE AUTHORITY CHECK
// ══════════════════════════════════════════════════
//
// Sprawdza getAccountInfo na mint address.
// Mint account (SPL Token) ma strukturę:
//   - offset 0-4:   mintAuthorityOption (u32, COption)
//   - offset 4-36:  mintAuthority (Pubkey, 32 bytes)
//   - offset 36-44: supply (u64)
//   - offset 44-45: decimals (u8)
//   - offset 45-46: isInitialized (bool)
//   - offset 46-50: freezeAuthorityOption (u32, COption)
//   - offset 50-82: freezeAuthority (Pubkey, 32 bytes)
//
// COption: 0 = None (disabled), 1 = Some (active)
// ══════════════════════════════════════════════════

/// Sprawdza czy mint/freeze authority są aktywne.
/// Returns: (has_mint_authority, has_freeze_authority)
pub async fn check_mint_authority(
    client: &reqwest::Client,
    rpc_url: &str,
    mint: &str,
) -> Result<(bool, bool)> {
    let payload = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getAccountInfo",
        "params": [
            mint,
            { "encoding": "base64", "commitment": "processed" }
        ]
    });

    let resp = client
        .post(rpc_url)
        .json(&payload)
        .send()
        .await
        .context("RPC getAccountInfo request failed")?;

    let body: Value = resp
        .json()
        .await
        .context("Failed to parse getAccountInfo response")?;

    // Check for RPC error response
    if let Some(error) = body.get("error") {
        anyhow::bail!("RPC error: {}", error);
    }

    // Account may not exist yet (null value) — propagation delay
    if body["result"]["value"].is_null() {
        tracing::debug!("Raw RPC response for {}...: {}", &mint[..12], body);
        anyhow::bail!("Mint account not found (null)");
    }

    let data_b64 = body["result"]["value"]["data"][0]
        .as_str()
        .context("No data field in mint account response")?;

    if data_b64.is_empty() {
        anyhow::bail!("Mint account data empty — state not yet propagated");
    }

    let data = base64_decode(data_b64)?;

    // SPL Token Mint layout:
    //   [0..4]   = mintAuthorityOption (u32 LE, 0=None 1=Some)
    //   [46..50] = freezeAuthorityOption (u32 LE, 0=None 1=Some)
    if data.len() < 82 {
        anyhow::bail!("Mint account data too short: {} bytes", data.len());
    }

    let mint_authority_option = u32::from_le_bytes(data[0..4].try_into().unwrap());
    let freeze_authority_option = u32::from_le_bytes(data[46..50].try_into().unwrap());

    let has_mint = mint_authority_option == 1;
    let has_freeze = freeze_authority_option == 1;

    tracing::debug!(
        "Authority check {}...: mint={}, freeze={}",
        &mint[..12],
        has_mint,
        has_freeze,
    );

    Ok((has_mint, has_freeze))
}

// ══════════════════════════════════════════════════
// FILTR: TOP HOLDER CONCENTRATION
// ══════════════════════════════════════════════════
//
// Używamy 2 równoległych RPC calls:
//   1. getTokenLargestAccounts → top 20 holderów
//   2. getTokenSupply → total supply z decimals
//
// Liczymy % total supply dla non-pool holderów.
// Pool's base token account jest wyłączony z analizy
// (bo ~80% supply siedzi w LP — to normalne przy migracji).
//
// Progi (kalibracja dla szybkiego scalpa):
//   Top1 ≤ 15% total supply → ~75% circulating max
//   Top5 ≤ 30% total supply → relax, wiele małych portfeli
//     mniej groźne niż 1 duży whale (przy 120s hold)
//
// Banana Gun guide: "Deploy wallet >30% = probably a rug"
// Nasze 15% per-holder to bardziej konserwatywne niż to.
// ══════════════════════════════════════════════════

/// Wynik analizy holderów
pub struct HolderAnalysis {
    /// Top 1 non-pool holder as % of total supply
    pub top1_pct: f64,
    /// Top 5 non-pool holders combined as % of total supply
    pub top5_pct: f64,
    /// Total supply (raw, in base units)
    pub total_supply: u64,
    /// How many non-pool holders we found
    pub holder_count: usize,
}

/// Sprawdza koncentrację holderów (excl pool accounts).
pub async fn check_top_holders(
    client: &reqwest::Client,
    rpc_url: &str,
    mint: &str,
    pool_base_token_account: &str,
    pool_quote_token_account: &str,
) -> Result<HolderAnalysis> {
    // Dwa requesty równolegle
    let holders_fut = get_token_largest_accounts(client, rpc_url, mint);
    let supply_fut = get_token_supply(client, rpc_url, mint);

    let (holders_result, supply_result) = tokio::join!(holders_fut, supply_fut);

    let holders = holders_result.context("getTokenLargestAccounts failed")?;
    let total_supply = supply_result.context("getTokenSupply failed")?;

    if total_supply == 0 {
        anyhow::bail!("Total supply = 0");
    }

    // Filtrujemy pool accounts i sortujemy malejąco
    let mut non_pool_balances: Vec<u64> = holders
        .iter()
        .filter(|(addr, _)| addr != pool_base_token_account && addr != pool_quote_token_account)
        .map(|(_, balance)| *balance)
        .collect();

    non_pool_balances.sort_unstable_by(|a, b| b.cmp(a));

    let holder_count = non_pool_balances.len();

    let top1_pct = if !non_pool_balances.is_empty() {
        non_pool_balances[0] as f64 / total_supply as f64 * 100.0
    } else {
        0.0
    };

    let top5_sum: u64 = non_pool_balances.iter().take(5).sum();
    let top5_pct = top5_sum as f64 / total_supply as f64 * 100.0;

    tracing::debug!(
        "Holders {}...: top1={:.1}%, top5={:.1}%, supply={}, non-pool={}",
        &mint[..12],
        top1_pct,
        top5_pct,
        total_supply,
        holder_count,
    );

    Ok(HolderAnalysis {
        top1_pct,
        top5_pct,
        total_supply,
        holder_count,
    })
}

/// getTokenLargestAccounts → Vec<(address, balance)>
async fn get_token_largest_accounts(
    client: &reqwest::Client,
    rpc_url: &str,
    mint: &str,
) -> Result<Vec<(String, u64)>> {
    let payload = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getTokenLargestAccounts",
        "params": [mint, { "commitment": "processed" }]
    });

    let resp = client
        .post(rpc_url)
        .json(&payload)
        .send()
        .await
        .context("RPC getTokenLargestAccounts request failed")?;

    let body: Value = resp
        .json()
        .await
        .context("Failed to parse getTokenLargestAccounts response")?;

    if let Some(error) = body.get("error") {
        anyhow::bail!("RPC error in getTokenLargestAccounts: {}", error);
    }

    let accounts = body["result"]["value"].as_array().context(format!(
        "No value array in getTokenLargestAccounts. Response: {}",
        &body.to_string()[..200.min(body.to_string().len())]
    ))?;

    let mut result = Vec::with_capacity(accounts.len());
    for acc in accounts {
        let address = acc["address"].as_str().unwrap_or_default().to_string();
        // amount jest string w base units
        let amount_str = acc["amount"].as_str().unwrap_or("0");
        let amount: u64 = amount_str.parse().unwrap_or(0);
        result.push((address, amount));
    }

    Ok(result)
}

/// getTokenSupply → total supply in base units (u64)
async fn get_token_supply(client: &reqwest::Client, rpc_url: &str, mint: &str) -> Result<u64> {
    let payload = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getTokenSupply",
        "params": [mint, { "commitment": "processed" }]
    });

    let resp = client
        .post(rpc_url)
        .json(&payload)
        .send()
        .await
        .context("RPC getTokenSupply request failed")?;

    let body: Value = resp
        .json()
        .await
        .context("Failed to parse getTokenSupply response")?;

    if let Some(error) = body.get("error") {
        anyhow::bail!("RPC error in getTokenSupply: {}", error);
    }

    let amount_str = body["result"]["value"]["amount"]
        .as_str()
        .context("No amount in getTokenSupply")?;

    let amount: u64 = amount_str.parse().context("Cannot parse supply amount")?;

    Ok(amount)
}

// ══════════════════════════════════════════════════
// FILTR: POOL LIQUIDITY CHECK
// ══════════════════════════════════════════════════
//
// Sprawdza ile wSOL jest w pool's quote token account.
// Minimum ~4 SOL (safety net) — standardowa migracja PumpSwap
// ma ~70-80 SOL liquidity ($12k), więc filtr łapie tylko:
//   1. Anomalne/ręcznie stworzone poole z niskim LP
//   2. Edge cases gdzie migration nie dała normalnego LP
//
// LP jest PALONE przy migracji, więc nikt nie może wyciągnąć
// liquidity — ten filtr sprawdza tylko tradability.
//
// wSOL ma 9 decimals: 1 SOL = 1_000_000_000 lamports
// ══════════════════════════════════════════════════

/// Sprawdza SOL liquidity w poolu.
/// Returns: SOL amount (f64)
pub async fn check_pool_liquidity(
    client: &reqwest::Client,
    rpc_url: &str,
    pool_quote_token_account: &str,
) -> Result<f64> {
    let payload = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getTokenAccountBalance",
        "params": [pool_quote_token_account, { "commitment": "processed" }]
    });

    let resp = client
        .post(rpc_url)
        .json(&payload)
        .send()
        .await
        .context("RPC getTokenAccountBalance request failed")?;

    let body: Value = resp
        .json()
        .await
        .context("Failed to parse getTokenAccountBalance response")?;

    // Check if account exists
    if body["result"]["value"].is_null() {
        tracing::debug!(
            "Pool quote account {}... not found — state not yet propagated",
            &pool_quote_token_account[..12],
        );
        // Return 0 — retry logic in analyzer will catch this
        return Ok(0.0);
    }

    // Check for RPC error
    if !body["error"].is_null() {
        tracing::debug!("RPC error for liquidity check: {}", body["error"],);
        return Ok(0.0);
    }

    // uiAmount jest float z prawidłowymi decimals
    let ui_amount = body["result"]["value"]["uiAmount"].as_f64().unwrap_or(0.0);

    tracing::info!(
        "💧 Pool liquidity {}...: {:.2} SOL",
        &pool_quote_token_account[..12],
        ui_amount,
    );

    Ok(ui_amount)
}

// ══════════════════════════════════════════════════
// HELPER: Base64 decode
// ══════════════════════════════════════════════════

fn base64_decode(input: &str) -> Result<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD
        .decode(input)
        .context("Base64 decode failed")
}
