// ═══════════════════════════════════════════════════════════════
// PHASE 2: ANALYZER — Koordynator filtrów anty-rug
// ═══════════════════════════════════════════════════════════════
//
// Pipeline filtrów (kolejność od najszybszych):
//
//  LAYER 1 — Instant (0ms):
//    1. wSOL pair check
//    2. Deduplikacja (in-memory HashSet)
//
//  LAYER 2 — Parallel RPC (~200ms):
//    3. Mint authority (getAccountInfo na mint)        ──┐
//    4. Freeze authority (j.w.)                         │ tokio::join!
//    5. Top holder concentration (getTokenLargest +    ──┤ (~200-300ms total)
//       getTokenSupply, excl pool accounts)             │
//    6. Pool liquidity (getTokenAccountBalance)        ──┘
//
//  LAYER 3 — Post-buy background (non-blocking):
//    7. RugCheck API → emergency sell jeśli flagged
//
//  Progi (kalibracja: szybki scalp ≤120s, 0.05 SOL):
//    Top1 holder: ≤ 15% total supply (excl pool)
//    Top5 holders: ≤ 30% total supply (excl pool)
//    Min liquidity: ≥ 4 SOL (safety net; standard migration: ~70+ SOL)
//
//  KEY INSIGHT: LP tokeny PALONE przy PumpSwap migration
//    → rug pull via LP removal NIEMOŻLIWY
//    → główne ryzyko: whale dump + zero buying pressure
//    → stop-loss 15% chroni przed najgorszym scenariuszem
//
// ═══════════════════════════════════════════════════════════════

pub mod filters;

use anyhow::Result;
use dashmap::DashSet;
use std::future::Future;

use crate::config::Config;
use crate::listener::decoder::MigrationEvent;
pub use filters::{FilterResult, TokenAnalysis};

/// Główny analyzer — koordynuje pipeline filtrów
pub struct Analyzer {
    config: Config,
    /// HTTP client do RPC calls (reuse connections)
    http_client: reqwest::Client,
    /// Tokeny które już przetwarzaliśmy (deduplikacja)
    seen_tokens: DashSet<String>,
}

impl Analyzer {
    pub fn new(config: Config) -> Self {
        let http_client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .pool_max_idle_per_host(4)
            .build()
            .expect("Nie udało się utworzyć HTTP client");

        Self {
            config,
            http_client,
            seen_tokens: DashSet::new(),
        }
    }

    /// Zwraca referencję do HTTP client (np. do RugCheck w tle)
    pub fn http_client(&self) -> &reqwest::Client {
        &self.http_client
    }

    /// Test RPC connectivity at startup — queries a known account (wSOL mint)
    pub async fn health_check(&self) -> bool {
        let rpc_url = &self.config.chainstack_rpc_url;
        tracing::info!(
            "🏥 RPC health check: {}...****",
            &rpc_url[..50.min(rpc_url.len())]
        );

        let wsol_mint = "So11111111111111111111111111111111111111112";
        match filters::check_mint_authority(&self.http_client, rpc_url, wsol_mint).await {
            Ok((has_mint, has_freeze)) => {
                tracing::info!(
                    "✅ Chainstack RPC OK — wSOL mint: mint_auth={}, freeze_auth={}",
                    has_mint,
                    has_freeze,
                );
                true
            }
            Err(e) => {
                tracing::error!("❌ Chainstack RPC FAILED: {e:#}");
                tracing::error!("   URL: {}", rpc_url);
                tracing::error!("   Sprawdź URL w .env (CHAINSTACK_RPC_URL)");
                false
            }
        }
    }

    /// Główna funkcja analizy — zwraca BUY / SKIP z pełnym wynikiem.
    ///
    /// Czas blokowania: ~200-300ms (3 równoległe RPC calls)
    pub async fn analyze(&self, event: &MigrationEvent) -> Result<TokenAnalysis> {
        let start = std::time::Instant::now();
        let mint = &event.base_mint;

        // ═══ LAYER 1: INSTANT FILTERS ═══

        // FILTR 1: wSOL pair only
        let wsol = "So11111111111111111111111111111111111111112";
        if event.quote_mint != wsol {
            return Ok(TokenAnalysis::skip(
                mint,
                format!(
                    "Quote mint nie jest wSOL: {}...",
                    &event.quote_mint[..16.min(event.quote_mint.len())]
                ),
                start,
            ));
        }
        if mint == wsol {
            return Ok(TokenAnalysis::skip(
                mint,
                "Base mint = wSOL (nie jest to memecoin migration target)".to_string(),
                start,
            ));
        }

        // FILTR 2: Deduplikacja
        if !self.seen_tokens.insert(mint.clone()) {
            return Ok(TokenAnalysis::skip(
                mint,
                "Token już widziany — deduplikacja".to_string(),
                start,
            ));
        }

        // FILTR 3: CPI only — pump.fun graduations are ALWAYS CPI calls
        // Top-level create_pool = manual pool creation (not pump.fun graduation)
        // Manual pools: mint may not exist yet, unknown risk profile, not our target.
        if !event.is_cpi {
            return Ok(TokenAnalysis::skip(
                mint,
                "Top-level create_pool (nie CPI) — manual pool, nie pump.fun graduation"
                    .to_string(),
                start,
            ));
        }

        // ═══ LAYER 2: PARALLEL CHECKS ═══
        // Chainstack RPC — ten sam provider co gRPC, więc state jest już spropagowany.
        // Helius zostawiamy na Phase 3 (wysyłanie tx przez staked connections).
        let rpc_url = &self.config.chainstack_rpc_url;

        // ── Liquidity: prefer TX DATA (instant, 100% accurate) ──
        // initial_quote_lamports comes from post_token_balances in the same gRPC transaction.
        // No RPC call needed, no race condition.
        let pool_liquidity_sol = if let Some(lamports) = event.initial_quote_lamports {
            let sol = lamports as f64 / 1_000_000_000.0;
            tracing::info!(
                "💧 Liquidity (from tx data): {:.2} SOL | {}...",
                sol,
                &mint[..12],
            );
            sol
        } else {
            // Fallback: Chainstack RPC (ten sam provider co gRPC — minimal delay)
            tracing::debug!("💧 Liquidity: brak w tx data, fallback na Chainstack RPC...");
            match filters::check_pool_liquidity(
                &self.http_client,
                rpc_url,
                &event.pool_quote_token_account,
            )
            .await
            {
                Ok(liq) => liq,
                Err(e) => {
                    tracing::warn!("⚠️ Liquidity check failed: {e} — przepuszczam");
                    999.0
                }
            }
        };

        // FILTR 6a: Pool liquidity too low (SOFT REJECT)
        if pool_liquidity_sol < self.config.min_pool_liquidity_sol {
            return Ok(self.build_analysis(
                mint,
                FilterResult::Skip,
                &format!(
                    "💧 Liquidity za niska: {:.2} SOL (min: {:.0} SOL)",
                    pool_liquidity_sol, self.config.min_pool_liquidity_sol
                ),
                0.0,
                0.0,
                false,
                false,
                pool_liquidity_sol,
                start,
            ));
        }

        // FILTR 6b: Pool liquidity too high → not a pump.fun graduation
        // Standard graduation = ~$12k = ~70-85 SOL. >500 SOL = manual/whale pool.
        if pool_liquidity_sol > self.config.max_pool_liquidity_sol {
            return Ok(self.build_analysis(
                mint,
                FilterResult::Skip,
                &format!(
                    "💧 Liquidity za wysoka: {:.0} SOL (max: {:.0} SOL) — nie pump.fun graduation",
                    pool_liquidity_sol, self.config.max_pool_liquidity_sol
                ),
                0.0,
                0.0,
                false,
                false,
                pool_liquidity_sol,
                start,
            ));
        }

        // ── Authority + Holders: Chainstack RPC calls (równolegle) ──
        // Bez sztucznego delay — ten sam provider co gRPC, state gotowy.
        let retry_attempts = self.config.analysis_retry_attempts.max(1);
        let retry_base_delay_ms = self.config.analysis_retry_base_delay_ms.max(20);

        let authority_fut = retry_with_jitter(
            "authority check",
            retry_attempts,
            retry_base_delay_ms,
            || filters::check_mint_authority(&self.http_client, rpc_url, mint),
        );

        let holders_fut =
            retry_with_jitter("holders check", retry_attempts, retry_base_delay_ms, || {
                filters::check_top_holders(
                    &self.http_client,
                    rpc_url,
                    mint,
                    &event.pool_base_token_account,
                    &event.pool_quote_token_account,
                )
            });

        let (authority_result, holders_result) = tokio::join!(authority_fut, holders_fut);

        // ── Track failures ──
        let authority_failed = authority_result.is_err();
        let holders_failed = holders_result.is_err();

        // ── FAIL-SAFE: jeśli OBA kluczowe checky sfailowały → SKIP ──
        if authority_failed && holders_failed {
            let authority_transient = authority_result
                .as_ref()
                .err()
                .map(is_transient_mint_visibility_error)
                .unwrap_or(false);
            let holders_transient = holders_result
                .as_ref()
                .err()
                .map(is_transient_mint_visibility_error)
                .unwrap_or(false);

            if authority_transient && holders_transient {
                tracing::warn!(
                    "⏳ BOTH checks still pending mint visibility for {}... after retries. RPC URL: {}...{}",
                    &mint[..12],
                    &rpc_url[..40.min(rpc_url.len())],
                    if rpc_url.len() > 40 { "****" } else { "" },
                );
            } else {
                tracing::error!(
                    "⛔ BOTH checks failed for {}... after retries. RPC URL: {}...{}",
                    &mint[..12],
                    &rpc_url[..40.min(rpc_url.len())],
                    if rpc_url.len() > 40 { "****" } else { "" },
                );
            }
            return Ok(self.build_analysis(
                mint,
                FilterResult::Skip,
                if authority_transient && holders_transient {
                    "⏳ Mint chwilowo niewidoczny na RPC po migracji (propagacja) — skip"
                } else {
                    "⛔ Authority + Holders oba sfailowały po retry — brak danych, skip"
                },
                0.0,
                0.0,
                false,
                false,
                pool_liquidity_sol,
                start,
            ));
        }

        // ── FILTR 3+4: Mint / Freeze authority (HARD REJECT) ──
        let (has_mint_authority, has_freeze_authority) = match authority_result {
            Ok(auth) => auth,
            Err(e) => {
                if is_transient_mint_visibility_error(&e) {
                    tracing::info!(
                        "⏳ Authority check transient {}...: {e} — przepuszczam (holders OK)",
                        &mint[..12]
                    );
                } else {
                    tracing::warn!(
                        "⚠️ Authority check failed {}...: {e} — przepuszczam (holders OK)",
                        &mint[..12]
                    );
                }
                (false, false)
            }
        };

        if has_mint_authority {
            return Ok(self.build_analysis(
                mint,
                FilterResult::Skip,
                "❌ MINT AUTHORITY AKTYWNE — dev może mintować tokeny!",
                0.0,
                0.0,
                true,
                has_freeze_authority,
                pool_liquidity_sol,
                start,
            ));
        }

        if has_freeze_authority {
            return Ok(self.build_analysis(
                mint,
                FilterResult::Skip,
                "❌ FREEZE AUTHORITY AKTYWNE — dev może zamrozić tokeny!",
                0.0,
                0.0,
                has_mint_authority,
                true,
                pool_liquidity_sol,
                start,
            ));
        }

        // ── FILTR 5: Holder concentration (SOFT REJECT) ──
        let (top1_pct, top5_pct) = match holders_result {
            Ok(ref analysis) => {
                tracing::info!(
                    "📊 Holders {}...: top1={:.1}%, top5={:.1}%, count={}",
                    &mint[..12],
                    analysis.top1_pct,
                    analysis.top5_pct,
                    analysis.holder_count,
                );
                (analysis.top1_pct, analysis.top5_pct)
            }
            Err(e) => {
                if is_transient_mint_visibility_error(&e) {
                    tracing::info!(
                        "⏳ Holder check transient {}...: {e} — przepuszczam (authority OK)",
                        &mint[..12]
                    );
                } else {
                    tracing::warn!(
                        "⚠️ Holder check failed {}...: {e} — przepuszczam (authority OK)",
                        &mint[..12]
                    );
                }
                (0.0, 0.0)
            }
        };

        // FILTR 5a: Single whale
        if top1_pct > self.config.max_top1_holder_pct {
            return Ok(self.build_analysis(
                mint,
                FilterResult::Skip,
                &format!(
                    "🐋 Top 1 holder: {:.1}% supply (limit: {:.0}%)",
                    top1_pct, self.config.max_top1_holder_pct
                ),
                top1_pct,
                top5_pct,
                false,
                false,
                pool_liquidity_sol,
                start,
            ));
        }

        // FILTR 5b: Insider cluster
        if top5_pct > self.config.max_top5_holders_pct {
            return Ok(self.build_analysis(
                mint,
                FilterResult::Skip,
                &format!(
                    "🐋🐋 Top 5 holders: {:.1}% supply (limit: {:.0}%)",
                    top5_pct, self.config.max_top5_holders_pct
                ),
                top1_pct,
                top5_pct,
                false,
                false,
                pool_liquidity_sol,
                start,
            ));
        }

        // ═══ ALL FILTERS PASSED → BUY ═══
        let elapsed_ms = start.elapsed().as_millis() as u64;

        if elapsed_ms > self.config.max_analysis_ms {
            tracing::warn!(
                "⏱️ Analiza trwała {}ms (limit: {}ms) — kupujemy ale wolniej niż chcemy",
                elapsed_ms,
                self.config.max_analysis_ms,
            );
        }

        Ok(self.build_analysis(
            mint,
            FilterResult::Buy,
            &format!(
                "✅ PASS — top1={:.1}%, top5={:.1}%, liq={:.1} SOL, auth=clean, {}ms",
                top1_pct, top5_pct, pool_liquidity_sol, elapsed_ms
            ),
            top1_pct,
            top5_pct,
            false,
            false,
            pool_liquidity_sol,
            start,
        ))
    }

    /// Sprawdza RugCheck API w tle (nie blokuje buy).
    /// Zwraca true jeśli token wygląda bezpiecznie.
    pub async fn check_rugcheck_async(&self, mint: &str) -> bool {
        let url = format!("https://api.rugcheck.xyz/v1/tokens/{}/report/summary", mint);

        match self.http_client.get(&url).send().await {
            Ok(resp) => {
                if let Ok(text) = resp.text().await {
                    let is_danger = text.contains("\"riskLevel\":\"danger\"")
                        || text.contains("\"riskLevel\": \"danger\"");
                    let is_rugged =
                        text.contains("\"rugged\":true") || text.contains("\"rugged\": true");

                    if is_rugged || is_danger {
                        tracing::warn!(
                            "🚨 RugCheck: {}... = {}!",
                            &mint[..12],
                            if is_rugged { "RUGGED" } else { "DANGER" },
                        );
                        return false;
                    }
                    tracing::info!("🛡️ RugCheck OK: {}...", &mint[..12]);
                }
                true
            }
            Err(e) => {
                tracing::debug!("RugCheck API error: {e}");
                true // Nie blokujemy na błędach
            }
        }
    }

    /// Helper do budowania TokenAnalysis
    #[allow(clippy::too_many_arguments)]
    fn build_analysis(
        &self,
        mint: &str,
        decision: FilterResult,
        reason: &str,
        top1_pct: f64,
        top5_pct: f64,
        has_mint: bool,
        has_freeze: bool,
        liquidity: f64,
        start: std::time::Instant,
    ) -> TokenAnalysis {
        TokenAnalysis {
            mint: mint.to_string(),
            decision,
            reason: reason.to_string(),
            top1_holder_pct: top1_pct,
            top5_holders_pct: top5_pct,
            has_mint_authority: has_mint,
            has_freeze_authority: has_freeze,
            pool_liquidity_sol: liquidity,
            analysis_time_ms: start.elapsed().as_millis() as u64,
        }
    }
}

async fn retry_with_jitter<T, F, Fut>(
    label: &str,
    attempts: u32,
    base_delay_ms: u64,
    mut operation: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let mut max_attempts = attempts.max(1);
    let mut delay_ms = base_delay_ms.max(20);
    let mut last_error: Option<anyhow::Error> = None;
    let mut attempt = 1;

    while attempt <= max_attempts {
        match operation().await {
            Ok(value) => return Ok(value),
            Err(error) => {
                let transient_mint_delay = is_transient_mint_visibility_error(&error);
                if transient_mint_delay && max_attempts < 5 {
                    max_attempts = 5;
                }

                if attempt == max_attempts {
                    last_error = Some(error);
                    break;
                }

                if transient_mint_delay {
                    tracing::info!(
                        "⏳ {label} pending mint propagation (attempt {attempt}/{max_attempts}): {error:#} — retrying"
                    );
                } else {
                    tracing::warn!(
                        "⚠️ {label} failed (attempt {attempt}/{max_attempts}): {error:#} — retrying"
                    );
                }
                last_error = Some(error);

                let jitter_ms = retry_jitter_ms(attempt);
                tokio::time::sleep(std::time::Duration::from_millis(delay_ms + jitter_ms)).await;
                delay_ms = (delay_ms * 2).min(1_200);
            }
        }
        attempt += 1;
    }

    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("{label} failed without error context")))
}

fn retry_jitter_ms(attempt: u32) -> u64 {
    let now_nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    (now_nanos.wrapping_add((attempt as u64) * 31)) % 90
}

fn is_transient_mint_visibility_error(error: &anyhow::Error) -> bool {
    let msg = format!("{error:#}").to_ascii_lowercase();
    msg.contains("mint account not found")
        || msg.contains("could not find mint")
        || msg.contains("state not yet propagated")
        || msg.contains("no value array in gettokenlargestaccounts")
        || msg.contains("no amount in gettokensupply")
        || msg.contains("total supply = 0")
}
