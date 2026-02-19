use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use std::fmt;

/// Zdarzenie wykryte z PumpSwap
#[derive(Debug, Clone)]
pub struct MigrationEvent {
    /// Sygnatura transakcji (base58)
    pub signature: String,
    /// Slot w którym wykryto transakcję
    pub slot: u64,
    /// Adres nowo utworzonego poolu
    pub pool_address: String,
    /// Mint address tokena (memecoin)
    pub base_mint: String,
    /// Mint address quote (zazwyczaj wSOL)
    pub quote_mint: String,
    /// Adres twórcy poolu
    pub creator: String,
    /// Pool's base token account (ATA) — holds the token supply in LP
    pub pool_base_token_account: String,
    /// Pool's quote token account (ATA) — holds wSOL liquidity
    pub pool_quote_token_account: String,
    /// Initial SOL liquidity extracted from tx post_token_balances (if available)
    pub initial_quote_lamports: Option<u64>,
    /// Czy to CPI call (true = pump.fun graduation, false = manual pool create)
    /// Pump.fun graduations are ALWAYS CPI: pump.fun program → PumpSwap create_pool
    pub is_cpi: bool,
    /// Timestamp wykrycia (local)
    pub detected_at: chrono::DateTime<chrono::Utc>,
}

impl fmt::Display for MigrationEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "🚀 MIGRACJA | token={} | pool={} | slot={} | sig={}...",
            &self.base_mint,
            &self.pool_address,
            self.slot,
            &self.signature[..12],
        )
    }
}

/// Typy instrukcji PumpSwap które nas interesują
#[derive(Debug, Clone, PartialEq)]
pub enum PumpSwapInstruction {
    /// Tworzenie nowego poolu (= migracja z pump.fun)
    Create,
    /// Zakup tokena (swap SOL → token)
    Buy,
    /// Sprzedaż tokena (swap token → SOL)
    Sell,
    /// Dodanie liquidity
    Deposit,
    /// Usunięcie liquidity
    Withdraw,
    /// Nieznana instrukcja
    Unknown([u8; 8]),
}

/// Discriminatory Anchor dla instrukcji PumpSwap
/// Obliczane jako: sha256("global:<nazwa_instrukcji>")[0..8]
pub struct Discriminators {
    pub create: [u8; 8],
    pub buy: [u8; 8],
    pub sell: [u8; 8],
    pub deposit: [u8; 8],
    pub withdraw: [u8; 8],
}

impl Discriminators {
    /// Oblicza discriminatory na starcie (raz)
    pub fn compute() -> Self {
        Self {
            create: anchor_discriminator("global:create_pool"),
            buy: anchor_discriminator("global:buy"),
            sell: anchor_discriminator("global:sell"),
            deposit: anchor_discriminator("global:deposit"),
            withdraw: anchor_discriminator("global:withdraw"),
        }
    }

    /// Identyfikuje typ instrukcji na podstawie pierwszych 8 bajtów data
    pub fn identify(&self, instruction_data: &[u8]) -> PumpSwapInstruction {
        if instruction_data.len() < 8 {
            return PumpSwapInstruction::Unknown([0; 8]);
        }

        let disc: [u8; 8] = instruction_data[..8].try_into().unwrap();

        if disc == self.create {
            PumpSwapInstruction::Create
        } else if disc == self.buy {
            PumpSwapInstruction::Buy
        } else if disc == self.sell {
            PumpSwapInstruction::Sell
        } else if disc == self.deposit {
            PumpSwapInstruction::Deposit
        } else if disc == self.withdraw {
            PumpSwapInstruction::Withdraw
        } else {
            PumpSwapInstruction::Unknown(disc)
        }
    }
}

/// Oblicza Anchor instruction discriminator
/// = pierwsze 8 bajtów SHA256 z "global:<name>"
fn anchor_discriminator(seed: &str) -> [u8; 8] {
    let hash = Sha256::digest(seed.as_bytes());
    let mut disc = [0u8; 8];
    disc.copy_from_slice(&hash[..8]);
    disc
}

/// Indeksy kont w instrukcji `create_pool` PumpSwap
///
/// Z PumpSwap IDL (pump_amm.json), instrukcja `create_pool` ma następujące konta:
///   0: pool              (PDA: seeds=[b"pool", index, creator, base_mint, quote_mint])
///   1: global_config     (PDA: seeds=[b"global_config"])
///   2: creator           (signer, writable)
///   3: base_mint         (token memecoin)
///   4: quote_mint        (wSOL)
///   5: lp_mint           (PDA: seeds=[b"pool_lp_mint", pool])
///   6: user_base_token_account
///   7: user_quote_token_account
///   8: user_pool_token_account  (LP token ATA for creator)
///   9: pool_base_token_account  (ATA: pool + base_token_program + base_mint)
///  10: pool_quote_token_account (ATA: pool + quote_token_program + quote_mint)
///  11: system_program
///  12: token_2022_program
///  13: base_token_program
///  14: quote_token_program
///  15: associated_token_program
///  16: event_authority
///  17: program
pub struct CreateAccountIndices;

impl CreateAccountIndices {
    pub const POOL: usize = 0;
    // index 1 = global_config (nie potrzebujemy)
    pub const CREATOR: usize = 2;
    pub const BASE_MINT: usize = 3;
    pub const QUOTE_MINT: usize = 4;
    pub const LP_MINT: usize = 5;
    pub const POOL_BASE_TOKEN_ACCOUNT: usize = 9;
    pub const POOL_QUOTE_TOKEN_ACCOUNT: usize = 10;
}

/// Wyciąga adresy kont z instrukcji `create`
///
/// * `account_keys` - wszystkie klucze z wiadomości transakcji (base58)
/// * `instruction_account_indices` - indeksy w `account_keys` z CompiledInstruction.accounts
pub fn extract_create_accounts(
    account_keys: &[String],
    instruction_account_indices: &[u8],
) -> Result<MigrationEvent> {
    // Sprawdzamy minimalną liczbę kont
    if instruction_account_indices.len() < 11 {
        anyhow::bail!(
            "Za mało kont w instrukcji create: {} (potrzeba min 11)",
            instruction_account_indices.len()
        );
    }

    let get_key = |account_index_position: usize| -> Result<String> {
        let key_index = *instruction_account_indices
            .get(account_index_position)
            .with_context(|| format!("Brak account index na pozycji {account_index_position}"))?
            as usize;

        account_keys
            .get(key_index)
            .cloned()
            .with_context(|| format!("Brak klucza na indeksie {key_index} w account_keys"))
    };

    Ok(MigrationEvent {
        signature: String::new(), // wypełnione przez caller
        slot: 0,                  // wypełnione przez caller
        pool_address: get_key(CreateAccountIndices::POOL)?,
        creator: get_key(CreateAccountIndices::CREATOR)?,
        base_mint: get_key(CreateAccountIndices::BASE_MINT)?,
        quote_mint: get_key(CreateAccountIndices::QUOTE_MINT)?,
        pool_base_token_account: get_key(CreateAccountIndices::POOL_BASE_TOKEN_ACCOUNT)?,
        pool_quote_token_account: get_key(CreateAccountIndices::POOL_QUOTE_TOKEN_ACCOUNT)?,
        initial_quote_lamports: None, // wypełnione przez caller z post_token_balances
        is_cpi: false,                // wypełnione przez caller
        detected_at: chrono::Utc::now(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_discriminator_computation() {
        let discs = Discriminators::compute();
        // Discriminatory powinny być unikalne
        assert_ne!(discs.create, discs.buy);
        assert_ne!(discs.create, discs.sell);
        assert_ne!(discs.buy, discs.sell);

        // Każdy ma 8 bajtów i nie jest zerowy
        assert_ne!(discs.create, [0u8; 8]);
        assert_ne!(discs.buy, [0u8; 8]);

        // Powtarzalne obliczenie
        let discs2 = Discriminators::compute();
        assert_eq!(discs.create, discs2.create);
    }

    #[test]
    fn test_identify_instruction() {
        let discs = Discriminators::compute();

        let mut data = vec![0u8; 32];
        data[..8].copy_from_slice(&discs.create);
        assert_eq!(discs.identify(&data), PumpSwapInstruction::Create);

        data[..8].copy_from_slice(&discs.buy);
        assert_eq!(discs.identify(&data), PumpSwapInstruction::Buy);

        // Krótkie dane = Unknown
        assert!(matches!(
            discs.identify(&[1, 2, 3]),
            PumpSwapInstruction::Unknown(_)
        ));
    }
}
