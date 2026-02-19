use anyhow::{bail, Context, Result};
use ed25519_dalek::{Signer, SigningKey, VerifyingKey};
use sha2::{Digest, Sha256};
use std::path::Path;

/// Solana wallet — loads keypair from JSON file, signs transactions
pub struct Wallet {
    signing_key: SigningKey,
    pubkey_bytes: [u8; 32],
    pubkey_base58: String,
}

/// Well-known Solana program IDs
pub const TOKEN_PROGRAM_ID: [u8; 32] = {
    // TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA
    let b = bs58_const(b"TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA");
    b
};

pub const ASSOCIATED_TOKEN_PROGRAM_ID: [u8; 32] = {
    // ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL
    let b = bs58_const(b"ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL");
    b
};

pub const WSOL_MINT: &str = "So11111111111111111111111111111111111111112";

/// Decode base58 at compile time (only for known 32-byte addresses)
const fn bs58_const(_input: &[u8]) -> [u8; 32] {
    // We'll decode at runtime instead — placeholder
    [0u8; 32]
}

impl Wallet {
    /// Load keypair from Solana CLI JSON file (array of 64 u8 bytes)
    pub fn load(path: &str) -> Result<Self> {
        let path = Path::new(path);
        if !path.exists() {
            bail!("Keypair file not found: {}", path.display());
        }

        let json_str = std::fs::read_to_string(path)
            .with_context(|| format!("Cannot read keypair: {}", path.display()))?;

        let bytes: Vec<u8> = serde_json::from_str(&json_str)
            .with_context(|| "Invalid keypair JSON — expected array of u8")?;

        if bytes.len() != 64 {
            bail!("Keypair must be 64 bytes, got {}", bytes.len());
        }

        let secret_bytes: [u8; 32] = bytes[..32].try_into().unwrap();
        let signing_key = SigningKey::from_bytes(&secret_bytes);
        let verifying_key = VerifyingKey::from(&signing_key);
        let pubkey_bytes = verifying_key.to_bytes();

        // Verify that stored public key matches derived one
        let stored_pub: [u8; 32] = bytes[32..64].try_into().unwrap();
        if pubkey_bytes != stored_pub {
            bail!("Keypair public key mismatch — file may be corrupted");
        }

        let pubkey_base58 = bs58::encode(&pubkey_bytes).into_string();

        tracing::info!("🔑 Wallet loaded: {}", pubkey_base58);

        Ok(Wallet {
            signing_key,
            pubkey_bytes,
            pubkey_base58,
        })
    }

    /// Get public key as base58 string
    pub fn pubkey(&self) -> &str {
        &self.pubkey_base58
    }

    /// Get public key as 32 bytes
    pub fn pubkey_bytes(&self) -> &[u8; 32] {
        &self.pubkey_bytes
    }

    /// Sign a Solana transaction (base64 from Jupiter) and return signed base64
    ///
    /// Solana wire format:
    ///   [compact_u16: num_signatures]
    ///   [signature_0: 64 bytes (zeros = placeholder)]
    ///   ...
    ///   [message bytes (everything after signatures)]
    ///
    /// We sign the message bytes and put our signature in slot 0.
    pub fn sign_transaction_base64(&self, tx_base64: &str) -> Result<String> {
        use base64::Engine;
        let engine = base64::engine::general_purpose::STANDARD;

        let mut tx_bytes = engine
            .decode(tx_base64)
            .context("Invalid base64 transaction")?;

        if tx_bytes.is_empty() {
            bail!("Empty transaction");
        }

        // Decode compact_u16 for number of signatures
        let (num_sigs, compact_len) = decode_compact_u16(&tx_bytes)?;
        if num_sigs == 0 {
            bail!("Transaction has 0 required signatures");
        }

        let sig_section_start = compact_len;
        let msg_start = compact_len + (num_sigs as usize) * 64;

        if tx_bytes.len() < msg_start {
            bail!(
                "Transaction too short: {} bytes, need at least {}",
                tx_bytes.len(),
                msg_start
            );
        }

        // Sign the message portion
        let message = &tx_bytes[msg_start..];
        let signature = self.signing_key.sign(message);
        let sig_bytes = signature.to_bytes();

        // Place our signature in slot 0
        tx_bytes[sig_section_start..sig_section_start + 64].copy_from_slice(&sig_bytes);

        Ok(engine.encode(&tx_bytes))
    }

    /// Derive Associated Token Account (ATA) address for our wallet + given mint
    pub fn derive_ata(&self, mint: &[u8; 32]) -> Result<[u8; 32]> {
        let token_program = decode_bs58_32("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA")?;
        let ata_program = decode_bs58_32("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL")?;

        find_program_address(&[&self.pubkey_bytes, &token_program, mint], &ata_program)
    }
}

/// Decode bs58 string to 32 bytes
pub fn decode_bs58_32(s: &str) -> Result<[u8; 32]> {
    let bytes = bs58::decode(s)
        .into_vec()
        .with_context(|| format!("Invalid base58: {s}"))?;
    if bytes.len() != 32 {
        bail!("Expected 32 bytes, got {} for {s}", bytes.len());
    }
    Ok(bytes.try_into().unwrap())
}

/// Find PDA (Program Derived Address)
fn find_program_address(seeds: &[&[u8]], program_id: &[u8; 32]) -> Result<[u8; 32]> {
    for bump in (0..=255u8).rev() {
        let mut hasher = Sha256::new();
        for seed in seeds {
            hasher.update(seed);
        }
        hasher.update([bump]);
        hasher.update(program_id);
        hasher.update(b"ProgramDerivedAddress");
        let hash: [u8; 32] = hasher.finalize().into();

        // PDA must NOT be a valid ed25519 public key
        if VerifyingKey::from_bytes(&hash).is_err() {
            return Ok(hash);
        }
    }
    bail!("Could not find PDA")
}

/// Decode Solana compact_u16 encoding
fn decode_compact_u16(data: &[u8]) -> Result<(u16, usize)> {
    if data.is_empty() {
        bail!("Empty data for compact_u16");
    }
    let b0 = data[0] as u16;
    if b0 < 0x80 {
        return Ok((b0, 1));
    }
    if data.len() < 2 {
        bail!("Truncated compact_u16");
    }
    let b1 = data[1] as u16;
    if b1 < 0x80 {
        return Ok(((b0 & 0x7f) | (b1 << 7), 2));
    }
    if data.len() < 3 {
        bail!("Truncated compact_u16");
    }
    let b2 = data[2] as u16;
    Ok(((b0 & 0x7f) | ((b1 & 0x7f) << 7) | (b2 << 14), 3))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compact_u16_single_byte() {
        let (val, len) = decode_compact_u16(&[1]).unwrap();
        assert_eq!(val, 1);
        assert_eq!(len, 1);
    }
}
