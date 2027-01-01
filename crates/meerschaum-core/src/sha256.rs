//! SHA-256 in the canonical lowercase hexadecimal form used in stored and wire identities.

use sha2::{Digest, Sha256};

/// Hash the supplied bytes without any serialization or normalization.
pub fn digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Check the exact wire spelling, including case.
pub fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}
