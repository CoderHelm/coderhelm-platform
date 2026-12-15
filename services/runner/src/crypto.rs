//! AES-256-GCM for what the runner keeps on disk encrypted (the offline
//! progress buffer, the file keystore). Each sealed value is
//! `nonce (12 bytes) || ciphertext+tag`.

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use sha2::{Digest, Sha256};

/// A fresh random 32-byte key.
pub fn new_key() -> [u8; 32] {
    rand::random()
}

/// A key derived from a passphrase (the file keystore's `CODERHELM_KEYSTORE_KEY`).
pub fn key_from(pass: &str) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(b"coderhelm-runner keystore v1\0");
    h.update(pass.as_bytes());
    h.finalize().into()
}

pub fn seal(key: &[u8; 32], plain: &[u8]) -> Vec<u8> {
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let nonce: [u8; 12] = rand::random();
    let mut out = nonce.to_vec();
    // Encryption with a valid key and nonce cannot fail.
    out.extend(
        cipher
            .encrypt(Nonce::from_slice(&nonce), plain)
            .unwrap_or_default(),
    );
    out
}

pub fn open(key: &[u8; 32], sealed: &[u8]) -> Option<Vec<u8>> {
    if sealed.len() < 12 + 16 {
        return None;
    }
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    cipher
        .decrypt(Nonce::from_slice(&sealed[..12]), &sealed[12..])
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seals_and_refuses_the_wrong_key() {
        let k = new_key();
        let s = seal(&k, b"hello");
        assert_ne!(&s[12..], b"hello");
        assert_eq!(open(&k, &s).unwrap(), b"hello");
        assert!(open(&new_key(), &s).is_none());
        assert!(open(&k, &s[..10]).is_none());
    }
}
